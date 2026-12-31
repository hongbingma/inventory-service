package data

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/redis/go-redis/v9"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
)

// fakeSink 记下每次 Observe 的 label 与耗时，用来断言"指标这条腿也通了"。
// 只断言"被调用 + 耗时为正值"：具体数值由 prometheus 侧负责，这里不重复测。
type fakeSink struct {
	dbOps    []string
	redisCmd []string
	dbMax    float64
	redisMax float64
}

func (f *fakeSink) ObserveDB(op string, seconds float64) {
	f.dbOps = append(f.dbOps, op)
	if seconds > f.dbMax {
		f.dbMax = seconds
	}
}

func (f *fakeSink) ObserveRedis(cmd string, seconds float64) {
	f.redisCmd = append(f.redisCmd, cmd)
	if seconds > f.redisMax {
		f.redisMax = seconds
	}
}

func newRecorder(t *testing.T) (*tracetest.SpanRecorder, sdktrace.TracerProvider) {
	t.Helper()
	rec := tracetest.NewSpanRecorder()
	tp := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(rec))
	t.Cleanup(func() { _ = tp.Shutdown(context.Background()) })
	return rec, *tp
}

func attrMap(s sdktrace.ReadOnlySpan) map[string]string {
	m := map[string]string{}
	for _, kv := range s.Attributes() {
		m[string(kv.Key)] = kv.Value.Emit()
	}
	return m
}

func TestSQLOperation(t *testing.T) {
	cases := map[string]string{
		"select * from inventory":                       "SELECT",
		"  UPDATE inventory\nSET wq = $1 WHERE id = $2": "UPDATE",
		"with x as (select 1) select * from x":          "WITH",
		"INSERT INTO t(a) VALUES($1)":                   "INSERT",
		"":                                              "UNKNOWN",
		"   ":                                           "UNKNOWN",
		"delete from inventory_deduction_detail":        "DELETE",
		// sqlc 把查询名写在语句头上，不剥掉的话 op 会变成 "--"
		"-- name: LockInventoryCredit :one\nupdate inventory set lq = lq - $1": "UPDATE",
		"-- name: ListActiveLockOrders :many\nselect 1":                        "SELECT",
		"/* hint */ update inventory set sq = 1":                               "UPDATE",
	}
	for sql, want := range cases {
		if got := sqlOperation(sql); got != want {
			t.Errorf("sqlOperation(%q) = %q, want %q", sql, got, want)
		}
	}
}

func TestSQLCQueryName(t *testing.T) {
	if got := sqlcQueryName("-- name: LockInventoryCredit :one\nupdate inventory set lq = 1"); got != "LockInventoryCredit" {
		t.Errorf("sqlcQueryName = %q", got)
	}
	if got := sqlcQueryName("select 1"); got != "" {
		t.Errorf("无 sqlc 头时应为空, got %q", got)
	}
}

func TestMaskRedisKey(t *testing.T) {
	cases := map[string]string{
		"inv:bucket:lock:5:97000": "inv:bucket:lock:*:*",
		// 裸用的 uuid/hash（Cluster 里常见）也是 id，整段打码
		"9f8b1c2d3e4f5a6b7c8d9e0f1a2b3c4d": "*",
		"inv:bucket:lock:5":                "inv:bucket:lock:*",
		"inventory:1":                      "inventory:*",
		"no-digits":                        "no-digits",
		"":                                 "",
		// 负数区间（部分 key 里有 -1 之类的哨兵值）也要脱敏
		"inv:adj:-1": "inv:adj:*",
	}
	for key, want := range cases {
		if got := MaskRedisKey(key); got != want {
			t.Errorf("MaskRedisKey(%q) = %q, want %q", key, got, want)
		}
	}
	if got := MaskRedisKey(string(make([]byte, 0)) + repeat("a", 100)); len(got) > 64 {
		t.Errorf("超长 key 未截断: len=%d", len(got))
	}
}

func repeat(s string, n int) string {
	out := ""
	for i := 0; i < n; i++ {
		out += s
	}
	return out
}

// TestPgxTracer_QuerySpan 断言一次查询会产出 db.query span，并且指标也记了。
func TestPgxTracer_QuerySpan(t *testing.T) {
	rec, tp := newRecorder(t)
	sink := &fakeSink{}
	tr := newPgxTracer(Instrumentation{Tracer: tp.Tracer("test"), Metrics: sink})

	ctx := tr.TraceQueryStart(context.Background(), nil, pgx.TraceQueryStartData{
		SQL: "update inventory\n\t set wq = $1 where tenant_id = $2",
	})
	tr.TraceQueryEnd(ctx, nil, pgx.TraceQueryEndData{})

	spans := rec.Ended()
	if len(spans) != 1 {
		t.Fatalf("span 数 = %d, want 1", len(spans))
	}
	s := spans[0]
	if s.Name() != "db.query" {
		t.Errorf("span 名 = %q, want db.query", s.Name())
	}
	attrs := attrMap(s)
	if attrs["db.operation"] != "UPDATE" {
		t.Errorf("db.operation = %q, want UPDATE", attrs["db.operation"])
	}
	if attrs["db.system"] != "postgresql" {
		t.Errorf("db.system = %q", attrs["db.system"])
	}
	// 换行与多空格要被压平，否则 span 属性里全是空白，Tempo 里读不出语句。
	if attrs["db.statement"] != "update inventory set wq = $1 where tenant_id = $2" {
		t.Errorf("db.statement = %q", attrs["db.statement"])
	}
	if _, ok := attrs["db.duration_ms"]; !ok {
		t.Error("缺 db.duration_ms 属性")
	}
	if len(sink.dbOps) != 1 || sink.dbOps[0] != "UPDATE" {
		t.Errorf("指标 label = %v, want [UPDATE]", sink.dbOps)
	}
}

// TestPgxTracer_Error 断言失败查询把 span 标成 Error 且不吞错误。
func TestPgxTracer_Error(t *testing.T) {
	rec, tp := newRecorder(t)
	tr := newPgxTracer(Instrumentation{Tracer: tp.Tracer("test"), Metrics: &fakeSink{}})

	ctx := tr.TraceQueryStart(context.Background(), nil, pgx.TraceQueryStartData{SQL: "select 1"})
	tr.TraceQueryEnd(ctx, nil, pgx.TraceQueryEndData{Err: errors.New("boom")})

	spans := rec.Ended()
	if len(spans) != 1 {
		t.Fatalf("span 数 = %d", len(spans))
	}
	if spans[0].Status().Code.String() != "Error" {
		t.Errorf("status = %v, want Error", spans[0].Status().Code)
	}
}

// TestRedisHook_Span 覆盖单条命令：span 名带命令名，key 脱敏。
func TestRedisHook_Span(t *testing.T) {
	rec, tp := newRecorder(t)
	sink := &fakeSink{}
	h := newRedisHook(Instrumentation{Tracer: tp.Tracer("test"), Metrics: sink})
	next := h.ProcessHook(func(context.Context, redis.Cmder) error {
		time.Sleep(time.Millisecond) // 让耗时可测，避免 0 值断言不成立
		return nil
	})

	cmd := redis.NewCmd(context.Background(), "hgetall", "inv:bucket:lock:5:97000")
	if err := next(context.Background(), cmd); err != nil {
		t.Fatalf("hook 透传错误: %v", err)
	}

	spans := rec.Ended()
	if len(spans) != 1 {
		t.Fatalf("span 数 = %d, want 1", len(spans))
	}
	if spans[0].Name() != "redis.hgetall" {
		t.Errorf("span 名 = %q", spans[0].Name())
	}
	attrs := attrMap(spans[0])
	if attrs["db.redis.key"] != "inv:bucket:lock:*:*" {
		t.Errorf("db.redis.key = %q（skuid 必须被打码）", attrs["db.redis.key"])
	}
	if len(sink.redisCmd) != 1 || sink.redisCmd[0] != "hgetall" {
		t.Errorf("redis 指标 label = %v", sink.redisCmd)
	}
	if sink.redisMax <= 0 {
		t.Error("redis 耗时没有记进直方图")
	}
}

// TestRedisHook_SkipsHandshake 断言握手命令不产生 span：它们在每次建连时都会跑。
func TestRedisHook_SkipsHandshake(t *testing.T) {
	rec, tp := newRecorder(t)
	h := newRedisHook(Instrumentation{Tracer: tp.Tracer("test"), Metrics: &fakeSink{}})
	for _, name := range []string{"hello", "client"} {
		next := h.ProcessHook(func(context.Context, redis.Cmder) error { return nil })
		_ = next(context.Background(), redis.NewCmd(context.Background(), name, "x"))
	}
	if n := len(rec.Ended()); n != 0 {
		t.Errorf("握手命令产生了 %d 个 span，应为 0", n)
	}
}

// TestRedisHook_NilInstrumentation 断言零值插桩不 panic：单测/工具链里常见。
func TestRedisHook_NilInstrumentation(t *testing.T) {
	h := newRedisHook(Instrumentation{})
	next := h.ProcessHook(func(context.Context, redis.Cmder) error { return nil })
	if err := next(context.Background(), redis.NewCmd(context.Background(), "ping")); err != nil {
		t.Fatalf("noop hook 报错: %v", err)
	}
	var tr *pgxTracer
	ctx := tr.TraceQueryStart(context.Background(), nil, pgx.TraceQueryStartData{SQL: "select 1"})
	tr.TraceQueryEnd(ctx, nil, pgx.TraceQueryEndData{})
}
