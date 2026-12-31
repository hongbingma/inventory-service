package maintenance

import (
	"context"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

func TestParseBound(t *testing.T) {
	cases := []struct{ in, from, to string }{
		// 容器里用裸日期建的（Asia/Shanghai 会话）——PG 打印时带 +08
		{"FOR VALUES FROM ('2026-12-01 00:00:00+08') TO ('2027-01-01 00:00:00+08')",
			"2026-12-01T00:00:00+08:00", "2027-01-01T00:00:00+08:00"},
		// 带微秒与冒号偏移
		{"FOR VALUES FROM ('2027-01-31 23:59:59.5+05:30') TO ('2027-02-01 00:00:00+05:30')",
			"2027-01-31T23:59:59.5+05:30", "2027-02-01T00:00:00+05:30"},
		// 纯日期（会话 TimeZone=UTC 时可能的打印形态）
		{"FOR VALUES FROM ('2027-03-01') TO ('2027-04-01')",
			"2027-03-01T00:00:00Z", "2027-04-01T00:00:00Z"},
	}
	for _, c := range cases {
		from, to, ok := parseBound(c.in)
		if !ok {
			t.Fatalf("parseBound(%q) failed", c.in)
		}
		wf, _ := time.Parse(time.RFC3339Nano, c.from)
		wt, _ := time.Parse(time.RFC3339Nano, c.to)
		if !from.Equal(wf) || !to.Equal(wt) {
			t.Fatalf("parseBound(%q) = %v..%v, want %v..%v", c.in, from, to, wf, wt)
		}
	}
	if _, _, ok := parseBound("DEFAULT"); ok {
		t.Fatal("DEFAULT should not parse as a range")
	}
}

// planMonths 的核心契约：只在已有上界之后顺延，且相邻分区严格首尾相接。
func TestPlanMonthsContinuesFromAnchor(t *testing.T) {
	existing := []Range{{
		Name: "inventory_deduction_detail_2026_12",
		From: mustTime(t, "2026-12-01T00:00:00+08:00"),
		To:   mustTime(t, "2027-01-01T00:00:00+08:00"),
	}}
	now := mustTime(t, "2026-12-31T10:00:00+08:00")
	got := planMonths("inventory_deduction_detail", existing, now, 3)

	// now=2026-12，ahead=3 → 需要覆盖到 2027-04-01（含 2027-01/02/03 三个月）。
	if len(got) != 3 {
		t.Fatalf("want 3 partitions, got %d: %+v", len(got), got)
	}
	if got[0].Name != "inventory_deduction_detail_2027_01" {
		t.Fatalf("unexpected first partition %s", got[0].Name)
	}
	prev := existing[0].To
	for _, r := range got {
		if !r.From.Equal(prev) {
			t.Fatalf("gap/overlap at %s: from=%v prev=%v", r.Name, r.From, prev)
		}
		// 偏移必须延续历史锚点（+08），否则会出现 8 小时空洞。
		if _, off := r.From.Zone(); off != 8*3600 {
			t.Fatalf("%s lost the +08 offset: %v", r.Name, r.From)
		}
		prev = r.To
	}
	if want := mustTime(t, "2027-04-01T00:00:00+08:00"); !prev.Equal(want) {
		t.Fatalf("tail = %v, want %v", prev, want)
	}
}

func TestPlanMonthsRespectsExistingFuture(t *testing.T) {
	// 已经预建到 2027-06，ahead=3 不应再生成任何东西。
	existing := []Range{{
		Name: "inventory_deduction_detail_2027_06",
		From: mustTime(t, "2027-06-01T00:00:00Z"),
		To:   mustTime(t, "2027-07-01T00:00:00Z"),
	}}
	if got := planMonths("inventory_deduction_detail", existing, mustTime(t, "2026-12-31T10:00:00Z"), 3); len(got) != 0 {
		t.Fatalf("want none, got %+v", got)
	}
}

func TestConfigDefaults(t *testing.T) {
	c := Config{}.withDefaults()
	if c.Schema != "public" || c.Table != "inventory_deduction_detail" || c.Ahead != 3 || c.Interval != time.Hour {
		t.Fatalf("unexpected defaults: %+v", c)
	}
}

func mustTime(t *testing.T, s string) time.Time {
	t.Helper()
	tm, err := time.Parse(time.RFC3339, s)
	if err != nil {
		t.Fatal(err)
	}
	return tm
}

// ---------- 以下为连真库的集成测试 ----------

// testSchema 是每个用例独占的 schema：janitor 会 DDL，不能和其它用例抢 public。
func openPool(t *testing.T) *pgxpool.Pool {
	t.Helper()
	dsn := os.Getenv("INVENTORY_TEST_DSN")
	if dsn == "" {
		t.Skip("set INVENTORY_TEST_DSN to run partition integration tests")
	}
	pool, err := pgxpool.New(context.Background(), dsn)
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	t.Cleanup(pool.Close)
	return pool
}

// setup 建一个和真实 schema 同构的明细表：月分区 + default。
// 用裸日期 + Asia/Shanghai 会话建，复刻线上"边界带 +08"的历史状态。
func setup(t *testing.T, pool *pgxpool.Pool, schema string) {
	t.Helper()
	ctx := context.Background()
	if _, err := pool.Exec(ctx, fmt.Sprintf("drop schema if exists %s cascade; create schema %s", schema, schema)); err != nil {
		t.Fatalf("schema: %v", err)
	}
	t.Cleanup(func() {
		_, _ = pool.Exec(context.Background(), fmt.Sprintf("drop schema if exists %s cascade", schema))
	})
	conn, err := pool.Acquire(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Release()
	// 会话时区决定裸日期字面量的落点。
	if _, err := conn.Exec(ctx, "set timezone = 'Asia/Shanghai'"); err != nil {
		t.Fatal(err)
	}
	stmts := []string{
		fmt.Sprintf(`create table %s.detail (
			id bigint not null,
			lock_order_id bigint not null,
			request_no text not null,
			created_at timestamptz not null
		) partition by range (created_at)`, schema),
		fmt.Sprintf(`create table %s.detail_2026_12 partition of %s.detail for values from ('2026-12-01') to ('2027-01-01')`, schema, schema),
		fmt.Sprintf(`create table %s.detail_default partition of %s.detail default`, schema, schema),
	}
	for _, s := range stmts {
		if _, err := conn.Exec(ctx, s); err != nil {
			t.Fatalf("%s: %v", s, err)
		}
	}
}

func ranges(t *testing.T, pool *pgxpool.Pool, schema string) []Range {
	t.Helper()
	j := &Janitor{pool: pool, cfg: Config{Schema: schema, Table: "detail"}}
	tx, err := pool.Begin(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback(context.Background()) }()
	got, err := j.loadRanges(context.Background(), tx)
	if err != nil {
		t.Fatal(err)
	}
	return got
}

func TestJanitorEnsureCreatesContiguousPartitions(t *testing.T) {
	pool := openPool(t)
	setup(t, pool, "jan_create")

	j := New(pool, Config{Schema: "jan_create", Table: "detail", Ahead: 3, Retain: 0, Interval: time.Hour}, nil, nil)
	j.now = func() time.Time { return mustTime(t, "2026-12-31T10:00:00+08:00") }

	rep, err := j.Ensure(context.Background())
	if err != nil {
		t.Fatalf("ensure: %v", err)
	}
	if rep.Busy || rep.DefaultHit || len(rep.Issues) != 0 {
		t.Fatalf("unexpected report: %+v", rep)
	}
	// 2026-12 已存在 → 应补 2027-01/02/03。
	if len(rep.Created) != 3 {
		t.Fatalf("want 3 created, got %v (issues=%v)", rep.Created, rep.Issues)
	}

	got := ranges(t, pool, "jan_create")
	// 首尾相接、且相邻边界完全相等（含偏移），这是"无空洞"的判定。
	byFrom := make(map[string]Range, len(got))
	for _, r := range got {
		byFrom[r.From.Format(time.RFC3339)] = r
	}
	for _, r := range got {
		if r.To.Equal(r.From) {
			continue
		}
		next, ok := byFrom[r.To.Format(time.RFC3339)]
		if !ok && r.To.Before(mustTime(t, "2027-04-01T00:00:00+08:00")) {
			t.Fatalf("hole after %s (to=%v)", r.Name, r.To)
		}
		if ok && !next.From.Equal(r.To) {
			t.Fatalf("discontinuity at %v", r.To)
		}
	}
	// 历史锚点的偏移必须被延续。
	for _, r := range got {
		if _, off := r.From.Zone(); off != 8*3600 {
			t.Fatalf("%s lost +08: %v", r.Name, r.From)
		}
	}

	// 幂等：再跑一轮什么都不做。
	rep2, err := j.Ensure(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if len(rep2.Created) != 0 {
		t.Fatalf("second run created %v, want none", rep2.Created)
	}
}

func TestJanitorReportsDefaultWithRows(t *testing.T) {
	pool := openPool(t)
	setup(t, pool, "jan_default")
	ctx := context.Background()
	// 2027-02 的数据提前落进了 default（模拟 janitor 长期停摆）。
	if _, err := pool.Exec(ctx, `insert into jan_default.detail values (1, 1, 'r1', '2027-02-10T00:00:00+08')`); err != nil {
		t.Fatal(err)
	}

	j := New(pool, Config{Schema: "jan_default", Table: "detail", Ahead: 3, Retain: 0}, nil, nil)
	j.now = func() time.Time { return mustTime(t, "2026-12-31T10:00:00+08:00") }
	rep, err := j.Ensure(ctx)
	if err != nil {
		t.Fatalf("ensure must not fail the whole cycle: %v", err)
	}
	if !rep.DefaultHit {
		t.Fatal("default with rows must be reported")
	}
	// 2027-02 建不出来（default 占用），但 01、03 必须照常建出来 —— 单条失败不连累同批。
	var hasFeb, hasJan, hasMar bool
	for _, n := range rep.Created {
		switch n {
		case "detail_2027_02":
			hasFeb = true
		case "detail_2027_01":
			hasJan = true
		case "detail_2027_03":
			hasMar = true
		}
	}
	if hasFeb || !hasJan || !hasMar {
		t.Fatalf("created=%v issues=%v", rep.Created, rep.Issues)
	}
	if len(rep.Issues) == 0 {
		t.Fatal("expected an issue explaining the 2027_02 failure")
	}
}

func TestJanitorDetachesExpired(t *testing.T) {
	pool := openPool(t)
	setup(t, pool, "jan_retain")

	j := New(pool, Config{Schema: "jan_retain", Table: "detail", Ahead: 1, Retain: 1}, nil, nil)
	// now=2027-03 → cutoff=2027-02-01；2026-12 分区上界 2027-01-01 早于 cutoff，应被摘除。
	j.now = func() time.Time { return mustTime(t, "2027-03-10T00:00:00+08:00") }
	rep, err := j.Ensure(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if len(rep.Detached) != 1 || rep.Detached[0] != "detail_2026_12" {
		t.Fatalf("detached=%v issues=%v", rep.Detached, rep.Issues)
	}
	// DETACH 而非 DROP：表还在，数据还在，运维可以再决定。
	var n int
	if err := pool.QueryRow(context.Background(), "select count(*) from jan_retain.detail_2026_12").Scan(&n); err != nil {
		t.Fatalf("detached table must still exist: %v", err)
	}
	// 摘除后不再是父表的分区。
	for _, r := range ranges(t, pool, "jan_retain") {
		if r.Name == "detail_2026_12" {
			t.Fatal("detail_2026_12 is still attached")
		}
	}
}

func TestJanitorSingleInstance(t *testing.T) {
	pool := openPool(t)
	setup(t, pool, "jan_lock")
	ctx := context.Background()

	j := New(pool, Config{Schema: "jan_lock", Table: "detail", Ahead: 3, Retain: 0}, nil, nil)
	j.now = func() time.Time { return mustTime(t, "2026-12-31T10:00:00+08:00") }

	// 另开一个连接占住同一把锁，模拟"另一个副本正在跑"。
	conn, err := pool.Acquire(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Release()
	tx, err := conn.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	if _, err := tx.Exec(ctx, "select pg_advisory_xact_lock(hashtext($1))", j.lockKey()); err != nil {
		t.Fatal(err)
	}

	rep, err := j.Ensure(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if !rep.Busy || len(rep.Created) != 0 {
		t.Fatalf("must skip while locked: %+v", rep)
	}

	// 释放后立刻能干活。
	_ = tx.Rollback(ctx)
	rep, err = j.Ensure(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if rep.Busy || len(rep.Created) != 3 {
		t.Fatalf("after release: %+v", rep)
	}
}

// 最实际的验证：新分区建好后，边界附近的行必须落进**月分区**而不是 default。
// 若 janitor 用 UTC 重算边界（而历史分区是 +08），2027-01-01 00:00~08:00 这段
// 就会没有归属，行会掉进 default —— 这里正是钉住那个 bug 的用例。
func TestJanitorRoutingHasNoGap(t *testing.T) {
	pool := openPool(t)
	setup(t, pool, "jan_route")
	ctx := context.Background()

	j := New(pool, Config{Schema: "jan_route", Table: "detail", Ahead: 3, Retain: 0}, nil, nil)
	j.now = func() time.Time { return mustTime(t, "2026-12-31T10:00:00+08:00") }
	if _, err := j.Ensure(ctx); err != nil {
		t.Fatal(err)
	}

	// 跨年夜的三个"危险点"：旧分区最后一刻、新分区第一刻、以及 UTC 偏移差窗口。
	points := []struct{ ts, want string }{
		{"2027-01-01T07:59:59+08", "detail_2027_01"},
		{"2027-01-01T00:00:00+08", "detail_2027_01"},
		{"2026-12-31T23:59:59+08", "detail_2026_12"},
		// 窗口内最后一刻落在 2027_03；窗口外（ahead 只保证到 4 月 1 日）落 default ——
		// 这是"兜底分区作为安全阀"的预期行为，也是 DefaultHit 告警存在的意义。
		{"2027-03-31T23:59:59+08", "detail_2027_03"},
		{"2027-04-01T00:00:00+08", "detail_default"},
	}
	for i, p := range points {
		if _, err := pool.Exec(ctx, `insert into jan_route.detail values ($1,$1,$2,$3)`, i+1, fmt.Sprintf("r%d", i), p.ts); err != nil {
			t.Fatalf("insert %s: %v", p.ts, err)
		}
		var got string
		if err := pool.QueryRow(ctx,
			`select tableoid::regclass::text from jan_route.detail where id = $1`, i+1).Scan(&got); err != nil {
			t.Fatal(err)
		}
		if got != "jan_route."+p.want {
			t.Fatalf("%s landed in %s, want %s", p.ts, got, p.want)
		}
	}
}
