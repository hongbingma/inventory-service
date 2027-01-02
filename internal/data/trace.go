package data

import (
	"context"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode"

	"github.com/jackc/pgx/v5"
	"github.com/redis/go-redis/v9"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"
)

// 存储层插桩：把 SQL 与 Redis 调用挂成 server span 的子 span，并同步记一份直方图。
//
// 为什么自己写而不是引 otelpgx / redisotel：
//   - 这两个库能给的只有"查询本身花了多久"，而这个服务排障时最想分的是
//     "慢在等连接池 / 慢在 SQL / 慢在 Lua"。等连接那段 pgx 的 QueryTracer
//     根本看不到（它从拿到连接才开始计时），所以池子那一层单独走 pool.Stat()，
//     见 observability.Metrics.RegisterDBPool。
//   - SQL 文本与 Redis key 都带业务标识，属性怎么写、脱敏到什么程度，自己写才控得住。
//
// 纪律：span 名只放**有界**的东西（SQL 动词、Redis 命令名），语句与 key 放属性。
// 把完整 SQL 当 span 名会让 Tempo 里的操作列表变成无界集合，聚合直接失效。

// StorageMetrics 是 data 需要的那两个观测动作。用接口而不是直接吃 *observability.Metrics：
// data 不该为了一组埋点去依赖 observability 的整包（那边还牵着 prometheus、conf）。
type StorageMetrics interface {
	ObserveDB(op string, seconds float64)
	ObserveRedis(cmd string, seconds float64)
}

// Instrumentation 是存储层插桩的注入点。零值可用（不产生 span、不记指标）。
type Instrumentation struct {
	Tracer  trace.Tracer
	Metrics StorageMetrics
}

// statementAttrLimit 是写进 span 属性的 SQL 长度上限。
//
// pgx 发的是带 $1/$2 占位符的语句（参数单独传），所以语句本身不含数据；
// 但一条 20 列 unnest 的 INSERT 能到上千字符，属性太长会把 Tempo 的 span 撑大。
const statementAttrLimit = 200

// queryCtxKey 在 ctx 里传"这次查询的动词与起点"，供 TraceQueryEnd 收尾。
// 不用 map 也不用全局变量：一次查询一个值，生命周期就是这一次调用。
type queryCtxKey struct{}

type queryState struct {
	op    string
	start time.Time
}

// sqlMeta 是一条语句在插桩侧需要的**全部派生量**：动词、sqlc 名、压平并截断后的语句、span 属性。
//
// 这些量只取决于语句原文，而语句原文来自 sqlc 生成的常量（51 条，全部是 const 字符串），
// 所以一条语句一生只需要算一次。原先每次查询都在请求路径上重算：剥注释、找第一个空格、
// strings.ToUpper、strings.Fields 找 sqlc 名、把整条语句压平再截断——一条 20 列 unnest 的
// INSERT 上千字符，就是几趟全串扫描加三次分配，而扣减热路径每个请求都走一遍。
type sqlMeta struct {
	op        string
	sqlcQuery string // 空 = 不是 sqlc 生成的语句
	attrs     []attribute.KeyValue
}

// sqlMetaCacheCap 是缓存条目上限。51 条常量之外留 20 倍余量，只为兜住将来手写或拼接出来的
// 语句；一旦超了就不再往缓存里塞（照样能用，只是回到每次现算）。设上限是为了让"无界集合"
// 这种错误不至于藏在一个观测用的数据结构里。
const sqlMetaCacheCap = 1024

// sqlMetaCache 按语句原文缓存 sqlMeta。
//
// 用 sync.Map 而不是 map+RWMutex：读多写极少（写只发生在进程启动后的头几十次查询），
// 而它在读路径上只是一次原子 load，不加锁。键是语句原文，一次查询要对它做一次哈希——
// 这是这条路径上唯一还跟语句长度相关的成本，比原先的「多趟扫描 + 三次分配」便宜一个量级。
type sqlMetaCache struct {
	m sync.Map // string -> *sqlMeta
	n atomic.Int64
}

func (c *sqlMetaCache) get(sql string) *sqlMeta {
	if v, ok := c.m.Load(sql); ok {
		return v.(*sqlMeta)
	}
	meta := buildSQLMeta(sql)
	if c.n.Load() >= sqlMetaCacheCap {
		return meta
	}
	// 并发未命中时会各自算一份，但只有第一份进表；条数在 LoadOrStore 之前就判过上限，
	// 所以 n 最多比上限多出"同时在算的 goroutine 数"，不影响有界性。
	if _, dup := c.m.LoadOrStore(sql, meta); !dup {
		c.n.Add(1)
	}
	return meta
}

func buildSQLMeta(sql string) *sqlMeta {
	m := &sqlMeta{
		op:        sqlOperation(sql),
		sqlcQuery: sqlcQueryName(sql),
	}
	attrs := make([]attribute.KeyValue, 0, 4)
	attrs = append(attrs,
		attribute.String("db.system", "postgresql"),
		attribute.String("db.operation", m.op),
		attribute.String("db.statement", truncate(collapseSpace(sql), statementAttrLimit)),
	)
	if m.sqlcQuery != "" {
		attrs = append(attrs, attribute.String("db.sqlc.query", m.sqlcQuery))
	}
	m.attrs = attrs
	return m
}

// pgxTracer 实现 pgx.QueryTracer。挂在 ConnConfig.Tracer 上（必须在建池之前）。
type pgxTracer struct {
	tracer trace.Tracer
	m      StorageMetrics
	metas  *sqlMetaCache
}

var _ pgx.QueryTracer = (*pgxTracer)(nil)

func newPgxTracer(inst Instrumentation) *pgxTracer {
	return &pgxTracer{tracer: inst.Tracer, m: inst.Metrics, metas: &sqlMetaCache{}}
}

// meta 取这条语句的派生量。metas 为 nil 时（零值构造的 tracer）现算，保证零值可用。
func (t *pgxTracer) meta(sql string) *sqlMeta {
	if t.metas == nil {
		return buildSQLMeta(sql)
	}
	return t.metas.get(sql)
}

func (t *pgxTracer) TraceQueryStart(ctx context.Context, _ *pgx.Conn, d pgx.TraceQueryStartData) context.Context {
	if t == nil || t.tracer == nil {
		return ctx
	}
	meta := t.meta(d.SQL)
	// 不接 span：这个 tracer 只用它的 ctx（span 由 End 从 ctx 里取回再收尾）。
	// attrs 是缓存里的只读切片 —— Start 只把它 append 进自己的 spanConfig，不会回写。
	ctx, _ = t.tracer.Start(ctx, "db.query",
		trace.WithSpanKind(trace.SpanKindClient),
		trace.WithAttributes(meta.attrs...),
	)
	return context.WithValue(ctx, queryCtxKey{}, queryState{op: meta.op, start: time.Now()})
}

func (t *pgxTracer) TraceQueryEnd(ctx context.Context, _ *pgx.Conn, d pgx.TraceQueryEndData) {
	if t == nil || t.tracer == nil {
		return
	}
	span := trace.SpanFromContext(ctx)
	st, _ := ctx.Value(queryCtxKey{}).(queryState)
	if st.start.IsZero() {
		st.start = time.Now()
	}
	elapsed := time.Since(st.start)
	if t.m != nil {
		t.m.ObserveDB(st.op, elapsed.Seconds())
	}
	span.SetAttributes(attribute.Float64("db.duration_ms", secondsMs(elapsed)))
	if d.Err != nil {
		// 只记错误类型，不把 SQL 错误串（可能含参数值）塞进属性。
		span.SetStatus(codes.Error, d.Err.Error())
		span.RecordError(d.Err)
	}
	span.End()
}

// redisHook 实现 go-redis 的 Hook：ProcessHook 覆盖单条命令（含 Eval/Evalsha），
// ProcessPipelineHook 覆盖批量。DialHook 直接透传 —— 建连是启动期的一次性动作，
// 给它开 span 只会在进程启动时抖一串噪声。
type redisHook struct {
	tracer trace.Tracer
	m      StorageMetrics
}

var _ redis.Hook = (*redisHook)(nil)

func newRedisHook(inst Instrumentation) *redisHook {
	return &redisHook{tracer: inst.Tracer, m: inst.Metrics}
}

func (h *redisHook) DialHook(next redis.DialHook) redis.DialHook { return next }

func (h *redisHook) ProcessHook(next redis.ProcessHook) redis.ProcessHook {
	return func(ctx context.Context, cmd redis.Cmder) error {
		if h == nil || h.tracer == nil {
			return next(ctx, cmd)
		}
		name := cmd.Name()
		if isHandshakeCmd(name) {
			// HELLO / CLIENT SETINFO 是建连握手，不是业务动作：
			// 给它们开 span 只会在每次启动时抖一串孤儿链路。
			return next(ctx, cmd)
		}
		ctx, span := h.tracer.Start(ctx, "redis."+name,
			trace.WithSpanKind(trace.SpanKindClient),
			trace.WithAttributes(redisAttrs(cmd)...),
		)
		start := time.Now()
		err := next(ctx, cmd)
		elapsed := time.Since(start)
		if h.m != nil {
			h.m.ObserveRedis(name, elapsed.Seconds())
		}
		span.SetAttributes(attribute.Float64("db.duration_ms", secondsMs(elapsed)))
		if err != nil {
			span.SetStatus(codes.Error, err.Error())
			span.RecordError(err)
		}
		span.End()
		return err
	}
}

func (h *redisHook) ProcessPipelineHook(next redis.ProcessPipelineHook) redis.ProcessPipelineHook {
	return func(ctx context.Context, cmds []redis.Cmder) error {
		if h == nil || h.tracer == nil {
			return next(ctx, cmds)
		}
		ctx, span := h.tracer.Start(ctx, "redis.pipeline",
			trace.WithSpanKind(trace.SpanKindClient),
			trace.WithAttributes(
				attribute.String("db.system", "redis"),
				attribute.String("db.operation", "pipeline"),
				attribute.Int("db.redis.cmds", len(cmds)),
			),
		)
		start := time.Now()
		err := next(ctx, cmds)
		elapsed := time.Since(start)
		if h.m != nil {
			h.m.ObserveRedis("pipeline", elapsed.Seconds())
		}
		span.SetAttributes(attribute.Float64("db.duration_ms", secondsMs(elapsed)))
		if err != nil {
			span.SetStatus(codes.Error, err.Error())
			span.RecordError(err)
		}
		span.End()
		return err
	}
}

// redisAttrs 抽命令名与"脱敏后的 key"。
//
// key 只留结构不留 id：`inv:bucket:lock:5:97000` → `inv:bucket:lock:*:*`。
// 数字段一律打码，因为那正是 sku / 锁单号 —— 高基数的东西不许进 span 属性，
// 否则 Tempo 里按属性搜索会退化成扫全表。
func redisAttrs(cmd redis.Cmder) []attribute.KeyValue {
	attrs := []attribute.KeyValue{
		attribute.String("db.system", "redis"),
		attribute.String("db.operation", cmd.Name()),
	}
	args := cmd.Args()
	// args[0] 是命令名本身；第一个 string 类型的参数通常是 key。
	for _, a := range args[1:] {
		if s, ok := a.(string); ok && s != "" {
			attrs = append(attrs, attribute.String("db.redis.key", MaskRedisKey(s)))
			break
		}
	}
	return attrs
}

// MaskRedisKey 把 key 里的"动态段"替换成 *，长度截到 64。
// 导出的唯一原因是给测试与文档示例用。
//
// 规则：
//   - 按 ":" 分段，纯数字段（含 -1 这类哨兵值）→ "*"：`inv:bucket:lock:5:97000` → `inv:bucket:lock:*:*`
//   - 长度 ≥16 的纯字母数字段 → "*"：Redis Cluster 里裸用的 uuid/hash 也属于 id
//   - 其余保留：`no-digits` 这类有语义的前缀不该被改
func MaskRedisKey(key string) string {
	if key == "" {
		return ""
	}
	segs := strings.Split(key, ":")
	for i, seg := range segs {
		if isDynamicSegment(seg) {
			segs[i] = "*"
		}
	}
	return truncate(strings.Join(segs, ":"), 64)
}

func isDynamicSegment(seg string) bool {
	if seg == "" {
		return false
	}
	bare := seg
	if bare[0] == '-' {
		bare = bare[1:]
	}
	if bare == "" {
		return false
	}
	allDigit := true
	for _, r := range bare {
		if !unicode.IsDigit(r) {
			allDigit = false
			break
		}
	}
	if allDigit {
		return true
	}
	if len(seg) < 16 {
		return false
	}
	for _, r := range seg {
		if !unicode.IsLetter(r) && !unicode.IsDigit(r) {
			return false
		}
	}
	return true
}

// sqlcQueryName 抽 sqlc 生成语句头部的 `-- name: Xxx :one`。
// 它是仓储方法名，进属性后可以在 Tempo 里直接按"哪条查询慢"过滤。
func sqlcQueryName(sql string) string {
	const marker = "-- name:"
	i := strings.Index(sql, marker)
	if i < 0 {
		return ""
	}
	rest := strings.Fields(sql[i+len(marker):])
	if len(rest) == 0 {
		return ""
	}
	return rest[0]
}

// stripLeadingComments 去掉语句开头的 SQL 注释。
//
// 必要性来自 sqlc：它把 `-- name: Xxx :many` 写在每条语句头上，
// 不剥掉的话 db.operation 会变成 "--"，指标上就只剩一个垃圾 label。
func stripLeadingComments(sql string) string {
	for {
		sql = strings.TrimSpace(sql)
		switch {
		case strings.HasPrefix(sql, "--"):
			i := strings.IndexByte(sql, '\n')
			if i < 0 {
				return ""
			}
			sql = sql[i+1:]
		case strings.HasPrefix(sql, "/*"):
			i := strings.Index(sql, "*/")
			if i < 0 {
				return ""
			}
			sql = sql[i+2:]
		default:
			return sql
		}
	}
}

// sqlOperation 取 SQL 的第一个动词当 op。
//
// 不走完整 SQL 解析：这里只需要一个**有界**的 label。WITH 开头的 CTE 归到 WITH，
// 因为"这条语句是 CTE"本身在慢查询排查里就是有用信息（它通常意味着多表 join）。
func sqlOperation(sql string) string {
	s := stripLeadingComments(strings.TrimSpace(sql))
	i := strings.IndexFunc(s, func(r rune) bool {
		return unicode.IsSpace(r) || r == '('
	})
	if i < 0 {
		i = len(s)
	}
	if i == 0 {
		return "UNKNOWN"
	}
	return strings.ToUpper(s[:i])
}

// isHandshakeCmd 判断是否是连接握手期的命令。
func isHandshakeCmd(name string) bool {
	return name == "hello" || name == "client" || name == "auth" || name == "select"
}

// secondsMs 把时长换成浮点毫秒：整数毫秒会让亚毫秒的 Redis 命令全显示 0。
func secondsMs(d time.Duration) float64 {
	return float64(d.Microseconds()) / 1000
}

func collapseSpace(s string) string {
	return strings.Join(strings.Fields(s), " ")
}

func truncate(s string, n int) string {
	if len(s) <= n {
		return s
	}
	// 不要在多字节字符中间切断
	for n > 0 && s[n]&0xC0 == 0x80 {
		n--
	}
	return s[:n] + "…"
}
