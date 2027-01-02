// Package bucket 是分桶热点准入的 Redis 实现（biz.BucketStore）。
//
// 键布局（全部带同一个 hash tag，保证一个锁单的所有键落在同一 slot）：
//
//	inv:{ld<id>}:b<idx>      桶余量
//	inv:{ld<id>}:r:<reqNo>   幂等标记，值 "bucket|totalAfter|dbSellable"，带 TTL
//	inv:{ld<id>}:db          db 可卖量快照（sq-lq），用于把"桶余"折成全局剩余
//	inv:{ld<id>}:gate        存在即拒绝新扣减（收口/编辑库存时用，见 SetGate）
//	inv:{ld<id>}:if          在途计数：已从桶里扣掉、还没落账的笔数（收口方等它归零）
//
// 为什么是"一个锁单一个 slot"：跨桶 all-or-nothing 只能在同一个 Lua 脚本、
// 同一 slot 里原子完成。代价是单锁单 TPS 被单 slot 限制（约 2–4 万/s），
// 但热点在 SKU 维度，不同 SKU 的锁单会落到不同 slot，横向可扩。
package bucket

import (
	"context"
	"embed"
	"errors"
	"fmt"
	"hash/fnv"
	"strconv"
	"strings"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/hongbingma/inventory-service/internal/biz"
)

//go:embed init.lua deduct.lua rebuild.lua topup.lua ack.lua
var scriptFS embed.FS

const (
	// defaultKeyTTL 是桶键与 db 快照的兜底寿命。它远长于一个锁单的实际存活时间
	// （分钟到小时级），存在的唯一目的是"Drop 失败时不要留下永久键"——
	// 之前这套键没有 TTL，所有 Drop 失败分支都只是 WARN 一句就继续，孤儿键只增不减。
	defaultKeyTTL = 168 * time.Hour
	// defaultMarkerTTL 是幂等标记的寿命，**必须 ≥ 调用方最长重试窗口**。
	// 它同时是 Redis 键数量的主要来源：10k TPS 下 24h 是 8.6 亿个键，300s 是 300 万。
	defaultMarkerTTL = 300 * time.Second
	// defaultGateTTL 是闸门的兜底寿命。闸门只该存在"一次编辑的时长"（edit_budget 15s），
	// 误留一道闸门 = 这个锁单在 gate_ttl 内全部 503，所以它是三者里最短的。
	defaultGateTTL = 60 * time.Second
	// defaultInflightTTL 是在途计数的自愈寿命。它不是"要等多久"（那是 drain_timeout 的事），
	// 而是"进程崩在半路时，这个假计数多久后自己消失"。必须长于一次扣减的最坏耗时
	// （EVAL + 落账，秒级），否则正常的慢请求会被误判成漂移。
	defaultInflightTTL = 30 * time.Second

	keyPrefix = "inv:"
)

// Options 是三个 TTL，分开配是因为它们回答三个不同的问题（见 docs/adr/0011）。
type Options struct {
	KeyTTL      time.Duration // 桶键与 db 快照：滑动续期，防孤儿
	MarkerTTL   time.Duration // 幂等标记：必须 ≥ 调用方最长重试窗口
	GateTTL     time.Duration // 闸门：deadman，必须短
	InflightTTL time.Duration // 在途计数：漂移自愈阀，必须长于一次扣减的最坏耗时
}

func (o Options) withDefaults() Options {
	if o.KeyTTL <= 0 {
		o.KeyTTL = defaultKeyTTL
	}
	if o.MarkerTTL <= 0 {
		o.MarkerTTL = defaultMarkerTTL
	}
	if o.GateTTL <= 0 {
		o.GateTTL = defaultGateTTL
	}
	if o.InflightTTL <= 0 {
		o.InflightTTL = defaultInflightTTL
	}
	return o
}

// classify 决定"这次 Redis 失败算什么"：分两类，因为它们的调用方动作不同。
//
// 集群把请求打回来的几种（TRYAGAIN 正在搬 slot / MOVED 拓扑变了 / ASK 目标还没接手 /
// CLUSTERDOWN 槽没全覆盖 / READONLY 打到了从节点 / CROSSSLOT 键不在一槽）都发生在
// **脚本跑起来之前** —— 一个字节都没写。它们和"超时、断连"必须分开：
//   - 前者是"确定未执行"，用同一 x-request-no 重试就是把这次请求重发一遍；
//   - 后者是"结局未知"，重试靠的是幂等标记把重复的那一次认出来。
//
// 混成一个 sentinel 的后果是实测过的（ADR-0018）：迁 slot 期间每笔都是 503 OUTCOME_UNKNOWN，
// 调用方以为发生了"扣了但没落账"，运维也看不出这是有人在 reshard。
//
// 判据用错误前缀而不是自建哨兵：这些前缀是 Redis 集群协议的一部分，go-redis 原样透传，
// 我们不需要（也不应该）去解析节点地址。
// 两个 %w：一个挂领域哨兵，一个把 Redis 原始错误留在链上。
// 只写 %v 的话文本还在、链断了 —— 日志里的 cause 就变成 <nil>，
// 排查时看不出底层是超时还是被集群打回（ADR-0018 的第一条观察就是它）。
func classify(what string, err error) error {
	sentinel := biz.ErrBucketUnavailable
	if isClusterRedirect(err) {
		sentinel = biz.ErrSlotMigrating
	}
	return fmt.Errorf("%w: %s: %w", sentinel, what, err)
}

func isClusterRedirect(err error) bool {
	if err == nil {
		return false
	}
	msg := err.Error()
	for _, prefix := range []string{"TRYAGAIN", "MOVED", "ASK", "CLUSTERDOWN", "READONLY", "CROSSSLOT"} {
		// 两条都判：HasErrorPrefix 认得 "(error) " 包装，但只对 redis 错误类型生效；
		// 字符串前缀兜住"错误已被上层包过一层"以及 KVRocks 这类代理的形态。
		if redis.HasErrorPrefix(err, prefix) || strings.HasPrefix(msg, prefix) {
			return true
		}
	}
	return false
}

// Warnings 返回"能配但会变坏"的组合，由调用方在启动时打成日志。
//
// 不直接拒绝启动：这三项都是运维可调参数，把自己变成启动门槛的代价大于收益；
// 但 marker_ttl 配短是**语义级错误**（不只是性能），必须让它响一声。
func (o Options) Warnings() []string {
	// 先补默认值再判：调用方把 marker_ttl 留空（= 用默认）不该被报成"配短了"。
	o = o.withDefaults()
	var out []string
	if o.MarkerTTL < 300*time.Second {
		out = append(out, "marker_ttl("+o.MarkerTTL.String()+") 短于调用方最长重试窗口(5m0s)："+
			"同一 request-no 的重放可能二次扣桶额度（不超卖，但少卖）")
	}
	if o.GateTTL > 5*time.Minute {
		out = append(out, "gate_ttl("+o.GateTTL.String()+") 过长：误留一道闸门会让该锁单在这段时间内全部 BUCKET_CLOSED")
	}
	if o.InflightTTL < 5*time.Second {
		out = append(out, "inflight_ttl("+o.InflightTTL.String()+") 过短：一次慢扣减还没落账计数就过期了，"+
			"收口方会以为已经排空（后果是少卖，不是超卖，但账面上会丢几笔额度）")
	}
	if o.KeyTTL < o.MarkerTTL {
		out = append(out, "key_ttl("+o.KeyTTL.String()+") 短于 marker_ttl("+o.MarkerTTL.String()+"）：桶已过期而标记还在，重放会拿到重建前的旧余量")
	}
	return out
}

// Bucket 实现 biz.BucketStore。rdb 为 nil 时表示"只用 DB 路径"，
// 所有方法都退化成"不可用"，由 biz 决定是否走 DB。
type Bucket struct {
	rdb       redis.UniversalClient
	init      *redis.Script
	deduct    *redis.Script
	rebuild   *redis.Script
	topup     *redis.Script
	ack       *redis.Script
	keyTTL    time.Duration
	markerTTL time.Duration
	gateTTL   time.Duration
	inflight  time.Duration
}

// NewStore 返回 biz.BucketStore 接口形式。
//
// rdb 为 nil（未配置 Redis，只走 DB 路径）时必须返回 **nil 接口**，
// 而不是 typed-nil：后者装进接口后 u.buckets != nil 成立，
// 请求会打到 nil 指针上 panic。这是接口判空最容易被踩穿的地方。
func NewStore(rdb redis.UniversalClient, opt Options) (biz.BucketStore, error) {
	b, err := NewBucket(rdb, opt)
	if err != nil || b == nil {
		return nil, err
	}
	return b, nil
}

func NewBucket(rdb redis.UniversalClient, opt Options) (*Bucket, error) {
	if rdb == nil {
		return nil, nil
	}
	opt = opt.withDefaults()
	read := func(name string) (string, error) {
		src, err := scriptFS.ReadFile(name)
		if err != nil {
			return "", fmt.Errorf("读取 lua 脚本 %s 失败: %w", name, err)
		}
		return string(src), nil
	}
	initSrc, err := read("init.lua")
	if err != nil {
		return nil, err
	}
	deductSrc, err := read("deduct.lua")
	if err != nil {
		return nil, err
	}
	rebuildSrc, err := read("rebuild.lua")
	if err != nil {
		return nil, err
	}
	topupSrc, err := read("topup.lua")
	if err != nil {
		return nil, err
	}
	ackSrc, err := read("ack.lua")
	if err != nil {
		return nil, err
	}
	return &Bucket{
		rdb:       rdb,
		init:      redis.NewScript(initSrc),
		deduct:    redis.NewScript(deductSrc),
		rebuild:   redis.NewScript(rebuildSrc),
		topup:     redis.NewScript(topupSrc),
		ack:       redis.NewScript(ackSrc),
		keyTTL:    opt.KeyTTL,
		markerTTL: opt.MarkerTTL,
		gateTTL:   opt.GateTTL,
		inflight:  opt.InflightTTL,
	}, nil
}

// tag 是所有键的公共 hash tag：{ld<id>}
func tag(lockOrderID int64) string {
	return "{ld" + strconv.FormatInt(lockOrderID, 10) + "}"
}

func bucketKey(lockOrderID int64, idx int) string {
	return keyPrefix + tag(lockOrderID) + ":b" + strconv.Itoa(idx)
}

// markerKey 的 request-no 已由传输层校验为 [A-Za-z0-9-_]，不会破坏 key 结构。
func markerKey(lockOrderID int64, requestNo string) string {
	return keyPrefix + tag(lockOrderID) + ":r:" + requestNo
}

// dbKey 存这个锁单的"DB 可卖量"快照（sq-lq）。
//
// 为什么需要它：对外"剩余可售"是全局口径（桶余 + DB 可卖），而桶里只有自己那一份。
// sq-lq 在锁单存续期内是稳定的（结算同时 sq-=x、lq-=x），所以建桶时写一次即可，
// 由改动 sq 或 lq 的管理动作（划拨/回收/回填/调整）负责刷新。缺失时 Admit 返回
// 快照缺失码，由 biz 从 DB 回填后重试，属于自愈路径。
func dbKey(lockOrderID int64) string {
	return keyPrefix + tag(lockOrderID) + ":db"
}

// gateKey 是"停止流入"的开关：存在时 Admit 直接返回 BucketGated，不扣任何额度。
func gateKey(lockOrderID int64) string {
	return keyPrefix + tag(lockOrderID) + ":gate"
}

// inflightKey 是"已从桶里扣掉、还没落账"的笔数。
//
// 它回答的问题是"能不能现在收尾"：闸门只挡新请求，挡不住已经进了 deduct.lua 的；
// 而那个脚本和闸门在同一个原子单元里，所以"通过闸门"⇒"已计数"。
// 收口方等它归零，就是在等真实排空，而不是等一段拍出来的静默时间。
func inflightKey(lockOrderID int64) string {
	return keyPrefix + tag(lockOrderID) + ":if"
}

// SetGate 关上闸门（编辑库存/强制收口前调用）。新请求立刻被挡回去，
// 已经进了批次或在途的插入不受影响，仍由 DB 侧的 FOR UPDATE 收口。
func (b *Bucket) SetGate(ctx context.Context, lockOrderID int64) error {
	if err := b.rdb.Set(ctx, gateKey(lockOrderID), 1, b.gateTTL).Err(); err != nil {
		return classify("set gate", err)
	}
	return nil
}

// OpenGate 重新开闸。建桶/重建也会清闸门，但失败路径上不一定有重建发生，
// 所以需要一个显式的"撤销"。
func (b *Bucket) OpenGate(ctx context.Context, lockOrderID int64) error {
	if err := b.rdb.Del(ctx, gateKey(lockOrderID)).Err(); err != nil {
		return classify("open gate", err)
	}
	return nil
}

func (b *Bucket) Init(ctx context.Context, lockOrderID int64, caps []int64, dbSellable int64) (int, error) {
	if len(caps) == 0 {
		return 0, nil
	}
	keys := make([]string, len(caps))
	args := make([]any, len(caps))
	for i, c := range caps {
		keys[i] = bucketKey(lockOrderID, i)
		args[i] = c
	}
	keys = append(keys, dbKey(lockOrderID), gateKey(lockOrderID))
	// 最后一个 ARGV 固定是桶键 TTL（秒）：两个脚本都用 ARGV[#ARGV] 取它。
	args = append(args, dbSellable, int(b.keyTTL.Seconds()))
	n, err := b.init.Run(ctx, b.rdb, keys, args...).Int()
	if err != nil {
		return 0, classify("init", err)
	}
	return n, nil
}

func (b *Bucket) Rebuild(ctx context.Context, lockOrderID int64, caps []int64, dbSellable int64) (int, error) {
	if len(caps) == 0 {
		return 0, nil
	}
	keys := make([]string, len(caps))
	args := make([]any, len(caps))
	for i, c := range caps {
		keys[i] = bucketKey(lockOrderID, i)
		args[i] = c
	}
	keys = append(keys, dbKey(lockOrderID), gateKey(lockOrderID))
	args = append(args, dbSellable, int(b.keyTTL.Seconds()))
	n, err := b.rebuild.Run(ctx, b.rdb, keys, args...).Int()
	if err != nil {
		return 0, classify("rebuild", err)
	}
	return n, nil
}

// AddCredit 就地给现有桶加量（INCRBY 增量，不是覆盖写），并同一步刷新 db 可卖快照。
//
// 和 Rebuild 的分工是"加"与"重建"，差别不在代码量而在并发语义：
//   - INCRBY 与并发扣减可以原子叠加，所以它不关闸门、不 flush、不删桶，能在请求路径上直接调；
//   - SET 覆盖会抹掉"并发扣减刚扣掉的那部分"，所以 rebuild 必须先停下流入。
//
// 返回补完之后的桶余总量（biz 用它算"补到了什么水位"，不必再读一次 Redis）。
//
// 两种失败要分开看：
//   - ErrBucketLost：脚本在任何写之前就退了，**确定一个字节都没写**，可以放心走 rebuild；
//   - ErrBucketUnavailable：脚本可能已经执行、只是回执丢了，此时绝不能重试（会补两次）。
func (b *Bucket) AddCredit(ctx context.Context, lockOrderID int64, caps []int64, dbSellable int64) (int, error) {
	if len(caps) == 0 {
		return 0, nil
	}
	var delta int64
	for _, c := range caps {
		if c < 0 {
			return 0, fmt.Errorf("%w: 补量不能为负 %v", biz.ErrBucketUnavailable, caps)
		}
		delta += c
	}
	if delta == 0 {
		return 0, nil
	}

	keys := make([]string, len(caps), len(caps)+1)
	args := make([]any, len(caps), len(caps)+2)
	for i, c := range caps {
		keys[i] = bucketKey(lockOrderID, i)
		args[i] = c
	}
	// db 快照必须是 KEYS 里的最后一个：Lua 用 KEYS[#KEYS] 取它。
	keys = append(keys, dbKey(lockOrderID))
	args = append(args, dbSellable, int(b.keyTTL.Seconds()))

	raw, err := b.topup.Run(ctx, b.rdb, keys, args...).Result()
	if err != nil {
		return 0, classify("topup", err)
	}
	arr, ok := raw.([]any)
	if !ok || len(arr) < 2 {
		return 0, fmt.Errorf("%w: topup 脚本返回值异常 %v", biz.ErrBucketUnavailable, raw)
	}
	code, ok1 := arr[0].(int64)
	after, ok2 := arr[1].(int64)
	if !ok1 || !ok2 {
		return 0, fmt.Errorf("%w: topup 脚本返回值类型异常 %v", biz.ErrBucketUnavailable, raw)
	}
	if code != 0 {
		return 0, biz.ErrBucketLost
	}
	return int(after), nil
}

// SetDBSellable 刷新 db 可卖量快照。任何改动 sq 或 lq 的管理动作在提交后调它，
// 保证桶路径算出的"全局剩余"不落后于 DB 事实。
func (b *Bucket) SetDBSellable(ctx context.Context, lockOrderID int64, dbSellable int64) error {
	if err := b.rdb.Set(ctx, dbKey(lockOrderID), dbSellable, b.keyTTL).Err(); err != nil {
		return classify("set db snapshot", err)
	}
	return nil
}

// startIndex 用 request-no 决定从哪个桶开始扣，把并发摊到不同桶上。
// 对同一个 request-no 必须稳定：重放要落在同一顺序上，才能和幂等标记对得上。
func startIndex(requestNo string, bucketCount int32) int {
	if bucketCount <= 0 {
		return 0
	}
	h := fnv.New32a()
	_, _ = h.Write([]byte(requestNo))
	return int(h.Sum32() % uint32(bucketCount))
}

func (b *Bucket) Admit(ctx context.Context, req biz.BucketRequest) (biz.BucketResult, error) {
	if req.BucketCount <= 0 {
		return biz.BucketResult{}, biz.ErrBucketLost
	}
	n := int(req.BucketCount)
	start := startIndex(req.RequestNo, req.BucketCount)

	keys := make([]string, 0, n+4)
	keys = append(keys, markerKey(req.LockOrderID, req.RequestNo))
	for i := 0; i < n; i++ {
		keys = append(keys, bucketKey(req.LockOrderID, (start+i)%n))
	}
	// 末尾四个键的顺序写死：Lua 里用 KEYS[#KEYS-2] 取 db 快照、KEYS[#KEYS-1] 判 gate、
	// KEYS[#KEYS] 作在途计数。计数必须在同一个脚本里 +1，见 deduct.lua 顶部说明。
	keys = append(keys, dbKey(req.LockOrderID), gateKey(req.LockOrderID), inflightKey(req.LockOrderID))

	// ARGV: 1=数量, 2=标记 TTL（秒）, 3=桶键 TTL（秒，每次扣减都续期，活跃锁单永不过期）,
	//       4=在途计数 TTL（**毫秒**）：它是毫秒级的量，按秒取整会把 200ms 变成 0。
	raw, err := b.deduct.Run(ctx, b.rdb, keys, req.Quantity, int(b.markerTTL.Seconds()),
		int(b.keyTTL.Seconds()), b.inflight.Milliseconds()).Result()
	if err != nil {
		// Redis 超时/断连：脚本可能已经执行、回执丢了 —— 这是"结局未知"，
		// 绝不能当失败（调用方会用同一个 request-no 重试，标记保证不会多扣）。
		return biz.BucketResult{}, classify("admit", err)
	}

	arr, ok := raw.([]any)
	if !ok || len(arr) < 4 {
		return biz.BucketResult{}, fmt.Errorf("%w: 脚本返回值异常 %v", biz.ErrBucketUnavailable, raw)
	}
	code, ok1 := arr[0].(int64)
	total, ok2 := arr[1].(int64)
	dbSellable, ok3 := arr[3].(int64)
	if !ok1 || !ok2 || !ok3 {
		return biz.BucketResult{}, fmt.Errorf("%w: 脚本返回值类型异常 %v", biz.ErrBucketUnavailable, raw)
	}
	res := biz.BucketResult{Code: int(code), Remaining: total, DBSellable: dbSellable}
	if res.Code == biz.BucketLost {
		return res, biz.ErrBucketLost
	}
	return res, nil
}

func (b *Bucket) Remaining(ctx context.Context, lockOrderID int64, bucketCount int32) (int64, error) {
	total, _, err := b.RemainingDetail(ctx, lockOrderID, bucketCount)
	return total, err
}

// RemainingDetail 把"缺了几把键"一并报出来。
//
// 为什么要多这一个返回值：MGET 拿不到 key 时无从判断是"这个桶已经卖空了但键还在（值是 0）"
// 还是"键已经过期/被删了"。前者意味着真的没有余量，后者意味着"证据没了"。
// 收口动作要按它决定"能不能把 lock-settled 退回去"，判错的代价是超卖。
func (b *Bucket) RemainingDetail(ctx context.Context, lockOrderID int64, bucketCount int32) (int64, int, error) {
	if bucketCount <= 0 {
		return 0, 0, nil
	}
	keys := make([]string, 0, bucketCount)
	for i := 0; i < int(bucketCount); i++ {
		keys = append(keys, bucketKey(lockOrderID, i))
	}
	vals, err := b.rdb.MGet(ctx, keys...).Result()
	if err != nil {
		return 0, 0, classify("mget", err)
	}
	var total int64
	missing := 0
	for _, v := range vals {
		s, ok := v.(string)
		if !ok {
			missing++ // 缺桶按 0 算；准入路径会把它判成 Lost
			continue
		}
		n, perr := strconv.ParseInt(strings.TrimSpace(s), 10, 64)
		if perr != nil {
			missing++
			continue
		}
		total += n
	}
	return total, missing, nil
}

// Drop 只删桶键、db 快照、闸门与在途计数，保留 :r: 幂等标记：桶里的余量已经作废，
// 但"哪些 request-no 已经扣过"必须还记得（否则回收后同键重试会再扣一次额度）。
//
// 在途计数在这里删是安全的：能走到 Drop 说明收尾已经成功（要么是等计数归零之后，
// 要么是 stale_grace 强收），此时残留的计数只可能是漂移值。
func (b *Bucket) Drop(ctx context.Context, lockOrderID int64) error {
	if err := b.rdb.Del(ctx, dbKey(lockOrderID), gateKey(lockOrderID), inflightKey(lockOrderID)).Err(); err != nil {
		return classify("del db snapshot/gate/inflight", err)
	}
	return scanDel(ctx, b.rdb, keyPrefix+tag(lockOrderID)+":b*")
}

// Inflight 读当前在途笔数。键不存在就是 0（没有在途，或者 TTL 已经把漂移清掉了）。
func (b *Bucket) Inflight(ctx context.Context, lockOrderID int64) (int64, error) {
	v, err := b.rdb.Get(ctx, inflightKey(lockOrderID)).Int64()
	if err != nil {
		if errors.Is(err, redis.Nil) {
			return 0, nil
		}
		return 0, classify("get inflight", err)
	}
	if v < 0 {
		return 0, nil
	}
	return v, nil
}

// AckInflight 把 n 笔在途减掉（这批已经落完账，或确定不会再落账）。
//
// 出错时只返回 error 让调用方打日志：漏减的后果是收口方多等一会儿，
// 而且 TTL 会兜住，不值得让落账路径为它失败。
func (b *Bucket) AckInflight(ctx context.Context, lockOrderID, n int64) error {
	if n <= 0 {
		return nil
	}
	if _, err := b.ack.Run(ctx, b.rdb, []string{inflightKey(lockOrderID)}, n).Result(); err != nil {
		return classify("ack inflight", err)
	}
	return nil
}

// scanDel 是 SCAN+DEL 的通用实现（Drop 用它删桶，DropFamily 用它删整族）。
// scanNode 在一个节点上把 pattern 扫干净：游标循环 + 每批 Del。
func scanNode(ctx context.Context, rdb redis.UniversalClient, pattern string) error {
	var cursor uint64
	for {
		keys, next, err := rdb.Scan(ctx, cursor, pattern, 100).Result()
		if err != nil {
			return scanError("scan "+pattern, err)
		}
		if len(keys) > 0 {
			if err = rdb.Del(ctx, keys...).Err(); err != nil {
				return scanError("del "+pattern, err)
			}
		}
		if next == 0 {
			return nil
		}
		cursor = next
	}
}

// scanDel 删除所有匹配 pattern 的键。
//
// Cluster 模式下必须逐个 master 扫：keyless 命令（SCAN）在 go-redis 的 ClusterClient
// 上只会发到**一个**节点，单机写法在集群上会漏掉大部分键 —— 而漏删不会报错，
// 只是"桶键悄悄留到 TTL 过期"（168h）。这类静默失效比报错难查得多。
//
// 每个锁单的键共享 {ld<id>} tag，所以一次 scanDel 实际只命中一个 slot、
// 也就是一个节点上的一小片 keyspace；代价是可接受的 N 次 SCAN 往返，N=master 数。
func scanDel(ctx context.Context, rdb redis.UniversalClient, pattern string) error {
	if cc, ok := rdb.(*redis.ClusterClient); ok {
		return cc.ForEachMaster(ctx, func(ctx context.Context, node *redis.Client) error {
			return scanNode(ctx, node, pattern)
		})
	}
	return scanNode(ctx, rdb, pattern)
}
