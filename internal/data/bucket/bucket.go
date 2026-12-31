// Package bucket 是分桶热点准入的 Redis 实现（biz.BucketStore）。
//
// 键布局（全部带同一个 hash tag，保证一个锁单的所有键落在同一 slot）：
//
//	inv:{ld<id>}:b<idx>      桶余量
//	inv:{ld<id>}:r:<reqNo>   幂等标记，值 "bucket|totalAfter|dbSellable"，带 TTL
//	inv:{ld<id>}:db          db 可卖量快照（sq-lq），用于把"桶余"折成全局剩余
//	inv:{ld<id>}:gate        存在即拒绝新扣减（收口/编辑库存时用，见 SetGate）
//
// 为什么是"一个锁单一个 slot"：跨桶 all-or-nothing 只能在同一个 Lua 脚本、
// 同一 slot 里原子完成。代价是单锁单 TPS 被单 slot 限制（约 2–4 万/s），
// 但热点在 SKU 维度，不同 SKU 的锁单会落到不同 slot，横向可扩。
package bucket

import (
	"context"
	"embed"
	"fmt"
	"hash/fnv"
	"strconv"
	"strings"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/hongbingma/inventory-service/internal/biz"
)

//go:embed init.lua deduct.lua rebuild.lua
var scriptFS embed.FS

const (
	defaultMarkerTTL = 24 * time.Hour
	keyPrefix        = "inv:"
)

// Bucket 实现 biz.BucketStore。rdb 为 nil 时表示"只用 DB 路径"，
// 所有方法都退化成"不可用"，由 biz 决定是否走 DB。
type Bucket struct {
	rdb       redis.UniversalClient
	init      *redis.Script
	deduct    *redis.Script
	rebuild   *redis.Script
	markerTTL time.Duration
}

// NewStore 返回 biz.BucketStore 接口形式。
//
// rdb 为 nil（未配置 Redis，只走 DB 路径）时必须返回 **nil 接口**，
// 而不是 typed-nil：后者装进接口后 u.buckets != nil 成立，
// 请求会打到 nil 指针上 panic。这是接口判空最容易被踩穿的地方。
func NewStore(rdb redis.UniversalClient) (biz.BucketStore, error) {
	b, err := NewBucket(rdb)
	if err != nil || b == nil {
		return nil, err
	}
	return b, nil
}

func NewBucket(rdb redis.UniversalClient) (*Bucket, error) {
	if rdb == nil {
		return nil, nil
	}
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
	return &Bucket{
		rdb:       rdb,
		init:      redis.NewScript(initSrc),
		deduct:    redis.NewScript(deductSrc),
		rebuild:   redis.NewScript(rebuildSrc),
		markerTTL: defaultMarkerTTL,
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

// SetGate 关上闸门（编辑库存/强制收口前调用）。新请求立刻被挡回去，
// 已经进了批次或在途的插入不受影响，仍由 DB 侧的 FOR UPDATE 收口。
func (b *Bucket) SetGate(ctx context.Context, lockOrderID int64) error {
	if err := b.rdb.Set(ctx, gateKey(lockOrderID), 1, b.markerTTL).Err(); err != nil {
		return fmt.Errorf("%w: set gate: %v", biz.ErrBucketUnavailable, err)
	}
	return nil
}

// OpenGate 重新开闸。建桶/重建也会清闸门，但失败路径上不一定有重建发生，
// 所以需要一个显式的"撤销"。
func (b *Bucket) OpenGate(ctx context.Context, lockOrderID int64) error {
	if err := b.rdb.Del(ctx, gateKey(lockOrderID)).Err(); err != nil {
		return fmt.Errorf("%w: open gate: %v", biz.ErrBucketUnavailable, err)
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
	args = append(args, dbSellable)
	n, err := b.init.Run(ctx, b.rdb, keys, args...).Int()
	if err != nil {
		return 0, fmt.Errorf("%w: init: %v", biz.ErrBucketUnavailable, err)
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
	args = append(args, dbSellable)
	n, err := b.rebuild.Run(ctx, b.rdb, keys, args...).Int()
	if err != nil {
		return 0, fmt.Errorf("%w: rebuild: %v", biz.ErrBucketUnavailable, err)
	}
	return n, nil
}

// SetDBSellable 刷新 db 可卖量快照。任何改动 sq 或 lq 的管理动作在提交后调它，
// 保证桶路径算出的"全局剩余"不落后于 DB 事实。
func (b *Bucket) SetDBSellable(ctx context.Context, lockOrderID int64, dbSellable int64) error {
	if err := b.rdb.Set(ctx, dbKey(lockOrderID), dbSellable, b.markerTTL).Err(); err != nil {
		return fmt.Errorf("%w: set db snapshot: %v", biz.ErrBucketUnavailable, err)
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

	keys := make([]string, 0, n+3)
	keys = append(keys, markerKey(req.LockOrderID, req.RequestNo))
	for i := 0; i < n; i++ {
		keys = append(keys, bucketKey(req.LockOrderID, (start+i)%n))
	}
	// db 快照必须是倒数第二个、gate 是最后一个：Lua 里用 KEYS[#KEYS] 判 gate、
	// 用 KEYS[#KEYS-1] 取快照，顺序写死。
	keys = append(keys, dbKey(req.LockOrderID), gateKey(req.LockOrderID))

	raw, err := b.deduct.Run(ctx, b.rdb, keys, req.Quantity, int(b.markerTTL.Seconds())).Result()
	if err != nil {
		// Redis 超时/断连：脚本可能已经执行、回执丢了 —— 这是"结局未知"，
		// 绝不能当失败（调用方会用同一个 request-no 重试，标记保证不会多扣）。
		return biz.BucketResult{}, fmt.Errorf("%w: admit: %v", biz.ErrBucketUnavailable, err)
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
	if bucketCount <= 0 {
		return 0, nil
	}
	keys := make([]string, 0, bucketCount)
	for i := 0; i < int(bucketCount); i++ {
		keys = append(keys, bucketKey(lockOrderID, i))
	}
	vals, err := b.rdb.MGet(ctx, keys...).Result()
	if err != nil {
		return 0, fmt.Errorf("%w: mget: %v", biz.ErrBucketUnavailable, err)
	}
	var total int64
	for _, v := range vals {
		s, ok := v.(string)
		if !ok {
			continue // 缺桶按 0 算；准入路径会把它判成 Lost
		}
		n, perr := strconv.ParseInt(strings.TrimSpace(s), 10, 64)
		if perr != nil {
			continue
		}
		total += n
	}
	return total, nil
}

// Drop 只删桶键与 db 快照，保留 :r: 幂等标记：桶里的余量已经作废，
// 但"哪些 request-no 已经扣过"必须还记得（否则回收后同键重试会再扣一次额度）。
func (b *Bucket) Drop(ctx context.Context, lockOrderID int64) error {
	if err := b.rdb.Del(ctx, dbKey(lockOrderID), gateKey(lockOrderID)).Err(); err != nil {
		return fmt.Errorf("%w: del db snapshot/gate: %v", biz.ErrBucketUnavailable, err)
	}
	return b.scanDel(ctx, keyPrefix+tag(lockOrderID)+":b*")
}

func (b *Bucket) scanDel(ctx context.Context, pattern string) error {
	var cursor uint64
	for {
		keys, next, err := b.rdb.Scan(ctx, cursor, pattern, 100).Result()
		if err != nil {
			return fmt.Errorf("%w: scan: %v", biz.ErrBucketUnavailable, err)
		}
		if len(keys) > 0 {
			if err = b.rdb.Del(ctx, keys...).Err(); err != nil {
				return fmt.Errorf("%w: del: %v", biz.ErrBucketUnavailable, err)
			}
		}
		if next == 0 {
			return nil
		}
		cursor = next
	}
}
