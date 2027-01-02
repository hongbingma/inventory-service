package biz

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"time"

	"google.golang.org/protobuf/types/known/durationpb"

	"github.com/hongbingma/inventory-service/internal/conf"
)

// 常量集中在这里，避免"魔法数字散落在各层"。
const (
	maxAttempts    = 3
	backoffUnit    = 800 * time.Microsecond
	settleTimeout  = 3 * time.Second
	reclaimTimeout = 5 * time.Second
	defaultBuckets = 10
	// settle_batch 的默认值与上限。上限与 data 层的夹取保持一致（两边都要夹：
	// 配置来自外部，夹取不能只依赖调用链下游）。
	maxSettlePerRun = 100
	maxSettleBatch  = 500
	// settleRoundBudget 是单轮结算的总时间预算。没有它，"一条锁单最多等一圈"
	// 就没有上界：100 个候选 × 每单 3s 超时 = 理论上 300s 一轮。
	settleRoundBudget = 500 * time.Millisecond
	// 结算的两个默认时长：最小间隔（有活时的节奏）、空闲退避上限
	// （它同时就是"新明细最长等多久"，见 settlePacer）。
	defaultSettleInterval   = 200 * time.Millisecond
	defaultSettleBackoffMax = 30 * time.Second
	// topupRatioDefault 是"桶余跌破基准量的多少就开始补"的默认值。
	// 0.5 的含义：桶里还剩一半时就补满，补完的量和消耗掉的量同阶，锯齿周期稳定。
	topupRatioDefault  = 0.5
	maxReclaimPerRun   = 50
	maxPlansPerRun     = 20
	maxMergeLockOrders = 100
)

// Usecase 是编排层：选路（桶 or DB）、事务边界、重试预算、后台 loop。
//
// 正确性的一层都不在这里：幂等三态在 Deduct 的事务脚本里（本包 stock.go）、
// 栅栏在 SQL 里（FOR SHARE / FOR UPDATE）、原子扣减在 Lua 里。
type Usecase struct {
	inv     InventoryRepo
	ded     DeductionRepo
	lo      LockOrderRepo
	plans   PlanRepo
	tx      Transaction
	buckets BucketStore // nil 表示只有 DB 路径

	quiet       time.Duration
	batcher     *BatchWriter
	autoRebuild bool
	// healer 保证"同一个锁单同时只有一个重建在跑"：否则几百个请求会把 Redis 打穿。
	healer *healer
	// soldout 是售完标记（见 soldout.go）：售完后的重试风暴不该打到 Redis/DB。
	soldout *soldOutMark
	// settleBatch 是每轮最多合并的锁单数（来自 settle_batch，默认 maxSettlePerRun）。
	settleBatch int32
	// sweep 是结算扫描的游标（见 lock.go）。进程内、不持久化：重启从表头重扫
	// 一圈，代价是几次"delta 为 0"的空事务，换来的是一条永远不会不同步的游标。
	sweep settleSweep
	// settleMetrics 是结算循环的观测出口，可为 nil（测试与纯 DB 路径）。
	settleMetrics SettleMetrics

	// -- 锁单额度就地补充（top-up，见 topup.go 与 docs/adr/0014）--
	// 这三个参数只在"要不要补、补多少"上用，不参与任何账务判断：
	// 账的正确答案永远是 DB 的 sq/lq，配错了最坏结果是补得不够勤或补得太勤。
	topupDisabled bool
	topupRatio    float64
	topupMin      int64
	topupMax      int64
	topupMetrics  TopUpMetrics
	// topupInflight 保证同一个锁单同时只有一个补量在跑（进程内，跨实例靠 lock_quantity 的 CAS）。
	topupInflight *inflightSet

	// -- 收口前的排空（见 drain.go 与 docs/adr/0015）--
	// 关闸之后等"已扣未落"的在途计数归零，最多等 drainTimeout；它是"等事实"，不是"等时间"。
	drainTimeout time.Duration
	drainPoll    time.Duration
	drainMetrics DrainMetrics

	// -- 热路径只读缓存（见 cache.go 与 docs/adr/0021）--
	// invIDs 缓存不可变的 biz_key→inventory_id；activeLOs 缓存"当前生效的锁单"（可关，带 TTL）。
	// 两者都可能为 nil（activeLOs 在 ttl<=0 时为 nil，表示关闭）。
	invIDs    *idCache
	activeLOs *loCache

	// -- 结算唤醒（见 nudge.go）--
	// 落账后打个标记，把"该结算了"从退避上限（30s）压回百毫秒级；
	// 只是延迟优化，正确性仍由候选扫描保证。可为 nil（纯 DB 路径/测试）。
	nudge SettleNudge
}

// NewUsecase 是唯一的构造入口。依赖全部是接口，由 internal/app 显式装配。
func NewUsecase(
	inv InventoryRepo,
	ded DeductionRepo,
	lo LockOrderRepo,
	plans PlanRepo,
	tx Transaction,
	buckets BucketStore,
	c *conf.App,
	m SettleMetrics,
	tm TopUpMetrics,
	dm DrainMetrics,
	nd SettleNudge,
) *Usecase {
	u := &Usecase{
		inv: inv, ded: ded, lo: lo, plans: plans, tx: tx, buckets: buckets,
		settleMetrics: m,
		settleBatch:   maxSettlePerRun,
		quiet:         durationOr(c.GetQuietPeriod(), 10*time.Second),
		autoRebuild:   c.GetAutoRebuild(),
		healer:        newHealer(),
		soldout:       newSoldOutMark(),
		topupMetrics:  tm,
		topupInflight: newInflightSet(),
		drainMetrics:  dm,
		drainTimeout:  durationOr(c.GetDrainTimeout(), 200*time.Millisecond),
		drainPoll:     durationOr(c.GetDrainPollInterval(), 2*time.Millisecond),
		nudge:         nd,
		invIDs:        newIDCache(),
		activeLOs:     activeLOCache(c.GetLockOrderCacheTtl()),
	}
	// topup 配错不该变成启动门槛（它只影响"补得勤不勤"），所以这里就地兜默认值 + 打日志。
	if tc := c.GetTopup(); tc != nil {
		u.topupDisabled = tc.GetDisabled()
		if r := tc.GetThresholdRatio(); r > 0 && r < 1 {
			u.topupRatio = r
		}
		u.topupMin = tc.GetMinLockQuantity()
		u.topupMax = tc.GetMaxQuantity()
	}
	if u.topupRatio <= 0 || u.topupRatio >= 1 {
		u.topupRatio = topupRatioDefault
	}
	if c.GetBatchSize() >= 2 {
		u.batcher = newBatchWriter(u, int(c.GetBatchSize()),
			durationOr(c.GetBatchWindow(), 3*time.Millisecond))
	}
	return u
}

// activeLOCache 把配置翻成缓存实例：未配置取默认 1s，配了 <=0 表示关闭（返回 nil）。
func activeLOCache(d *durationpb.Duration) *loCache {
	if d == nil {
		return newLOCache(lockOrderCacheTTLDefault)
	}
	ttl := time.Duration(d.GetSeconds())*time.Second + time.Duration(d.GetNanos())
	if ttl <= 0 {
		return nil
	}
	return newLOCache(ttl)
}

func durationOr(d *durationpb.Duration, def time.Duration) time.Duration {
	if d == nil {
		return def
	}
	// conf.Duration 是 google.protobuf.Duration 的别名，直接取秒+纳秒。
	v := time.Duration(d.GetSeconds())*time.Second + time.Duration(d.GetNanos())
	if v <= 0 {
		return def
	}
	return v
}

// Start 起后台 loop（结算/回收/排期/对账），返回的 stop 由 kratos app 在退出时调用。
//
// 为什么这些 loop 不挂在请求上：结算要拿 FOR UPDATE，挂在请求上等于把栅栏成本
// 摊给每个用户请求；放后台，请求路径始终只有一次 Redis + 一次轻量写。
func (u *Usecase) Start(ctx context.Context, c *conf.App) func() {
	ctx, cancel := context.WithCancel(ctx)
	var wg sync.WaitGroup

	if u.buckets != nil {
		// 没有 Redis 就没有桶路径：DB 扣减在同一个事务里就把 sq 划到 wq，不产生"已扣未结算"的明细，
		// 也就没有东西要合并。所以这时候不起结算 loop，省掉一个常驻的事务源。
		//
		// 结算的三个参数在这里一次性收敛：间隔 / 批量 / 退避上限。
		// 顺手把"配到不合理"的情况说清楚 —— 这类错误不该等到线上观察指标才发现。
		minWait := durationOr(c.GetSettleInterval(), defaultSettleInterval)
		maxWait := durationOr(c.GetSettleBackoffMax(), defaultSettleBackoffMax)
		if batch := c.GetSettleBatch(); batch > 0 {
			if batch > maxSettleBatch {
				slog.Warn("settle_batch 超上限，按上限跑", "want", batch, "used", maxSettleBatch)
				batch = maxSettleBatch
			}
			u.settleBatch = batch
		}
		if maxWait < minWait {
			slog.Warn("settle_backoff_max < settle_interval，空闲退避已关闭",
				"settle_interval", minWait, "settle_backoff_max", maxWait)
		}
		slog.Info("settle loop config",
			"min_interval", minWait, "backoff_max", maxWait, "batch", u.settleBatch)
		pacer := newSettlePacer(minWait, maxWait)
		wg.Add(1)
		go func() {
			defer wg.Done()
			u.settleLoop(ctx, pacer)
		}()
		if d := durationOr(c.GetReclaimInterval(), 0); d > 0 {
			wg.Add(1)
			go func() {
				defer wg.Done()
				u.reclaimLoop(ctx, d)
			}()
		}
	}
	if d := durationOr(c.GetPlanInterval(), 0); d > 0 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			u.planLoop(ctx, d)
		}()
	}
	if d := durationOr(c.GetReconcileInterval(), 0); d > 0 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			u.reconcileLoop(ctx, d)
		}()
	}

	return func() {
		cancel()
		wg.Wait()
		if u.batcher != nil {
			u.batcher.Stop()
		}
	}
}

// -- 内部工具 ----------------------------------------------------------------

// retry 只重试"确定没成"的错误。ErrCommitUnknown 绝不重试 ——
// 结局未知时必须原样抛给调用方，由它用同一个 request-no 重来。
func retry[T any](ctx context.Context, fn func() (T, error)) (T, error) {
	var zero T
	var last error
	for attempt := 0; attempt < maxAttempts; attempt++ {
		v, err := fn()
		if err == nil {
			return v, nil
		}
		last = err
		if !retryable(err) || ctx.Err() != nil {
			break
		}
		select {
		case <-ctx.Done():
			return zero, ctx.Err()
		case <-time.After(backoffUnit * time.Duration(attempt+1)):
		}
	}
	return zero, last
}

func retryable(err error) bool {
	return isAny(err, ErrRetryable, ErrBusy, ErrBucketUnavailable)
}

// isAny 是 errors.Is 的多目标版本（少写几行 switch）。
func isAny(err error, targets ...error) bool {
	for _, t := range targets {
		if errors.Is(err, t) {
			return true
		}
	}
	return false
}

// healer 是"同一个锁单只允许一个重建在跑"的收口器。
type healer struct {
	mu    sync.Mutex
	calls map[int64]*healCall
}

type healCall struct {
	done chan struct{}
	n    int
	nRem int64
	err  error
}

func newHealer() *healer { return &healer{calls: make(map[int64]*healCall)} }

func (h *healer) do(lockOrderID int64, fn func() (int, int64, error)) (int, int64, error) {
	h.mu.Lock()
	if c, ok := h.calls[lockOrderID]; ok {
		h.mu.Unlock()
		<-c.done
		return c.n, c.nRem, c.err
	}
	c := &healCall{done: make(chan struct{})}
	h.calls[lockOrderID] = c
	h.mu.Unlock()

	defer func() {
		h.mu.Lock()
		delete(h.calls, lockOrderID)
		h.mu.Unlock()
		close(c.done)
	}()
	c.n, c.nRem, c.err = fn()
	return c.n, c.nRem, c.err
}

var _ = slog.Default
