package biz

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"time"
)

// 锁单额度的就地补充（top-up）。
//
// 解决的问题（见 docs/adr/0014）：桶余不足以付一笔订单时，老做法是"关闸门 → 排空 →
// 回收 → 走 DB"，那是一次秒级重操作，收完之后这张 SKU 还会掉进 DB 单行扣减 —— 在 100k TPS
// 的目标下这就是吞吐悬崖。现在改成"把 DB 侧额度直接搬进**现有**锁单的桶里"：
// 锁单 id 不变、桶数不变、没有静默期、不关闸门，搬运前后
//
//	精确可售 = Σ桶余 + (sq - lq)
//
// 完全不变（搬的量从右边挪到左边），所以既不会超卖也不会少卖。
//
// 两件事必须按同一个次序做，反了就会打破上面这条等式：
//  1. **先 DB 后 Redis**：先在事务里做 lock_quantity += plan、lq += plan，提交成功之后
//     才往桶里 INCRBY。反过来先加 Redis，DB 一旦回滚，桶里多出来的额度就是真的凭空可卖。
//     按这个次序，最坏结果只是"桶里少了 plan 件"——这部分额度还挂在 lq 上，
//     最终会在回收时被 released = lock_quantity - settled 还给 sq，即少卖、可自愈。
//  2. **lq 与 lock_quantity 必须一起动**：只加 lq 会让 reconcile 报 LQ_MISMATCH 且额度永久悬空；
//     只加 lock_quantity 会让桶余永远小于账上剩余（同样少卖）。

// topUpTimeout 是"事务已提交之后的 Redis 收尾"预算。它不再受请求预算约束 ——
// 那一刻账已经变了，必须给它一个独立的、够用的时间窗。
const topUpTimeout = 3 * time.Second

// TopUpTrigger 说明这次补量是谁触发的。两者失败策略完全不同，所以必须能分辨：
// 旁路优化失败只是"没补上"，大单兜底失败等于"这笔扣不动"。
type TopUpTrigger string

const (
	// TopUpAuto：桶余跌破水位，顺手补满。请求不依赖它，失败只记日志。
	TopUpAuto TopUpTrigger = "auto"
	// TopUpBigOrder：桶余不够、DB 侧也不够一笔，不补就扣不成功。失败必须冒泡给调用方。
	TopUpBigOrder TopUpTrigger = "big_order"
)

// TopUpMetrics 是补量的观测出口（与 SettleMetrics 同一个理由：biz 不认识指标库）。
// 可为 nil（纯 DB 路径、单测）。
type TopUpMetrics interface {
	ObserveTopUp(trigger, result string, quantity float64)
}

// topupPlan 决定这一轮往锁单里补多少（0 表示不补）。
//
// sellable 必须是**事务内读到的真实 sq-lq**，不能用 Redis 里的快照：快照会落后，
// 用它算 plan 会让 LockCredit 的 `sq-lq >= plan` 直接拒掉（搬多了）或搬不够。
//
// 三条规则，顺序即优先级：
//  1. 大单兜底无条件"全部搬"：这个分支成立的前提就是 sq-lq < qty，少搬一格都可能扣不动，
//     所以它**绝不受 max_quantity 截断** —— 截断会直接破坏"搬完必够"这条保证；
//  2. 自动补量遇到"DB 侧只剩一点"（<= min_lock_quantity）也全部搬：留一小截在 DB 侧没有价值，
//     它每次都要多走一次 DB 事务，还容易让桶停在一个卖不动的余量上；
//  3. 其余情况按**基准量**的 (1 - threshold_ratio) 补。用基准量而不是当前 lock_quantity，
//     因为后者每补一次就变大一次，同样的阈值会越补越勤，最后变成一直在搬额度。
func (u *Usecase) topupPlan(lo LockOrder, sellable int64, trigger TopUpTrigger) int64 {
	if sellable <= 0 {
		return 0
	}
	if trigger == TopUpBigOrder || sellable <= u.topupMin {
		return sellable
	}
	base := lo.BaseQuantity()
	if base <= 0 {
		return sellable
	}
	plan := int64(float64(base) * (1 - u.topupRatio))
	if plan < 1 {
		plan = 1
	}
	if u.topupMax > 0 && plan > u.topupMax {
		plan = u.topupMax
	}
	if plan > sellable {
		plan = sellable
	}
	return plan
}

// reachedThreshold 判断桶余是否已经跌破"该补了"的水位。
//
// 水位同样用**基准量**算：补量之后 lock_quantity 变大，拿它当分母会让判定越来越宽松，
// 于是同一个 ratio 在不同轮次实际含义不同。
func (u *Usecase) reachedThreshold(lo LockOrder, bucketRemaining int64) bool {
	base := lo.BaseQuantity()
	if base <= 0 {
		return true
	}
	return float64(bucketRemaining) <= float64(base)*u.topupRatio
}

// topUpLockOrder 是补量的唯一实现，两个触发源共用。
//
// 事务内的次序就是锁序（lock_order 2 → inventory 4），与 Settle / Reclaim 一致：
//
//	① FOR UPDATE 锁住 lock_order：既是栅栏（等在途明细插入结束），也是"这张单还是 active"的判据
//	② 有人刚补过（lock_quantity 变了）就放弃本轮：不重算、不叠加，避免两次补量叠成两倍
//	③ 读 inventory 拿真实 sq-lq 算 plan（快照不可信，见 topupPlan）
//	④ lock_quantity 与 topped_up_quantity 同增（CAS），lq 同增（条件 sq-lq >= plan）
//
// 事务外还有一步收尾：把 plan 摊到各桶（INCRBY）并刷新 db 快照。那一步失败不返回错误 ——
// 账已经变了，回滚不了，只能在指标里留痕并等自愈（见函数末尾的注释）。
func (u *Usecase) topUpLockOrder(ctx context.Context, lo LockOrder, trigger TopUpTrigger) (int64, int, error) {
	if u.buckets == nil || lo.ID <= 0 {
		return 0, 0, nil
	}
	var plan, newSellable int64
	var bucketCount int32
	err := u.tx.InTx(ctx, func(ctx context.Context) error {
		cur, err := u.lo.LockLockOrderForUpdate(ctx, lo.ID)
		if err != nil {
			return err
		}
		// 终态/已关桶的锁单不能再长额度：那种额度没有任何明细会消费它，永远悬空。
		if cur.Status != StatusActive {
			return ErrInvalidState
		}
		// 基准变了说明别的路径刚补过（或刚交接完）。本轮直接放弃：
		// 用新基准重算会让两个并发补量叠在一起，而补量本身不着急，下一轮请求会再来一次。
		if cur.LockQuantity != lo.LockQuantity {
			return ErrBusy
		}

		inv, err := u.inv.LockInventoryForUpdate(ctx, cur.InventoryID)
		if err != nil {
			return err
		}
		plan = u.topupPlan(cur, inv.Sellable(), trigger)
		if plan <= 0 {
			// 没得补（DB 侧可卖已经为 0，或阈值算出来不足 1 件）。不是失败，直接收工。
			return nil
		}

		if _, _, ok, err := u.lo.AddLockQuantity(ctx, cur.ID, plan, cur.LockQuantity); err != nil {
			return err
		} else if !ok {
			return ErrBusy
		}
		sq, lq, err := u.inv.LockCredit(ctx, cur.InventoryID, plan)
		if err != nil {
			return err
		}
		newSellable = sq - lq
		bucketCount = cur.BucketCount
		return nil
	})
	if err != nil {
		if errors.Is(err, ErrInvalidState) || errors.Is(err, ErrBusy) {
			// 不是故障：单子已终态，或别的实例刚补过。静默放弃。
			u.observeTopUp(trigger, "skipped", 0)
			return 0, 0, err
		}
		u.observeTopUp(trigger, "error", 0)
		return 0, 0, err
	}
	// 一条都没补（没得补）。不能走到 Redis 那一步 —— 那会用同一个 db 快照值再写一次，
	// 虽然结果一样，但白跑一次脚本还多占一个 cmd_seconds 样本。
	if plan <= 0 {
		u.observeTopUp(trigger, "skipped", 0)
		return 0, 0, nil
	}

	// 账已经提交：从这里开始的失败都不能再返回错误给扣减请求（那会把"库存没问题"
	// 说成"服务失败"）。只能记指标，靠后面的自愈路径收敛。
	caps := splitEvenly(plan, int(bucketCount), 0)
	total, aerr := u.buckets.AddCredit(ctx, lo.ID, caps, newSellable)
	switch {
	case aerr == nil:
		// 桶里又有货了，售完标记必须清掉，否则这个 SKU 会被短路到 409。
		u.soldout.clear(lo.InventoryID)
		u.observeTopUp(trigger, "ok", plan)
		return plan, total, nil

	case errors.Is(aerr, ErrBucketLost):
		// 脚本在任何写之前就退了，桶族确实残缺 —— 此时没有请求能扣成功，
		// 所以 rebuild 的覆盖写不会抹掉任何人的额度，是安全的自愈。
		if _, _, herr := u.healBuckets(ctx, lo.ID); herr == nil {
			u.soldout.clear(lo.InventoryID)
			u.observeTopUp(trigger, "rebuilt", plan)
			return plan, 0, nil
		}
		u.observeTopUp(trigger, "no_bucket", plan)
		slog.WarnContext(ctx, "topup: 桶族缺失且重建失败", "lock_order_id", lo.ID, "plan", plan)
		return plan, 0, ErrBucketClosed

	default:
		// 结局未知：脚本可能已经执行，只是回执丢了。绝不能重试 —— 重试就是补两次，
		// 桶里会凭空多出卖得出的额度（真超卖）。代价有界：DB 侧的账是真的，
		// 桶里少的那部分最终在回收时被 released 还给 sq。
		u.observeTopUp(trigger, "unknown", plan)
		slog.WarnContext(ctx, "topup: redis 结局未知，不重试", "err", aerr,
			"lock_order_id", lo.ID, "plan", plan)
		return plan, 0, ErrBucketClosed
	}
}

// maybeTopUp 是请求路径上的旁路触发：判定到了就异步补一次，绝不阻塞这次扣减。
//
// 三重保护缺一不可：
//   - 单飞：同一个锁单同一时刻只允许一个补量在跑，否则热点 SKU 每笔请求都会起一个 goroutine；
//   - 脱离取消：请求结束后这个动作还要跑完（账已经提交了），所以用 WithoutCancel + 独立预算；
//   - 失败只记日志：补量是优化，不是这次扣减的前置条件。
func (u *Usecase) maybeTopUp(ctx context.Context, lo LockOrder, bucketRemaining, dbSellable int64) {
	if u.buckets == nil || u.topupDisabled || dbSellable <= 0 {
		return
	}
	// 两条触发条件：桶余跌破水位，或者 DB 侧只剩一点点（那就干脆全部搬进桶，别留尾巴）。
	if !u.reachedThreshold(lo, bucketRemaining) && dbSellable > u.topupMin {
		return
	}
	if !u.topupInflight.tryEnter(lo.ID) {
		return
	}
	go func() {
		defer u.topupInflight.leave(lo.ID)
		bctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), topUpTimeout)
		defer cancel()
		_, _, terr := u.topUpLockOrder(bctx, lo, TopUpAuto)
		if terr != nil && !errors.Is(terr, ErrBusy) && !errors.Is(terr, ErrInvalidState) {
			slog.WarnContext(bctx, "auto topup failed", "err", terr, "lock_order_id", lo.ID)
		}
	}()
}

func (u *Usecase) observeTopUp(trigger TopUpTrigger, result string, quantity int64) {
	if m := u.topupMetrics; m != nil {
		m.ObserveTopUp(string(trigger), result, float64(quantity))
	}
}

// inflightSet 是"每个锁单同时只有一个补量在跑"的进程内去重。
//
// 不做跨实例协调：多实例之间靠 lock_quantity 的 CAS 单飞（第二个进事务时会看到
// 基准已变而放弃），这里只负责挡住同一实例里的 goroutine 风暴。
type inflightSet struct {
	mu sync.Mutex
	m  map[int64]struct{}
}

func newInflightSet() *inflightSet { return &inflightSet{m: make(map[int64]struct{})} }

func (s *inflightSet) tryEnter(key int64) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.m[key]; ok {
		return false
	}
	s.m[key] = struct{}{}
	return true
}

func (s *inflightSet) leave(key int64) {
	s.mu.Lock()
	delete(s.m, key)
	s.mu.Unlock()
}
