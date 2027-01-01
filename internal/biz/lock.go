package biz

import (
	"context"
	"errors"
	"log/slog"
	"time"
)

// LockInput / LockOutput 是划拨额度的入参出参。
type LockInput struct {
	RequestNo    string
	InventoryID  int64
	LockQuantity int64
	BucketSize   int64
}

type LockOutput struct {
	LockOrderID  int64
	LockQuantity int64
	Remaining    int64
}

type GetOutput struct {
	Inventory Inventory
}

// Lock 把 sq 里的一块额度划给分桶（lq += qty），并顺带把桶建好。
//
// 锁序：lock_order(2) → inventory(4)。幂等靠 lock_order.request_no 唯一索引。
func (u *Usecase) Lock(ctx context.Context, in LockInput) (LockOutput, error) {
	if in.InventoryID <= 0 {
		return LockOutput{}, Invalid("inventory_id", "库存 id 必须为正")
	}
	if in.LockQuantity <= 0 {
		return LockOutput{}, Invalid("lock_quantity", "划拨数量必须为正")
	}
	// 开锁单意味着"这片额度要重新卖"，先把售完标记清掉。
	defer u.soldout.clear(in.InventoryID)
	plan := bucketPlan(in.LockQuantity, in.BucketSize)

	// 快路径：同键重放（返回同一张锁单，不重复划拨）
	if lo, ok, err := u.replayLock(ctx, in); err != nil {
		return LockOutput{}, err
	} else if ok {
		inv, ierr := u.inv.GetInventory(ctx, lo.InventoryID)
		if ierr != nil {
			return LockOutput{}, ierr
		}
		return LockOutput{LockOrderID: lo.ID, LockQuantity: lo.LockQuantity,
			Remaining: inv.Sellable()}, nil
	}

	var out LockOutput
	var dbSellable int64
	err := u.tx.InTx(ctx, func(ctx context.Context) error {
		id, err := u.lo.CreateLockOrder(ctx, in.RequestNo, in.InventoryID, in.LockQuantity, plan.count, plan.size)
		if err != nil {
			return err
		}
		// 额度划拨：sq 不变、lq 增加、sq-lq 减少。条件写进 WHERE，不做先读后判。
		sq, lq, err := u.inv.LockCredit(ctx, in.InventoryID, in.LockQuantity)
		if err != nil {
			return err
		}
		dbSellable = sq - lq
		out = LockOutput{LockOrderID: id, LockQuantity: in.LockQuantity, Remaining: dbSellable}
		return nil
	})
	if err == nil {
		if u.buckets != nil {
			// 划拨单已提交但桶没建好 → 分桶暂时不可用。调用方用同一个 request-no 重试：
			// 锁单幂等（返回同一 id），Init 也幂等（SETNX）。
			if ierr := u.initBuckets(ctx, out.LockOrderID, plan, dbSellable); ierr != nil {
				slog.ErrorContext(ctx, "bucket init failed after lock", "err", ierr, "lock_order_id", out.LockOrderID)
				return LockOutput{}, ErrUnknownOutcome
			}
		}
		return out, nil
	}
	if errors.Is(err, ErrDuplicateKey) {
		if lo, ok, rerr := u.replayLock(ctx, in); rerr != nil {
			return LockOutput{}, rerr
		} else if ok {
			inv, ierr := u.inv.GetInventory(ctx, lo.InventoryID)
			if ierr != nil {
				return LockOutput{}, ierr
			}
			return LockOutput{LockOrderID: lo.ID, LockQuantity: lo.LockQuantity,
				Remaining: inv.Sellable()}, nil
		}
		return LockOutput{}, ErrCommitUnknown
	}
	return LockOutput{}, err
}

func (u *Usecase) replayLock(ctx context.Context, in LockInput) (LockOrder, bool, error) {
	lo, ok, err := u.lo.GetLockOrderByRequestNo(ctx, in.RequestNo)
	if err != nil {
		return LockOrder{}, false, err
	}
	if !ok {
		return LockOrder{}, false, nil
	}
	if lo.InventoryID != in.InventoryID || lo.LockQuantity != in.LockQuantity {
		return LockOrder{}, false, ErrDuplicateConflict
	}
	return lo, true, nil
}

func (u *Usecase) initBuckets(ctx context.Context, lockOrderID int64, plan bucketPlanResult, dbSellable int64) error {
	_, err := retry(ctx, func() (int, error) {
		return u.buckets.Init(ctx, lockOrderID, plan.caps, dbSellable)
	})
	return err
}

// Get 读库存（无锁）。
func (u *Usecase) Get(ctx context.Context, inventoryID int64) (GetOutput, error) {
	if inventoryID <= 0 {
		return GetOutput{}, Invalid("inventory_id", "库存 id 必须为正")
	}
	inv, err := u.inv.GetInventory(ctx, inventoryID)
	if err != nil {
		return GetOutput{}, err
	}
	return GetOutput{Inventory: inv}, nil
}

// -- 结算 loop ---------------------------------------------------------------

func (u *Usecase) settleLoop(ctx context.Context, every time.Duration) {
	if every <= 0 {
		return
	}
	t := time.NewTicker(every)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			u.SettleOnce(ctx)
		}
	}
}

// SettleMetrics 是结算循环的观测出口。
//
// 为什么由 biz 定义接口而不是直接吃 prometheus：biz 不该认识指标库。Go 的接口是
// 结构化的，observability.Metrics 不需要 import 这里就能满足它 —— 依赖方向仍然是
// app 同时认识 biz 和 observability，两者互不相识。可为 nil（纯 DB 路径/测试）。
type SettleMetrics interface {
	ObserveSettleRound(result string, seconds float64)
	ObserveSettleCycle(seconds float64)
	SetSettleCycleInflight(seconds float64)
}

// settleSweep 是结算扫描的进程内游标：只增，到活跃集末尾回绕。
//
// 为什么必须要有：候选查询是 `where status = 1 order by lock_order_id limit N`，
// 不带游标时每一轮取回的都是同一批。活跃锁单一旦超过 N 个，第 N+1 个起就永远
// 不会被心跳结算 —— 不超卖（sq-lq 不变），但 wq / consumed_quantity 长期滞后，
// 最后全压在 Reclaim 上变成一个几千行的大事务。
//
// 为什么不用"按积压排序取前 N"：那种取法在长尾上会一直选中同一批，给不出界。
// 游标只增 + 回绕给的是结构性保证：活跃锁单 L 个、每轮 N 个时，任一锁单最多
// 等 ⌈L/N⌉ 轮，与数据分布无关。
//
// 只在 settleLoop 的 goroutine 里读写（ticker 是同步消费的、不会重入），故不加锁。
type settleSweep struct {
	// next 是下一轮的起点：只取 lock_order_id > next 的行。0 表示从表头开始。
	next int64
	// cycleStart / cycleRead 用于回答"一条锁单最多等了多久"：一圈的耗时就是上限。
	// cycleRead 记本圈取到过多少条候选，为 0 说明这圈空转（没有活跃锁单），
	// 此时不能记 cycle —— 否则空跑会把 cycle 直方图压成一片接近 0 的样本。
	cycleStart time.Time
	cycleRead  int64
}

// settleRound 是一轮结算的统计。用一个结构体而不是多个返回值：这些数只往
// 指标里送，散成 5 个返回值会把 SettleOnce 的签名弄脏。
type settleRound struct {
	Read     int           // 本轮取到的候选数
	Settled  int           // 搬账成功（delta > 0）的锁单数
	Busy     int           // 抢不到栅栏（ErrBusy），多 pod 下的正常现象
	Failed   int           // 其它错误
	Delta    int64         // 搬账总量
	Cycle    time.Duration // 非零表示本轮走完了一整圈，值即单条锁单的最长结算延迟上界
	Inflight time.Duration // 本圈已耗时；长期贴着 2×期望值说明结算速度跟不上新增锁单
	Wrapped  bool          // 本轮触发回绕
}

// settleBatch 是结算循环的一轮：按游标取一批 → 逐个搬账 → 推进游标。
//
// list / settle 用函数注入而不是直接吃 Usecase，是为了让"游标一定轮转"这条
// 性质能被单测直接钉住 —— 否则要伪造整个 LockOrderRepo。
func settleBatch(
	ctx context.Context,
	sw *settleSweep,
	batch int32,
	budget time.Duration,
	list func(ctx context.Context, afterID int64, limit int32) ([]int64, error),
	settle func(ctx context.Context, id int64) (SettleResult, error),
) settleRound {
	var out settleRound

	// 回绕：游标归零 + 收一圈的账。空转过的一圈不记账（见 settleSweep 注释）。
	wrap := func() {
		if sw.cycleRead > 0 && !sw.cycleStart.IsZero() {
			out.Cycle = time.Since(sw.cycleStart)
		}
		sw.next = 0
		sw.cycleStart = time.Time{}
		sw.cycleRead = 0
		out.Inflight = 0
		out.Wrapped = true
	}

	ids, err := list(ctx, sw.next, batch)
	if err != nil {
		slog.WarnContext(ctx, "list active lock orders failed", "err", err)
		out.Failed++
		return out
	}
	out.Read = len(ids)

	if len(ids) == 0 {
		wrap() // 走到活跃集末尾（或根本没有活跃锁单）
		return out
	}
	if sw.cycleStart.IsZero() {
		sw.cycleStart = time.Now()
	}
	sw.cycleRead += int64(len(ids))

	// 单轮必须有时间上限：每单 3s 预算 × 100 个候选 = 理论上 300s 一轮，
	// 那样"最多等一圈"就成了一句空话。到点就收工，游标停在已处理的位置，
	// 剩下的下一轮接着来。i == 0 不受限，保证一轮至少推进一个，不会原地卡死。
	deadline := time.Now().Add(budget)
	processed := 0
	for i, id := range ids {
		if i > 0 && time.Now().After(deadline) {
			break
		}
		sctx, cancel := context.WithTimeout(ctx, settleTimeout)
		res, serr := settle(sctx, id)
		cancel()
		processed++
		switch {
		case serr == nil:
			if res.Delta > 0 {
				out.Settled++
				out.Delta += res.Delta
			}
		case errors.Is(serr, ErrBusy):
			out.Busy++ // 别的实例正拿着这个单的锁，下一轮或下一圈再来
		default:
			out.Failed++
			slog.WarnContext(ctx, "settle failed", "err", serr, "lock_order_id", id)
		}
	}

	// 无论成功与否游标都前进：否则一个"必然失败"的锁单会把整圈卡在原地 ——
	// 那正是这次要消灭的问题。代价是它要等一圈，而等待有界。
	sw.next = ids[processed-1]

	// 只有"把这一批吃完、且这批没取满"才算走到活跃集末尾。若因预算提前收工，
	// 即使这批没取满也不能回绕，否则剩下的候选要白等一整圈。
	if processed == len(ids) && int32(len(ids)) < batch {
		wrap()
	} else {
		out.Inflight = time.Since(sw.cycleStart)
	}
	return out
}

// SettleOnce 跑一轮结算，返回本轮成功结算（delta > 0）的锁单数与搬账总量。
func (u *Usecase) SettleOnce(ctx context.Context) (rounds int, delta int64) {
	start := time.Now()
	r := settleBatch(ctx, &u.sweep, maxSettlePerRun, settleRoundBudget,
		u.lo.ListActiveLockOrders, u.Settle)
	elapsed := time.Since(start)

	if m := u.settleMetrics; m != nil {
		switch {
		case r.Failed > 0:
			m.ObserveSettleRound("failed", elapsed.Seconds())
		case r.Busy > 0:
			m.ObserveSettleRound("busy", elapsed.Seconds())
		case r.Settled > 0:
			m.ObserveSettleRound("settled", elapsed.Seconds())
		default:
			m.ObserveSettleRound("idle", elapsed.Seconds())
		}
		if r.Cycle > 0 {
			m.ObserveSettleCycle(r.Cycle.Seconds())
		}
		m.SetSettleCycleInflight(r.Inflight.Seconds())
	}
	return r.Settled, r.Delta
}
