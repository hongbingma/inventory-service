package biz

import (
	"context"
	"log/slog"
	"time"
)

// ReconcileLockOrder 核对一张锁单：DB 账目 + Redis 桶余量。
//
// 只读，不加锁、不修账 —— 对账的第一原则是"可重复执行且绝不改数据"，
// 否则对账本身就成了新的不一致来源（真实的修账动作必须由人来点）。
//
// Redis 那一段是"账 vs 缓存"的对照：桶余量必须等于 lock_quantity - Σ明细。
// 不等只有两种可能 —— 缓存丢过数据（可 rebuild 修），或者有人在绕过服务改 Redis（要查）。
func (u *Usecase) ReconcileLockOrder(ctx context.Context, lockOrderID int64) (ReconcileReport, error) {
	if lockOrderID <= 0 {
		return ReconcileReport{}, Invalid("lock_order_id", "锁单 id 必须为正")
	}
	lo, ok, err := u.lo.GetLockOrder(ctx, lockOrderID)
	if err != nil {
		return ReconcileReport{}, err
	}
	if !ok {
		return ReconcileReport{}, ErrNotFound
	}
	sum, err := u.ded.SumDetailsByLockOrder(ctx, lockOrderID)
	if err != nil {
		return ReconcileReport{}, err
	}

	rep := ReconcileReport{
		Scope: "lock_order", ID: lockOrderID, OK: true,
		Status: int16(lo.Status), LockQuantity: lo.LockQuantity,
		SettledQuantity: lo.SettledQuantity, DetailQuantity: sum,
		ReleasedQuantity: lo.ReleasedQuantity, CarriedQuantity: lo.CarriedQuantity,
		ToppedUpQuantity: lo.ToppedUpQuantity,
		CheckedAt:        time.Now(),
	}
	add := func(code, detail string, expected, actual int64) {
		rep.OK = false
		rep.Findings = append(rep.Findings, Finding{Code: code, Detail: detail, Expected: expected, Actual: actual})
	}

	// ① 结算绝不能超过明细总和：超了说明水位算错了（卖 5 件、结算 10 件）
	if lo.SettledQuantity > sum {
		add("SETTLED_GT_DETAIL", "结算量大于明细总和：水位算重了", sum, lo.SettledQuantity)
	}
	// ② 终态锁单必须结清：否则回收会把未结算的额度当"未售出"还回去，账就永久错了
	if lo.Status == StatusReclaimed && lo.SettledQuantity != sum {
		add("TERMINAL_NOT_SETTLED", "终态锁单未结清：回收前必须把明细全部结算", sum, lo.SettledQuantity)
	}
	// ③ 终态的三段账必须等于划拨量（ck_lock_order_accounting 只保证 <=，不保证 =）
	if lo.Status == StatusReclaimed {
		if got := lo.SettledQuantity + lo.ReleasedQuantity + lo.CarriedQuantity; got != lo.LockQuantity {
			add("ACCOUNTING_MISMATCH", "终态锁单：已售 + 已还 + 已交接 ≠ 划拨量", lo.LockQuantity, got)
		}
	}
	// ④ 未终态时明细不能超过划拨量（超过只能是重复落账）
	if lo.Status != StatusReclaimed && sum > lo.LockQuantity {
		add("DETAIL_GT_LOCK", "明细总和大于划拨量：同一笔被落了两次", lo.LockQuantity, sum)
	}

	// ⑤ 缓存 vs 账
	if u.buckets != nil && lo.Status != StatusReclaimed {
		rem, berr := u.BucketRemaining(ctx, lockOrderID)
		if berr != nil {
			// 桶读不到不算对账失败：这本身就是需要人看的事实
			add("BUCKET_UNREADABLE", "桶余量读不到："+berr.Error(), 0, 0)
			return rep, nil
		}
		rep.BucketRemaining = rem
		want := lo.LockQuantity - sum
		rep.Expected, rep.Actual = want, rem
		if rem != want {
			add("BUCKET_REMAINING_MISMATCH",
				"桶余量 ≠ 划拨量 - 明细总和（缓存与账不一致，可用 rebuild 修）", want, rem)
		}
	}
	return rep, nil
}

// ReconcileInventory 核对库存行的 lq 与"所有未终态锁单的剩余额度之和"。
//
// 含 status=0（已关桶未回收）：关桶只改"还能不能走桶"，额度还在 lq 里；
// 直到 reclaim 真的把 released 从 lq 摘掉、单子进终态，它才消失。
func (u *Usecase) ReconcileInventory(ctx context.Context, inventoryID int64) (ReconcileReport, error) {
	if inventoryID <= 0 {
		return ReconcileReport{}, Invalid("inventory_id", "库存 id 必须为正")
	}
	inv, err := u.inv.GetInventory(ctx, inventoryID)
	if err != nil {
		return ReconcileReport{}, err
	}
	expected, err := u.lo.SumOpenCredit(ctx, inventoryID)
	if err != nil {
		return ReconcileReport{}, err
	}
	rep := ReconcileReport{
		Scope: "inventory", ID: inventoryID, OK: true, LockQuantity: inv.Sq,
		SettledQuantity: expected, Expected: expected, Actual: inv.Lq, CheckedAt: time.Now(),
		Inv: inv,
	}
	if inv.Lq != expected {
		rep.OK = false
		rep.Findings = append(rep.Findings, Finding{
			Code:     "LQ_MISMATCH",
			Detail:   "inventory.lq 与未终态锁单剩余额度之和不等（多出来的额度凭空可卖，少了则额度永久丢失）",
			Expected: expected, Actual: inv.Lq,
		})
	}
	return rep, nil
}

func (u *Usecase) reconcileLoop(ctx context.Context, every time.Duration) {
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
			u.ReconcileOnce(ctx)
		}
	}
}

// ReconcileOnce 周期性核对"有未终态锁单的库存"。只记日志、不改数据。
//
// 为什么不自动修：差异可能来自缓存（可 rebuild），也可能来自有人直连改库（必须人看）。
// 自动修会把后者变成"系统自己把证据擦掉了"。
func (u *Usecase) ReconcileOnce(ctx context.Context) (int, int) {
	ids, err := u.lo.ListInventoryIDsWithOpenLockOrders(ctx, 100)
	if err != nil {
		slog.WarnContext(ctx, "reconcile scan failed", "err", err)
		return 0, 0
	}
	bad := 0
	for _, id := range ids {
		rep, rerr := u.ReconcileInventory(ctx, id)
		if rerr != nil {
			slog.WarnContext(ctx, "reconcile inventory error", "inventory_id", id, "err", rerr)
			continue
		}
		if !rep.OK {
			bad++
			for _, f := range rep.Findings {
				slog.ErrorContext(ctx, "reconcile mismatch", "inventory_id", id,
					"code", f.Code, "expected", f.Expected, "actual", f.Actual, "detail", f.Detail)
			}
		}
	}
	return len(ids), bad
}
