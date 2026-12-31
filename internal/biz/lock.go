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

// SettleOnce 跑一轮结算，返回本轮成功结算的锁单数与搬账总量。
func (u *Usecase) SettleOnce(ctx context.Context) (rounds int, delta int64) {
	ids, err := u.lo.ListActiveLockOrders(ctx, maxSettlePerRun)
	if err != nil {
		slog.WarnContext(ctx, "list active lock orders failed", "err", err)
		return 0, 0
	}
	for _, id := range ids {
		sctx, cancel := context.WithTimeout(ctx, settleTimeout)
		res, serr := u.Settle(sctx, id)
		cancel()
		if serr != nil {
			if errors.Is(serr, ErrBusy) {
				continue // 这轮抢不到栅栏，下轮再来，是正常现象
			}
			slog.WarnContext(ctx, "settle failed", "err", serr, "lock_order_id", id)
			continue
		}
		if res.Delta > 0 {
			rounds++
			delta += res.Delta
		}
	}
	return rounds, delta
}
