package biz

import (
	"context"
	"errors"
	"log/slog"
)

// MergeResult / RecycleResult 是运营两件套的回执（逐条给结论，不连坐）。
type SettleOutcome struct {
	LockOrderID int64
	Delta       int64
	Err         error
}

type MergeResult struct {
	InventoryID int64
	Rounds      int
	Delta       int64
	Items       []SettleOutcome
}

type RecycleOutcome struct {
	LockOrderID int64
	Settled     int64
	Released    int64
	Err         error
}

type RecycleResult struct {
	InventoryID int64
	Count       int
	Released    int64
	Items       []RecycleOutcome
}

// AddInventory 新建库存行。"建过就算了"是幂等的自然语义，比 409 更好用：
// 业务键重复时返回现有行（Created=false），不报错。
func (u *Usecase) AddInventory(ctx context.Context, in NewInventory) (Inventory, bool, error) {
	return u.inv.CreateInventory(ctx, in)
}

// BatchAddInventory 批量建行。整批一个事务，逐条给结论。
//
// 与 v1（一条多列 unnest 语句插 N 行）不同，这里是一条 SQL 一次、循环 N 次 ——
// 建库存是低频运维动作，用 N 次往返换"不写手写 SQL"是划算的；
// 真正需要批量的热点路径（落账）才用手写 unnest。
func (u *Usecase) BatchAddInventory(ctx context.Context, ins []NewInventory) ([]BatchAddOutcome, error) {
	out := make([]BatchAddOutcome, len(ins))
	if len(ins) == 0 {
		return out, nil
	}
	err := u.tx.InTx(ctx, func(ctx context.Context) error {
		for i, in := range ins {
			// 每条包一层 SAVEPOINT：PG 里一条语句报错会让整个事务 abort，
			// 不包的话"单条失败不连坐整批"就只是参数校验级别的假象 —— 一个真实的
			// SQL 错误（约束、锁超时、statement_timeout）会把后面每条都变成
			// "current transaction is aborted"，最后 commit 也失败。
			err := u.tx.InSavepoint(ctx, func(ctx context.Context) error {
				inv, created, err := u.inv.CreateInventory(ctx, in)
				if err != nil {
					out[i] = BatchAddOutcome{Err: err}
					return err // 只回滚这一条
				}
				out[i] = BatchAddOutcome{InventoryID: inv.ID, Created: created}
				return nil
			})
			if err != nil && out[i].Err == nil {
				// 这句话没记下业务错误，却仍然失败 → 基础设施级问题（savepoint 都建不出来、
				// 连接断了、事务已被杀）。这时不能继续循环：后面的每条都会失败，
				// 只是把同一个基础设施故障重复 N 次，还会让调用方以为"这批数据有问题"。
				return err
			}
		}
		return nil
	})
	return out, err
}

// BatchGetInventory 批量读，返回缺失的 id。
func (u *Usecase) BatchGetInventory(ctx context.Context, ids []int64) ([]Inventory, []int64, error) {
	if len(ids) == 0 {
		return nil, nil, nil
	}
	return u.inv.ListInventoryByIDs(ctx, ids)
}

// AdjustInventory 是人工"把库存改成多少"——唯一一个允许动 sq 的入口。
//
// 三条不能破的规则：
//  1. 只改 sq。wq/oq/lq 是记账量，改它们等于伪造"已扣未确认"与"已预锁"。
//  2. 目标值不能小于 lq：那部分额度已经划给分桶、正在卖，直接抹掉就是超卖。
//     要降到 lq 以下，先回收锁单（Recycle/Reclaim）。
//  3. 带 expected_version 时做 CAS：版本不对就报错，绝不"猜着改"。
func (u *Usecase) AdjustInventory(ctx context.Context, cmd AdjustCmd) (AdjustResult, error) {
	// 调整是"可能加货"的写操作，先把售完标记清掉（否则加货后一秒内还报售完）。
	defer u.soldout.clear(cmd.InventoryID)
	if cmd.InventoryID <= 0 {
		return AdjustResult{}, Invalid("inventory_id", "库存 id 必须为正")
	}
	if cmd.TargetSq < 0 {
		return AdjustResult{}, Invalid("target_sq", "调整后的可售量不能为负")
	}
	if cmd.Operator == "" {
		return AdjustResult{}, Invalid("operator", "必须记录操作人")
	}
	if cmd.Reason == "" {
		return AdjustResult{}, Invalid("reason", "必须记录调整原因")
	}

	var res AdjustResult
	var audit AdjustAudit
	err := u.tx.InTx(ctx, func(ctx context.Context) error {
		before, err := u.inv.LockInventoryForUpdate(ctx, cmd.InventoryID)
		if err != nil {
			return err
		}
		if cmd.ExpectedVersion != 0 && cmd.ExpectedVersion != before.Version {
			return ErrStaleVersion
		}
		// lq 是 sq 的子集：设到比 lq 还小 = 把已经划出去、正在卖的额度凭空抹掉。
		if cmd.TargetSq < before.Lq {
			return Invalid("target_sq",
				"调整后 sq 小于已划拨额度 lq，请先回收锁单再调整")
		}

		after, err := u.inv.SetSq(ctx, cmd.InventoryID, cmd.TargetSq)
		if err != nil {
			return err
		}
		// 增量由服务端算：调用方传的增量在并发下没有意义。
		delta := InventoryDelta{Sq: after.Sq - before.Sq}
		audit = AdjustAudit{InventoryID: cmd.InventoryID, Operator: cmd.Operator,
			Reason: cmd.Reason, Delta: delta, Before: before, After: after}
		if err = u.inv.InsertAdjustAudit(ctx, audit); err != nil {
			return err
		}
		res = AdjustResult{InventoryID: cmd.InventoryID, Before: before, After: after}
		return nil
	})
	if err == nil {
		// sq 被改了：桶路径的"全局剩余"快照必须重算，否则对外剩余会一直用旧值。
		u.refreshDBSnapshot(ctx, cmd.InventoryID)
	}
	return res, err
}

// Merge 按库存做一次"立即结算"：把该库存下所有生效锁单的未结算明细搬进 DB。
//
// 语义与后台结算 loop 完全一致（同一个 Settle），区别只是"现在就要"。
// 单个锁单失败不连坐：抢不到栅栏（ErrBusy）是正常现象，调用方看重试即可。
func (u *Usecase) Merge(ctx context.Context, inventoryID int64) (MergeResult, error) {
	if inventoryID <= 0 {
		return MergeResult{}, Invalid("inventory_id", "库存 id 必须为正")
	}
	ids, err := u.lo.ListActiveLockOrdersByInventory(ctx, inventoryID, maxMergeLockOrders)
	if err != nil {
		return MergeResult{}, err
	}
	res := MergeResult{InventoryID: inventoryID}
	for _, id := range ids {
		sres, serr := u.Settle(ctx, id)
		if serr != nil {
			res.Items = append(res.Items, SettleOutcome{LockOrderID: id, Err: serr})
			continue
		}
		res.Rounds++
		res.Delta += sres.Delta
		res.Items = append(res.Items, SettleOutcome{LockOrderID: id, Delta: sres.Delta})
	}
	return res, nil
}

// Recycle 按库存（或全部，inventoryID=0）扫一轮可回收的锁单并回收。
//
// 这是自动回收 loop 的 HTTP 触发器：同一个判定（静默期 + 非 hold），
// 区别只是"运维现在就要收"，而不是等 loop 的心跳。
func (u *Usecase) Recycle(ctx context.Context, inventoryID int64) (RecycleResult, error) {
	// 回收会把锁单余量还回 sq，可能让"已售完"重新有货。
	defer u.soldout.clear(inventoryID)
	ids, err := u.lo.ListReclaimable(ctx, u.quiet.Milliseconds(), maxReclaimPerRun*2)
	if err != nil {
		return RecycleResult{}, err
	}
	res := RecycleResult{InventoryID: inventoryID}
	for _, id := range ids {
		lo, ok, lerr := u.lo.GetLockOrder(ctx, id)
		if lerr != nil {
			res.Items = append(res.Items, RecycleOutcome{LockOrderID: id, Err: lerr})
			continue
		}
		if !ok {
			continue
		}
		if inventoryID != 0 && lo.InventoryID != inventoryID {
			continue
		}
		rres, rerr := u.reclaimOnce(ctx, id, false)
		if rerr != nil {
			res.Items = append(res.Items, RecycleOutcome{LockOrderID: id, Err: rerr})
			continue
		}
		if u.buckets != nil {
			if derr := u.buckets.Drop(ctx, id); derr != nil {
				slog.WarnContext(ctx, "drop buckets failed", "err", derr, "lock_order_id", id)
			}
		}
		res.Count++
		res.Released += rres.Released
		res.Items = append(res.Items, RecycleOutcome{LockOrderID: id, Settled: rres.Settled, Released: rres.Released})
	}
	return res, nil
}

var _ = errors.Is
