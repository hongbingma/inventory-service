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

// Merge 按库存做一次"立即结算"：把该库存下所有生效锁单的未结算明细搬进 DB。
//
// 语义与后台结算 loop 完全一致（同一个 Settle），区别只是"现在就要"。
// 单个锁单失败不连坐：抢不到栅栏（ErrBusy）是正常现象，调用方看重试即可。
func (u *Usecase) Merge(ctx context.Context, inventoryID int64) (MergeResult, error) {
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
	ids, err := u.lo.ListReclaimable(ctx, maxReclaimPerRun*2)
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
