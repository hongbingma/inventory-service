package data

import (
	"context"

	"github.com/hongbingma/inventory-service/internal/biz"
)

// 批量落账：一次事务插 N 行单据 / 明细。
//
// 这三条是本项目里**唯一**不进 sqlc 的 SQL：sqlc 的 postgres 解析器只支持单参数
// unnest，多列 unnest 会被判成 "function unnest(unknown, ...) does not exist"。
// 取舍见 docs/ADR-0002：宁可留三条手写语句，也不把整条热点路径退回手写。
//
// 语义仍然是"一条语句一个动作"：幂等由 on conflict 保证，
// RETURNING 只回真正新插进去的那些 —— 这就是"批里哪几条是我写的"。
const insertDeductionBatch = `
insert into inventory_deduction
    (request_no, inventory_id, order_no, quantity, state, path, lock_order_id, remaining_after)
select r, i, o, q, 1, 1, l, ra
  from unnest($1::text[], $2::bigint[], $3::text[], $4::bigint[], $5::bigint[], $6::bigint[])
       as t(r, i, o, q, l, ra)
on conflict (request_no) do nothing
returning request_no`

// 明细批量插入。N 行明细对同一个 lock_order 只取一次 FOR KEY SHARE（外键加锁），
// 比 N 次单条插入省 N-1 次锁操作 —— 这是批量真正的收益，不是省 RTT。
const insertDetailBatch = `
insert into inventory_deduction_detail (request_no, lock_order_id, inventory_id, quantity)
select r, l, i, q
  from unnest($1::text[], $2::bigint[], $3::bigint[], $4::bigint[]) as t(r, l, i, q)`

func (d *Data) InsertDeductionBatch(ctx context.Context, cmds []biz.BatchDeductCmd) ([]string, error) {
	if err := mustTx(ctx); err != nil {
		return nil, err
	}
	tx, ok := TxFromContext(ctx)
	if !ok {
		return nil, biz.ErrInvariant
	}
	n := len(cmds)
	reqNos := make([]string, n)
	invIDs := make([]int64, n)
	orderNos := make([]string, n)
	qtys := make([]int64, n)
	lockIDs := make([]int64, n)
	remainings := make([]int64, n)
	for i, c := range cmds {
		reqNos[i], invIDs[i], orderNos[i] = c.RequestNo, c.InventoryID, c.OrderNo
		qtys[i], lockIDs[i], remainings[i] = c.Quantity, c.LockOrderID, c.RemainingAfter
	}

	rows, err := tx.Query(ctx, insertDeductionBatch, reqNos, invIDs, orderNos, qtys, lockIDs, remainings)
	if err != nil {
		return nil, mapErr(err)
	}
	defer rows.Close()
	inserted := make([]string, 0, n)
	for rows.Next() {
		var r string
		if err = rows.Scan(&r); err != nil {
			return nil, mapErr(err)
		}
		inserted = append(inserted, r)
	}
	return inserted, mapErr(rows.Err())
}

func (d *Data) InsertDetailBatch(ctx context.Context, cmds []biz.BatchDeductCmd) error {
	if err := mustTx(ctx); err != nil {
		return err
	}
	tx, ok := TxFromContext(ctx)
	if !ok {
		return biz.ErrInvariant
	}
	n := len(cmds)
	reqNos := make([]string, n)
	lockIDs := make([]int64, n)
	invIDs := make([]int64, n)
	qtys := make([]int64, n)
	for i, c := range cmds {
		reqNos[i], lockIDs[i], invIDs[i], qtys[i] = c.RequestNo, c.LockOrderID, c.InventoryID, c.Quantity
	}
	_, err := tx.Exec(ctx, insertDetailBatch, reqNos, lockIDs, invIDs, qtys)
	return mapErr(err)
}
