package data

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/hongbingma/inventory-service/internal/biz"
	"github.com/hongbingma/inventory-service/internal/data/db"
)

func toDeduction(
	requestNo string, inventoryID int64, orderNo string, quantity int64, state int16, path int16,
	lockOrderID int64, remainingAfter int64, createdAt time.Time,
) biz.Deduction {
	return biz.Deduction{
		RequestNo: requestNo, InventoryID: inventoryID, OrderNo: orderNo, Quantity: quantity,
		State: biz.State(state), Path: biz.Path(path), LockOrderID: lockOrderID,
		RemainingAfter: remainingAfter, CreatedAt: createdAt,
	}
}

func (d *Data) GetDeduction(ctx context.Context, requestNo string) (biz.Deduction, bool, error) {
	row, err := d.queries(ctx).GetDeduction(ctx, requestNo)
	if errors.Is(err, pgx.ErrNoRows) {
		return biz.Deduction{}, false, nil
	}
	if err != nil {
		return biz.Deduction{}, false, mapErr(err)
	}
	return toDeduction(row.RequestNo, row.InventoryID, row.OrderNo, row.Quantity, row.State,
		row.Path, row.LockOrderID, row.RemainingAfter, row.CreatedAt), true, nil
}

func (d *Data) InsertDeduction(ctx context.Context, x biz.Deduction) error {
	if err := mustTx(ctx); err != nil {
		return err
	}
	return mapErr(d.queries(ctx).InsertDeduction(ctx, db.InsertDeductionParams{
		RequestNo: x.RequestNo, InventoryID: x.InventoryID, OrderNo: x.OrderNo,
		Quantity: x.Quantity, Path: int16(x.Path), LockOrderID: nullInt8(x.LockOrderID),
	}))
}

// InsertGated 的返回值是"这条是我插进去的吗"：
// false 表示 gate 拦住了（终态锁单）或幂等键已存在 —— 两者在 SQL 返回值上不可区分，
// 需要调用方再读一次单据来分辨（罕见路径，不在热点上）。
func (d *Data) InsertGated(ctx context.Context, x biz.Deduction) (bool, error) {
	if err := mustTx(ctx); err != nil {
		return false, err
	}
	_, err := d.queries(ctx).InsertDeductionGated(ctx, db.InsertDeductionGatedParams{
		RequestNo: x.RequestNo, InventoryID: x.InventoryID, OrderNo: x.OrderNo,
		Quantity: x.Quantity, LockOrderID: &x.LockOrderID, RemainingAfter: x.RemainingAfter,
	})
	if errors.Is(err, pgx.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, mapErr(err)
	}
	return true, nil
}

func (d *Data) SetDeductionRemaining(ctx context.Context, requestNo string, remaining int64) error {
	if err := mustTx(ctx); err != nil {
		return err
	}
	return mapErr(d.queries(ctx).SetDeductionRemaining(ctx, db.SetDeductionRemainingParams{
		RequestNo: requestNo, RemainingAfter: remaining,
	}))
}

func (d *Data) LockDeductionForUpdate(ctx context.Context, requestNo string) (biz.Deduction, error) {
	if err := mustTx(ctx); err != nil {
		return biz.Deduction{}, err
	}
	row, err := d.queries(ctx).LockDeductionForUpdate(ctx, requestNo)
	if errors.Is(err, pgx.ErrNoRows) {
		return biz.Deduction{}, biz.ErrNotFound
	}
	if err != nil {
		return biz.Deduction{}, mapErr(err)
	}
	return toDeduction(row.RequestNo, row.InventoryID, row.OrderNo, row.Quantity, row.State,
		row.Path, row.LockOrderID, row.RemainingAfter, row.CreatedAt), nil
}

func (d *Data) SetDeductionConfirmed(ctx context.Context, requestNo string) error {
	if err := mustTx(ctx); err != nil {
		return err
	}
	return mapErr(d.queries(ctx).SetDeductionConfirmed(ctx, requestNo))
}

func (d *Data) SetDeductionRolledBack(ctx context.Context, requestNo string) error {
	if err := mustTx(ctx); err != nil {
		return err
	}
	return mapErr(d.queries(ctx).SetDeductionRolledBack(ctx, requestNo))
}

func (d *Data) InsertDetail(ctx context.Context, requestNo string, lockOrderID, inventoryID, quantity int64) error {
	if err := mustTx(ctx); err != nil {
		return err
	}
	return mapErr(d.queries(ctx).InsertDeductionDetail(ctx, db.InsertDeductionDetailParams{
		RequestNo: requestNo, LockOrderID: lockOrderID, InventoryID: inventoryID, Quantity: quantity,
	}))
}

func (d *Data) SumUnsettled(ctx context.Context, lockOrderID, afterDetailID int64) (int64, int64, error) {
	after := afterDetailID
	row, err := d.queries(ctx).SumUnsettledDetails(ctx, db.SumUnsettledDetailsParams{
		LockOrderID: lockOrderID, DetailID: &after,
	})
	if err != nil {
		return 0, 0, mapErr(err)
	}
	return row.Delta, row.MaxDetailID, nil
}

func (d *Data) SumDetailsByLockOrder(ctx context.Context, lockOrderID int64) (int64, error) {
	total, err := d.queries(ctx).SumDetailsByLockOrder(ctx, lockOrderID)
	if err != nil {
		return 0, mapErr(err)
	}
	return total, nil
}

func (d *Data) LockOrderStatusForShare(ctx context.Context, lockOrderID int64) (biz.Status, error) {
	if err := mustTx(ctx); err != nil {
		return 0, err
	}
	st, err := d.queries(ctx).GetLockOrderStatusForShare(ctx, lockOrderID)
	if errors.Is(err, pgx.ErrNoRows) {
		return 0, biz.ErrNotFound
	}
	if err != nil {
		return 0, mapErr(err)
	}
	return biz.Status(st), nil
}

// ReadMany 把若干单据一次读回来（批量落账里判断"哪些是重放"用）。
func (d *Data) ReadDeductions(ctx context.Context, requestNos []string) ([]biz.Deduction, error) {
	if len(requestNos) == 0 {
		return nil, nil
	}
	rows, err := d.queries(ctx).ReadDeductionsBatch(ctx, requestNos)
	if err != nil {
		return nil, mapErr(err)
	}
	out := make([]biz.Deduction, 0, len(rows))
	for _, r := range rows {
		out = append(out, toDeduction(r.RequestNo, r.InventoryID, r.OrderNo, r.Quantity,
			r.State, r.Path, r.LockOrderID, r.RemainingAfter, r.CreatedAt))
	}
	return out, nil
}

func nullInt8(v int64) *int64 {
	if v == 0 {
		return nil
	}
	return &v
}
