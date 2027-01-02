package data

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/hongbingma/inventory-service/internal/biz"
	"github.com/hongbingma/inventory-service/internal/data/db"
)

func (d *Data) CreateLockOrder(ctx context.Context, requestNo string, inventoryID, quantity int64, bucketCount int32, bucketSize int64) (int64, error) {
	if err := mustTx(ctx); err != nil {
		return 0, err
	}
	id, err := d.queries(ctx).CreateLockOrder(ctx, db.CreateLockOrderParams{
		RequestNo: requestNo, InventoryID: inventoryID, LockQuantity: quantity,
		BucketCount: bucketCount, BucketSize: bucketSize,
	})
	if err != nil {
		return 0, mapErr(err)
	}
	return id, nil
}

func (d *Data) GetLockOrder(ctx context.Context, lockOrderID int64) (biz.LockOrder, bool, error) {
	row, err := d.queries(ctx).GetLockOrder(ctx, lockOrderID)
	if errors.Is(err, pgx.ErrNoRows) {
		return biz.LockOrder{}, false, nil
	}
	if err != nil {
		return biz.LockOrder{}, false, mapErr(err)
	}
	return biz.LockOrder{
		ID: row.LockOrderID, InventoryID: row.InventoryID, RequestNo: row.RequestNo,
		LockQuantity: row.LockQuantity, BucketCount: row.BucketCount, BucketSize: row.BucketSize,
		Status: biz.Status(row.Status), SettledQuantity: row.SettledQuantity,
		SettledDetailID: row.SettledDetailID, ReleasedQuantity: row.ReleasedQuantity,
		CarriedQuantity: row.CarriedQuantity, ToppedUpQuantity: row.ToppedUpQuantity,
		HoldForHandoff: row.HoldForHandoff,
	}, true, nil
}

func (d *Data) GetLockOrderByRequestNo(ctx context.Context, requestNo string) (biz.LockOrder, bool, error) {
	row, err := d.queries(ctx).GetLockOrderByRequestNo(ctx, requestNo)
	if errors.Is(err, pgx.ErrNoRows) {
		return biz.LockOrder{}, false, nil
	}
	if err != nil {
		return biz.LockOrder{}, false, mapErr(err)
	}
	return biz.LockOrder{
		ID: row.LockOrderID, InventoryID: row.InventoryID, RequestNo: row.RequestNo,
		LockQuantity: row.LockQuantity, BucketCount: row.BucketCount, BucketSize: row.BucketSize,
		Status: biz.Status(row.Status), SettledQuantity: row.SettledQuantity,
		SettledDetailID: row.SettledDetailID, ReleasedQuantity: row.ReleasedQuantity,
		CarriedQuantity: row.CarriedQuantity, ToppedUpQuantity: row.ToppedUpQuantity,
		HoldForHandoff: row.HoldForHandoff,
	}, true, nil
}

func (d *Data) GetActiveLockOrder(ctx context.Context, inventoryID int64) (biz.LockOrder, bool, error) {
	row, err := d.queries(ctx).GetActiveLockOrder(ctx, inventoryID)
	if errors.Is(err, pgx.ErrNoRows) {
		return biz.LockOrder{}, false, nil
	}
	if err != nil {
		return biz.LockOrder{}, false, mapErr(err)
	}
	return biz.LockOrder{
		ID: row.LockOrderID, InventoryID: row.InventoryID, RequestNo: row.RequestNo,
		LockQuantity: row.LockQuantity, BucketCount: row.BucketCount, BucketSize: row.BucketSize,
		Status: biz.Status(row.Status), SettledQuantity: row.SettledQuantity,
		SettledDetailID: row.SettledDetailID, ReleasedQuantity: row.ReleasedQuantity,
		CarriedQuantity: row.CarriedQuantity, ToppedUpQuantity: row.ToppedUpQuantity,
		HoldForHandoff: row.HoldForHandoff,
	}, true, nil
}

// ListActiveLockOrders 按 id 顺序取"游标之后"的一批活跃锁单（结算循环用）。
//
// afterID 由调用方的进程内游标给出，0 表示从表头开始。limit 上限 500：
// 一批太大时单轮就会吃掉整个心跳间隔，反而让游标推进变慢。
func (d *Data) ListActiveLockOrders(ctx context.Context, afterID int64, limit int32) ([]int64, error) {
	if limit <= 0 || limit > 500 {
		limit = 100
	}
	if afterID < 0 {
		afterID = 0
	}
	ids, err := d.queries(ctx).ListActiveLockOrders(ctx, db.ListActiveLockOrdersParams{
		AfterID: afterID, Batch: limit,
	})
	if err != nil {
		return nil, mapErr(err)
	}
	return ids, nil
}

func (d *Data) ListActiveLockOrdersByInventory(ctx context.Context, inventoryID int64, limit int32) ([]int64, error) {
	if limit <= 0 || limit > 500 {
		limit = 100
	}
	ids, err := d.queries(ctx).ListActiveLockOrdersByInventory(ctx, db.ListActiveLockOrdersByInventoryParams{
		InventoryID: inventoryID, Limit: limit,
	})
	if err != nil {
		return nil, mapErr(err)
	}
	return ids, nil
}

func (d *Data) ListOpenLockOrdersByInventory(ctx context.Context, inventoryID int64, limit int32) ([]int64, error) {
	if limit <= 0 || limit > 500 {
		limit = 100
	}
	ids, err := d.queries(ctx).ListOpenLockOrdersByInventory(ctx, db.ListOpenLockOrdersByInventoryParams{
		InventoryID: inventoryID, Limit: limit,
	})
	if err != nil {
		return nil, mapErr(err)
	}
	return ids, nil
}

func (d *Data) TryIntentLock(ctx context.Context, lockOrderID int64) (bool, error) {
	if err := mustTx(ctx); err != nil {
		return false, err
	}
	ok, err := d.queries(ctx).TryLockOrderIntent(ctx, lockOrderID)
	if err != nil {
		return false, mapErr(err)
	}
	return ok, nil
}

func (d *Data) LockLockOrderForUpdate(ctx context.Context, lockOrderID int64) (biz.LockOrder, error) {
	if err := mustTx(ctx); err != nil {
		return biz.LockOrder{}, err
	}
	row, err := d.queries(ctx).LockLockOrderForUpdate(ctx, lockOrderID)
	if errors.Is(err, pgx.ErrNoRows) {
		return biz.LockOrder{}, biz.ErrNotFound
	}
	if err != nil {
		return biz.LockOrder{}, mapErr(err)
	}
	return biz.LockOrder{
		ID: row.LockOrderID, InventoryID: row.InventoryID, RequestNo: row.RequestNo,
		LockQuantity: row.LockQuantity, BucketCount: row.BucketCount, BucketSize: row.BucketSize,
		Status: biz.Status(row.Status), SettledQuantity: row.SettledQuantity,
		SettledDetailID: row.SettledDetailID, ReleasedQuantity: row.ReleasedQuantity,
		CarriedQuantity: row.CarriedQuantity, ToppedUpQuantity: row.ToppedUpQuantity,
		HoldForHandoff: row.HoldForHandoff,
	}, nil
}

// LockLockOrderForClosure 的 ready 用**数据库时间**算：客户端时钟与库有时差时，
// Go 侧算的静默期会错，而这种错只在跨机房才暴露。
func (d *Data) LockLockOrderForClosure(ctx context.Context, lockOrderID, quietMillis int64) (biz.LockOrder, error) {
	if err := mustTx(ctx); err != nil {
		return biz.LockOrder{}, err
	}
	row, err := d.queries(ctx).LockLockOrderForClosure(ctx, db.LockLockOrderForClosureParams{
		LockOrderID: lockOrderID, Column2: quietMillis,
	})
	if errors.Is(err, pgx.ErrNoRows) {
		return biz.LockOrder{}, biz.ErrNotFound
	}
	if err != nil {
		return biz.LockOrder{}, mapErr(err)
	}
	return biz.LockOrder{
		ID: row.LockOrderID, InventoryID: row.InventoryID, RequestNo: row.RequestNo,
		LockQuantity: row.LockQuantity, BucketCount: row.BucketCount, BucketSize: row.BucketSize,
		Status: biz.Status(row.Status), SettledQuantity: row.SettledQuantity,
		SettledDetailID: row.SettledDetailID, ReleasedQuantity: row.ReleasedQuantity,
		CarriedQuantity: row.CarriedQuantity, ToppedUpQuantity: row.ToppedUpQuantity,
		HoldForHandoff: row.HoldForHandoff,
		Ready:          row.Ready.Bool,
		ReadyIn:        time.Duration(row.ReadyInSeconds) * time.Second,
	}, nil
}

// CloseOrder 把 1 -> 0。0 行时说明"本来就关着/已回收"，回读一次当前状态，
// 第二个返回值告诉 biz 这是重放（幂等，不报错）。
func (d *Data) CloseLockOrder(ctx context.Context, lockOrderID int64, holdForHandoff bool) (biz.LockOrder, bool, error) {
	if err := mustTx(ctx); err != nil {
		return biz.LockOrder{}, false, err
	}
	row, err := d.queries(ctx).CloseLockOrder(ctx, db.CloseLockOrderParams{
		LockOrderID: lockOrderID, HoldForHandoff: holdForHandoff,
	})
	if err == nil {
		return biz.LockOrder{
			ID: lockOrderID, Status: biz.StatusClosed, LockQuantity: row.LockQuantity,
			SettledQuantity: row.SettledQuantity, HoldForHandoff: holdForHandoff,
		}, false, nil
	}
	if !errors.Is(err, pgx.ErrNoRows) {
		return biz.LockOrder{}, false, mapErr(err)
	}
	lo, ok, err := d.GetLockOrder(ctx, lockOrderID)
	if err != nil {
		return biz.LockOrder{}, false, err
	}
	if !ok {
		return biz.LockOrder{}, false, biz.ErrNotFound
	}
	return lo, true, nil
}

// AddLockQuantity 就地补充额度。0 行不是错误：说明 status 已经不是 active，
// 或者别的实例已经用另一个基准补过了（CAS 单飞失败），由 biz 决定放弃本轮还是重读。
func (d *Data) AddLockQuantity(ctx context.Context, lockOrderID, delta, expectLockQuantity int64) (int64, int64, bool, error) {
	if err := mustTx(ctx); err != nil {
		return 0, 0, false, err
	}
	row, err := d.queries(ctx).AddLockQuantity(ctx, db.AddLockQuantityParams{
		Delta: delta, LockOrderID: lockOrderID, ExpectLockQuantity: expectLockQuantity,
	})
	if errors.Is(err, pgx.ErrNoRows) {
		return 0, 0, false, nil
	}
	if err != nil {
		return 0, 0, false, mapErr(err)
	}
	return row.LockQuantity, row.ToppedUpQuantity, true, nil
}

func (d *Data) AdvanceWatermark(ctx context.Context, lockOrderID, delta, maxDetailID int64) error {
	if err := mustTx(ctx); err != nil {
		return err
	}
	return mapErr(d.queries(ctx).AdvanceSettleWatermark(ctx, db.AdvanceSettleWatermarkParams{
		LockOrderID: lockOrderID, SettledQuantity: delta, SettledDetailID: maxDetailID,
	}))
}

func (d *Data) FinalizeReclaim(ctx context.Context, lockOrderID, released, settled int64) error {
	if err := mustTx(ctx); err != nil {
		return err
	}
	return mapErr(d.queries(ctx).FinalizeReclaim(ctx, db.FinalizeReclaimParams{
		LockOrderID: lockOrderID, ReleasedQuantity: released, SettledQuantity: settled,
	}))
}

func (d *Data) FinalizeHandoff(ctx context.Context, lockOrderID, carried, settled int64) error {
	if err := mustTx(ctx); err != nil {
		return err
	}
	return mapErr(d.queries(ctx).FinalizeHandoff(ctx, db.FinalizeHandoffParams{
		LockOrderID: lockOrderID, CarriedQuantity: carried, SettledQuantity: settled,
	}))
}

// ListReclaimable 只回答"有哪些单子想收"，不回答"现在能不能收"（ADR-0015）：
// 能不能收由 biz 看 Redis 在途计数决定，读不出来才退回静默期兜底。
func (d *Data) ListReclaimable(ctx context.Context, limit int32) ([]int64, error) {
	if limit <= 0 {
		limit = 50
	}
	ids, err := d.queries(ctx).ListReclaimableLockOrders(ctx, limit)
	if err != nil {
		return nil, mapErr(err)
	}
	return ids, nil
}

func (d *Data) ListInventoryIDsWithOpenLockOrders(ctx context.Context, limit int32) ([]int64, error) {
	if limit <= 0 {
		limit = 100
	}
	ids, err := d.queries(ctx).ListInventoryIDsWithOpenLockOrders(ctx, limit)
	if err != nil {
		return nil, mapErr(err)
	}
	return ids, nil
}

func (d *Data) SumOpenCredit(ctx context.Context, inventoryID int64) (int64, error) {
	expected, err := d.queries(ctx).SumOpenLockCredit(ctx, inventoryID)
	if err != nil {
		return 0, mapErr(err)
	}
	return expected, nil
}
