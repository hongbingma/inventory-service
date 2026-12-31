package data

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"

	"github.com/hongbingma/inventory-service/internal/biz"
	"github.com/hongbingma/inventory-service/internal/data/db"
)

// -- 读 -------------------------------------------------------------------

func (d *Data) GetInventory(ctx context.Context, inventoryID int64) (biz.Inventory, error) {
	row, err := d.queries(ctx).GetInventory(ctx, inventoryID)
	if errors.Is(err, pgx.ErrNoRows) {
		return biz.Inventory{}, biz.ErrNotFound
	}
	if err != nil {
		return biz.Inventory{}, mapErr(err)
	}
	return biz.Inventory{ID: row.InventoryID, Sq: row.Sq, Wq: row.Wq, Oq: row.Oq,
		Lq: row.Lq, Version: row.Version}, nil
}

func (d *Data) GetIDByBizKey(ctx context.Context, tenantID, skuID, warehouseID int64) (int64, error) {
	id, err := d.queries(ctx).GetInventoryIDByBizKey(ctx, db.GetInventoryIDByBizKeyParams{
		TenantID: tenantID, SkuID: skuID, WarehouseID: warehouseID,
	})
	if errors.Is(err, pgx.ErrNoRows) {
		return 0, biz.ErrNotFound
	}
	if err != nil {
		return 0, mapErr(err)
	}
	return id, nil
}

func (d *Data) ListInventoryByIDs(ctx context.Context, ids []int64) ([]biz.Inventory, []int64, error) {
	if len(ids) == 0 {
		return nil, nil, nil
	}
	rows, err := d.queries(ctx).ListInventoryByIDs(ctx, ids)
	if err != nil {
		return nil, nil, mapErr(err)
	}
	found := make([]biz.Inventory, 0, len(rows))
	for _, r := range rows {
		found = append(found, biz.Inventory{ID: r.InventoryID, Sq: r.Sq, Wq: r.Wq,
			Oq: r.Oq, Lq: r.Lq, Version: r.Version})
	}
	seen := make(map[int64]struct{}, len(found))
	for _, v := range found {
		seen[v.ID] = struct{}{}
	}
	missing := make([]int64, 0, len(ids))
	for _, id := range ids {
		if _, ok := seen[id]; !ok {
			missing = append(missing, id)
		}
	}
	return found, missing, nil
}

// -- 建行 -----------------------------------------------------------------

// Create 是"插入或回读"：业务键冲突时 do nothing，再由一条读拿到现有行。
// 两步都是幂等的，所以它不需要事务（不强求 Created 与读之间的一致性 ——
// 无论哪一步命中，返回的都是那一行的事实）。
func (d *Data) CreateInventory(ctx context.Context, in biz.NewInventory) (biz.Inventory, bool, error) {
	if in.TenantID <= 0 || in.SKUID <= 0 || in.WarehouseID <= 0 || in.Sq < 0 {
		return biz.Inventory{}, false, biz.Invalid("inventory", "租户/SKU/仓必须为正，sq 不能为负")
	}
	row, err := d.queries(ctx).CreateInventory(ctx, db.CreateInventoryParams{
		TenantID: in.TenantID, SkuID: in.SKUID, WarehouseID: in.WarehouseID,
		Sq: in.Sq,
	})
	if err == nil {
		return biz.Inventory{ID: row.InventoryID, Sq: row.Sq, Wq: row.Wq, Oq: row.Oq,
			Lq: row.Lq, Version: row.Version}, true, nil
	}
	if !errors.Is(err, pgx.ErrNoRows) {
		return biz.Inventory{}, false, mapErr(err)
	}
	// 业务键已存在：返回现有行，created=false（重复提交不是错误）
	id, err := d.GetIDByBizKey(ctx, in.TenantID, in.SKUID, in.WarehouseID)
	if err != nil {
		return biz.Inventory{}, false, err
	}
	inv, err := d.GetInventory(ctx, id)
	if err != nil {
		return biz.Inventory{}, false, err
	}
	return inv, false, nil
}

// -- 写（必须在 biz 的事务里） ---------------------------------------------

func (d *Data) LockInventoryForUpdate(ctx context.Context, inventoryID int64) (biz.Inventory, error) {
	if err := mustTx(ctx); err != nil {
		return biz.Inventory{}, err
	}
	row, err := d.queries(ctx).LockInventoryForUpdate(ctx, inventoryID)
	if errors.Is(err, pgx.ErrNoRows) {
		return biz.Inventory{}, biz.ErrNotFound
	}
	if err != nil {
		return biz.Inventory{}, mapErr(err)
	}
	return biz.Inventory{ID: row.InventoryID, Sq: row.Sq, Wq: row.Wq, Oq: row.Oq,
		Lq: row.Lq, Version: row.Version}, nil
}

// SetSq 把 sq 设成绝对值。它不做任何判断 —— "不能小于 lq"与版本 CAS 在 biz 的行锁内
// 完成，因为那两条都必须在"读到的事实"上判断，不能靠这里一条 UPDATE 的 WHERE 猜。
func (d *Data) SetSq(ctx context.Context, inventoryID, targetSq int64) (biz.Inventory, error) {
	if err := mustTx(ctx); err != nil {
		return biz.Inventory{}, err
	}
	row, err := d.queries(ctx).SetInventorySq(ctx, db.SetInventorySqParams{
		InventoryID: inventoryID, TargetSq: targetSq,
	})
	if errors.Is(err, pgx.ErrNoRows) {
		return biz.Inventory{}, biz.ErrNotFound
	}
	if err != nil {
		return biz.Inventory{}, mapErr(err)
	}
	return biz.Inventory{ID: row.InventoryID, Sq: row.Sq, Wq: row.Wq, Oq: row.Oq,
		Lq: row.Lq, Version: row.Version}, nil
}

// SetSqCAS 是加货专用的一条 UPDATE：带版本条件，不碰 lq/wq/oq。
func (d *Data) SetSqCAS(ctx context.Context, inventoryID, targetSq, expectedVersion int64) (biz.Inventory, error) {
	row, err := d.queries(ctx).SetInventorySqCAS(ctx, db.SetInventorySqCASParams{
		InventoryID: inventoryID, TargetSq: targetSq, ExpectedVersion: expectedVersion,
	})
	if errors.Is(err, pgx.ErrNoRows) {
		// 0 行只有两种可能：id 不存在，或者版本被人改过。调用方在调之前刚读过这行，
		// 所以这里统一按"版本过期"返回，让调用方重读再改。
		return biz.Inventory{}, biz.ErrStaleVersion
	}
	if err != nil {
		return biz.Inventory{}, mapErr(err)
	}
	return biz.Inventory{ID: row.InventoryID, Sq: row.Sq, Wq: row.Wq, Oq: row.Oq,
		Lq: row.Lq, Version: row.Version}, nil
}

// SetSqClearLq 是编辑库存的收尾：sq 设成绝对值、lq 归零。
// 判断"能不能归零"由 biz 保证（它已经把该库存下所有未终态锁单收口了）。
func (d *Data) SetSqClearLq(ctx context.Context, inventoryID, targetSq int64) (biz.Inventory, error) {
	if err := mustTx(ctx); err != nil {
		return biz.Inventory{}, err
	}
	row, err := d.queries(ctx).SetInventorySqClearLq(ctx, db.SetInventorySqClearLqParams{
		InventoryID: inventoryID, TargetSq: targetSq,
	})
	if errors.Is(err, pgx.ErrNoRows) {
		return biz.Inventory{}, biz.ErrNotFound
	}
	if err != nil {
		return biz.Inventory{}, mapErr(err)
	}
	return biz.Inventory{ID: row.InventoryID, Sq: row.Sq, Wq: row.Wq, Oq: row.Oq,
		Lq: row.Lq, Version: row.Version}, nil
}

// DeductToWQ 是条件更新：不足则 0 行，不做"先读后判"（那是 TOCTOU，热点上必然多卖）。
func (d *Data) DeductToWQ(ctx context.Context, inventoryID, quantity int64) (int64, int64, error) {
	if err := mustTx(ctx); err != nil {
		return 0, 0, err
	}
	row, err := d.queries(ctx).DeductInventoryToWQ(ctx, db.DeductInventoryToWQParams{
		InventoryID: inventoryID, Quantity: quantity,
	})
	if errors.Is(err, pgx.ErrNoRows) {
		return 0, 0, d.judgeNoRows(ctx, inventoryID)
	}
	if err != nil {
		return 0, 0, mapErr(err)
	}
	return row.Sq, row.Lq, nil
}

func (d *Data) ConfirmWQToOQ(ctx context.Context, inventoryID, quantity int64) error {
	if err := mustTx(ctx); err != nil {
		return err
	}
	_, err := d.queries(ctx).ConfirmInventoryWQToOQ(ctx, db.ConfirmInventoryWQToOQParams{
		InventoryID: inventoryID, Quantity: quantity,
	})
	if errors.Is(err, pgx.ErrNoRows) {
		// wq 不够减：账已乱，必须报错而不是写负库存
		return biz.ErrInvariant
	}
	return mapErr(err)
}

func (d *Data) RollbackFromWQ(ctx context.Context, inventoryID, quantity int64) error {
	if err := mustTx(ctx); err != nil {
		return err
	}
	_, err := d.queries(ctx).RollbackInventoryFromWQ(ctx, db.RollbackInventoryFromWQParams{
		InventoryID: inventoryID, Quantity: quantity,
	})
	if errors.Is(err, pgx.ErrNoRows) {
		return biz.ErrInvariant
	}
	return mapErr(err)
}

func (d *Data) RollbackFromOQ(ctx context.Context, inventoryID, quantity int64) error {
	if err := mustTx(ctx); err != nil {
		return err
	}
	_, err := d.queries(ctx).RollbackInventoryFromOQ(ctx, db.RollbackInventoryFromOQParams{
		InventoryID: inventoryID, Quantity: quantity,
	})
	if errors.Is(err, pgx.ErrNoRows) {
		return biz.ErrInvariant
	}
	return mapErr(err)
}

func (d *Data) LockCredit(ctx context.Context, inventoryID, quantity int64) (int64, int64, error) {
	if err := mustTx(ctx); err != nil {
		return 0, 0, err
	}
	row, err := d.queries(ctx).LockInventoryCredit(ctx, db.LockInventoryCreditParams{
		InventoryID: inventoryID, Quantity: quantity,
	})
	if errors.Is(err, pgx.ErrNoRows) {
		return 0, 0, d.judgeNoRows(ctx, inventoryID)
	}
	if err != nil {
		return 0, 0, mapErr(err)
	}
	return row.Sq, row.Lq, nil
}

func (d *Data) ReleaseCredit(ctx context.Context, inventoryID, quantity int64) error {
	if err := mustTx(ctx); err != nil {
		return err
	}
	n, err := d.queries(ctx).ReleaseInventoryCredit(ctx, db.ReleaseInventoryCreditParams{
		InventoryID: inventoryID, Quantity: quantity,
	})
	if err != nil {
		return mapErr(err)
	}
	if n == 0 {
		// lq < released：有别的路径动了 lq，账已经乱，必须人工介入
		return biz.ErrInvariant
	}
	return nil
}

func (d *Data) SettleInventory(ctx context.Context, inventoryID, delta int64) (int64, error) {
	if err := mustTx(ctx); err != nil {
		return 0, err
	}
	lq, err := d.queries(ctx).SettleInventory(ctx, db.SettleInventoryParams{
		InventoryID: inventoryID, Delta: delta,
	})
	if errors.Is(err, pgx.ErrNoRows) {
		// delta > lq 或 delta > sq：明细里的量超过了划拨额度，账已经乱
		return 0, biz.ErrInvariant
	}
	if err != nil {
		return 0, mapErr(err)
	}
	return lq, nil
}

func (d *Data) InventoryCredit(ctx context.Context, inventoryID int64) (int64, error) {
	lq, err := d.queries(ctx).GetInventoryCredit(ctx, inventoryID)
	if errors.Is(err, pgx.ErrNoRows) {
		return 0, biz.ErrNotFound
	}
	if err != nil {
		return 0, mapErr(err)
	}
	return lq, nil
}

// judgeNoRows 分辨"条件更新 0 行"的两种原因：库存不存在，还是额度不够。
// 只读一次、不取锁 —— 它只用来决定错误码，不参与任何决策。
func (d *Data) judgeNoRows(ctx context.Context, inventoryID int64) error {
	_, err := d.GetInventory(ctx, inventoryID)
	if errors.Is(err, biz.ErrNotFound) {
		return biz.ErrNotFound
	}
	if err != nil {
		return err
	}
	return biz.ErrInsufficientStock
}

// InsertAdjustAudit 落审计。它必须和"改 sq"在同一个事务里，
// 否则会出现"账改了但没有审计"的窗口。
func (d *Data) InsertAdjustAudit(ctx context.Context, a biz.AdjustAudit) error {
	if err := mustTx(ctx); err != nil {
		return err
	}
	return mapErr(d.queries(ctx).InsertAdjustAudit(ctx, db.InsertAdjustAuditParams{
		InventoryID: a.InventoryID, Operator: a.Operator, Reason: a.Reason,
		SqDelta: a.Delta.Sq, WqDelta: a.Delta.Wq, OqDelta: a.Delta.Oq, LqDelta: a.Delta.Lq,
		SqBefore: a.Before.Sq, WqBefore: a.Before.Wq, OqBefore: a.Before.Oq, LqBefore: a.Before.Lq,
		SqAfter: a.After.Sq, WqAfter: a.After.Wq, OqAfter: a.After.Oq, LqAfter: a.After.Lq,
	}))
}
