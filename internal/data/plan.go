package data

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"

	"github.com/hongbingma/inventory-service/internal/biz"
	"github.com/hongbingma/inventory-service/internal/data/db"
)

func toPlan(row db.CreatePlanRow) biz.LockPlan { return planOf(row) }

// planOf 把生成结构体的可空列收敛成零值，避免 biz 到处处理 nil。
func planOf(row db.CreatePlanRow) biz.LockPlan {
	p := biz.LockPlan{
		PlanID: row.PlanID, InventoryID: row.InventoryID, LockQuantity: row.LockQuantity,
		BucketSize: row.BucketSize, IntervalSeconds: row.IntervalSeconds, Enabled: row.Enabled,
		NextRunAt: row.NextRunAt, LastError: row.LastError.String,
	}
	if row.LastRunAt != nil {
		p.LastRunAt = *row.LastRunAt
	}
	if row.LastLockOrderID != nil {
		p.LastLockOrderID = *row.LastLockOrderID
	}
	return p
}

func (d *Data) CreatePlan(ctx context.Context, inventoryID, quantity, bucketSize int64, intervalSeconds int32) (biz.LockPlan, error) {
	row, err := d.queries(ctx).CreatePlan(ctx, db.CreatePlanParams{
		InventoryID: inventoryID, LockQuantity: quantity, BucketSize: bucketSize,
		IntervalSeconds: intervalSeconds, Enabled: true,
	})
	if err != nil {
		return biz.LockPlan{}, mapErr(err)
	}
	return planOf(row), nil
}

// ListPlans 按 plan_id 升序取一页（keyset 分页）：after=0 表示首页。
//
// 页大小上限（500）与默认值（100）都归 biz/proto 管，这里不再兜 —— 同一个上界写两处
// 就是第二处真相，改一处忘一处时两边会打架。
func (d *Data) ListPlans(ctx context.Context, after int64, limit int32) ([]biz.LockPlan, error) {
	if limit <= 0 {
		limit = 1 // 只有下界兜底：limit 0 在 PG 里是"返回 0 行"，语义容易误判
	}
	rows, err := d.queries(ctx).ListPlans(ctx, db.ListPlansParams{PlanID: after, Limit: limit})
	if err != nil {
		return nil, mapErr(err)
	}
	out := make([]biz.LockPlan, 0, len(rows))
	for _, r := range rows {
		p := biz.LockPlan{
			PlanID: r.PlanID, InventoryID: r.InventoryID, LockQuantity: r.LockQuantity,
			BucketSize: r.BucketSize, IntervalSeconds: r.IntervalSeconds, Enabled: r.Enabled,
			NextRunAt: r.NextRunAt, LastError: r.LastError.String,
		}
		if r.LastRunAt != nil {
			p.LastRunAt = *r.LastRunAt
		}
		if r.LastLockOrderID != nil {
			p.LastLockOrderID = *r.LastLockOrderID
		}
		out = append(out, p)
	}
	return out, nil
}

// ClaimDuePlans 的"前移 next_run_at"与"选中"在同一条语句里完成：
// 如果先 select for update、再回 Go 算时间、再 update，事务提交前崩溃会让这轮
// 既没执行、也永远到点；而 next_run_at 正是幂等键的来源，必须和认领原子。
func (d *Data) ClaimDuePlans(ctx context.Context, limit int32) ([]biz.DuePlan, error) {
	if limit <= 0 || limit > 100 {
		limit = 20
	}
	rows, err := d.queries(ctx).ClaimDuePlans(ctx, limit)
	if err != nil {
		return nil, mapErr(err)
	}
	out := make([]biz.DuePlan, 0, len(rows))
	for _, r := range rows {
		p := biz.LockPlan{
			PlanID: r.PlanID, InventoryID: r.InventoryID, LockQuantity: r.LockQuantity,
			BucketSize: r.BucketSize, IntervalSeconds: r.IntervalSeconds, Enabled: r.Enabled,
			NextRunAt: r.NextRunAt, LastError: r.LastError.String,
		}
		if r.LastRunAt != nil {
			p.LastRunAt = *r.LastRunAt
		}
		if r.LastLockOrderID != nil {
			p.LastLockOrderID = *r.LastLockOrderID
		}
		out = append(out, biz.DuePlan{LockPlan: p, ScheduledAt: r.ScheduledAt})
	}
	return out, nil
}

func (d *Data) MarkPlanRun(ctx context.Context, planID, lockOrderID int64, errText string) error {
	err := d.queries(ctx).MarkPlanRun(ctx, db.MarkPlanRunParams{
		PlanID: planID, LastLockOrderID: nullInt8(lockOrderID), Column3: errText,
	})
	return mapErr(err)
}

var _ = errors.Is
var _ = pgx.ErrNoRows
var _ = toPlan
