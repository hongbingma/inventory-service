package service

import (
	"context"
	"time"

	v1 "github.com/hongbingma/inventory-service/api/inventory/v1"
	"github.com/hongbingma/inventory-service/internal/biz"
)

// 阶段 5 的四个运营接口：仍然不要求 x-request-no。
// 对账是只读的（天然幂等）；建排期没有"同一笔业务"的概念，重试会多建一条计划 ——
// 这不是幂等键能救的，只能由调用方先在 List 里看有没有。

func toProtoFindings(fs []biz.Finding) []*v1.ReconcileFinding {
	if len(fs) == 0 {
		return nil
	}
	out := make([]*v1.ReconcileFinding, 0, len(fs))
	for _, f := range fs {
		out = append(out, &v1.ReconcileFinding{
			Code: f.Code, Detail: f.Detail, Expected: f.Expected, Actual: f.Actual,
		})
	}
	return out
}

func (s *Service) ReconcileLockOrder(ctx context.Context, in *v1.ReconcileLockOrderRequest) (*v1.ReconcileLockOrderReply, error) {
	if err := requireID(in.LockOrderId, "lock_order_id"); err != nil {
		return nil, mapError(err)
	}
	rep, err := s.uc.ReconcileLockOrder(ctx, in.LockOrderId)
	if err != nil {
		return nil, mapError(err)
	}
	return &v1.ReconcileLockOrderReply{
		LockOrderId:     rep.ID,
		Ok:              rep.OK,
		Findings:        toProtoFindings(rep.Findings),
		DetailQuantity:  rep.DetailQuantity,
		SettledQuantity: rep.SettledQuantity,
		LockQuantity:    rep.LockQuantity,
		BucketRemaining: rep.BucketRemaining,
		Status:          int32(rep.Status),
	}, nil
}

func (s *Service) ReconcileInventory(ctx context.Context, in *v1.ReconcileInventoryRequest) (*v1.ReconcileInventoryReply, error) {
	if err := requireID(in.InventoryId, "inventory_id"); err != nil {
		return nil, mapError(err)
	}
	rep, err := s.uc.ReconcileInventory(ctx, in.InventoryId)
	if err != nil {
		return nil, mapError(err)
	}
	return &v1.ReconcileInventoryReply{
		InventoryId: rep.ID,
		Ok:          rep.OK,
		Lq:          rep.Actual,
		ExpectedLq:  rep.Expected,
		Sq:          rep.LockQuantity,
		Findings:    toProtoFindings(rep.Findings),
		Wq:          rep.Inv.Wq,
		Oq:          rep.Inv.Oq,
		DbSellable:  rep.Inv.Sellable(),
	}, nil
}

func toProtoPlan(p biz.LockPlan) *v1.AutoLockPlan {
	out := &v1.AutoLockPlan{
		PlanId:          p.PlanID,
		InventoryId:     p.InventoryID,
		LockQuantity:    p.LockQuantity,
		BucketSize:      p.BucketSize,
		IntervalSeconds: p.IntervalSeconds,
		Enabled:         p.Enabled,
		LastLockOrderId: p.LastLockOrderID,
		LastError:       p.LastError,
	}
	if !p.NextRunAt.IsZero() {
		out.NextRunAtUnix = p.NextRunAt.Unix()
	}
	if !p.LastRunAt.IsZero() {
		out.LastRunAtUnix = p.LastRunAt.Unix()
	}
	return out
}

func (s *Service) CreateAutoLockPlan(ctx context.Context, in *v1.CreateAutoLockPlanRequest) (*v1.CreateAutoLockPlanReply, error) {
	if err := requireID(in.InventoryId, "inventory_id"); err != nil {
		return nil, mapError(err)
	}
	if err := requirePositive(in.LockQuantity, "lock_quantity"); err != nil {
		return nil, mapError(err)
	}
	if err := requireNonNegative(in.BucketSize, "bucket_size"); err != nil {
		return nil, mapError(err)
	}
	// 周期下限与 DDL 的 ck_plan_interval 一致；上限挡住"一年跑一次"的误配
	if err := requireRange(int64(in.IntervalSeconds), 60, 30*24*3600, "interval_seconds"); err != nil {
		return nil, mapError(err)
	}
	if in.BucketSize > 0 && in.LockQuantity/in.BucketSize > maxBucketsPerLock {
		return nil, mapError(biz.Invalid("bucket_size", "按此桶大小会派生出超过上限的桶数"))
	}
	p, err := s.uc.CreatePlan(ctx, biz.PlanInput{
		InventoryID:     in.InventoryId,
		LockQuantity:    in.LockQuantity,
		BucketSize:      in.BucketSize,
		IntervalSeconds: in.IntervalSeconds,
	})
	if err != nil {
		return nil, mapError(err)
	}
	return &v1.CreateAutoLockPlanReply{Plan: toProtoPlan(p)}, nil
}

func (s *Service) ListAutoLockPlans(ctx context.Context, in *v1.ListAutoLockPlansRequest) (*v1.ListAutoLockPlansReply, error) {
	if in.Limit < 0 || in.Limit > 500 {
		return nil, mapError(biz.Invalid("limit", "取值范围 0..500（0 取默认）"))
	}
	ps, err := s.uc.ListPlans(ctx, in.Limit)
	if err != nil {
		return nil, mapError(err)
	}
	out := make([]*v1.AutoLockPlan, 0, len(ps))
	for _, p := range ps {
		out = append(out, toProtoPlan(p))
	}
	return &v1.ListAutoLockPlansReply{Plans: out}, nil
}

var _ = time.Now
