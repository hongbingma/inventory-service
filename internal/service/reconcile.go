package service

import (
	"context"
	"strconv"
	"time"

	v1 "github.com/hongbingma/inventory-service/api/inventory/v1"
	"github.com/hongbingma/inventory-service/internal/biz"
	"github.com/hongbingma/inventory-service/internal/pkg/errs"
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
	rep, err := s.uc.ReconcileLockOrder(ctx, in.LockOrderId)
	if err != nil {
		return nil, mapError(err)
	}
	return &v1.ReconcileLockOrderReply{
		LockOrderId:      rep.ID,
		Ok:               rep.OK,
		Findings:         toProtoFindings(rep.Findings),
		DetailQuantity:   rep.DetailQuantity,
		SettledQuantity:  rep.SettledQuantity,
		LockQuantity:     rep.LockQuantity,
		BucketRemaining:  rep.BucketRemaining,
		Status:           int32(rep.Status),
		ToppedUpQuantity: rep.ToppedUpQuantity,
	}, nil
}

func (s *Service) ReconcileInventory(ctx context.Context, in *v1.ReconcileInventoryRequest) (*v1.ReconcileInventoryReply, error) {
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
	// 周期下限与 DDL 的 ck_plan_interval 一致、上限挡住"一年跑一次"的误配 —— 都在 proto 注解里。
	// 桶数上限是容量判断，留在下面。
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

// parsePlanToken / formatPlanToken 是 page_token 的编解码。
//
// 契约上 token 是 opaque 串（调用方不得解析），当前实现就是 plan_id 的十进制串 ——
// 不做 base64：它只是个 id，不是凭据；明文的好处是日志里能直接看懂，而且"非法 token"
// 能用 proto 正则挡住（base64 的话形状校验会退化成"任意串"回到业务层）。
//
// 语法（正整数、≤19 位）已由 proto 注解保证，能走到这里的只剩"19 位但超出 int64"
// 这一种越界 —— 那属于业务兜底，用 INVALID_ARGUMENT（400）并带 hint。
func parsePlanToken(tok string) (int64, error) {
	if tok == "" {
		return 0, nil // 首页
	}
	v, err := strconv.ParseInt(tok, 10, 64)
	if err != nil || v <= 0 {
		return 0, errs.NewMeta(v1.ErrorReason_ERROR_REASON_INVALID_ARGUMENT,
			map[string]string{errs.MetaHint: "page_token"})
	}
	return v, nil
}

func formatPlanToken(planID int64) string {
	if planID <= 0 {
		return ""
	}
	return strconv.FormatInt(planID, 10)
}

func (s *Service) ListAutoLockPlans(ctx context.Context, in *v1.ListAutoLockPlansRequest) (*v1.ListAutoLockPlansReply, error) {
	// page_size 0..500 由 proto 注解保证（0 取默认 100）。
	after, err := parsePlanToken(in.PageToken)
	if err != nil {
		return nil, err
	}
	ps, next, err := s.uc.ListPlans(ctx, after, in.PageSize)
	if err != nil {
		return nil, mapError(err)
	}
	out := make([]*v1.AutoLockPlan, 0, len(ps))
	for _, p := range ps {
		out = append(out, toProtoPlan(p))
	}
	return &v1.ListAutoLockPlansReply{Plans: out, NextPageToken: formatPlanToken(next)}, nil
}

var _ = time.Now
