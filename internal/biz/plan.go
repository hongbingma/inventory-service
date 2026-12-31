package biz

import (
	"context"
	"log/slog"
	"time"
)

// PlanInput 是建排期的入参。
type PlanInput struct {
	InventoryID     int64
	LockQuantity    int64
	BucketSize      int64
	IntervalSeconds int32
}

// CreatePlan 建一条排期划拨。
//
// 排期不直接建锁单，而是"到点再建"：额度是信用，不是订单。
// 提前把额度划出去，等于提前冻结可售，热点没来时 DB 路径就少了一大块可卖。
func (u *Usecase) CreatePlan(ctx context.Context, in PlanInput) (LockPlan, error) {
	if in.InventoryID <= 0 {
		return LockPlan{}, Invalid("inventory_id", "库存 id 必须为正")
	}
	if in.LockQuantity <= 0 {
		return LockPlan{}, Invalid("lock_quantity", "划拨数量必须为正")
	}
	// interval_seconds 与 DDL 的默认/最小心跳对齐：太小的周期只会让排期自己打自己。
	if in.IntervalSeconds < 60 {
		return LockPlan{}, Invalid("interval_seconds", "周期必须 >= 60 秒")
	}
	return u.plans.CreatePlan(ctx, in.InventoryID, in.LockQuantity, in.BucketSize, in.IntervalSeconds)
}

func (u *Usecase) ListPlans(ctx context.Context, limit int32) ([]LockPlan, error) {
	return u.plans.ListPlans(ctx, limit)
}

// RunDuePlans 执行一轮"到点的排期"，返回本轮的 (成功数, 失败数)。
//
// 幂等靠两件事叠加：
//   - 认领在前移 next_run_at 时就把"计划时刻"定下来了，request_no 由它派生；
//   - 划拨本身按 request_no 幂等 —— 即使回写失败、下一轮重跑，也只会看到重放。
func (u *Usecase) RunDuePlans(ctx context.Context) (int, int) {
	due, err := u.plans.ClaimDuePlans(ctx, maxPlansPerRun)
	if err != nil {
		slog.WarnContext(ctx, "claim due plans failed", "err", err)
		return 0, 0
	}
	ok, bad := 0, 0
	for _, p := range due {
		reqNo := PlanRequestNo(p.PlanID, p.ScheduledAt)
		out, lerr := u.Lock(ctx, LockInput{
			RequestNo: reqNo, InventoryID: p.InventoryID,
			LockQuantity: p.LockQuantity, BucketSize: p.BucketSize,
		})
		if lerr != nil {
			bad++
			slog.WarnContext(ctx, "auto lock failed", "plan_id", p.PlanID, "request_no", reqNo, "err", lerr)
			_ = u.plans.MarkPlanRun(context.WithoutCancel(ctx), p.PlanID, 0, lerr.Error())
			continue
		}
		ok++
		_ = u.plans.MarkPlanRun(context.WithoutCancel(ctx), p.PlanID, out.LockOrderID, "")
		slog.InfoContext(ctx, "auto lock done", "plan_id", p.PlanID,
			"lock_order_id", out.LockOrderID, "lock_quantity", out.LockQuantity)
	}
	return ok, bad
}

// planLoop 每 every 扫一次到点的排期。every 是"扫描频率"，不是"执行周期"：
// 执行周期由每张计划自己的 interval_seconds 决定。
func (u *Usecase) planLoop(ctx context.Context, every time.Duration) {
	t := time.NewTicker(every)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			u.RunDuePlans(ctx)
		}
	}
}
