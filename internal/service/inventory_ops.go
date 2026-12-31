package service

import (
	"context"

	v1 "github.com/hongbingma/inventory-service/api/inventory/v1"
	"github.com/hongbingma/inventory-service/internal/biz"
)

// 阶段 6 的六个接口。宽松的地方都在"批量"：批量接口逐条给结论，
// 一条脏数据不连坐整批 —— 但"整批为空/超上限"必须在入口就挡住。

func (s *Service) AddInventory(ctx context.Context, in *v1.AddInventoryRequest) (*v1.AddInventoryReply, error) {
	if err := requireID(in.TenantId, "tenant_id"); err != nil {
		return nil, mapError(err)
	}
	if err := requireID(in.SkuId, "sku_id"); err != nil {
		return nil, mapError(err)
	}
	if err := requireID(in.WarehouseId, "warehouse_id"); err != nil {
		return nil, mapError(err)
	}
	if err := requireNonNegative(in.Sq, "sq"); err != nil {
		return nil, mapError(err)
	}

	inv, created, err := s.uc.AddInventory(ctx, biz.NewInventory{
		TenantID: in.TenantId, SKUID: in.SkuId, WarehouseID: in.WarehouseId,
		Sq: in.Sq,
	})
	if err != nil {
		return nil, mapError(err)
	}
	return &v1.AddInventoryReply{
		InventoryId: inv.ID, Created: created,
		Sq: inv.Sq, Version: inv.Version,
	}, nil
}

func (s *Service) BatchAddInventory(ctx context.Context, in *v1.BatchAddInventoryRequest) (*v1.BatchAddInventoryReply, error) {
	if err := requireBatch(len(in.Items), maxBatchSize, "items"); err != nil {
		return nil, mapError(err)
	}
	ins := make([]biz.NewInventory, 0, len(in.Items))
	valid := make([]bool, len(in.Items))
	for i, it := range in.Items {
		if it == nil {
			continue
		}
		if it.TenantId <= 0 || it.SkuId <= 0 || it.WarehouseId <= 0 || it.Sq < 0 {
			continue // 逐条判无效，不整批拒绝
		}
		valid[i] = true
		ins = append(ins, biz.NewInventory{
			TenantID: it.TenantId, SKUID: it.SkuId, WarehouseID: it.WarehouseId,
			Sq: it.Sq,
		})
	}
	if len(ins) == 0 {
		return nil, mapError(biz.Invalid("items", "没有一条合法条目"))
	}

	outs, err := s.uc.BatchAddInventory(ctx, ins)
	if err != nil {
		return nil, mapError(err)
	}
	reply := &v1.BatchAddInventoryReply{Outcomes: make([]*v1.BatchAddOutcome, 0, len(in.Items))}
	k := 0
	for i := range in.Items {
		if !valid[i] {
			reply.Outcomes = append(reply.Outcomes, &v1.BatchAddOutcome{
				Error: "INVALID_ARGUMENT: tenant_id/sku_id/warehouse_id 必须 >0，sq 必须 >=0",
			})
			continue
		}
		o := outs[k]
		k++
		item := &v1.BatchAddOutcome{InventoryId: o.InventoryID, Created: o.Created}
		if o.Err != nil {
			item.Error = mapError(o.Err).Error()
		} else if o.Created {
			reply.CreatedCount++
		} else {
			reply.ExistingCount++
		}
		reply.Outcomes = append(reply.Outcomes, item)
	}
	return reply, nil
}

func (s *Service) BatchGetInventory(ctx context.Context, in *v1.BatchGetInventoryRequest) (*v1.BatchGetInventoryReply, error) {
	if err := requireBatch(len(in.InventoryIds), maxBatchGetIDs, "inventory_ids"); err != nil {
		return nil, mapError(err)
	}
	ids := make([]int64, 0, len(in.InventoryIds))
	for _, id := range in.InventoryIds {
		if err := requireID(id, "inventory_ids"); err != nil {
			return nil, mapError(err)
		}
		ids = append(ids, id)
	}
	found, missing, err := s.uc.BatchGetInventory(ctx, ids)
	if err != nil {
		return nil, mapError(err)
	}
	reply := &v1.BatchGetInventoryReply{
		Inventories: make([]*v1.GetReply, 0, len(found)),
		MissingIds:  missing,
	}
	for _, inv := range found {
		reply.Inventories = append(reply.Inventories, toGetReply(inv))
	}
	return reply, nil
}

func (s *Service) AdjustInventory(ctx context.Context, in *v1.AdjustInventoryRequest) (*v1.AdjustInventoryReply, error) {
	if err := requireID(in.InventoryId, "inventory_id"); err != nil {
		return nil, mapError(err)
	}
	if err := requireText(in.Operator, "operator", maxOperatorLen); err != nil {
		return nil, mapError(err)
	}
	if err := requireText(in.Reason, "reason", maxReasonLen); err != nil {
		return nil, mapError(err)
	}
	// 绝对值语义：只校验"非负 + 在合理上限内"，不做任何 delta 解释。
	if err := requireRange(in.TargetSq, 0, maxInventorySq, "target_sq"); err != nil {
		return nil, mapError(err)
	}
	if err := requireRange(in.ExpectedVersion, 0, maxVersion, "expected_version"); err != nil {
		return nil, mapError(err)
	}

	res, err := s.uc.AdjustInventory(ctx, biz.AdjustCmd{
		InventoryID:     in.InventoryId,
		Operator:        in.Operator,
		Reason:          in.Reason,
		TargetSq:        in.TargetSq,
		ExpectedVersion: in.ExpectedVersion,
	})
	if err != nil {
		return nil, mapError(err)
	}
	return &v1.AdjustInventoryReply{
		InventoryId: res.InventoryID,
		Sq:          res.After.Sq,
		SqDelta:     res.After.Sq - res.Before.Sq,
		Version:     res.After.Version,
	}, nil
}

// SetInventoryQuantity 是"商家编辑库存"：把可售改成给定值，并先把预锁收干净。
// 参数校验与 Adjust 同口径（绝对值 + 版本），差别在 biz 的收口动作。
func (s *Service) SetInventoryQuantity(ctx context.Context, in *v1.SetInventoryQuantityRequest) (*v1.SetInventoryQuantityReply, error) {
	if err := requireID(in.InventoryId, "inventory_id"); err != nil {
		return nil, mapError(err)
	}
	if err := requireText(in.Operator, "operator", maxOperatorLen); err != nil {
		return nil, mapError(err)
	}
	if err := requireText(in.Reason, "reason", maxReasonLen); err != nil {
		return nil, mapError(err)
	}
	if err := requireRange(in.TargetSq, 0, maxInventorySq, "target_sq"); err != nil {
		return nil, mapError(err)
	}
	if err := requireRange(in.ExpectedVersion, 0, maxVersion, "expected_version"); err != nil {
		return nil, mapError(err)
	}

	// 这是一次重操作（要收口锁单、结清在途明细），全局 request_timeout（默认 1s）
	// 对它太紧：压测 30 并发时实测会 504 TIMEOUT。给它自己的预算，并且脱离上游取消 ——
	// 编辑已经开始改账，半路被掐断只会留下"账改了一半"的中间态。
	// 语义是"目标值 + 版本 CAS"，所以超时后用同一个 body 重试是安全的：
	// 若上一轮其实已经写成了，biz 会认出"当前值已经是目标值"并直接返回成功。
	ectx, ecancel := context.WithTimeout(context.WithoutCancel(ctx), editBudget)
	defer ecancel()

	res, err := s.uc.SetInventoryQuantity(ectx, biz.SetQuantityCmd{
		InventoryID:     in.InventoryId,
		TargetSq:        in.TargetSq,
		ExpectedVersion: in.ExpectedVersion,
		Operator:        in.Operator,
		Reason:          in.Reason,
	})
	if err != nil {
		return nil, mapError(err)
	}
	return &v1.SetInventoryQuantityReply{
		InventoryId:        res.InventoryID,
		Sq:                 res.After.Sq,
		Version:            res.After.Version,
		ReleasedLockOrders: res.ReleasedLockOrders,
		SettledQuantity:    res.SettledQuantity,
		ReleasedQuantity:   res.ReleasedQuantity,
		Mode:               toProtoEditMode(res.Mode),
	}, nil
}

func (s *Service) MergeInventory(ctx context.Context, in *v1.MergeInventoryRequest) (*v1.MergeInventoryReply, error) {
	if err := requireID(in.InventoryId, "inventory_id"); err != nil {
		return nil, mapError(err)
	}
	res, err := s.uc.Merge(ctx, in.InventoryId)
	if err != nil {
		return nil, mapError(err)
	}
	reply := &v1.MergeInventoryReply{
		InventoryId: res.InventoryID,
		LockOrders:  int32(res.Rounds),
		Delta:       res.Delta,
		Outcomes:    make([]*v1.MergeOutcome, 0, len(res.Items)),
	}
	for _, it := range res.Items {
		o := &v1.MergeOutcome{LockOrderId: it.LockOrderID, Delta: it.Delta}
		if it.Err != nil {
			o.Error = mapError(it.Err).Error()
		}
		reply.Outcomes = append(reply.Outcomes, o)
	}
	return reply, nil
}

func (s *Service) RecycleInventory(ctx context.Context, in *v1.RecycleInventoryRequest) (*v1.RecycleInventoryReply, error) {
	if in.InventoryId < 0 {
		return nil, mapError(biz.Invalid("inventory_id", "0 表示全部，不能为负"))
	}
	res, err := s.uc.Recycle(ctx, in.InventoryId)
	if err != nil {
		return nil, mapError(err)
	}
	reply := &v1.RecycleInventoryReply{
		InventoryId: res.InventoryID,
		Count:       int32(res.Count),
		Released:    res.Released,
		Outcomes:    make([]*v1.RecycleOutcome, 0, len(res.Items)),
	}
	for _, it := range res.Items {
		o := &v1.RecycleOutcome{LockOrderId: it.LockOrderID, Settled: it.Settled, Released: it.Released}
		if it.Err != nil {
			o.Error = mapError(it.Err).Error()
		}
		reply.Outcomes = append(reply.Outcomes, o)
	}
	return reply, nil
}

func toProtoEditMode(m biz.SetQuantityMode) v1.SetQuantityMode {
	switch m {
	case biz.SetQuantityDirect:
		return v1.SetQuantityMode_SET_QUANTITY_MODE_DIRECT
	case biz.SetQuantitySettleThenSet:
		return v1.SetQuantityMode_SET_QUANTITY_MODE_SETTLE_THEN_SET
	default:
		return v1.SetQuantityMode_SET_QUANTITY_MODE_UNSPECIFIED
	}
}
