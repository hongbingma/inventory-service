package service

import (
	"context"

	v1 "github.com/hongbingma/inventory-service/api/inventory/v1"
	"github.com/hongbingma/inventory-service/internal/biz"
	"github.com/hongbingma/inventory-service/internal/pkg/requestno"
)

// Service 同时实现 v1.InventoryServer 与 v1.InventoryHTTPServer。
// 一个实现、两个协议 —— 这是选用 kratos 唯一必须拿到的东西。
type Service struct {
	uc *biz.Usecase
}

func New(uc *biz.Usecase) *Service { return &Service{uc: uc} }

func (s *Service) Deduct(ctx context.Context, in *v1.DeductRequest) (*v1.DeductReply, error) {
	reqNo, _ := requestno.RequestNoFromContext(ctx) // 已由 middleware 校验
	if err := validateDeduct(in); err != nil {
		return nil, mapError(err)
	}
	out, err := s.uc.Deduct(ctx, biz.DeductInput{
		RequestNo:   reqNo,
		TenantID:    in.TenantId,
		SKUID:       in.SkuId,
		WarehouseID: in.WarehouseId,
		OrderNo:     in.OrderNo,
		Quantity:    in.Quantity,
	})
	if err != nil {
		return nil, mapError(err)
	}
	return &v1.DeductReply{
		RequestNo: out.RequestNo,
		Path:      toProtoPath(out.Path),
		Quantity:  out.Quantity,
		Remaining: out.Remaining,
	}, nil
}

func (s *Service) Confirm(ctx context.Context, in *v1.ConfirmRequest) (*v1.ConfirmReply, error) {
	reqNo, _ := requestno.RequestNoFromContext(ctx)
	if err := requireText(in.DeductionRequestNo, "deduction_request_no", 64); err != nil {
		return nil, mapError(err)
	}
	if err := optionalText(in.OrderNo, "order_no", maxOrderNoLen); err != nil {
		return nil, mapError(err)
	}
	out, err := s.uc.Confirm(ctx, biz.ConfirmInput{
		RequestNo:          reqNo,
		OrderNo:            in.OrderNo,
		DeductionRequestNo: in.DeductionRequestNo,
	})
	if err != nil {
		return nil, mapError(err)
	}
	return &v1.ConfirmReply{RequestNo: out.RequestNo, Quantity: out.Quantity}, nil
}

func (s *Service) Rollback(ctx context.Context, in *v1.RollbackRequest) (*v1.RollbackReply, error) {
	reqNo, _ := requestno.RequestNoFromContext(ctx)
	if err := requireText(in.DeductionRequestNo, "deduction_request_no", 64); err != nil {
		return nil, mapError(err)
	}
	if err := optionalText(in.OrderNo, "order_no", maxOrderNoLen); err != nil {
		return nil, mapError(err)
	}
	out, err := s.uc.Rollback(ctx, biz.RollbackInput{
		RequestNo:          reqNo,
		OrderNo:            in.OrderNo,
		DeductionRequestNo: in.DeductionRequestNo,
	})
	if err != nil {
		return nil, mapError(err)
	}
	return &v1.RollbackReply{RequestNo: out.RequestNo, Quantity: out.Quantity}, nil
}

func (s *Service) Lock(ctx context.Context, in *v1.LockRequest) (*v1.LockReply, error) {
	reqNo, _ := requestno.RequestNoFromContext(ctx)
	if err := requireID(in.InventoryId, "inventory_id"); err != nil {
		return nil, mapError(err)
	}
	if err := requirePositive(in.LockQuantity, "lock_quantity"); err != nil {
		return nil, mapError(err)
	}
	if err := requireNonNegative(in.BucketSize, "bucket_size"); err != nil {
		return nil, mapError(err)
	}
	// 桶数是"派生"的：lock_quantity / bucket_size 会决定要建多少个 key。
	// 这里挡的不是"参数不合法"，是"参数合法但会把 Redis 打死"（1 亿/100 = 100 万个桶）。
	if in.BucketSize > 0 && in.LockQuantity/in.BucketSize > maxBucketsPerLock {
		return nil, mapError(biz.Invalid("bucket_size",
			"按此桶大小会派生出超过上限的桶数，请调大 bucket_size"))
	}
	out, err := s.uc.Lock(ctx, biz.LockInput{
		RequestNo:    reqNo,
		InventoryID:  in.InventoryId,
		LockQuantity: in.LockQuantity,
		BucketSize:   in.BucketSize,
	})
	if err != nil {
		return nil, mapError(err)
	}
	return &v1.LockReply{LockOrderId: out.LockOrderID, LockQuantity: out.LockQuantity}, nil
}

// toGetReply 把领域库存转成查询回复（Get 与批量查询共用）。
const (
	maxBucketsPerLock = 4096
	// 单次扣减上限：再大就不是"下单"而是"批发"，属于 adjust 的范围
	maxDeductQuantity = 1_000_000
)

func validateDeduct(in *v1.DeductRequest) error {
	if err := requireID(in.TenantId, "tenant_id"); err != nil {
		return err
	}
	if err := requireID(in.SkuId, "sku_id"); err != nil {
		return err
	}
	if err := requireID(in.WarehouseId, "warehouse_id"); err != nil {
		return err
	}
	if err := requireRange(in.Quantity, 1, maxDeductQuantity, "quantity"); err != nil {
		return err
	}
	return requireText(in.OrderNo, "order_no", maxOrderNoLen)
}

func toGetReply(inv biz.Inventory) *v1.GetReply {
	return &v1.GetReply{
		InventoryId: inv.ID,
		Sq:          inv.Sq,
		Wq:          inv.Wq,
		Oq:          inv.Oq,
		Lq:          inv.Lq,
		DbSellable:  inv.Sellable(),
		Version:     inv.Version,
	}
}

func (s *Service) Get(ctx context.Context, in *v1.GetRequest) (*v1.GetReply, error) {
	if err := requireID(in.InventoryId, "inventory_id"); err != nil {
		return nil, mapError(err)
	}
	out, err := s.uc.Get(ctx, in.InventoryId)
	if err != nil {
		return nil, mapError(err)
	}
	return toGetReply(out.Inventory), nil
}

func toProtoPath(p biz.Path) v1.DeductionPath {
	switch p {
	case biz.PathRedisBucket:
		return v1.DeductionPath_DEDUCTION_PATH_REDIS_BUCKET
	case biz.PathDB:
		return v1.DeductionPath_DEDUCTION_PATH_DB
	default:
		return v1.DeductionPath_DEDUCTION_PATH_UNSPECIFIED
	}
}
