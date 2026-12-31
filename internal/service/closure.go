package service

import (
	"context"

	v1 "github.com/hongbingma/inventory-service/api/inventory/v1"
	"github.com/hongbingma/inventory-service/internal/biz"
	"github.com/hongbingma/inventory-service/internal/pkg/requestno"
)

// 阶段 3 的四个运营接口。它们都不带业务幂等键（x-request-no）：
// 关桶/回收/重建靠**自身状态**幂等（status 只能往一个方向走，重建是覆盖写）；
// 交接靠新锁单的 request_no 幂等，由服务端派生（旧单 id + 固定后缀）。
// 用调用方的 request-no 反而危险：重试时换了 key 就会建出第二个新单。

func (s *Service) CloseLockOrder(ctx context.Context, in *v1.CloseLockOrderRequest) (*v1.CloseLockOrderReply, error) {
	if err := requireID(in.LockOrderId, "lock_order_id"); err != nil {
		return nil, mapError(err)
	}
	out, err := s.uc.Close(ctx, biz.CloseInput{
		LockOrderID:    in.LockOrderId,
		HoldForHandoff: in.HoldForHandoff,
	})
	if err != nil {
		return nil, mapError(err)
	}
	return &v1.CloseLockOrderReply{
		LockOrderId:     out.LockOrderID,
		Status:          toProtoStatus(out.Status),
		LockQuantity:    out.LockQuantity,
		SettledQuantity: out.SettledQuantity,
		HoldForHandoff:  out.HoldForHandoff,
	}, nil
}

func (s *Service) ReclaimLockOrder(ctx context.Context, in *v1.ReclaimLockOrderRequest) (*v1.ReclaimLockOrderReply, error) {
	if err := requireID(in.LockOrderId, "lock_order_id"); err != nil {
		return nil, mapError(err)
	}
	out, err := s.uc.Reclaim(ctx, in.LockOrderId)
	if err != nil {
		return nil, mapError(err)
	}
	return &v1.ReclaimLockOrderReply{
		LockOrderId:      out.LockOrderID,
		SettledQuantity:  out.Settled,
		ReleasedQuantity: out.Released,
		RemainingLq:      out.RemainingLq,
	}, nil
}

func (s *Service) HandoffLockOrder(ctx context.Context, in *v1.HandoffLockOrderRequest) (*v1.HandoffLockOrderReply, error) {
	if err := requireID(in.LockOrderId, "lock_order_id"); err != nil {
		return nil, mapError(err)
	}
	if err := requireNonNegative(in.BucketSize, "bucket_size"); err != nil {
		return nil, mapError(err)
	}
	out, err := s.uc.Handoff(ctx, biz.HandoffInput{
		LockOrderID: in.LockOrderId,
		RequestNo:   handoffRequestNo(in.LockOrderId),
		BucketSize:  in.BucketSize,
	})
	if err != nil {
		return nil, mapError(err)
	}
	return &v1.HandoffLockOrderReply{
		FromLockOrderId: out.FromLockOrderID,
		ToLockOrderId:   out.ToLockOrderID,
		CarriedQuantity: out.Carried,
	}, nil
}

func (s *Service) RebuildBuckets(ctx context.Context, in *v1.RebuildBucketsRequest) (*v1.RebuildBucketsReply, error) {
	if err := requireID(in.LockOrderId, "lock_order_id"); err != nil {
		return nil, mapError(err)
	}
	buckets, total, err := s.uc.Rebuild(ctx, in.LockOrderId)
	if err != nil {
		return nil, mapError(err)
	}
	return &v1.RebuildBucketsReply{
		LockOrderId:   in.LockOrderId,
		Buckets:       int32(buckets),
		TotalQuantity: total,
	}, nil
}

// handoffRequestNo 由旧单 id 派生，保证同一个旧单交接重试时落到同一个新单。
func handoffRequestNo(fromID int64) string {
	return requestno.DerivedRequestNo("handoff", fromID)
}

func toProtoStatus(s biz.Status) v1.LockOrderStatus {
	switch s {
	case biz.StatusActive:
		return v1.LockOrderStatus_LOCK_ORDER_STATUS_ACTIVE
	case biz.StatusClosed:
		return v1.LockOrderStatus_LOCK_ORDER_STATUS_CLOSED
	case biz.StatusReclaimed:
		return v1.LockOrderStatus_LOCK_ORDER_STATUS_RECLAIMED
	default:
		return v1.LockOrderStatus_LOCK_ORDER_STATUS_UNSPECIFIED
	}
}
