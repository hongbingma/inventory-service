package service

import (
	"errors"

	"github.com/hongbingma/inventory-service/api/inventory/v1"
	"github.com/hongbingma/inventory-service/internal/biz"
	"github.com/hongbingma/inventory-service/internal/pkg/errs"
)

// 领域错误 → 对外错误码的唯一出口。
//
// 错误码本身定义在 api/inventory/v1/errors.proto（因此 openapi 与 errors.md 里
// 都能看到），这里只负责"哪个领域错误对应哪个码"，外加少量文案覆盖：
//
//	412 FAILED_PRECONDITION  库存不足（业务失败，不可重试）
//	409 ABORTED              分桶已关闭 / 锁单未就绪 / 行忙
//	400 INVALID_ARGUMENT     幂等冲突 / 参数不合法（message 里带字段名）
//	503 UNAVAILABLE          结局未知（必须同 request-no 重试）
//	429 RESOURCE_EXHAUSTED   限流
//
// 绝不把"库存不足"映射成 429 —— 那是限流语义，调用方会误以为"退避一下就有货"。
func mapError(err error) error {
	switch {
	case err == nil:
		return nil
	case errors.Is(err, biz.ErrInsufficientStock):
		return errs.New(v1.ErrorReason_ERROR_REASON_INSUFFICIENT_STOCK)
	case errors.Is(err, biz.ErrBucketClosed):
		return errs.New(v1.ErrorReason_ERROR_REASON_BUCKET_CLOSED)
	case errors.Is(err, biz.ErrDuplicateConflict):
		return errs.New(v1.ErrorReason_ERROR_REASON_DUPLICATE_CONFLICT)
	case errors.Is(err, biz.ErrUnknownOutcome):
		return errs.New(v1.ErrorReason_ERROR_REASON_OUTCOME_UNKNOWN)
	case errors.Is(err, biz.ErrNotFound):
		return errs.New(v1.ErrorReason_ERROR_REASON_NOT_FOUND)
	case errors.Is(err, biz.ErrInvalidState):
		return errs.New(v1.ErrorReason_ERROR_REASON_STATE_CONFLICT)
	case errors.Is(err, biz.ErrLockNotReady):
		// 不是失败，是"还不到时候"：调用方退避后重试即可
		return errs.New(v1.ErrorReason_ERROR_REASON_LOCK_NOT_READY)
	case errors.Is(err, biz.ErrBusy):
		return errs.New(v1.ErrorReason_ERROR_REASON_LOCK_BUSY)
	case errors.Is(err, biz.ErrInvalidArgument):
		// 带字段的错误把字段名透出去（"sq: 必须为正整数"）；对外 reason 不变
		var fe *biz.FieldError
		if errors.As(err, &fe) {
			return errs.New(v1.ErrorReason_ERROR_REASON_INVALID_ARGUMENT, fe.Error())
		}
		return errs.New(v1.ErrorReason_ERROR_REASON_INVALID_ARGUMENT)
	}
	// 未归因的错误：对外只说 INTERNAL，原始错误挂在 cause 上留给日志
	return errs.NewCause(v1.ErrorReason_ERROR_REASON_INTERNAL, err)
}
