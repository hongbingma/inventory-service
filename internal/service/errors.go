package service

import (
	"errors"
	"math"
	"strconv"
	"time"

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
//	503 UNAVAILABLE          分桶已关闭（服务端正在重建桶，同键重试可成功）
//	409 ABORTED              锁单未就绪 / 行忙 / 状态冲突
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
		// 503 + 退避秒数：桶关了但服务端会自动重建，动作是"拿同一个键重试"，
		// 不是"换个参数"。给数字，别让调用方自己猜（原先 409 与这个语义自相矛盾）。
		return errs.NewMeta(v1.ErrorReason_ERROR_REASON_BUCKET_CLOSED, map[string]string{
			errs.MetaRetryAfter: retryAfterSeconds(bucketRebuildWait),
		})
	case errors.Is(err, biz.ErrDuplicateConflict):
		return errs.New(v1.ErrorReason_ERROR_REASON_DUPLICATE_CONFLICT)
	case errors.Is(err, biz.ErrUnknownOutcome):
		return errs.New(v1.ErrorReason_ERROR_REASON_OUTCOME_UNKNOWN)
	case errors.Is(err, biz.ErrNotFound):
		return errs.New(v1.ErrorReason_ERROR_REASON_NOT_FOUND)
	case errors.Is(err, biz.ErrInvalidState):
		return errs.New(v1.ErrorReason_ERROR_REASON_STATE_CONFLICT)
	case errors.Is(err, biz.ErrLockNotReady):
		// 不是失败，是"还不到时候"：调用方按 retry_after 退避后重试即可。
		var nr *biz.NotReadyError
		if errors.As(err, &nr) {
			return errs.NewMeta(v1.ErrorReason_ERROR_REASON_LOCK_NOT_READY, map[string]string{
				errs.MetaRetryAfter: retryAfterSeconds(nr.RetryAfter),
			})
		}
		return errs.New(v1.ErrorReason_ERROR_REASON_LOCK_NOT_READY)
	case errors.Is(err, biz.ErrBusy):
		return errs.New(v1.ErrorReason_ERROR_REASON_LOCK_BUSY)
	case errors.Is(err, biz.ErrInvalidArgument):
		// 带字段的错误把字段名透出去（"sq: 必须为正整数"）；对外 reason 不变
		var fe *biz.FieldError
		if errors.As(err, &fe) {
			// 字段名进 metadata（机器可读），message 里也保留一份给读日志的人
			return errs.NewMeta(v1.ErrorReason_ERROR_REASON_INVALID_ARGUMENT, map[string]string{
				errs.MetaField: fe.Field,
			}, fe.Error())
		}
		return errs.New(v1.ErrorReason_ERROR_REASON_INVALID_ARGUMENT)
	}
	// 未归因的错误：对外只说 INTERNAL，原始错误挂在 cause 上留给日志
	return errs.NewCause(v1.ErrorReason_ERROR_REASON_INTERNAL, err)
}

// bucketRebuildWait 是"桶关了之后大概多久能重试成功"的经验值：
// 关桶发生在结算瞬间，重建由 auto_rebuild 的下一轮触发（默认 200ms 一次），
// 保守取 1s —— 宁可比实际慢一点，也不要让调用方在 100ms 内把重试打成风暴。
const bucketRebuildWait = time.Second

// retryAfterSeconds 把退避时长换成秒（向上取整、至少 1s）：
// 返回 "0" 等于告诉调用方"立刻重试"，那是自我放大的重试风暴。
func retryAfterSeconds(d time.Duration) string {
	n := int64(math.Ceil(d.Seconds()))
	if n < 1 {
		n = 1
	}
	return strconv.FormatInt(n, 10)
}
