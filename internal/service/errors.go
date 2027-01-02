package service

import (
	"context"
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
//	499 CLIENT_CLOSED        调用方自己取消/断开（压测收尾也走这条）
//	504 TIMEOUT              等的时候预算用尽（调用方 deadline 或本服务 request_timeout）
//
// 绝不把"库存不足"映射成 429 —— 那是限流语义，调用方会误以为"退避一下就有货"。
func mapError(err error) error {
	switch {
	case err == nil:
		return nil
	// ctx 错误最先判：它是"谁先走的"这个最强事实，优先级高于任何领域哨兵。
	//
	// 为什么放在这里而不是末尾：batcher 在"条目已进批但没等到结果"时，会把
	// ErrUnknownOutcome 与 ctx.Err() 同时挂在错误链上。若按领域哨兵先判，
	// 这类取消会落成 503 OUTCOME_UNKNOWN，取消照样污染 5xx 错误率与告警。
	case errors.Is(err, context.Canceled):
		// 调用方走了：客户端取消、连接断开、压测窗口收尾。
		//
		// 落到 INTERNAL 会有两个实际后果：5xx 错误率与告警被污染；调用方拿到
		// "内部错误"会以为"服务端坏了，别重试"——而实际写盘是按幂等键做的，
		// 用同一个 x-request-no 重试是安全的。
		return errs.NewCause(v1.ErrorReason_ERROR_REASON_CLIENT_CLOSED, err)
	case errors.Is(err, context.DeadlineExceeded):
		// 预算用尽（调用方 deadline 或本服务 request_timeout）。
		// 同样是"等的时候超了"，不是"算错了"，所以给可重试的 504 而不是 500。
		return errs.NewCause(v1.ErrorReason_ERROR_REASON_TIMEOUT, err)
	case errors.Is(err, biz.ErrSoldOut):
		// 409：请求合法、参数也没错，只是这个 SKU 一件都没有了。
		// 不复用 412 —— 412 的语义是"这一单要得太多，换小单可能成"，两者给调用方的动作不同。
		return errs.New(v1.ErrorReason_ERROR_REASON_SOLD_OUT)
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
	case errors.Is(err, biz.ErrSlotMigrating):
		// 迁移窗口：这些错误在脚本执行前就返回了，重发即可，不需要幂等键收敛。
		// 退避取 5s —— slot 搬迁是秒级到分钟级的动作，让调用方在 1s 内连打几十次没有意义。
		return errs.NewMetaCause(v1.ErrorReason_ERROR_REASON_SLOT_MIGRATING, map[string]string{
			errs.MetaRetryAfter: retryAfterSeconds(slotMigrateWait),
		}, err)
	case errors.Is(err, biz.ErrUnknownOutcome):
		// 必须带 cause：这是唯一"连底层是超时还是被集群打回都看不出来"的 reason，
		// 之前它落成 cause = <nil>，运维只能靠猜（ADR-0018 就是这么被发现的）。
		return errs.NewCause(v1.ErrorReason_ERROR_REASON_OUTCOME_UNKNOWN, err)
	case errors.Is(err, biz.ErrNotFound):
		return errs.New(v1.ErrorReason_ERROR_REASON_NOT_FOUND)
	case errors.Is(err, biz.ErrInvalidState):
		return errs.New(v1.ErrorReason_ERROR_REASON_STATE_CONFLICT)
	case errors.Is(err, biz.ErrStaleVersion):
		// 409 而不是 400：请求本身是合法的，只是基于一个过期视图做的决定。
		// 正确动作是"重新读一次再改"，不是"改参数重发"。
		return errs.New(v1.ErrorReason_ERROR_REASON_STALE_VERSION)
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

// slotMigrateWait 是"集群搬完这个 slot 大概还要多久"的经验值。
// 和 bucketRebuildWait 分开是因为量级差一个数量级：重建桶是 200ms 级的自愈，
// 搬 slot 是秒级到分钟级的运维动作（键数受 marker_ttl × QPS 影响，见 ADR-0018）。
const slotMigrateWait = 5 * time.Second

// retryAfterSeconds 把退避时长换成秒（向上取整、至少 1s）：
// 返回 "0" 等于告诉调用方"立刻重试"，那是自我放大的重试风暴。
func retryAfterSeconds(d time.Duration) string {
	n := int64(math.Ceil(d.Seconds()))
	if n < 1 {
		n = 1
	}
	return strconv.FormatInt(n, 10)
}
