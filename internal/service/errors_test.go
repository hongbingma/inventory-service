package service

import (
	"context"
	"errors"
	"fmt"
	"testing"

	kerrors "github.com/go-kratos/kratos/v3/errors"

	"github.com/hongbingma/inventory-service/api/inventory/v1"
	"github.com/hongbingma/inventory-service/internal/biz"
)

// 这两条是"调用方/预算"侧的失败，必须落在 499/504，不能落进 INTERNAL。
//
// 落成 500 的实际代价不只是日志噪声：5xx 错误率与告警被污染；调用方读到
// "内部错误"会放弃重试，而写盘是按幂等键做的，同键重试本来安全。
func TestMapErrorContextErrors(t *testing.T) {
	cases := []struct {
		name   string
		err    error
		code   int32
		reason v1.ErrorReason
	}{
		{
			name:   "客户端取消 → 499",
			err:    context.Canceled,
			code:   499,
			reason: v1.ErrorReason_ERROR_REASON_CLIENT_CLOSED,
		},
		{
			name:   "包了一层的取消也认",
			err:    fmt.Errorf("deduct: %w", context.Canceled),
			code:   499,
			reason: v1.ErrorReason_ERROR_REASON_CLIENT_CLOSED,
		},
		{
			name:   "deadline → 504",
			err:    context.DeadlineExceeded,
			code:   504,
			reason: v1.ErrorReason_ERROR_REASON_TIMEOUT,
		},
		{
			// batcher 在"条目已进批但没等到结果"时会把 ErrUnknownOutcome 与 ctx 错误
			// 同时挂在链上：ctx 优先（"它先走的"是更强的事实），但两条判定都成立。
			name:   "取消 + 结局未知 → 仍是 499",
			err:    fmt.Errorf("%w: %w", biz.ErrUnknownOutcome, context.Canceled),
			code:   499,
			reason: v1.ErrorReason_ERROR_REASON_CLIENT_CLOSED,
		},
		{
			name:   "真正的未归因错误还是 500",
			err:    errors.New("disk on fire"),
			code:   500,
			reason: v1.ErrorReason_ERROR_REASON_INTERNAL,
		},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			mapped := mapError(c.err)
			e := kerrors.FromError(mapped)
			if e.Code != c.code {
				t.Fatalf("code = %d, want %d", e.Code, c.code)
			}
			if e.Reason != reasonOf(c.reason) {
				t.Fatalf("reason = %q, want %q", e.Reason, reasonOf(c.reason))
			}
			// 原始错误链要还在：日志里的 cause 与排障靠它。
			if !errors.Is(mapped, c.err) {
				t.Fatalf("cause chain lost: %v", mapped)
			}
		})
	}
}

// reasonOf 取枚举的对外短名（去掉 ERROR_REASON_ 前缀），与 errs.Reason 同一口径。
func reasonOf(r v1.ErrorReason) string {
	switch r {
	case v1.ErrorReason_ERROR_REASON_CLIENT_CLOSED:
		return "CLIENT_CLOSED"
	case v1.ErrorReason_ERROR_REASON_TIMEOUT:
		return "TIMEOUT"
	case v1.ErrorReason_ERROR_REASON_INTERNAL:
		return "INTERNAL"
	}
	return r.String()
}
