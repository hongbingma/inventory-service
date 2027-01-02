package service

import (
	"testing"

	kerrors "github.com/go-kratos/kratos/v3/errors"
	v1 "github.com/hongbingma/inventory-service/api/inventory/v1"
	"github.com/hongbingma/inventory-service/internal/pkg/errs"
)

// TestPlanTokenRoundTrip 钉住 page_token 的编解码是一对：既能拿回来，也不会
// 把"首页"和"到底"混成一个值。
func TestPlanTokenRoundTrip(t *testing.T) {
	if got := formatPlanToken(0); got != "" {
		t.Fatalf("next=0（到底）必须编成空串，得到 %q", got)
	}
	if got := formatPlanToken(42); got != "42" {
		t.Fatalf("应编成 42，得到 %q", got)
	}
	after, err := parsePlanToken("42")
	if err != nil || after != 42 {
		t.Fatalf("应解回 42，得到 %d/%v", after, err)
	}
	if after, err = parsePlanToken(""); err != nil || after != 0 {
		t.Fatalf("空串应解成首页 0，得到 %d/%v", after, err)
	}
}

// TestPlanTokenOverflowIsInvalidArgument 钉住越界 token 的错误契约：
// 语法（正整数、≤19 位）归 proto 注解 → VALIDATOR(400)；能走到这里的只剩
// "19 位但超出 int64"，属业务兜底，必须是 INVALID_ARGUMENT(400) + hint=page_token，
// 不能落 500，也不能混成 VALIDATOR（那会污染"调用方违约"的统计口径）。
func TestPlanTokenOverflowIsInvalidArgument(t *testing.T) {
	after, err := parsePlanToken("9999999999999999999") // 19 个 9 > math.MaxInt64
	if err == nil {
		t.Fatalf("超 int64 的 token 应报错，得到 after=%d", after)
	}
	e := kerrors.FromError(err)
	if e.Code != 400 {
		t.Fatalf("越界 token 应是 400，得到 %d", e.Code)
	}
	if e.Reason != errs.Reason(v1.ErrorReason_ERROR_REASON_INVALID_ARGUMENT) {
		t.Fatalf("reason 应为 INVALID_ARGUMENT，得到 %q", e.Reason)
	}
	if e.Metadata[errs.MetaHint] != "page_token" {
		t.Fatalf("metadata.hint 应为 page_token，得到 %v", e.Metadata)
	}
}
