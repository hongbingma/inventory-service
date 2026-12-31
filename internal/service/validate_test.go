package service

import (
	"testing"

	kerrors "github.com/go-kratos/kratos/v3/errors"

	"github.com/hongbingma/inventory-service/internal/biz"
)

// 校验是纯函数，不依赖 PG/Redis —— 这类用例必须能脱离环境跑，
// 否则 CI 里最先被跳过、也最先腐化。
func TestRequireID(t *testing.T) {
	if err := requireID(1, "inventory_id"); err != nil {
		t.Fatalf("正数应通过: %v", err)
	}
	for _, v := range []int64{0, -1} {
		err := requireID(v, "inventory_id")
		if !kerrors.Is(err, biz.ErrInvalidArgument) {
			t.Fatalf("%d 应判非法参数，实际 %v", v, err)
		}
	}
}

func TestRequirePositiveAndNonNegative(t *testing.T) {
	if err := requirePositive(1, "quantity"); err != nil {
		t.Fatalf("应通过: %v", err)
	}
	if err := requirePositive(0, "quantity"); !kerrors.Is(err, biz.ErrInvalidArgument) {
		t.Fatalf("0 应判非法，实际 %v", err)
	}
	if err := requireNonNegative(0, "sq_delta"); err != nil {
		t.Fatalf("0 应通过: %v", err)
	}
	if err := requireNonNegative(-3, "sq_delta"); !kerrors.Is(err, biz.ErrInvalidArgument) {
		t.Fatalf("负数应判非法，实际 %v", err)
	}
}

func TestRequireText(t *testing.T) {
	if err := requireText("ops@example.com", "operator", 64); err != nil {
		t.Fatalf("应通过: %v", err)
	}
	if err := requireText("", "operator", 64); !kerrors.Is(err, biz.ErrInvalidArgument) {
		t.Fatalf("空串应判非法，实际 %v", err)
	}
	// 超长必须拒：审计字段进库前挡掉，别靠 DB 的 varchar 兜底
	long := make([]byte, 70)
	for i := range long {
		long[i] = 'a'
	}
	if err := requireText(string(long), "operator", 64); !kerrors.Is(err, biz.ErrInvalidArgument) {
		t.Fatalf("超长应判非法，实际 %v", err)
	}
}

func TestRequireBatch(t *testing.T) {
	if err := requireBatch(2, 100, "items"); err != nil {
		t.Fatalf("应通过: %v", err)
	}
	if err := requireBatch(0, 100, "items"); !kerrors.Is(err, biz.ErrInvalidArgument) {
		t.Fatalf("空批应判非法，实际 %v", err)
	}
	if err := requireBatch(101, 100, "items"); !kerrors.Is(err, biz.ErrInvalidArgument) {
		t.Fatalf("超上限应判非法，实际 %v", err)
	}
}

// mapError 是"领域错误 → 传输语义"的唯一出口，错一个码调用方就要改重试策略。
func TestMapError(t *testing.T) {
	cases := []struct {
		in   error
		code int32
		why  string
	}{
		{biz.ErrInsufficientStock, 412, "库存不足应让客户端立刻失败，不是重试"},
		{biz.ErrLockNotReady, 409, "未就绪是可等待的状态冲突"},
		{biz.ErrDuplicateConflict, 400, "幂等键重复是客户端错误"},
		{biz.ErrUnknownOutcome, 503, "结果未知必须让客户端带同键重试"},
		{biz.ErrNotFound, 404, "不存在"},
		{biz.Invalid("sq", "必须为正"), 400, "字段级校验"},
	}
	for _, c := range cases {
		err := mapError(c.in)
		if err == nil {
			t.Fatalf("%s: mapError 不应返回 nil", c.why)
		}
		if code := kerrors.Code(err); int32(code) != c.code {
			t.Fatalf("%s: 期望 %d 实际 %d", c.why, c.code, code)
		}
	}
	if mapError(nil) != nil {
		t.Fatal("nil 必须原样返回 nil，否则 handler 会把成功包成错误")
	}
}
