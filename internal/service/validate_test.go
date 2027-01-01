package service

import (
	"testing"
	"time"

	kerrors "github.com/go-kratos/kratos/v3/errors"

	"github.com/hongbingma/inventory-service/internal/biz"
	"github.com/hongbingma/inventory-service/internal/pkg/errs"
)

// 形状校验已迁到 proto 注解（见 internal/pkg/validate 的用例）。
// 这个文件只测"领域错误 → 传输语义"的出口和退避秒数的取整规则。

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

// metadata 承载"调用方要据此做决定"的东西，message 只给人看。
// 这一层是唯一出口，漏在这里等于全部接口都漏。
func TestMapErrorMetadata(t *testing.T) {
	t.Run("BUCKET_CLOSED 503 + retry_after", func(t *testing.T) {
		e := kerrors.FromError(mapError(biz.ErrBucketClosed))
		if e.Code != 503 {
			t.Fatalf("应为 503（可重试），实际 %d", e.Code)
		}
		if e.Metadata[errs.MetaRetryAfter] == "" {
			t.Fatalf("缺 retry_after：%v", e.Metadata)
		}
	})

	t.Run("LOCK_NOT_READY 带精确退避秒数", func(t *testing.T) {
		e := kerrors.FromError(mapError(&biz.NotReadyError{RetryAfter: 3200 * time.Millisecond}))
		if e.Code != 409 {
			t.Fatalf("应为 409，实际 %d", e.Code)
		}
		if got := e.Metadata[errs.MetaRetryAfter]; got != "4" {
			t.Fatalf("3.2s 应上取整成 4 秒，实际 %q", got)
		}
	})

	t.Run("LOCK_NOT_READY 裸哨兵不给假数字", func(t *testing.T) {
		// 还没关桶时"退避多久"无法预知，宁可只给 reason，也不要编一个 retry_after
		e := kerrors.FromError(mapError(biz.ErrLockNotReady))
		if _, ok := e.Metadata[errs.MetaRetryAfter]; ok {
			t.Fatalf("不该有 retry_after：%v", e.Metadata)
		}
	})

	t.Run("INVALID_ARGUMENT 带字段名", func(t *testing.T) {
		e := kerrors.FromError(mapError(biz.Invalid("items[2].sq", "必须为正")))
		if e.Metadata[errs.MetaField] != "items[2].sq" {
			t.Fatalf("field 不对：%v", e.Metadata)
		}
		if e.Message == "" {
			t.Fatal("message 不能空：读日志的人还需要它")
		}
	})
}

// retry_afterSeconds 绝不能返回 0：那等于让调用方立刻重试，重试风暴就是这么来的。
func TestRetryAfterSecondsFloor(t *testing.T) {
	cases := map[time.Duration]string{
		0:                       "1",
		100 * time.Millisecond:  "1",
		1200 * time.Millisecond: "2",
		time.Second:             "1",
	}
	for in, want := range cases {
		if got := retryAfterSeconds(in); got != want {
			t.Errorf("%v -> %q，期望 %q", in, got, want)
		}
	}
}
