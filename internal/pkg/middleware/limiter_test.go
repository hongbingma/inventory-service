package middleware

import (
	"context"
	"testing"

	kerrors "github.com/go-kratos/kratos/v3/errors"
	"golang.org/x/time/rate"

	"github.com/hongbingma/inventory-service/internal/pkg/errs"
)

// 429 必须带 retry_after：不给数字，调用方只能几十毫秒后重试，
// 限流器被自己的重试打成空转。
func TestRateLimitedCarriesRetryAfter(t *testing.T) {
	l := NewLimiter(rate.Limit(0.5), 1) // 每 2 秒一个令牌
	if !l.Allow() {
		t.Fatal("初始令牌应该可用")
	}
	h := RateLimit(l)(func(context.Context, any) (any, error) {
		t.Fatal("被限流的请求不该走到 handler")
		return nil, nil
	})
	_, err := h(context.Background(), nil)
	e := kerrors.FromError(err)
	if e.Code != 429 {
		t.Fatalf("应为 429，实际 %d", e.Code)
	}
	if got := e.Metadata[errs.MetaRetryAfter]; got != "2" {
		t.Fatalf("0.5 req/s 的退避应是 2 秒，实际 %q", got)
	}
}

// 不限流的实例（nil）仍要给出可用的错误，不能 panic。
func TestRateLimitNilAllowsAll(t *testing.T) {
	var l *Limiter
	called := false
	h := RateLimit(l)(func(context.Context, any) (any, error) { called = true; return nil, nil })
	if _, err := h(context.Background(), nil); err != nil || !called {
		t.Fatalf("nil limiter 应放行，err=%v called=%v", err, called)
	}
	if l.limitErr() == nil {
		t.Fatal("nil 实例也要能给出错误对象")
	}
}
