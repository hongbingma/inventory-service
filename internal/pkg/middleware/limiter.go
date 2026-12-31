package middleware

import (
	"context"

	"github.com/go-kratos/kratos/v3/middleware"
	"github.com/hongbingma/inventory-service/api/inventory/v1"
	"github.com/hongbingma/inventory-service/internal/pkg/errs"
	"golang.org/x/time/rate"
)

// Limiter 是 Redis 故障时"DB 降级流量"的独立限流器。
//
// 纪律：HTTP 与 gRPC 两个传输层必须共享**同一个 Limiter 实例**。
// 若各建一个，gRPC 侧就会绕开限流，Redis 抖动时把单行库存打穿——
// 这是双协议架构最典型的一类事故。
type Limiter struct {
	l *rate.Limiter
}

func NewLimiter(r rate.Limit, burst int) *Limiter {
	return &Limiter{l: rate.NewLimiter(r, burst)}
}

// Allow 非阻塞判定，不做排队：库存链路上等待等于放大延迟。
func (l *Limiter) Allow() bool {
	if l == nil {
		return true
	}
	return l.l.Allow()
}

// ErrRateLimited 映射到 HTTP 429 / gRPC ResourceExhausted（可退避重试）。
var ErrRateLimited = errs.New(v1.ErrorReason_ERROR_REASON_RATE_LIMITED)

// RateLimit 把同一个 Limiter 挂到任意传输层。
func RateLimit(l *Limiter) middleware.Middleware {
	return func(next middleware.Handler) middleware.Handler {
		return func(ctx context.Context, req any) (any, error) {
			if !l.Allow() {
				return nil, ErrRateLimited
			}
			return next(ctx, req)
		}
	}
}
