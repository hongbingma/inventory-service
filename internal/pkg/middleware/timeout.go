package middleware

import (
	"context"
	"time"

	"github.com/go-kratos/kratos/v3/middleware"
)

// Timeout 给每个请求一个硬超时预算。
//
// 若上游已经给出了更紧的 deadline（gRPC 客户端常见），保留更早的那个，
// 绝不把已经被取消的请求又延长。
func Timeout(d time.Duration) middleware.Middleware {
	return func(next middleware.Handler) middleware.Handler {
		return func(ctx context.Context, req any) (any, error) {
			if dl, ok := ctx.Deadline(); ok && time.Until(dl) <= d {
				return next(ctx, req)
			}
			ctx, cancel := context.WithTimeout(ctx, d)
			defer cancel()
			return next(ctx, req)
		}
	}
}
