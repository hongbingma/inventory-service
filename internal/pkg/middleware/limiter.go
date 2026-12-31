package middleware

import (
	"context"
	"math"
	"strconv"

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
	// retryAfter 是"退避多久才有下一个令牌"的粗算值（1/r 上取整，至少 1s）。
	// 限流错误必须带这个数字：只回一句 429，调用方只能瞎试，往往 50ms 后重试，效果等于没限流。
	retryAfter int
}

func NewLimiter(r rate.Limit, burst int) *Limiter {
	ra := 1
	if r > 0 {
		if secs := math.Ceil(1 / float64(r)); secs > 1 {
			ra = int(secs)
		}
	}
	return &Limiter{l: rate.NewLimiter(r, burst), retryAfter: ra}
}

// Allow 非阻塞判定，不做排队：库存链路上等待等于放大延迟。
func (l *Limiter) Allow() bool {
	if l == nil {
		return true
	}
	return l.l.Allow()
}

// ErrRateLimited 映射到 HTTP 429 / gRPC ResourceExhausted（可退避重试）。
// 保留它是为了给"没有实例"的地方（测试、日志）一个稳定值；真正返回给调用方的是带
// metadata.retry_after 的版本，见 limitErr。
var ErrRateLimited = errs.New(v1.ErrorReason_ERROR_REASON_RATE_LIMITED)

// limitErr 每次现造一个带 retry_after 的错误：metadata 里必须有具体秒数，
// 而 retry_after 依赖该实例的配额，不能用一个包级常量糊过去。
func (l *Limiter) limitErr() error {
	if l == nil {
		return ErrRateLimited
	}
	return errs.NewMeta(v1.ErrorReason_ERROR_REASON_RATE_LIMITED, map[string]string{
		errs.MetaRetryAfter: strconv.Itoa(l.retryAfter),
	})
}

// RateLimit 把同一个 Limiter 挂到任意传输层。
func RateLimit(l *Limiter) middleware.Middleware {
	return func(next middleware.Handler) middleware.Handler {
		return func(ctx context.Context, req any) (any, error) {
			if !l.Allow() {
				return nil, l.limitErr()
			}
			return next(ctx, req)
		}
	}
}
