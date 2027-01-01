package server

import (
	"time"

	"github.com/go-kratos/kratos/v3/middleware"
	"github.com/go-kratos/kratos/v3/middleware/recovery"

	middlewarex "github.com/hongbingma/inventory-service/internal/pkg/middleware"
	"github.com/hongbingma/inventory-service/internal/pkg/requestno"
	"github.com/hongbingma/inventory-service/internal/pkg/validate"
)

// Chain 返回 HTTP 与 gRPC **共用**的那一条中间件链。
//
// 为什么集中在一个函数里：这条链原来是两个注册点各写一遍，而且为了把切片拼进去
// 用了三层嵌套 append（`append(a, append(b, append(c, d...)...)...)`）—— 读的人
// 得从最里面往外拆才能知道顺序。双协议最怕的是"两边顺序悄悄不一样"，这种写法本身
// 就在邀请漂移。现在顺序只在这里定义一次，两个 server 各自只负责把自己的 timeout 预算传进来。
//
// 顺序即语义，外 → 内：
//
// recovery → tracing → metrics → requestno → accesslog → timeout → validate → handler
//
//   - recovery 最外层：panic 也要被记成一次失败请求，否则指标会"少一笔"；
//     accesslog 加了 defer 之后自己就能留下 panic 那一行（code=500 reason=PANIC）。
//   - tracing 在 metrics 之前：指标里要能拿到这次调用的 trace_id；反过来就漏了自身耗时。
//   - requestno 在 accesslog 之前：日志要把幂等键（x-request-no / gRPC metadata）直接打出来，
//     放在它后面中间件读不到，只能指望调用方自己带。
//   - accesslog 在 metrics 之后：日志要带"已经算出的 latency/code"，且慢请求判断不受采样影响。
//   - timeout 在内层：超时预算只该覆盖"真正干活"的那段，不该把观测与日志的耗时算进去。
//   - validate 最里层：必须在 metrics/accesslog 之内，否则"被校验拒掉"的请求在统计里
//     等于没发生过；也必须在 handler 之前，否则白跑一次业务逻辑。
func (m *MiddlewareSet) Chain(timeout time.Duration) []middleware.Middleware {
	chain := make([]middleware.Middleware, 0, 8)
	chain = append(chain, recovery.Recovery())
	chain = append(chain, m.Observability()...)
	chain = append(chain, requestno.RequestNo())
	chain = append(chain, m.AccessLog()...)
	chain = append(chain, middlewarex.Timeout(timeout))
	chain = append(chain, validate.Middleware(validate.Validate))
	return chain
}
