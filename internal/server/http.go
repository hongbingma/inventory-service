// Package server 只做"传输层装配"：地址、超时、中间件链、路由注册、文档端点。
// 任何业务判断都不该出现在这里。
package server

import (
	"log/slog"
	"net/http"
	"time"

	"github.com/go-kratos/kratos/v3/middleware"
	"github.com/go-kratos/kratos/v3/middleware/recovery"
	khttp "github.com/go-kratos/kratos/v3/transport/http"
	"golang.org/x/time/rate"
	"google.golang.org/protobuf/types/known/durationpb"

	"github.com/hongbingma/inventory-service/docs"

	v1 "github.com/hongbingma/inventory-service/api/inventory/v1"
	"github.com/hongbingma/inventory-service/internal/conf"
	"github.com/hongbingma/inventory-service/internal/observability"
	middlewarex "github.com/hongbingma/inventory-service/internal/pkg/middleware"
	"github.com/hongbingma/inventory-service/internal/pkg/requestno"
	"github.com/hongbingma/inventory-service/internal/pkg/validate"
	"github.com/hongbingma/inventory-service/internal/service"
)

const healthPath = "/healthz"

// MiddlewareSet 把"两个协议必须共用同一实例"的横切件集中在一处。
//
// 纪律：HTTP 与 gRPC 共享同一个 Limiter。若各建一个，gRPC 侧就绕开限流，
// Redis 抖动时会把单行库存打穿 —— 这是双协议最典型的事故。
type MiddlewareSet struct {
	Limiter *middlewarex.Limiter

	obs    *observability.Provider
	logger *slog.Logger
	// 慢请求阈值：超过就单独打一条，和"失败必打"是两条独立的取数口径。
	slow time.Duration
	// withReq 决定失败/慢请求日志里是否带请求参数与 metadata（conf 可关）。
	withReq bool
}

func NewMiddlewareSet(c *conf.App, cObs *conf.Observability, obs *observability.Provider, logger *slog.Logger) *MiddlewareSet {
	rl := int(c.GetRateLimit())
	if rl <= 0 {
		rl = 200
	}
	return &MiddlewareSet{
		Limiter: middlewarex.NewLimiter(rate.Limit(rl), rl),
		obs:     obs,
		logger:  logger,
		slow:    50 * time.Millisecond,
		withReq: !cObs.GetDisableRequestLog(),
	}
}

// Observability 是**两个协议共用**的那一段链，顺序即语义：
//
//	recovery → tracing → metrics → requestno → accesslog → timeout → handler
//
// 顺序为什么这样定：
//   - tracing 在 metrics 之前：指标里要能拿到 trace_id 对应的那次调用（反过来就漏了自身耗时）。
//   - requestno 在 accesslog 之前：日志要把幂等键（x-request-no / gRPC metadata）直接打出来，
//     放在它后面的话中间件读不到，只能靠调用方自己带——排重放问题时正需要这个键。
//   - accesslog 在 metrics 之后：日志要带"已经算出的 latency/code"，且慢请求判断不受采样影响。
//   - recovery 必须最外层：panic 也要被记成一次失败请求，否则指标会"少一笔"。
func (m *MiddlewareSet) Observability() []middleware.Middleware {
	return []middleware.Middleware{
		middlewarex.Tracing(m.obs.Tracer()),
		middlewarex.Metrics(m.obs.Metrics),
	}
}

// AccessLog 单独一段，由装配方插在 requestno **之后**：
// 它要读幂等键，而幂等键是 requestno 中间件放进 ctx 的，顺序反了就永远是空。
func (m *MiddlewareSet) AccessLog() []middleware.Middleware {
	return []middleware.Middleware{middlewarex.AccessLog(m.logger, m.slow, m.withReq)}
}

// NewHTTPServer 组装 kratos HTTP server。
func NewHTTPServer(c *conf.Server, app *conf.App, svc *service.Service, mws *MiddlewareSet, logger *slog.Logger) *khttp.Server {
	opts := []khttp.ServerOption{
		khttp.Address(addr(c.GetHttp().GetAddr(), ":8000")),
		khttp.Timeout(dur(c.GetHttp().GetTimeout(), 30*time.Millisecond)),
		khttp.Middleware(
			append([]middleware.Middleware{recovery.Recovery()},
				append(mws.Observability(),
					append(append([]middleware.Middleware{requestno.RequestNo()}, mws.AccessLog()...),
						middlewarex.Timeout(dur(app.GetRequestTimeout(), 30*time.Millisecond)),
						// 校验放最里层（timeout 之后、handler 之前）：这样 metrics/accesslog
						// 仍记录得到"被校验拒掉"的请求，否则统计里等于没发生过。
						validate.Middleware(validate.Validate))...,
				)...,
			)...,
		),
		// v3 把 json / protojson 拆成两个 codec：application/json 默认不再能
		// Unmarshal proto 消息，所以这里显式装 protojson 编解码。
		khttp.RequestDecoder(middlewarex.DecodeRequest),
		khttp.ResponseEncoder(middlewarex.EncodeResponse),
	}
	srv := khttp.NewServer(opts...)
	v1.RegisterInventoryHTTPServer(srv, svc)

	// 作用域中间件：写接口强制幂等键、扣减/预锁限流；读接口与 /healthz 不受影响。
	registerOps(srv.Use, mws.Limiter)

	srv.HandleFunc(healthPath, func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	})
	registerDocs(srv)
	return srv
}

// registerOps 是"按 operation 挂横切能力"的唯一入口，HTTP 与 gRPC 共用。
//
// kratos 的坑：matcher.Add 对同一 selector 是 **覆盖** 而不是追加，
// 所以同一个 operation 上的多个中间件必须一次性传进来；
// 分两次 srv.Use 会静默丢掉前一次，表现为"幂等键校验莫名其妙不生效"。
func registerOps(use func(selector string, ms ...middleware.Middleware), lim *middlewarex.Limiter) {
	use(v1.OperationInventoryDeduct, requestno.RequireRequestNo(), middlewarex.RateLimit(lim))
	use(v1.OperationInventoryConfirm, requestno.RequireRequestNo())
	use(v1.OperationInventoryRollback, requestno.RequireRequestNo())
	use(v1.OperationInventoryLock, requestno.RequireRequestNo(), middlewarex.RateLimit(lim))

	// 运营接口靠自身状态幂等，**不要求** x-request-no；但必须限流 ——
	// 回收/重建会拿行锁，被人刷等于对热点行做压测。
	use(v1.OperationInventoryCloseLockOrder, middlewarex.RateLimit(lim))
	use(v1.OperationInventoryReclaimLockOrder, middlewarex.RateLimit(lim))
	use(v1.OperationInventoryHandoffLockOrder, middlewarex.RateLimit(lim))
	use(v1.OperationInventoryRebuildBuckets, middlewarex.RateLimit(lim))

	use(v1.OperationInventoryReconcileLockOrder, middlewarex.RateLimit(lim))
	use(v1.OperationInventoryReconcileInventory, middlewarex.RateLimit(lim))
	use(v1.OperationInventoryCreateAutoLockPlan, middlewarex.RateLimit(lim))
	use(v1.OperationInventoryListAutoLockPlans, middlewarex.RateLimit(lim))

	use(v1.OperationInventoryAddInventory, requestno.RequireRequestNo(), middlewarex.RateLimit(lim))
	use(v1.OperationInventoryBatchAddInventory, requestno.RequireRequestNo(), middlewarex.RateLimit(lim))
	use(v1.OperationInventoryBatchGetInventory, middlewarex.RateLimit(lim))
	use(v1.OperationInventoryAdjustInventory, requestno.RequireRequestNo(), middlewarex.RateLimit(lim))
	use(v1.OperationInventoryMergeInventory, middlewarex.RateLimit(lim))
	use(v1.OperationInventoryRecycleInventory, middlewarex.RateLimit(lim))
}

// registerDocs 把规范打进二进制（docs 包 go:embed），容器里不挂卷也能打开。
//
// 用精确路径而不是 /docs/ 前缀：kratos 的 HandleFunc 走内部路由，
// 前缀路由在"静态文件"场景下容易和 /{inventory_id} 抢匹配。
func registerDocs(srv *khttp.Server) {
	srv.HandleFunc("/docs/openapi.json", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json; charset=utf-8")
		_, _ = w.Write(docs.OpenAPI)
	})
	srv.HandleFunc("/docs/swagger.html", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		_, _ = w.Write(docs.SwaggerHTML)
	})
	// 错误码目录同样是契约的一部分，跟 openapi 一起打进二进制：
	// 调用方排查 412/503 时应该看到"该不该重试"，而不是去翻代码。
	srv.HandleFunc("/docs/errors.md", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/markdown; charset=utf-8")
		_, _ = w.Write(docs.ErrorsMD)
	})
	srv.HandleFunc("/docs", func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, "/docs/swagger.html", http.StatusFound)
	})
}

// addr / dur 是 conf 可空字段的兜底：配置缺省不该让服务起不来。
func addr(v, def string) string {
	if v == "" {
		return def
	}
	return v
}

func dur(d *durationpb.Duration, def time.Duration) time.Duration {
	if d == nil {
		return def
	}
	v := time.Duration(d.GetSeconds())*time.Second + time.Duration(d.GetNanos())
	if v <= 0 {
		return def
	}
	return v
}
