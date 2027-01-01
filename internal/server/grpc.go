package server

import (
	"log/slog"
	"time"

	"github.com/go-kratos/kratos/v3/middleware"
	"github.com/go-kratos/kratos/v3/middleware/recovery"
	kgrpc "github.com/go-kratos/kratos/v3/transport/grpc"

	v1 "github.com/hongbingma/inventory-service/api/inventory/v1"
	"github.com/hongbingma/inventory-service/internal/conf"
	middlewarex "github.com/hongbingma/inventory-service/internal/pkg/middleware"
	"github.com/hongbingma/inventory-service/internal/pkg/requestno"
	"github.com/hongbingma/inventory-service/internal/pkg/validate"
	"github.com/hongbingma/inventory-service/internal/service"
)

// NewGRPCServer 组装 gRPC server。
//
// 与 HTTP 共用同一个 service 实现、同一份 registerOps 清单、同一个 Limiter：
// 三个"同一"是保证两个协议不漂移的全部机制。
func NewGRPCServer(c *conf.Server, app *conf.App, svc *service.Service, mws *MiddlewareSet, logger *slog.Logger) *kgrpc.Server {
	srv := kgrpc.NewServer(
		kgrpc.Address(addr(c.GetGrpc().GetAddr(), ":9000")),
		kgrpc.Timeout(dur(c.GetGrpc().GetTimeout(), dur(app.GetRequestTimeout(), 30*time.Millisecond))),
		// 与 HTTP 同一段观测链（同一份实现、同一个 provider）：
		// 双协议最容易出的问题就是"gRPC 有 trace、HTTP 没有"，这里从结构上消掉。
		kgrpc.Middleware(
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
	)
	v1.RegisterInventoryServer(srv, svc)
	registerOps(srv.Use, mws.Limiter)
	return srv
}
