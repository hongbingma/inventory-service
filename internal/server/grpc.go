package server

import (
	"time"

	kgrpc "github.com/go-kratos/kratos/v3/transport/grpc"

	v1 "github.com/hongbingma/inventory-service/api/inventory/v1"
	"github.com/hongbingma/inventory-service/internal/conf"
	"github.com/hongbingma/inventory-service/internal/service"
)

// NewGRPCServer 组装 gRPC server。
//
// 与 HTTP 共用同一个 service 实现、同一份 registerOps 清单、同一个 Limiter：
// 三个"同一"是保证两个协议不漂移的全部机制。
func NewGRPCServer(c *conf.Server, app *conf.App, svc *service.Service, mws *MiddlewareSet) *kgrpc.Server {
	srv := kgrpc.NewServer(
		kgrpc.Address(addr(c.GetGrpc().GetAddr(), ":9000")),
		kgrpc.Timeout(dur(c.GetGrpc().GetTimeout(), dur(app.GetRequestTimeout(), 30*time.Millisecond))),
		// 与 HTTP 共用同一条链（chain.go 里定义一次）：双协议最容易出的问题就是
		// "gRPC 有 trace、HTTP 没有"，这里从结构上消掉。
		kgrpc.Middleware(mws.Chain(dur(app.GetRequestTimeout(), 30*time.Millisecond))...),
	)
	v1.RegisterInventoryServer(srv, svc)
	registerOps(srv.Use, mws.Limiter)
	return srv
}
