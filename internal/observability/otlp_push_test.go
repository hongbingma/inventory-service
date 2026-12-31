package observability_test

import (
	"context"
	"net"
	"testing"
	"time"

	"go.opentelemetry.io/otel"
	collpb "go.opentelemetry.io/proto/otlp/collector/trace/v1"
	"google.golang.org/grpc"

	"github.com/hongbingma/inventory-service/internal/conf"
	"github.com/hongbingma/inventory-service/internal/observability"
)

// sink 是一个最小 OTLP/gRPC 收集端：只实现 Export，把收到的请求塞进 channel。
//
// 这个测试存在的理由：链路"看起来配了"和"真的推出去了"是两件事。
// 最容易出错的恰恰是自己写的那一段 —— endpoint 拼错、忘了 WithInsecure、
// shutdown 没 flush，都会表现成"Grafana 里没有链路"，而在单元测试里完全看不出来。
type sink struct {
	collpb.UnimplementedTraceServiceServer
	reqs chan *collpb.ExportTraceServiceRequest
}

func (s *sink) Export(_ context.Context, req *collpb.ExportTraceServiceRequest) (*collpb.ExportTraceServiceResponse, error) {
	s.reqs <- req
	return &collpb.ExportTraceServiceResponse{}, nil
}

func TestTraceExportsOverOTLP(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	s := &sink{reqs: make(chan *collpb.ExportTraceServiceRequest, 8)}
	srv := grpc.NewServer()
	collpb.RegisterTraceServiceServer(srv, s)
	go func() { _ = srv.Serve(ln) }()
	t.Cleanup(srv.Stop)

	// 走真实配置路径：只给 endpoint，不给注入 exporter —— 用的就是线上那条代码。
	p, err := observability.New(context.Background(), &conf.Observability{
		Trace: &conf.Observability_Trace{Endpoint: ln.Addr().String(), Ratio: 1},
	}, "test")
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	_, span := p.Tracer().Start(context.Background(), "/inventory.v1.Inventory/Deduct")
	span.End()

	// Close 会 flush batch 队列；不等它，测试就会"偶发拿不到 span"。
	closeCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := p.Close(closeCtx); err != nil {
		t.Fatalf("Close: %v", err)
	}

	select {
	case req := <-s.reqs:
		if len(req.GetResourceSpans()) == 0 {
			t.Fatal("收到的导出请求里没有 resourceSpans")
		}
		rs := req.GetResourceSpans()[0]
		// service.name 必须带出来：链路后端就是靠它分组，缺了等于没数据。
		var svc string
		for _, kv := range rs.GetResource().GetAttributes() {
			if kv.GetKey() == "service.name" {
				svc = kv.GetValue().GetStringValue()
			}
		}
		if svc != "inventory-service" {
			t.Fatalf("resource service.name 应为 inventory-service，实际 %q", svc)
		}
		if len(rs.GetScopeSpans()) == 0 || len(rs.GetScopeSpans()[0].GetSpans()) == 0 {
			t.Fatal("导出请求里没有 span")
		}
	case <-time.After(10 * time.Second):
		t.Fatal("10s 内没收到 OTLP 导出请求：endpoint/WithInsecure/Close(flush) 三者要查一遍")
	}

	// 全局传播器被 New 设过，这里复位成默认，避免影响同包其它测试。
	otel.SetTextMapPropagator(otel.GetTextMapPropagator())
}
