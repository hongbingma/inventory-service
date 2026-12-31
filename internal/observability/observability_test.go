package observability_test

import (
	"context"
	"errors"
	"log/slog"
	"strings"
	"testing"
	"time"

	kerrors "github.com/go-kratos/kratos/v3/errors"
	"github.com/go-kratos/kratos/v3/middleware"
	"github.com/go-kratos/kratos/v3/transport"
	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
	"go.opentelemetry.io/otel"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"

	"github.com/hongbingma/inventory-service/internal/conf"
	"github.com/hongbingma/inventory-service/internal/observability"
	middlewarex "github.com/hongbingma/inventory-service/internal/pkg/middleware"
)

// fakeTransporter 只实现 kratos transport.Transporter 的最小面，
// 让中间件能在不带真 server 的情况下跑起来 —— 观测代码本身也要能被测。
type fakeTransporter struct {
	kind transport.Kind
	op   string
}

func (f fakeTransporter) Kind() transport.Kind            { return f.kind }
func (f fakeTransporter) Endpoint() string                { return "inventory.test:9000" }
func (f fakeTransporter) Operation() string               { return f.op }
func (f fakeTransporter) RequestHeader() transport.Header { return nil }
func (f fakeTransporter) ReplyHeader() transport.Header   { return nil }

func newProvider(t *testing.T, exp sdktrace.SpanExporter) (*observability.Provider, *prometheus.Registry) {
	t.Helper()
	reg := prometheus.NewRegistry()
	p, err := observability.New(context.Background(), &conf.Observability{
		Trace: &conf.Observability_Trace{Ratio: 1, ServiceName: "inventory-test"},
	}, "test", observability.WithExporter(exp), observability.WithRegistry(reg))
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	t.Cleanup(func() { _ = p.Close(context.Background()) })
	otel.SetTextMapPropagator(otel.GetTextMapPropagator()) // 保持全局传播器不变
	return p, reg
}

// 目的是钉死两个口径：span 名用 operation（不是 URL），qps/延迟按 kind+operation 落。
func TestTracingAndMetricsMiddleware(t *testing.T) {
	exp := tracetest.NewInMemoryExporter()
	p, reg := newProvider(t, exp)

	chain := middleware.Chain(
		middlewarex.Tracing(p.Tracer()),
		middlewarex.Metrics(p.Metrics),
	)

	ctx := transport.NewServerContext(context.Background(), fakeTransporter{
		kind: transport.KindGRPC, op: "/inventory.v1.Inventory/Deduct",
	})
	if _, err := chain(func(context.Context, any) (any, error) {
		return nil, kerrors.New(412, "INSUFFICIENT_STOCK", "库存不足")
	})(ctx, nil); err == nil {
		t.Fatal("期望返回错误")
	}

	spans := exp.GetSpans()
	if len(spans) != 1 {
		t.Fatalf("期望 1 个 span，实际 %d", len(spans))
	}
	if got := spans[0].Name; got != "/inventory.v1.Inventory/Deduct" {
		t.Fatalf("span 名应为 operation，实际 %q", got)
	}
	// 412 是业务分支，不该把 span 标成 Error（否则错误率面板失去意义）。
	if spans[0].Status.Code.String() == "Error" {
		t.Fatal("4xx 业务错误不应把 span 标成 Error")
	}

	if got := counterValue(t, reg, "inventory_server_handled_total", map[string]string{
		"kind": "grpc", "operation": "/inventory.v1.Inventory/Deduct", "code": "412", "reason": "INSUFFICIENT_STOCK",
	}); got != 1 {
		t.Fatalf("handled_total 应为 1，实际 %v", got)
	}
}

// 5xx 必须标成 Error + 记录错误：这是"服务端故障"和"业务拒绝"的分界线。
func TestTracingMarksServerError(t *testing.T) {
	exp := tracetest.NewInMemoryExporter()
	p, _ := newProvider(t, exp)

	chain := middleware.Chain(middlewarex.Tracing(p.Tracer()))
	ctx := transport.NewServerContext(context.Background(), fakeTransporter{kind: transport.KindHTTP, op: "/inventory.v1.Inventory/AdjustInventory"})
	_, _ = chain(func(context.Context, any) (any, error) {
		return nil, kerrors.New(500, "INTERNAL", "内部错误")
	})(ctx, nil)

	spans := exp.GetSpans()
	if len(spans) != 1 || spans[0].Status.Code.String() != "Error" {
		t.Fatalf("5xx 应标成 Error，实际 %+v", spans)
	}
}

// 日志只记失败/慢请求：成功且快的请求一条都不打（这是热点服务不被日志淹掉的前提）。
func TestAccessLogOnlyLogsFailureOrSlow(t *testing.T) {
	var buf strings.Builder
	logger := slog.New(slog.NewJSONHandler(&buf, &slog.HandlerOptions{Level: slog.LevelDebug}))
	mw := middlewarex.AccessLog(logger, 10*time.Millisecond, true)
	ctx := transport.NewServerContext(context.Background(), fakeTransporter{kind: transport.KindGRPC, op: "/x/Y"})

	// 1) 成功且快：无日志
	if _, err := mw(func(context.Context, any) (any, error) { return nil, nil })(ctx, nil); err != nil {
		t.Fatal(err)
	}
	if buf.Len() != 0 {
		t.Fatalf("成功快请求不应有日志，实际：%s", buf.String())
	}

	// 2) 失败：必打，且带 code/reason
	buf.Reset()
	_, _ = mw(func(context.Context, any) (any, error) {
		return nil, kerrors.New(429, "RATE_LIMITED", "限流")
	})(ctx, nil)
	// 429 是业务拒绝（4xx 域），按语义是 WARN 而不是 ERROR：否则告警天天响。
	if !strings.Contains(buf.String(), "RATE_LIMITED") || !strings.Contains(buf.String(), `"level":"WARN"`) {
		t.Fatalf("失败请求日志不对：%s", buf.String())
	}

	// 3) 5xx 才是 ERROR
	buf.Reset()
	_, _ = mw(func(context.Context, any) (any, error) {
		return nil, kerrors.New(500, "INTERNAL", "内部错误")
	})(ctx, nil)
	if !strings.Contains(buf.String(), `"level":"ERROR"`) || !strings.Contains(buf.String(), "request failed") {
		t.Fatalf("5xx 应为 ERROR：%s", buf.String())
	}

	// 4) 慢但成功：单独一条 slow request
	buf.Reset()
	_, _ = mw(func(context.Context, any) (any, error) {
		time.Sleep(15 * time.Millisecond)
		return nil, nil
	})(ctx, nil)
	if !strings.Contains(buf.String(), "slow request") {
		t.Fatalf("慢请求未记录：%s", buf.String())
	}
}

func TestMetricsInflightReturnsToZero(t *testing.T) {
	exp := tracetest.NewInMemoryExporter()
	p, reg := newProvider(t, exp)
	chain := middleware.Chain(middlewarex.Metrics(p.Metrics))
	ctx := transport.NewServerContext(context.Background(), fakeTransporter{kind: transport.KindGRPC, op: "/x/Z"})

	if _, err := chain(func(context.Context, any) (any, error) {
		return nil, errors.New("boom")
	})(ctx, nil); err == nil {
		t.Fatal("期望错误")
	}
	for _, m := range gather(t, reg) {
		if m.GetName() == "inventory_server_inflight_requests" {
			if v := m.GetMetric()[0].GetGauge().GetValue(); v != 0 {
				t.Fatalf("在途数应回到 0，实际 %v", v)
			}
		}
	}
}

func gather(t *testing.T, reg *prometheus.Registry) []*dto.MetricFamily {
	t.Helper()
	mfs, err := reg.Gather()
	if err != nil {
		t.Fatalf("gather: %v", err)
	}
	return mfs
}

func counterValue(t *testing.T, reg *prometheus.Registry, name string, labels map[string]string) float64 {
	t.Helper()
	for _, mf := range gather(t, reg) {
		if mf.GetName() != name {
			continue
		}
		for _, m := range mf.GetMetric() {
			ok := true
			for k, v := range labels {
				matched := false
				for _, l := range m.GetLabel() {
					if l.GetName() == k && l.GetValue() == v {
						matched = true
					}
				}
				if !matched {
					ok = false
				}
			}
			if ok {
				return m.GetCounter().GetValue()
			}
		}
	}
	return 0
}
