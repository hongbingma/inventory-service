package observability

import (
	"context"
	"fmt"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracegrpc"
	"go.opentelemetry.io/otel/sdk/resource"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"

	"github.com/hongbingma/inventory-service/internal/conf"
)

// newTracerProvider 建 tracer provider。
//
// 三种状态，明确区分而不是"配错了就静默跑"：
//   - endpoint 为空：不导出，但仍建 SDK provider（中间件里的 span 调用有真实对象，
//     不用到处判 nil）；同时用 NeverSample，省掉无意义的 span 开销。
//   - endpoint 给了：OTLP/gRPC + batch exporter（5s 一批），失败由 SDK 自己重试。
//   - 注入 exporter（测试）：绕开网络。
//
// 采样用 ParentBased：上游已经决定采样的链路必须跟着采，否则一条 trace 只有半截。
func newTracerProvider(ctx context.Context, c *conf.Observability_Trace, version string, injected sdktrace.SpanExporter) (*sdktrace.TracerProvider, func(context.Context) error, error) {
	res, err := resource.New(ctx,
		resource.WithAttributes(
			// 这三个属性是链路后端唯一能用来分组/过滤的字段，必须给全。
			attribute.String("service.name", serviceName(c.GetServiceName())),
			attribute.String("service.version", version),
			attribute.String("deployment.environment", "default"),
		),
	)
	if err != nil {
		return nil, nil, fmt.Errorf("resource: %w", err)
	}

	ratio := c.GetRatio()
	if ratio <= 0 {
		ratio = 0.05 // 默认 5%：本服务调用量大，全采会把 collector 打满
	}
	if ratio > 1 {
		ratio = 1
	}

	opts := []sdktrace.TracerProviderOption{
		sdktrace.WithResource(res),
		sdktrace.WithSampler(sdktrace.ParentBased(sdktrace.TraceIDRatioBased(ratio))),
	}

	switch {
	case injected != nil:
		// 注入的（测试用）走同步导出：断言时不必等 batch 刷盘，避免 flaky。
		opts = append(opts, sdktrace.WithSyncer(injected))
	case c.GetEndpoint() != "":
		exp, err := otlptracegrpc.New(ctx,
			otlptracegrpc.WithEndpoint(c.GetEndpoint()),
			// 内网 collector 走明文；跨网段时把 TLS 交给 service mesh，不在进程里配证书。
			otlptracegrpc.WithInsecure(),
		)
		if err != nil {
			return nil, nil, fmt.Errorf("otlp exporter: %w", err)
		}
		opts = append(opts, sdktrace.WithBatcher(exp))
	default:
		opts = append(opts, sdktrace.WithSampler(sdktrace.NeverSample()))
	}

	tp := sdktrace.NewTracerProvider(opts...)
	// Shutdown 会 flush batch 队列；ctx 超时就丢，这是可接受的取舍（不能因此阻塞退出）。
	return tp, tp.Shutdown, nil
}

func serviceName(s string) string {
	if s == "" {
		return "inventory-service"
	}
	return s
}
