// Package observability 把可观测性的三件事收敛到一个地方：日志、指标、链路。
//
// 为什么单开一个包而不是散在 server/biz 里：
//   - 三者的**初始化**（provider、registry、propagator）都是进程级的单例，
//     必须有一个唯一入口，否则各 server 各建一个 tracer provider 就是两份采样、两条链路。
//   - 三者的**使用**必须遵循同一套"基数纪律"，把纪律写在这个包的注释里，
//     比写进 code review 清单更可靠。
//
// 纪律（违反任何一条都会先杀掉监控而不是救你）：
//  1. 指标 label 只允许 kind（http/grpc）、operation（路由/方法名）、code（数字）、reason（错误原因）。
//     禁止 sku / tenant / order_no / request_no —— 这些是高基数，一上就是几百万条时间序列。
//  2. 日志只记失败与慢请求，成功走采样；热点上"每条一行日志"等于自杀。
//  3. 链路只在用例边界开 span，不在每个函数上开；采样率按调用量给（默认 5%）。
package observability

import (
	"context"
	"fmt"
	"log/slog"

	"github.com/prometheus/client_golang/prometheus"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/trace"

	"github.com/hongbingma/inventory-service/internal/conf"
)

const instrumentationName = "github.com/hongbingma/inventory-service"

// Provider 是进程级可观测性入口。进程退出前必须调用一次 Close：
// 否则 batcher 里没导出的 span 会直接丢，等于花了开销却没数据。
type Provider struct {
	// Registry 只装本服务自己的指标，不去污染 prometheus.DefaultRegisterer：
	// 默认 registry 里还挂着 go/runtime 的采集器，和自己建的在 /metrics 上混在一起不好排查。
	Registry *prometheus.Registry
	Metrics  *Metrics

	tp     *sdktrace.TracerProvider
	tracer trace.Tracer
	closer func(context.Context) error
}

type options struct {
	exporter sdktrace.SpanExporter
	registry *prometheus.Registry
}

// Option 只给测试用（注入内存 exporter / 独立 registry），生产装配走配置文件。
type Option func(*options)

// WithExporter 注入自定义 span 导出器（测试里用内存 exporter 断言链路）。
func WithExporter(e sdktrace.SpanExporter) Option {
	return func(o *options) { o.exporter = e }
}

func WithRegistry(r *prometheus.Registry) Option {
	return func(o *options) { o.registry = r }
}

// New 初始化可观测性。version 进 resource 与 build_info，用于"这次上线是哪版"。
func New(ctx context.Context, c *conf.Observability, version string, opts ...Option) (*Provider, error) {
	o := options{registry: prometheus.NewRegistry()}
	for _, opt := range opts {
		opt(&o)
	}

	tp, shutdown, err := newTracerProvider(ctx, c.GetTrace(), version, o.exporter)
	if err != nil {
		return nil, fmt.Errorf("初始化链路: %w", err)
	}

	// 传播器是跨进程链路的唯一约定：W3C traceparent + baggage。
	// 不设的话，本服务发出的 span 是孤儿，上游的 trace 在这里断掉。
	otel.SetTextMapPropagator(propagation.NewCompositeTextMapPropagator(
		propagation.TraceContext{}, propagation.Baggage{},
	))

	p := &Provider{
		Registry: o.registry,
		Metrics:  newMetrics(o.registry, version),
		tp:       tp,
		tracer:   tp.Tracer(instrumentationName, trace.WithInstrumentationVersion(version)),
		closer:   shutdown,
	}
	return p, nil
}

// Tracer 给中间件用。名字固定，便于在 Jaeger/Tempo 里按 instrumentation 过滤。
func (p *Provider) Tracer() trace.Tracer { return p.tracer }

// Close 冲刷未导出的 span 并停 exporter。超时控制交给调用方。
func (p *Provider) Close(ctx context.Context) error {
	if p.closer == nil {
		return nil
	}
	return p.closer(ctx)
}

// LogLevel 把配置里的字符串变成 slog 级别，非法值退回 info 并告警。
//
// 为什么不支持运行时热改：slog 的 LevelVar 能做到，但一个库存服务的日志级别
// 不应该成为"线上随手改"的旋钮 —— 改级别要伴随重启，这是纪律不是懒。
func LogLevel(logger *slog.Logger, level string) slog.Level {
	switch level {
	case "debug":
		return slog.LevelDebug
	case "warn":
		return slog.LevelWarn
	case "error":
		return slog.LevelError
	case "", "info":
		return slog.LevelInfo
	default:
		logger.Warn("未知日志级别，退回 info", "level", level)
		return slog.LevelInfo
	}
}
