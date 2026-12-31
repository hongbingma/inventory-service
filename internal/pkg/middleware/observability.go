package middleware

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"github.com/go-kratos/kratos/v3/errors"
	"github.com/go-kratos/kratos/v3/middleware"
	"github.com/go-kratos/kratos/v3/transport"
	khttp "github.com/go-kratos/kratos/v3/transport/http"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/grpc/metadata"

	"github.com/hongbingma/inventory-service/internal/observability"
	"github.com/hongbingma/inventory-service/internal/pkg/reqsnap"
	"github.com/hongbingma/inventory-service/internal/pkg/requestno"
)

// Tracing 开一个 server span，覆盖"从收到请求到返回"的整段。
//
// 为什么用中间件而不是 grpc StatsHandler / otelhttp：
//   - kratos v3 把 HTTP 与 gRPC 的中间件统一成了 middleware.Middleware 一个签名，
//     写在这里两个协议**自动同一份实现**，不会出现"HTTP 有 trace、gRPC 没有"的漂移。
//   - StatsHandler 只管 gRPC，HTTP 侧还得再包一层 otelhttp，等于把同一件事写两遍。
//
// span 名用 kratos 的 operation（"/inventory.v1.Inventory/Deduct"），
// 不拼 URL：带参数的 path 会让 span 名变成无限集合，链路后端按名字聚合就废了。
func Tracing(tracer trace.Tracer) middleware.Middleware {
	return func(next middleware.Handler) middleware.Handler {
		return func(ctx context.Context, req any) (any, error) {
			kind, op := transportInfo(ctx)

			// 先做上下文传播，再开 span：顺序反了就是"续不上上游的链路"。
			ctx = otel.GetTextMapPropagator().Extract(ctx, carrier(ctx))
			ctx, span := tracer.Start(ctx, op,
				trace.WithSpanKind(trace.SpanKindServer),
				trace.WithAttributes(
					attribute.String("kratos.kind", kind),
					attribute.String("kratos.operation", op),
				),
			)
			defer span.End()

			reply, err := next(ctx, req)
			recordSpanResult(span, err)
			return reply, err
		}
	}
}

// Metrics 记 QPS / 延迟 / 在途。
//
// 放在 Tracing 之后、业务之前：这样即使业务 panic（被 recovery 兜住），指标也已经记了在途增减；
// 且 reason 取自 kratos errors，与错误目录一一对应。
func Metrics(m *observability.Metrics) middleware.Middleware {
	return func(next middleware.Handler) middleware.Handler {
		return func(ctx context.Context, req any) (any, error) {
			kind, op := transportInfo(ctx)
			start := time.Now()
			m.Inflight(kind, 1)
			defer m.Inflight(kind, -1)

			reply, err := next(ctx, req)

			code, reason := errorCode(err)
			m.Observe(kind, op, code, reason, time.Since(start).Seconds())
			return reply, err
		}
	}
}

// AccessLog 只记"失败"与"慢请求"。
//
// 为什么不直接用 kratos 的 logging.Server：它对每条请求都打一行。
// 这个服务是热点扣减服务，QPS 上万时一行一请求就是每秒上万行日志 ——
// 磁盘先满、采集先堵，出问题时反而看不到真正有用的那几行。
//
// 关联手段是 trace_id：日志和链路用同一个 ID，才能在 Grafana 里从一条慢日志跳到完整链路。
//
// req 是 kratos 解码后的请求对象，所以参数在这里就能拿到，不需要在 service 层再记一遍。
// 只有真的要打日志时才渲染（WARN/ERROR/慢请求），正常请求不付任何序列化成本。
func AccessLog(logger *slog.Logger, slow time.Duration, withReq bool) middleware.Middleware {
	return func(next middleware.Handler) middleware.Handler {
		// 命名返回值 + defer 记录：handler panic 时这一行日志仍然要打出来。
		// 顺序执行（先 next 再记日志）的写法在 panic 时永远走不到日志 —— 外层 recovery
		// 会把它变成 500 回给调用方，指标里有这次请求、日志里一行都没有，这种"半边证据"
		// 恰恰是排查 500 时最要命的。这里在 defer 里记完再 panic(p) 交回外层 recovery。
		return func(ctx context.Context, req any) (reply any, err error) {
			kind, op := transportInfo(ctx)
			start := time.Now()
			defer func() {
				if p := recover(); p != nil {
					emitAccess(logger, ctx, kind, op, req, time.Since(start), errPanic{p}, withReq, slow, true)
					panic(p) // 继续上抛：错误的转换/栈打印仍归 recovery 中间件
				}
				emitAccess(logger, ctx, kind, op, req, time.Since(start), err, withReq, slow, false)
			}()
			return next(ctx, req)
		}
	}
}

// errPanic 是"handler 崩了"在日志里的表示。它不实现任何接口，只用来把 panic 值带进
// 统一的 attrs 构造流程（panic 值本身可能是任意类型，直接拼字符串会丢掉类型信息）。
type errPanic struct{ v any }

func (e errPanic) Error() string { return "panic: " + fmt.Sprint(e.v) }

// emitAccess 是 accesslog 的唯一出口：只有"失败"或"慢"才真的打日志，
// 正常请求一条不打（日志量不随 QPS 线性增长）。
func emitAccess(logger *slog.Logger, ctx context.Context, kind, op string, req any,
	dur time.Duration, err error, withReq bool, slow time.Duration, panicked bool) {
	if err == nil && !panicked && dur < slow {
		return // 成功且不慢：一条日志都不打
	}

	code, reason := errorCode(err)
	if panicked {
		code, reason = 500, "PANIC" // 与 recovery 之后返回的 500 对齐
	}
	attrs := []any{
		"kind", kind,
		"operation", op,
		"code", code,
		"reason", reason,
		"latency_ms", float64(dur.Microseconds()) / 1000,
	}
	// trace_id 直接把日志和链路粘在一起；没有采样到的请求这里是空串（不打印）。
	if sc := trace.SpanFromContext(ctx).SpanContext(); sc.IsValid() {
		attrs = append(attrs, "trace_id", sc.TraceID().String())
	}
	// 幂等键是排查"重放/冲突"的唯一线索，放在日志里（不进指标）。
	if rn, ok := requestno.RequestNoFromContext(ctx); ok && rn != "" {
		attrs = append(attrs, "request_no", rn)
	}
	// 参数与 metadata 只在"需要排查"的日志里出现：失败（4xx/5xx）、慢请求、panic。
	if withReq {
		snap := reqsnap.New(kind, op, req)
		snap.Meta = reqMeta(ctx)
		attrs = append(attrs, snap.Attrs()...)
	}

	// 级别按语义分档，而不是"有错就 ERROR"：
	// 4xx 是客户端/业务正常分支（库存不足、幂等键缺失），打成 ERROR 会让告警天天响；
	// 5xx 才是服务自己的问题，必须 ERROR + 进告警通道。
	//
	// 两个例外，都属于"调用方/预算"侧而不是服务端缺陷：
	//   499 CLIENT_CLOSED —— 对面先走了（客户端取消、压测窗口收尾），应答根本没人读；
	//   504 TIMEOUT       —— 等的时候预算用尽，降级为 WARN，但仍计进指标看比例。
	switch {
	case panicked:
		attrs = append(attrs, "err", err)
		logger.Error("handler panicked", attrs...)
	case err == nil:
		logger.Warn("slow request", attrs...)
	case code >= 500 && code != 504:
		attrs = append(attrs, "err", err)
		logger.Error("request failed", attrs...)
	default:
		attrs = append(attrs, "err", err)
		logger.Warn("request rejected", attrs...)
	}
}

// reqMeta 取白名单 header/metadata。HTTP 取 header，gRPC 取 metadata，两者键名一致（小写）。
func reqMeta(ctx context.Context) map[string]string {
	return reqsnap.PickMeta(func(k string) string {
		tr, ok := transport.FromServerContext(ctx)
		if !ok {
			return ""
		}
		if t, ok := tr.(khttp.Transporter); ok && t.Request() != nil {
			return t.Request().Header.Get(k)
		}
		if md, ok := metadata.FromIncomingContext(ctx); ok {
			return firstOrEmpty(md.Get(k))
		}
		return ""
	})
}

// transportInfo 从 kratos 的 transport 上下文取协议与方法名；取不到就退化成 ("unknown","")，
// 绝不 panic —— 可观测性自身不能成为故障源。
func transportInfo(ctx context.Context) (kind, operation string) {
	tr, ok := transport.FromServerContext(ctx)
	if !ok {
		return "unknown", ""
	}
	return string(tr.Kind()), tr.Operation()
}

// errorCode 把 kratos 错误拆成 (code, reason)；
// 成功是 (0, "OK")，非 kratos 错误是 (500, "INTERNAL")。
func errorCode(err error) (int32, string) {
	if err == nil {
		return 0, "OK"
	}
	if e := errors.FromError(err); e != nil {
		return e.Code, e.Reason
	}
	return 500, "INTERNAL"
}

func recordSpanResult(span trace.Span, err error) {
	if err == nil {
		return
	}
	code, reason := errorCode(err)
	span.SetAttributes(
		attribute.Int("error.code", int(code)),
		attribute.String("error.reason", reason),
	)
	// 只有 5xx 才把 span 标成错误：4xx（参数错/库存不足）是正常的业务分支，
	// 标成错误会让"错误率"面板失去意义 —— 这恰恰是错误目录分档的意义。
	if code >= 500 {
		span.SetStatus(codes.Error, reason)
		span.RecordError(err)
	}
}

// carrier 把不同协议的 header 适配成 otel 的 TextMapCarrier。
type carrierFunc struct {
	get  func(string) string
	set  func(string, string)
	keys func() []string
}

func (c carrierFunc) Get(k string) string { return c.get(k) }
func (c carrierFunc) Set(k, v string)     { c.set(k, v) }
func (c carrierFunc) Keys() []string      { return c.keys() }

func carrier(ctx context.Context) carrierFunc {
	tr, ok := transport.FromServerContext(ctx)
	if !ok {
		return emptyCarrier()
	}
	switch t := tr.(type) {
	case khttp.Transporter:
		if req := t.Request(); req != nil {
			return carrierFunc{
				get:  func(k string) string { return req.Header.Get(k) },
				set:  func(k, v string) { req.Header.Set(k, v) },
				keys: func() []string { return headerKeys(req.Header) },
			}
		}
	default:
		if md, ok := metadata.FromIncomingContext(ctx); ok {
			return carrierFunc{
				get:  func(k string) string { return firstOrEmpty(md.Get(k)) },
				set:  func(k, v string) { md.Set(k, v) },
				keys: func() []string { return mdKeys(md) },
			}
		}
	}
	return emptyCarrier()
}

func emptyCarrier() carrierFunc {
	return carrierFunc{
		get:  func(string) string { return "" },
		set:  func(string, string) {},
		keys: func() []string { return nil },
	}
}

func headerKeys(h map[string][]string) []string {
	out := make([]string, 0, len(h))
	for k := range h {
		out = append(out, k)
	}
	return out
}

func mdKeys(md metadata.MD) []string {
	out := make([]string, 0, len(md))
	for k := range md {
		out = append(out, k)
	}
	return out
}

func firstOrEmpty(vs []string) string {
	if len(vs) == 0 {
		return ""
	}
	return vs[0]
}
