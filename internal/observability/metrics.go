package observability

import (
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
)

// Metrics 是本服务对外暴露的指标集合。
//
// 设计口径（为什么不直接抄一份 dashboards 的指标名）：
//   - 只有四个维度的 label：kind（http/grpc）、operation（路由或方法名）、code（数字码）、reason（原因）。
//     这四个都是**有界的**（路由数是代码量、reason 是枚举），所以序列数不会随流量膨胀。
//   - 延迟直方图不带 code/reason：它们在失败路径上会把分桶数乘上 14 个原因，收益远小于成本。
//   - 在途数按 kind 分：这是过载判断的第一手信号，比 QPS 更早反映"队列在堆"。
type Metrics struct {
	handled   *prometheus.CounterVec
	duration  *prometheus.HistogramVec
	inflight  *prometheus.GaugeVec
	buildInfo *prometheus.GaugeVec
}

func newMetrics(reg *prometheus.Registry, version string) *Metrics {
	buildInfo := prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Namespace: "inventory",
		Name:      "build_info",
		Help:      "构建信息，恒为 1，用版本号做 label 便于 join",
	}, []string{"version"})

	m := &Metrics{
		handled: prometheus.NewCounterVec(prometheus.CounterOpts{
			Namespace: "inventory",
			Subsystem: "server",
			Name:      "handled_total",
			Help:      "请求总数，按协议/方法/码/原因切分（禁止加 sku、tenant、order_no 等高基数 label）",
		}, []string{"kind", "operation", "code", "reason"}),
		duration: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Namespace: "inventory",
			Subsystem: "server",
			Name:      "handling_seconds",
			Help:      "处理耗时（秒），只按协议/方法切分",
			// 0.5ms ~ 4s，指数分桶：热点路径 p50 在 1~10ms 量级，
			// 线性分桶在这个区间会全部落进同一个桶，看不出变化。
			Buckets: prometheus.ExponentialBuckets(0.0005, 2, 14),
		}, []string{"kind", "operation"}),
		inflight: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Namespace: "inventory",
			Subsystem: "server",
			Name:      "inflight_requests",
			Help:      "当前在途请求数",
		}, []string{"kind"}),
		buildInfo: buildInfo,
	}

	reg.MustRegister(m.handled, m.duration, m.inflight, m.buildInfo)

	// Go 运行时 + 进程指标：goroutine 数、heap、GC、fd、RSS。
	// 这是"服务自己在干什么"的最便宜一路信号 —— 比 cadvisor 更贴近进程，
	// 且不依赖宿主权限（Docker Desktop 上 cAdvisor 经常拿不到数据）。
	// 为什么不用默认 registry：DefaultRegisterer 会把它们混进别人的 /metrics，
	// 排查时"这批指标是谁的"就说不清了。
	reg.MustRegister(collectors.NewGoCollector(), collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}))
	m.buildInfo.WithLabelValues(version).Set(1)
	return m
}

// Observe 记一次请求。kind/operation 由中间件从 kratos transport 取，code/reason 来自 kratos errors。
func (m *Metrics) Observe(kind, operation string, code int32, reason string, seconds float64) {
	m.handled.WithLabelValues(kind, operation, itoa(code), reason).Inc()
	m.duration.WithLabelValues(kind, operation).Observe(seconds)
}

// Inflight 增减在途计数，供中间件 defer 调用。
func (m *Metrics) Inflight(kind string, delta float64) {
	m.inflight.WithLabelValues(kind).Add(delta)
}

// itoa 避免在热点路径上引 strconv 产生额外分配（label 值最终会被 prometheus 复制，但这里少一次）。
func itoa(v int32) string {
	if v == 0 {
		return "0"
	}
	var buf [11]byte
	i := len(buf)
	neg := v < 0
	if neg {
		v = -v
	}
	for v > 0 {
		i--
		buf[i] = byte('0' + v%10)
		v /= 10
	}
	if neg {
		i--
		buf[i] = '-'
	}
	return string(buf[i:])
}
