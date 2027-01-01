package observability

import (
	"time"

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

	// 存储层（PostgreSQL / Redis）。这三个指标回答的是"服务的时间花在哪"：
	// server span 只告诉你"这个请求慢"，慢在 SQL、慢在 Lua、还是慢在等连接池，
	// 得靠下面这组区分。label 同样守基数纪律：op 是 SQL 动词（SELECT/UPDATE/…），
	// cmd 是 Redis 命令名（eval/hgetall/pipeline…），都只有几十个取值。
	dbDuration    *prometheus.HistogramVec
	redisDuration *prometheus.HistogramVec

	// 结算循环（settle loop）。这是账务收敛的唯一动力，它卡住时对外**完全看不出来**：
	// 扣减照常 200，只是 wq / consumed_quantity 不再涨。所以必须自己在 /metrics 上留信号，
	// 否则"结算停了三天"只能等到 Reclaim 时才发现。
	//   rounds_total         一轮一条，按本轮主结果切分（settled/idle/busy/failed）
	//   batch_seconds        单轮耗时
	//   cycle_seconds        走完一圈的耗时 —— 它就是单条锁单结算延迟的上界
	//   cycle_inflight_seconds 当前这一圈已经跑了多久（圈子没走完时 cycle_seconds 没有样本，
	//                        这一条是唯一能发现"永远走不完一圈"的信号）
	settleRounds        *prometheus.CounterVec
	settleBatch         *prometheus.HistogramVec
	settleCycle         prometheus.Histogram
	settleCycleInflight prometheus.Gauge
	settleInterval      prometheus.Gauge

	// 锁单额度就地补充（top-up）。为什么必须单独一片指标：它是"桶路径没塌"的唯一解释变量 ——
	// 吞吐掉下来时，看 topup 的成败比看 QPS 更早定位到"额度搬不动了"。
	//   topup_total     按触发源（auto/big_order）× 结果切分
	//   topup_quantity  单次搬多少（分位数掉到 1 附近说明阈值算出来的量已经不够用了）
	drainSeconds *prometheus.HistogramVec

	topupTotal    *prometheus.CounterVec
	topupQuantity *prometheus.HistogramVec

	// registry 留着给 RegisterDBPool：连接池的指标必须从 pool.Stat() 现读，
	// 没法在构造时定值（池子是启动之后才建的）。
	reg *prometheus.Registry
}

// PoolStat 是 pgxpool.Stat 的子集。用接口而不是直接引 pgxpool：
// observability 包不该为了一组 gauge 去认识 pgx。
type PoolStat interface {
	AcquireCount() int64
	AcquireDuration() time.Duration
	EmptyAcquireCount() int64
	CanceledAcquireCount() int64
	TotalConns() int32
	IdleConns() int32
	MaxConns() int32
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
		reg:       reg,
	}

	// 存储层直方图：起点比 server 那个更低（Redis 的 HGET 常在 100µs 量级），
	// 否则子毫秒的动作全挤在第一个桶，看不出"是不是慢了"。
	m.dbDuration = prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Namespace: "inventory",
		Subsystem: "db",
		Name:      "query_seconds",
		Help:      "单条 SQL 的执行耗时（不含等连接），按 SQL 动词切分",
		Buckets:   prometheus.ExponentialBuckets(0.0001, 2, 15),
	}, []string{"op"})
	m.redisDuration = prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Namespace: "inventory",
		Subsystem: "redis",
		Name:      "cmd_seconds",
		Help:      "单条 Redis 命令的耗时（含 Lua 脚本执行），按命令名切分",
		Buckets:   prometheus.ExponentialBuckets(0.00005, 2, 16),
	}, []string{"cmd"})

	m.settleRounds = prometheus.NewCounterVec(prometheus.CounterOpts{
		Namespace: "inventory",
		Subsystem: "settle",
		Name:      "rounds_total",
		Help:      "结算轮次，按本轮主结果切分：settled 有搬账 / idle 空转 / busy 全被别人抢锁 / failed 有错",
	}, []string{"result"})
	m.settleBatch = prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Namespace: "inventory",
		Subsystem: "settle",
		Name:      "batch_seconds",
		Help:      "单轮结算耗时（取一批 + 逐个搬账）",
		// 心跳间隔默认 200ms、单轮预算 500ms，所以分桶要覆盖 1ms~1s 这段，
		// 尤其是"贴着 200ms"的那几档 —— 超过它就说明这一轮吃掉了整个心跳。
		Buckets: prometheus.ExponentialBuckets(0.001, 2, 11),
	}, []string{"result"})
	m.settleCycle = prometheus.NewHistogram(prometheus.HistogramOpts{
		Namespace: "inventory",
		Subsystem: "settle",
		Name:      "cycle_seconds",
		Help:      "走完一圈（覆盖全部活跃锁单）的耗时，即单条锁单结算延迟的上界",
		Buckets:   prometheus.ExponentialBuckets(1, 2, 12), // 1s ~ ~34min
	})
	m.settleCycleInflight = prometheus.NewGauge(prometheus.GaugeOpts{
		Namespace: "inventory",
		Subsystem: "settle",
		Name:      "cycle_inflight_seconds",
		Help:      "当前这一圈已耗时；持续超过 2×期望一圈耗时说明结算跟不上新增锁单",
	})
	m.settleInterval = prometheus.NewGauge(prometheus.GaugeOpts{
		Namespace: "inventory",
		Subsystem: "settle",
		Name:      "interval_seconds",
		Help:      "当前生效的轮询间隔（空闲退避会让它逐轮翻倍）；它是 wq 滞后的解释变量，不是目标值",
	})

	// 收口前的排空（见 biz/drain.go 与 ADR-0015）。它替代的是"固定静默期"，
	// 所以最该看的不是秒数而是 result 分布：
	//   timeout 变多 = 有请求卡在扣减与落账之间（或 drain_timeout 配得太紧）
	//   stale        = 计数漂移，说明有进程崩在扣减与落账之间
	m.drainSeconds = prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Namespace: "inventory",
		Subsystem: "gate",
		Name:      "drain_seconds",
		Help:      "关闸后等到在途计数归零的耗时；ok 时它应当只有毫秒级（一个轮询间隔 + 一次 Redis RTT）",
		Buckets:   prometheus.ExponentialBuckets(0.001, 2, 12),
	}, []string{"op", "result"})

	m.topupTotal = prometheus.NewCounterVec(prometheus.CounterOpts{
		Namespace: "inventory",
		Subsystem: "lock",
		Name:      "topup_total",
		Help:      "锁单额度就地补充的次数，按 trigger(auto/big_order) × result(ok/skipped/rebuilt/no_bucket/unknown/error) 切分",
	}, []string{"trigger", "result"})
	m.topupQuantity = prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Namespace: "inventory",
		Subsystem: "lock",
		Name:      "topup_quantity",
		Help:      "单次补量搬进桶的额度；分位数长期贴着 1 说明阈值算出来的量已经跟不上消耗速度",
		Buckets:   prometheus.ExponentialBuckets(1, 4, 10),
	}, []string{"trigger"})

	reg.MustRegister(m.handled, m.duration, m.inflight, m.buildInfo, m.dbDuration, m.redisDuration,
		m.settleRounds, m.settleBatch, m.settleCycle, m.settleCycleInflight, m.settleInterval,
		m.topupTotal, m.topupQuantity, m.drainSeconds)

	// Go 运行时 + 进程指标：goroutine 数、heap、GC、fd、RSS。
	// 这是"服务自己在干什么"的最便宜一路信号 —— 比 cadvisor 更贴近进程，
	// 且不依赖宿主权限（Docker Desktop 上 cAdvisor 经常拿不到数据）。
	// 为什么不用默认 registry：DefaultRegisterer 会把它们混进别人的 /metrics，
	// 排查时"这批指标是谁的"就说不清了。
	reg.MustRegister(collectors.NewGoCollector(), collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}))
	m.buildInfo.WithLabelValues(version).Set(1)
	return m
}

// ObserveDB 记一条 SQL 的执行耗时。op 是 SQL 动词，由 data 层的 pgx tracer 提取。
func (m *Metrics) ObserveDB(op string, seconds float64) {
	if m == nil {
		return
	}
	m.dbDuration.WithLabelValues(op).Observe(seconds)
}

// ObserveRedis 记一条 Redis 命令（含 Lua）的耗时。cmd 是命令名。
func (m *Metrics) ObserveRedis(cmd string, seconds float64) {
	if m == nil {
		return
	}
	m.redisDuration.WithLabelValues(cmd).Observe(seconds)
}

// ObserveSettleRound 记一轮结算的耗时与主结果。result 的取值见 metric help，共四个。
func (m *Metrics) ObserveSettleRound(result string, seconds float64) {
	if m == nil {
		return
	}
	m.settleRounds.WithLabelValues(result).Inc()
	m.settleBatch.WithLabelValues(result).Observe(seconds)
}

// ObserveSettleCycle 记一整圈的耗时。只在真的走完一圈且这圈干过活时调用。
func (m *Metrics) ObserveSettleCycle(seconds float64) {
	if m == nil {
		return
	}
	m.settleCycle.Observe(seconds)
}

// SetSettleCycleInflight 记当前这一圈已耗时（走完一圈时归零）。
func (m *Metrics) SetSettleCycleInflight(seconds float64) {
	if m == nil {
		return
	}
	m.settleCycleInflight.Set(seconds)
}

// SetSettleInterval 记当前生效的结算间隔（退避时会翻倍）。
//
// 为什么必须暴露它：结算"变慢"时有两个完全不同的原因 —— 活太多（cycle 变长）
// 和没活（退避到 30s）。没有这条 gauge，两者在指标上长得一模一样。
// ObserveTopUp 记录一次额度就地补充（biz.TopUpMetrics 的实现）。
//
// result 的六种取值，只有后两种需要报警：
//
//	ok        补成功
//	skipped   判定到了但没得补 / 单子已终态 / 别的实例刚补过（正常现象，尤其多 pod 时）
//	rebuilt   桶族缺失，已按 DB 事实重建（自愈路径生效，属于"有问题但已修好"）
//	no_bucket 桶族缺失且重建也失败（要查 Redis 可用性）
//	unknown   Redis 结局未知，按约定不重试（要查 Redis 抖动；额度不会丢，会在回收时还给 sq）
//	error     事务侧失败（要查 DB）
func (m *Metrics) ObserveTopUp(trigger, result string, quantity float64) {
	m.topupTotal.WithLabelValues(trigger, result).Inc()
	if quantity > 0 {
		m.topupQuantity.WithLabelValues(trigger).Observe(quantity)
	}
}

func (m *Metrics) SetSettleInterval(seconds float64) {
	if m == nil {
		return
	}
	m.settleInterval.Set(seconds)
}

// RegisterDBPool 把连接池的累计量挂成 CounterFunc / GaugeFunc。
//
// 为什么要动 pool.Stat()：pgx 的 QueryTracer 是从"已拿到连接"开始计时的，
// 请求卡在等连接的排队时间根本不会进 span。pgxpool 自己在 Stat 里累计了
// AcquireCount / AcquireDuration，rate(acquire_seconds_total)/rate(acquire_total)
// 就是平均排队时长 —— 这一路信号不用改任何仓储代码就能拿到。
func (m *Metrics) RegisterDBPool(stat func() PoolStat) {
	if m == nil || m.reg == nil {
		return
	}
	m.reg.MustRegister(
		prometheus.NewCounterFunc(prometheus.CounterOpts{
			Namespace: "inventory", Subsystem: "db", Name: "pool_acquire_total",
			Help: "从连接池取连接的次数（成功取到，含等待）",
		}, func() float64 { return float64(stat().AcquireCount()) }),
		prometheus.NewCounterFunc(prometheus.CounterOpts{
			Namespace: "inventory", Subsystem: "db", Name: "pool_acquire_seconds_total",
			Help: "在连接池排队等待的累计秒数；除以 pool_acquire_total 即平均等待",
		}, func() float64 { return stat().AcquireDuration().Seconds() }),
		prometheus.NewCounterFunc(prometheus.CounterOpts{
			Namespace: "inventory", Subsystem: "db", Name: "pool_empty_acquire_total",
			Help: "池子空、必须新建或等待的连接获取次数（>0 说明并发已经顶到 MaxConns）",
		}, func() float64 { return float64(stat().EmptyAcquireCount()) }),
		prometheus.NewCounterFunc(prometheus.CounterOpts{
			Namespace: "inventory", Subsystem: "db", Name: "pool_canceled_acquire_total",
			Help: "等连接时被 ctx 取消的次数（请求超时先打在这里）",
		}, func() float64 { return float64(stat().CanceledAcquireCount()) }),
		prometheus.NewGaugeFunc(prometheus.GaugeOpts{
			Namespace: "inventory", Subsystem: "db", Name: "pool_conns_max",
			Help: "MaxConns",
		}, func() float64 { return float64(stat().MaxConns()) }),
		prometheus.NewGaugeFunc(prometheus.GaugeOpts{
			Namespace: "inventory", Subsystem: "db", Name: "pool_conns_total",
			Help: "池内连接总数（含使用中与空闲）",
		}, func() float64 { return float64(stat().TotalConns()) }),
		prometheus.NewGaugeFunc(prometheus.GaugeOpts{
			Namespace: "inventory", Subsystem: "db", Name: "pool_conns_idle",
			Help: "空闲连接数；长期为 0 而 acquire_total 在涨，就是池子不够",
		}, func() float64 { return float64(stat().IdleConns()) }),
	)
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

// ObserveDrain 记一次收口前排空（biz.DrainMetrics 的实现）。
//
// op 是 edit / reclaim；result 是 ok / timeout / stale / error。
// 只有 ok 是正常值：另外三种都意味着"没等到确定的排空就放行了"，
// 后果统一是少卖（额度从桶里扣掉、明细被终态拒收），不会超卖。
func (m *Metrics) ObserveDrain(op, result string, seconds float64) {
	if m == nil {
		return
	}
	m.drainSeconds.WithLabelValues(op, result).Observe(seconds)
}
