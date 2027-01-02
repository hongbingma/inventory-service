package main

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"golang.org/x/time/rate"

	v1 "github.com/hongbingma/inventory-service/api/inventory/v1"
)

// rateLimiter 只是 rate.Limiter 的别名：让 main.go 不必直接依赖 x/time/rate。
type rateLimiter = rate.Limiter

func newRateLimiter(qps float64, burst int) *rate.Limiter {
	return rate.NewLimiter(rate.Limit(qps), burst)
}

type deductRequest = v1.DeductRequest

// newReqFactory 生成"唯一 order_no + 唯一幂等键"的请求工厂。
// 两者都按 runID+seq 派生：既保证唯一，又不会复跑时撞上历史键。
func newReqFactory(tenant, sku, warehouse, qty, runID int64, tag string) func(seq int64) (*v1.DeductRequest, string) {
	return func(seq int64) (*v1.DeductRequest, string) {
		no := fmt.Sprintf("LT-%s-%d-%d", tag, runID%1e9, seq)
		return &v1.DeductRequest{
			TenantId: tenant, SkuId: sku, WarehouseId: warehouse,
			Quantity: qty, OrderNo: no,
		}, no
	}
}

// result 是"一个压测窗口"的汇总。
//
// 两种使用方式：
//   - load：keepSamples=true，lat 保留全部样本，末位精确分位数；
//   - soak：keepSamples=false，只用每秒 bucket 看趋势，内存不随"时长 × QPS"线性涨。
type result struct {
	total, ok int64
	sum       time.Duration
	lat       []time.Duration
	reasons   map[string]int64
	series    []bucket
}

type bucket struct {
	sec     int
	count   int64
	errs    int64
	latency []time.Duration
}

// maxBucketSamples 每个秒桶最多留多少延迟样本。
// soak 跑 30 分钟、每秒上千请求时，全留会吃掉几十 MB；留前 N 个足够算分位，也足够看趋势。
const maxBucketSamples = 2000

// mixPlan 是"边打边改"的写侧：每 every 笔扣减跟一次编辑库存。
//
// 为什么混在扣减 worker 里、而不是单开 goroutine：配比（ratio）只有这样才是真配比——
// 单开 goroutine 只能给"每秒几次"的绝对速率，扣减一快一慢，配比就漂了。
// 统计**必须分开**（deduct 的分位里不能掺编辑的延迟），否则 p99 会被一次 COLLECT 路径的
// 编辑拉爆，读的人会以为扣减变慢了。
type mixPlan struct {
	every  int64 // 每 N 笔扣减跟一次编辑
	delta  int64 // 编辑时往上加多少（target = 当前 sq + [1,delta]）
	invID  int64
	client loadClient

	mu      sync.Mutex
	ok      int64
	fail    int64
	sum     time.Duration
	reasons map[string]int64
	modes   map[string]int64
}

func (m *mixPlan) stats() (ok, fail int64, mean time.Duration, reasons, modes map[string]int64) {
	m.mu.Lock()
	defer m.mu.Unlock()
	mean = 0
	if n := m.ok + m.fail; n > 0 {
		mean = m.sum / time.Duration(n)
	}
	return m.ok, m.fail, mean, m.reasons, m.modes
}

// edit 走"读当前 sq → 设 target = sq + delta"。
//
// 为什么带 expected_version：商户面本来就要求 CAS，不带就是"人工应急"语义，
// 压测要压的正是带 CAS 的那条路。并发下另一个编辑先提交会拿 STALE_VERSION——
// 那是正常的写冲突，单独计数，不算失败。
func (m *mixPlan) edit(ctx context.Context, seq int64) {
	t0 := time.Now()
	defer func() {
		m.mu.Lock()
		m.sum += time.Since(t0)
		m.mu.Unlock()
	}()

	g, err := m.client.Get(ctx, m.invID)
	var mode, reason string
	switch {
	case err != nil:
		mode, reason = "", "GET_FAILED"
	default:
		delta := m.delta
		if delta <= 0 {
			delta = 1
		}
		// 增量按"第几次编辑"轮转，而不是按 seq 取模：编辑点本身就是 seq%every==0 的时刻，
		// 按 seq 取模会永远落在同一个余数上（every==delta 时恒等于 1），补货幅度就成了常量。
		inc := (seq/m.every)%delta + 1
		reqNo := fmt.Sprintf("MIX-%d-%d", m.invID, seq)
		mode, reason = m.client.SetQuantity(ctx, &v1.SetInventoryQuantityRequest{
			InventoryId:     m.invID,
			TargetSq:        g.GetSq() + inc,
			ExpectedVersion: g.GetVersion(),
			Operator:        "loadtest-mix",
			Reason:          "混合压测：模拟商家补货",
		}, reqNo)
	}

	m.mu.Lock()
	defer m.mu.Unlock()
	if reason == "OK" {
		m.ok++
		m.modes[mode]++
	} else {
		m.fail++
		m.reasons[reason]++
	}
}

type workerPlan struct {
	conc        int
	total       int // >0 表示按数量跑
	limiter     *rate.Limiter
	newReq      func(seq int64) (*v1.DeductRequest, string)
	client      loadClient
	keepSamples bool
	// live 非空时，每完成一个请求就累加一次：soak 的采样器靠它算增量 QPS，不需要读 result。
	live *liveCounters
	// mix 非空时：每 mix.every 笔扣减跟一次编辑库存（写侧），统计独立。
	mix *mixPlan
	// deadline 是压测窗口的硬终点：晚于它才返回的请求属于"关窗口时的尾巴"，
	// 既不算成功也不算失败（否则 soak 的 0.1% 错误率全由收尾竞态贡献）。
	deadline time.Time
}

func run(ctx context.Context, p workerPlan) *result {
	res := &result{reasons: map[string]int64{}}
	if p.conc <= 0 {
		return res
	}
	var (
		mu      sync.Mutex
		wg      sync.WaitGroup
		counter atomic.Int64
		buckets []*bucket
	)
	start := time.Now()

	for w := 0; w < p.conc; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				if ctx.Err() != nil {
					return
				}
				seq := counter.Add(1)
				if p.total > 0 && seq > int64(p.total) {
					return
				}
				if p.limiter != nil {
					if werr := p.limiter.Wait(ctx); werr != nil {
						return
					}
				}
				req, reqNo := p.newReq(seq)

				t0 := time.Now()
				reason := p.client.Deduct(ctx, req, reqNo)
				dur := time.Since(t0)

				// 压测窗口关闭时在途的请求会拿到 canceled / 504，那是工具自己关窗口的账。
				// 两个判据都要看：ctx 已结束时直接退出；否则按"返回时刻是否越过窗口终点"过滤。
				if reason != "OK" {
					if ctx.Err() != nil {
						return
					}
					if !p.deadline.IsZero() && time.Now().After(p.deadline) {
						continue
					}
				}
				if p.live != nil {
					p.live.record(reason == "OK")
				}
				sec := int(time.Since(start).Seconds())

				mu.Lock()
				res.total++
				if reason == "OK" {
					res.ok++
				}
				res.sum += dur
				if p.keepSamples {
					res.lat = append(res.lat, dur)
				}
				res.reasons[reason]++
				for len(buckets) <= sec {
					buckets = append(buckets, &bucket{sec: len(buckets)})
				}
				b := buckets[sec]
				b.count++
				if reason != "OK" {
					b.errs++
				}
				if len(b.latency) < maxBucketSamples {
					b.latency = append(b.latency, dur)
				}
				mu.Unlock()

				// 写侧放在扣减之后：编辑本身是慢操作（可能走收口），
				// 放在前面会把 worker 从"扣减节奏"里拽出来，前几十毫秒的 QPS 全是假的。
				if p.mix != nil && p.mix.every > 0 && seq%p.mix.every == 0 {
					p.mix.edit(ctx, seq)
				}
			}
		}()
	}
	wg.Wait()

	for _, b := range buckets {
		if b != nil && b.count > 0 {
			res.series = append(res.series, *b)
		}
	}
	return res
}
