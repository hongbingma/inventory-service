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

type workerPlan struct {
	conc        int
	total       int // >0 表示按数量跑
	limiter     *rate.Limiter
	newReq      func(seq int64) (*v1.DeductRequest, string)
	client      loadClient
	keepSamples bool
	// live 非空时，每完成一个请求就累加一次：soak 的采样器靠它算增量 QPS，不需要读 result。
	live *liveCounters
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
