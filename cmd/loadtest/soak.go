package main

import (
	"bufio"
	"context"
	"fmt"
	"io"
	"net/http"
	"os"
	"sort"
	"strings"
	"sync/atomic"
	"time"

	v1 "github.com/hongbingma/inventory-service/api/inventory/v1"
	"github.com/spf13/cobra"
)

// soak 和 load 的区别不是"时长"，而是"看什么"：
// load 看"能打多快"，soak 看"打很久以后还稳不稳"——内存、goroutine、在途请求有没有单调爬升。
func newSoakCmd(cf *commonFlags) *cobra.Command {
	var (
		concurrency int
		duration    time.Duration
		qps         float64
		warmup      time.Duration
		interval    time.Duration
		metricsURL  string
		failOnLeak  bool
		maxErrRate  float64
	)

	cmd := &cobra.Command{
		Use:   "soak",
		Short: "长稳压测：周期性采样 /metrics，判断内存与 goroutine 是否单调上升",
		Long: "长稳压测（soak test）。\n\n" +
			"以固定并发持续打同一 SKU，每 --interval 采一次服务端 /metrics：\n" +
			"  goroutines / heap / RSS  看有没有泄漏；\n" +
			"  inflight                 看在途请求有没有堆积；\n" +
			"  客户端 QPS / 错误率       看吞吐有没有随时间衰减。\n\n" +
			"结束时用「前 5 个样本 vs 后 5 个样本」的中位数做趋势判定：\n" +
			"goroutine 涨 30%+ 且超过 10 个、或 RSS 涨 30%+ 且超过 16MB，判为「疑似泄漏」。\n" +
			"这类问题在 30 秒的 load 里根本看不出来，只有长稳压测才暴露。",
		Example: "  loadtest soak --concurrency 100 --duration 30m\n" +
			"  loadtest soak --concurrency 50 --duration 2h --interval 60s --fail-on-leak\n" +
			"  loadtest soak --proto http --metrics http://127.0.0.1:6060/metrics --duration 10m",
		RunE: func(cmd *cobra.Command, _ []string) error {
			if concurrency <= 0 {
				return withCode(1, "--concurrency 必须 > 0")
			}
			if duration < interval {
				return withCode(1, "--duration(%s) 至少要是 --interval(%s) 的 2 倍，否则采不到趋势", duration, interval)
			}
			return runSoak(cf, soakOpts{
				conc: concurrency, duration: duration, qps: qps, warmup: warmup,
				interval: interval, metricsURL: metricsURL, failOnLeak: failOnLeak, maxErrRate: maxErrRate,
			})
		},
	}
	cmd.Flags().IntVar(&concurrency, "concurrency", 100, "并发量（同时在途请求数）")
	cmd.Flags().DurationVar(&duration, "duration", 30*time.Minute, "长稳时长")
	cmd.Flags().Float64Var(&qps, "qps", 0, "全局限速（0 = 不限）")
	cmd.Flags().DurationVar(&warmup, "warmup", 10*time.Second, "预热时长，不计入统计")
	cmd.Flags().DurationVar(&interval, "interval", 30*time.Second, "采样与打印间隔")
	cmd.Flags().StringVar(&metricsURL, "metrics", "http://127.0.0.1:6060/metrics", "服务端 /metrics 地址；空 = 不采服务端指标")
	cmd.Flags().BoolVar(&failOnLeak, "fail-on-leak", false, "判定疑似泄漏时以退出码 3 结束（放进 CI 用）")
	cmd.Flags().Float64Var(&maxErrRate, "max-error-rate", 0.01, "错误率阈值，超过以退出码 2 结束")
	return cmd
}

type soakOpts struct {
	conc       int
	duration   time.Duration
	qps        float64
	warmup     time.Duration
	interval   time.Duration
	metricsURL string
	failOnLeak bool
	maxErrRate float64
}

// liveCounters 是给采样器看的"实时累计量"。
// 单独用原子变量而不是去读 result（它被 mutex 保护、且属于 run 的内部状态），
// 采样器和压测协程之间就只共享这两个计数器，不需要任何锁。
type liveCounters struct {
	total atomic.Int64
	ok    atomic.Int64
}

type sample struct {
	at       time.Duration
	qps      float64
	errPct   float64
	gotSrv   bool
	gorouts  float64
	rssMB    float64
	heapMB   float64
	inflight float64
}

func runSoak(cf *commonFlags, o soakOpts) error {
	addr := cf.resolveAddr()
	c, err := dial(cf.proto, addr, cf.timeout)
	if err != nil {
		return withCode(1, "连接 %s 失败: %v", addr, err)
	}
	defer c.Close()

	if err := waitReady(c, cf.readyTimeout); err != nil {
		return withCode(1, "%v", err)
	}

	invID, sku, path, err := cf.prepare(c)
	if err != nil {
		return withCode(1, "%v", err)
	}
	fmt.Printf("备料: inventory_id=%d sku=%d\n路径: %s\n", invID, sku, path)
	fmt.Printf("soak: 并发 %d, 时长 %s, 采样间隔 %s, metrics=%s\n", o.conc, o.duration, o.interval, o.metricsURL)

	if o.metricsURL != "" {
		if _, merr := fetchMetrics(o.metricsURL); merr != nil {
			fmt.Fprintf(os.Stderr, "警告: 首次采样 %s 失败（%v），后续会继续重试；不影响压测本身\n", o.metricsURL, merr)
		}
	}

	limiter := cf.newLimiter(o.qps)
	runID := time.Now().UnixNano()
	ctx := context.Background()

	if o.warmup > 0 {
		fmt.Printf("预热 %s ...\n", o.warmup)
		warmCtx, cancel := context.WithTimeout(ctx, o.warmup)
		run(warmCtx, workerPlan{
			conc: minInt(o.conc, 16), limiter: limiter,
			newReq: cf.reqFactory(sku, runID, "warm"), client: c,
		})
		cancel()
	}

	runCtx, cancel := context.WithTimeout(ctx, o.duration)
	defer cancel()

	// 基线在预热之后取：预热也走真实扣减，会进 wq。
	// 取之前先等一轮落账：预热自己的 in-flight 明细还没 flush，否则它们会被算进本轮增量。
	if cf.settleWait > 0 {
		time.Sleep(cf.settleWait)
	}
	base, berr := c.ReconcileInventory(ctx, invID)
	if berr != nil {
		base = &v1.ReconcileInventoryReply{}
		fmt.Fprintf(os.Stderr, "读基线对账失败（按 0 计）: %v\n", berr)
	}

	live := &liveCounters{}
	start := time.Now()

	// 采样协程：每 interval 取一次客户端累计量与服务端 /metrics，算增量后打印一行。
	samples := make([]sample, 0, int(o.duration/o.interval)+2)
	loadDone := make(chan struct{})
	done := make(chan struct{})
	go func() {
		defer close(done)
		printSoakHeader()
		lastTotal, lastOK := int64(0), int64(0)
		lastAt := start
		t := time.NewTicker(o.interval)
		defer t.Stop()
		take := func() {
			now := time.Now()
			total, ok := live.total.Load(), live.ok.Load()
			dt := now.Sub(lastAt).Seconds()
			s := sample{at: now.Sub(start)}
			if dt > 0 {
				s.qps = float64(total-lastTotal) / dt
				if d := total - lastTotal; d > 0 {
					s.errPct = float64(d-(ok-lastOK)) * 100 / float64(d)
				}
			}
			lastTotal, lastOK, lastAt = total, ok, now

			if o.metricsURL != "" {
				if m, merr := fetchMetrics(o.metricsURL); merr == nil {
					s.gotSrv = true
					s.gorouts, s.rssMB, s.heapMB, s.inflight = m.goroutines, m.rssMB, m.heapMB, m.inflight
				}
			}
			samples = append(samples, s)
			printSoakRow(s)
		}
		// 只在整点采样：压测结束的那一刻不补样本——
		// 那时候 inflight 已经归零、goroutine 已经回收，补出来的行全是假象。
		for {
			select {
			case <-runCtx.Done():
				return
			case <-loadDone:
				return
			case <-t.C:
				take()
			}
		}
	}()

	start = time.Now()
	mix := cf.newMix(c, invID)
	res := run(runCtx, workerPlan{
		conc: o.conc, limiter: limiter, newReq: cf.reqFactory(sku, runID, "main"),
		client: c, live: live, deadline: start.Add(o.duration), mix: mix,
	})
	elapsed := time.Since(start)
	close(loadDone) // 先停采样，避免末尾那一行采到"压测已经结束"的假状态
	<-done
	cancel()

	printSoakSummary(os.Stdout, res, samples, elapsed, o)
	if mix != nil {
		printMixReport(os.Stdout, mix)
	}
	if cf.csv != "" {
		if werr := writeSoakCSV(cf.csv, samples); werr != nil {
			fmt.Fprintf(os.Stderr, "写 csv 失败: %v\n", werr)
		} else {
			fmt.Printf("采样已写入 %s\n", cf.csv)
		}
	}
	if cf.settleWait > 0 {
		time.Sleep(cf.settleWait)
	}
	if rep, rerr := c.ReconcileInventory(ctx, invID); rerr == nil {
		printReconcile(os.Stdout, res, base, rep, cf.qty)
	} else {
		fmt.Fprintf(os.Stderr, "读库存对账失败: %v\n", rerr)
	}

	if res.total > 0 {
		errRate := float64(res.total-res.ok) / float64(res.total)
		if errRate > o.maxErrRate {
			return withCode(2, "错误率 %.2f%% 超过阈值 %.2f%%", errRate*100, o.maxErrRate*100)
		}
	}
	if o.failOnLeak {
		if verdict, leak := leakVerdict(samples); leak {
			return withCode(3, "疑似泄漏: %s", verdict)
		}
	}
	return nil
}

// ---- 服务端 /metrics 采样 ----

type metricsSample struct {
	goroutines float64
	rssMB      float64
	heapMB     float64
	inflight   float64
	handled    float64
}

// fetchMetrics 只解析需要的几个指标，不做通用 exposition 解析：
// 通用解析至少要几百行，而这里只关心"有没有爬升"，够用即可。
func fetchMetrics(url string) (metricsSample, error) {
	hc := &http.Client{Timeout: 3 * time.Second}
	resp, err := hc.Get(url)
	if err != nil {
		return metricsSample{}, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return metricsSample{}, fmt.Errorf("HTTP %d", resp.StatusCode)
	}
	return parseMetrics(resp.Body)
}

func parseMetrics(r io.Reader) (metricsSample, error) {
	var m metricsSample
	sc := bufio.NewScanner(r)
	sc.Buffer(make([]byte, 0, 64*1024), 4*1024*1024)
	found := false
	for sc.Scan() {
		line := strings.TrimSpace(sc.Text())
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		fields := strings.Fields(line)
		if len(fields) < 2 {
			continue
		}
		name := fields[0]
		if i := strings.IndexByte(name, '{'); i >= 0 {
			name = name[:i]
		}
		var v float64
		if _, err := fmt.Sscanf(fields[len(fields)-1], "%g", &v); err != nil {
			continue
		}
		switch name {
		case "go_goroutines":
			m.goroutines = v
			found = true
		case "process_resident_memory_bytes":
			m.rssMB = v / (1024 * 1024)
			found = true
		case "go_memstats_heap_alloc_bytes":
			m.heapMB = v / (1024 * 1024)
			found = true
		case "inventory_server_inflight_requests":
			// 按 kind 分了几条，这里求和：看的是"总在途有没有堆积"。
			m.inflight += v
		case "inventory_server_handled_total":
			m.handled += v
		}
	}
	if err := sc.Err(); err != nil {
		return m, err
	}
	if !found {
		return m, fmt.Errorf("没解析到任何目标指标（地址是不是指到了别的服务？）")
	}
	return m, nil
}

// ---- soak 输出 ----

func printSoakHeader() {
	fmt.Printf("\n%-9s %8s %7s %9s %11s %9s %9s\n",
		"elapsed", "qps", "err%", "inflight", "goroutines", "rss_mb", "heap_mb")
}

// fmtElapsed 把 10s / 1m10s 这种写法统一（不用 Round 后的 "1m10s" 太长就截）。
func fmtElapsed(d time.Duration) string {
	if d >= time.Minute {
		return fmt.Sprintf("%dm%02ds", int(d.Minutes()), int(d.Seconds())%60)
	}
	return fmt.Sprintf("%ds", int(d.Seconds()))
}

func printSoakRow(s sample) {
	if !s.gotSrv {
		fmt.Printf("%-9s %8.0f %7.2f %9s %11s %9s %9s\n",
			fmtElapsed(s.at), s.qps, s.errPct, "-", "-", "-", "-")
		return
	}
	fmt.Printf("%-9s %8.0f %7.2f %9.0f %11.0f %9.1f %9.1f\n",
		fmtElapsed(s.at), s.qps, s.errPct, s.inflight, s.gorouts, s.rssMB, s.heapMB)
}

func printSoakSummary(w io.Writer, res *result, samples []sample, elapsed time.Duration, o soakOpts) {
	fmt.Fprintf(w, "\n== soak 摘要 ==\n")
	if res.total == 0 {
		fmt.Fprintln(w, "没有采集到任何请求")
		return
	}
	fmt.Fprintf(w, "并发 %d  时长 %s  请求 %d  QPS %.0f  成功 %d  失败 %d (%.3f%%)\n",
		o.conc, elapsed.Round(time.Second), res.total, float64(res.total)/elapsed.Seconds(),
		res.ok, res.total-res.ok, float64(res.total-res.ok)*100/float64(res.total))
	fmt.Fprintf(w, "延迟  mean %.2fms  p50 %.2fms（每秒中位）  p99 %.2fms（每秒中位）  最差秒 p99 %.2fms\n",
		ms(res.sum/time.Duration(res.total)),
		medianOf(res.series, func(b bucket) float64 { return bucketPercentiles(b, .5) }),
		medianOf(res.series, func(b bucket) float64 { return bucketPercentiles(b, .99) }),
		maxOf(res.series, func(b bucket) float64 { return bucketPercentiles(b, .99) }))
	printReasons(w, res)
	printHints(w, res)
	if verdict, leak := leakVerdict(samples); len(samples) > 0 {
		if leak {
			fmt.Fprintf(w, "泄漏判定: 疑似泄漏 —— %s\n", verdict)
		} else {
			fmt.Fprintf(w, "泄漏判定: 未发现（%s）\n", verdict)
		}
	}
}

func medianOf(series []bucket, f func(bucket) float64) float64 {
	if len(series) == 0 {
		return 0
	}
	vals := make([]float64, 0, len(series))
	for _, b := range series {
		vals = append(vals, f(b))
	}
	sort.Float64s(vals)
	return vals[len(vals)/2]
}

func maxOf(series []bucket, f func(bucket) float64) float64 {
	var mx float64
	for _, b := range series {
		if v := f(b); v > mx {
			mx = v
		}
	}
	return mx
}

// leakVerdict 用"前 5 个样本 vs 后 5 个样本的中位数"判断趋势。
//
// 为什么不用首尾单点：GC 与流量波动会让单点噪声很大，首尾相减经常误报；
// 中位数对比对偶发尖峰不敏感，又足够抓住"单调爬升"这种真正的泄漏特征。
func leakVerdict(samples []sample) (string, bool) {
	srv := make([]sample, 0, len(samples))
	for _, s := range samples {
		if s.gotSrv {
			srv = append(srv, s)
		}
	}
	if len(srv) < 4 {
		return "服务端指标样本不足（至少 4 个）：长稳压测请把 --duration 设为 --interval 的 5 倍以上", false
	}
	n := 5
	if len(srv) < n*2 {
		n = len(srv) / 2
	}
	first, last := srv[:n], srv[len(srv)-n:]

	gFirst, gLast := medianFloat(first, func(s sample) float64 { return s.gorouts }),
		medianFloat(last, func(s sample) float64 { return s.gorouts })
	rFirst, rLast := medianFloat(first, func(s sample) float64 { return s.rssMB }),
		medianFloat(last, func(s sample) float64 { return s.rssMB })

	desc := fmt.Sprintf("goroutines %.0f → %.0f, RSS %.1fMB → %.1fMB", gFirst, gLast, rFirst, rLast)
	switch {
	case gLast > gFirst+10 && gLast > gFirst*1.3:
		return desc + "（goroutine 单调上升，怀疑协程泄漏）", true
	case rLast > rFirst+16 && rLast > rFirst*1.3:
		return desc + "（RSS 持续上涨，怀疑内存泄漏或缓冲无上限）", true
	default:
		return desc, false
	}
}

func medianFloat(samples []sample, f func(sample) float64) float64 {
	vals := make([]float64, 0, len(samples))
	for _, s := range samples {
		vals = append(vals, f(s))
	}
	sort.Float64s(vals)
	return vals[len(vals)/2]
}

func writeSoakCSV(path string, samples []sample) error {
	f, err := os.Create(path)
	if err != nil {
		return err
	}
	defer f.Close()
	fmt.Fprintln(f, "sec,qps,err_pct,inflight,goroutines,rss_mb,heap_mb")
	for _, s := range samples {
		fmt.Fprintf(f, "%.0f,%.1f,%.3f,%.0f,%.0f,%.1f,%.1f\n",
			s.at.Seconds(), s.qps, s.errPct, s.inflight, s.gorouts, s.rssMB, s.heapMB)
	}
	return nil
}

// live 计数器需要从 engine 里更新，这里给出唯一入口。
func (l *liveCounters) record(ok bool) {
	l.total.Add(1)
	if ok {
		l.ok.Add(1)
	}
}
