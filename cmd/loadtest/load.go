package main

import (
	"context"
	"fmt"
	"os"
	"time"

	"github.com/spf13/cobra"
)

func newLoadCmd(cf *commonFlags) *cobra.Command {
	var (
		concurrency int
		workers     int
		duration    time.Duration
		total       int
		qps         float64
		warmup      time.Duration
		maxErrRate  float64
	)

	cmd := &cobra.Command{
		Use:   "load",
		Short: "短时高并发：测吞吐、延迟分位数、失败 reason 分布",
		Long: "短时高并发压测。\n\n" +
			"并发量是核心参数：QPS ≈ 并发 / 延迟（Little 定律）。\n" +
			"并发翻倍而 QPS 不动、延迟同步翻倍，说明服务已饱和，瓶颈不在并发度。",
		Example: "  loadtest load --concurrency 200 --duration 30s\n" +
			"  loadtest load --proto http --concurrency 64 --qps 3000\n" +
			"  loadtest load --concurrency 100 --total 100000 --csv out.csv",
		RunE: func(cmd *cobra.Command, _ []string) error {
			if workers > 0 {
				concurrency = workers
			}
			if concurrency <= 0 {
				return withCode(1, "--concurrency 必须 > 0")
			}
			if total <= 0 && duration <= 0 {
				return withCode(1, "--duration 与 --total 至少给一个")
			}
			return runLoad(cf, concurrency, duration, total, qps, warmup, maxErrRate)
		},
	}
	cmd.Flags().IntVar(&concurrency, "concurrency", 50, "并发量（同时在途请求数）")
	cmd.Flags().IntVar(&workers, "workers", 0, "同 --concurrency（旧写法）")
	cmd.Flags().DurationVar(&duration, "duration", 10*time.Second, "压测时长；--total > 0 时忽略")
	cmd.Flags().IntVar(&total, "total", 0, "总请求数（>0 则按数量跑）")
	cmd.Flags().Float64Var(&qps, "qps", 0, "全局限速（0 = 不限）")
	cmd.Flags().DurationVar(&warmup, "warmup", 2*time.Second, "预热时长，不计入统计；0 = 不预热")
	cmd.Flags().Float64Var(&maxErrRate, "max-error-rate", 1.0, "错误率阈值，超过以退出码 2 结束（默认 1.0 = 不判）")
	return cmd
}

func runLoad(cf *commonFlags, conc int, duration time.Duration, total int, qps float64, warmup time.Duration, maxErrRate float64) error {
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
	fmt.Printf("备料: inventory_id=%d sku=%d\n", invID, sku)
	fmt.Printf("路径: %s\n", path)

	limiter := cf.newLimiter(qps)
	runID := time.Now().UnixNano()
	ctx := context.Background()

	if warmup > 0 {
		fmt.Printf("预热 %s ...\n", warmup)
		warmCtx, cancel := context.WithTimeout(ctx, warmup)
		run(warmCtx, workerPlan{
			conc: minInt(conc, 16), limiter: limiter,
			newReq: cf.reqFactory(sku, runID, "warm"), client: c,
		})
		cancel()
	}

	phase := "尽力打（不限速）"
	if limiter != nil {
		phase = fmt.Sprintf("全局限速 %.0f QPS", qps)
	}
	if total > 0 {
		fmt.Printf("开始: 并发 %d, 总数 %d, %s\n", conc, total, phase)
	} else {
		fmt.Printf("开始: 并发 %d, 时长 %s, %s\n", conc, duration, phase)
	}

	var runCtx context.Context
	var cancel context.CancelFunc
	if total > 0 {
		// 按数量跑：给一个宽松上限兜底，正常由数量收敛退出。
		runCtx, cancel = context.WithTimeout(ctx, 24*time.Hour)
	} else {
		runCtx, cancel = context.WithTimeout(ctx, duration)
	}
	defer cancel()

	start := time.Now()
	if cf.progress > 0 {
		go reportProgress(runCtx, start, cf.progress)
	}
	plan := workerPlan{
		conc: conc, total: total, limiter: limiter,
		newReq: cf.reqFactory(sku, runID, "main"), client: c, keepSamples: true,
	}
	if total <= 0 {
		plan.deadline = start.Add(duration)
	}
	res := run(runCtx, plan)
	elapsed := time.Since(start)

	printLoadReport(os.Stdout, res, elapsed, conc)
	if cf.csv != "" {
		if werr := writeLoadCSV(cf.csv, res.series); werr != nil {
			fmt.Fprintf(os.Stderr, "写 csv 失败: %v\n", werr)
		} else {
			fmt.Printf("时序已写入 %s\n", cf.csv)
		}
	}
	if final, ferr := c.Get(ctx, invID); ferr == nil {
		printReconcile(os.Stdout, res, final, cf.qty)
	} else {
		fmt.Fprintf(os.Stderr, "读库存对账失败: %v\n", ferr)
	}

	if res.total > 0 {
		errRate := float64(res.total-res.ok) / float64(res.total)
		if errRate > maxErrRate {
			return withCode(2, "错误率 %.2f%% 超过阈值 %.2f%%", errRate*100, maxErrRate*100)
		}
	}
	return nil
}
