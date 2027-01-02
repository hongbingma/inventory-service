package main

import (
	"context"
	"fmt"
	"io"
	"os"
	"sort"
	"time"

	v1 "github.com/hongbingma/inventory-service/api/inventory/v1"
)

func ms(d time.Duration) float64 { return float64(d.Microseconds()) / 1000 }

func minInt(a, b int) int {
	if a < b {
		return a
	}
	return b
}

// printLoadReport 是 load 的汇总：QPS、精确分位、reason 分布。
func printLoadReport(w io.Writer, res *result, elapsed time.Duration, conc int) {
	if res.total == 0 {
		fmt.Fprintln(w, "\n没有采集到任何请求（压测窗口可能太短，或被 --qps 限速器挡住）")
		return
	}
	fmt.Fprintf(w, "\n== 结果 ==\n")
	fmt.Fprintf(w, "并发 %d  请求 %d  耗时 %s  QPS %.0f  成功 %d  失败 %d (%.2f%%)\n",
		conc, res.total, elapsed.Round(time.Millisecond),
		float64(res.total)/elapsed.Seconds(), res.ok, res.total-res.ok,
		float64(res.total-res.ok)*100/float64(res.total))

	durs := append([]time.Duration(nil), res.lat...)
	sort.Slice(durs, func(i, j int) bool { return durs[i] < durs[j] })
	at := percentileFunc(durs)
	fmt.Fprintf(w, "延迟  mean %.2fms  p50 %.2fms  p90 %.2fms  p99 %.2fms  p999 %.2fms  max %.2fms\n",
		ms(res.sum/time.Duration(res.total)), ms(at(.50)), ms(at(.90)), ms(at(.99)), ms(at(.999)), ms(durs[len(durs)-1]))
	printReasons(w, res)
	printHints(w, res)
}

// percentileFunc 返回取分位的函数（durs 必须已升序）。
func percentileFunc(durs []time.Duration) func(float64) time.Duration {
	return func(q float64) time.Duration {
		if len(durs) == 0 {
			return 0
		}
		return durs[int(float64(len(durs)-1)*q)]
	}
}

// loadP99 给"阈值判定"用：报告里打印的 p99 和它算的是同一个数。
func loadP99(res *result) time.Duration {
	durs := append([]time.Duration(nil), res.lat...)
	sort.Slice(durs, func(i, j int) bool { return durs[i] < durs[j] })
	return percentileFunc(durs)(.99)
}

// printHints 把"数字背后的配置问题"直接说出来。
//
// 压测最常见的误读是"错误率 96%，服务不行"——实际上大多数时候是服务端的保护阈值在工作
// （rate_limit / 超时预算），压测工具不提醒，人就得自己去翻配置。
func printHints(w io.Writer, res *result) {
	if res.total == 0 {
		return
	}
	share := func(reason string) float64 {
		return float64(res.reasons[reason]) * 100 / float64(res.total)
	}
	if p := share("RATE_LIMITED"); p >= 1 {
		fmt.Fprintf(w, "提示: %.1f%% 的请求被 RATE_LIMITED —— 服务端 rate_limit 是保护阈值，不是容量。\n"+
			"      压测请用 configs/config.bench.yaml（rate_limit: 100000、超时 1s）：make run-bench\n", p)
	}
	if p := share("INTERNAL"); p >= 0.5 {
		fmt.Fprintf(w, "提示: %.1f%% 是 INTERNAL，先看失败样本里的 err cause：\n"+
			"      cause=context deadline exceeded → 服务端超时预算太紧（server.*.timeout / app.request_timeout）\n"+
			"      cause=commit outcome unknown      → PG 提交未确认，请对账后再判定\n", p)
	}
}

func printReasons(w io.Writer, res *result) {
	if len(res.reasons) > 1 || res.ok == 0 {
		fmt.Fprintf(w, "reason 分布:\n")
		keys := make([]string, 0, len(res.reasons))
		for k := range res.reasons {
			keys = append(keys, k)
		}
		sort.Slice(keys, func(i, j int) bool { return res.reasons[keys[i]] > res.reasons[keys[j]] })
		for _, k := range keys {
			fmt.Fprintf(w, "  %-24s %d\n", k, res.reasons[k])
		}
	}
}

func reportProgress(ctx context.Context, start time.Time, every time.Duration) {
	t := time.NewTicker(every)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			fmt.Printf("  ... 已跑 %s\n", time.Since(start).Round(time.Second))
		}
	}
}

// printReconcile 把"成功扣减量"和库存记账量摆在一起：
// 扣了没记账、或者记账了没扣，一眼能看出来。
//
// 数据来自运维面 ReconcileInventory（商户面 Get 只剩 sq，看不了 wq/oq/lq）。
// 口径：扣减只加 wq、不动 sq；分桶路径同时减 lq。
// 判断"扣了没记账"要用**本轮增量**（base → rep），因为备料常常复用同一个库存行，
// 绝对值里含历史轮次的账。
func printReconcile(w io.Writer, res *result, base, rep *v1.ReconcileInventoryReply, qty int64) {
	deducted := int64(res.ok) * qty
	delta := rep.GetWq() - base.GetWq()
	fmt.Fprintf(w, "\n== 收尾对账 ==\n")
	fmt.Fprintf(w, "成功扣减 %d 笔 × %d = %d\n", res.ok, qty, deducted)
	fmt.Fprintf(w, "库存 sq=%d wq=%d oq=%d lq=%d db_sellable=%d\n",
		rep.GetSq(), rep.GetWq(), rep.GetOq(), rep.GetLq(), rep.GetDbSellable())
	fmt.Fprintf(w, "口径: 对外可售 = sq；DB 路径可卖 = sq - lq；本轮 wq 增量 = %d（基线 %d）\n",
		delta, base.GetWq())
	if delta != deducted {
		fmt.Fprintf(w, "⚠ 本轮 wq 增量(%d) ≠ 成功扣减(%d)：差 %+d，先查明细是否还在 in-flight\n",
			delta, deducted, delta-deducted)
	} else {
		fmt.Fprintf(w, "✓ 本轮 wq 增量与成功扣减一致 = 没有「扣了没记账」\n")
	}
	for _, f := range rep.GetFindings() {
		fmt.Fprintf(w, "对账发现 %s: %s (expected %d, actual %d)\n", f.GetCode(), f.GetDetail(), f.GetExpected(), f.GetActual())
	}
}

// writeLoadCSV 输出每秒时序（load 用）。
func writeLoadCSV(path string, series []bucket) error {
	f, err := os.Create(path)
	if err != nil {
		return err
	}
	defer f.Close()
	fmt.Fprintln(f, "sec,count,errors,qps,p50_ms,p99_ms")
	for _, b := range series {
		p50, p99 := bucketPercentiles(b, .5), bucketPercentiles(b, .99)
		fmt.Fprintf(f, "%d,%d,%d,%d,%.3f,%.3f\n", b.sec, b.count, b.errs, b.count, p50, p99)
	}
	return nil
}

func bucketPercentiles(b bucket, q float64) float64 {
	if len(b.latency) == 0 {
		return 0
	}
	d := append([]time.Duration(nil), b.latency...)
	sort.Slice(d, func(i, j int) bool { return d[i] < d[j] })
	return ms(d[int(float64(len(d)-1)*q)])
}

// printMixReport 单独打写侧的统计。
//
// 和扣减的 report 分开放，是因为它回答的问题不一样：扣减看吞吐/分位，
// 编辑看"路径分布 + 写冲突率"。合成一张表会让人拿编辑的 p99 去质疑扣减。
func printMixReport(w io.Writer, m *mixPlan) {
	ok, fail, mean, reasons, modes := m.stats()
	total := ok + fail
	fmt.Fprintf(w, "\n== 混合写（每 %d 笔扣减 1 次编辑）==\n", m.every)
	fmt.Fprintf(w, "编辑 %d 笔  成功 %d  失败 %d  平均耗时 %.2fms\n", total, ok, fail, ms(mean))
	if len(modes) > 0 {
		keys := make([]string, 0, len(modes))
		for k := range modes {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		for _, k := range keys {
			fmt.Fprintf(w, "  路径 %s: %d\n", k, modes[k])
		}
	}
	if len(reasons) > 0 {
		keys := make([]string, 0, len(reasons))
		for k := range reasons {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		fmt.Fprintf(w, "  失败 reason:")
		for _, k := range keys {
			fmt.Fprintf(w, " %s=%d", k, reasons[k])
		}
		fmt.Fprintln(w)
	}
	// STALE_VERSION 是期望内的：两个编辑撞上同一个 version，一个成功一个 409。
	// 真该警惕的是 COLLECT 路径占比 —— 它说明编辑落到了"要关桶"的那一支，
	// 也就是 target 被打到了 lq 以下，和"补货"的意图相反。
	if n := modes["COLLECT"] + modes["COLLECTED"]; n > 0 && total > 0 {
		fmt.Fprintf(w, "⚠ 有 %d 笔编辑走了收口路径（%.1f%%）：target 打到了 lq 以下，会关桶重开，别在压测里这么设\n",
			n, float64(n)*100/float64(total))
	}
}
