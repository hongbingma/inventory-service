// Package main 是库存服务的压测套件，两个子命令：
//
//	loadtest load --concurrency 200 --duration 30s     # 短时高并发：测吞吐与延迟分位
//	loadtest soak --concurrency 100 --duration 30m     # 长稳压测：测稳定性（内存/goroutine/错误漂移）
//
// 为什么这次用 cobra 而不是继续堆 flag：这两个动作的"参数集合"和"要看的指标"根本不是一回事——
// load 关心并发/时长/分位；soak 关心采样间隔、服务端 /metrics 趋势、泄漏判定。
// 混在一个 flag 列表里，用户永远不知道自己该填哪个、填了有没有用。
//
// 共享参数（--proto/--addr/--qty/--lock …）挂在 root 的 PersistentFlags 上，子命令只声明自己特有的。
package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"time"

	"github.com/spf13/cobra"

	v1 "github.com/hongbingma/inventory-service/api/inventory/v1"
)

func main() {
	if err := newRootCmd().Execute(); err != nil {
		// SilenceErrors 只负责不打印用法，错误本身必须打出来。
		// 少了这一行，任何失败都只剩一个 "exit status 1"，等于把排查线索全扔掉。
		fmt.Fprintln(os.Stderr, "错误:", err)
		var ce *codedError
		if errors.As(err, &ce) {
			os.Exit(ce.code)
		}
		os.Exit(1)
	}
}

// codedError 让子命令能控制退出码，而不是只能 0/1：
// 放进 CI 时，"错误率超阈值"与"参数写错"必须是不同的退出码。
type codedError struct {
	code int
	err  error
}

func (e *codedError) Error() string { return e.err.Error() }
func (e *codedError) Unwrap() error { return e.err }

func withCode(code int, format string, args ...any) error {
	return &codedError{code: code, err: fmt.Errorf(format, args...)}
}

// commonFlags 是两个子命令共享的那批参数。
type commonFlags struct {
	proto        string
	addr         string
	tenant       int64
	warehouse    int64
	sku          int64
	qty          int64
	sq           int64
	lockQty      int64
	buckets      int
	noLock       bool
	timeout      time.Duration
	readyTimeout time.Duration
	progress     time.Duration
	csv          string
	settleWait   time.Duration
	// mixEdit > 0 时，每 1/mixEdit 笔扣减跟一次"编辑库存（往上加）"，模拟商家边卖边补货。
	// 写成比例而不是绝对速率：比例才和"扣减多快"解耦，扣减提速时写侧跟着提速。
	mixEdit  float64
	mixDelta int64
}

func newRootCmd() *cobra.Command {
	cf := &commonFlags{}

	root := &cobra.Command{
		Use:   "loadtest",
		Short: "库存服务压测工具（load: 吞吐/延迟；soak: 长稳/泄漏）",
		Long: "库存服务压测工具。\n\n" +
			"  load  短时高并发，输出 QPS、延迟分位数、失败 reason 分布，并做收尾对账\n" +
			"  soak  长稳压测，周期性采样服务端 /metrics，判断内存/goroutine 是否单调上升\n\n" +
			"两个子命令都会先自动备料（建库存 + 可选划拨分桶额度），每次换新 sku 以免历史数据干扰。",
		// 出错时不要刷一屏 usage：压测通常在 CI 里跑，usage 会把真正的错误埋掉。
		SilenceUsage:  true,
		SilenceErrors: true,
	}
	root.PersistentFlags().StringVar(&cf.proto, "proto", "grpc", "协议：grpc | http")
	root.PersistentFlags().StringVar(&cf.addr, "addr", "", "服务地址；空则按协议取默认（grpc :9000 / http :8000）")
	root.PersistentFlags().Int64Var(&cf.tenant, "tenant", 77, "租户 id")
	root.PersistentFlags().Int64Var(&cf.warehouse, "warehouse", 1, "仓 id")
	root.PersistentFlags().Int64Var(&cf.sku, "sku", 0, "sku；0 = 自动生成（每次压测换一个）")
	root.PersistentFlags().Int64Var(&cf.qty, "qty", 1, "每笔扣减数量")
	root.PersistentFlags().Int64Var(&cf.sq, "sq", 10_000_000, "备料写入的总可售")
	root.PersistentFlags().Int64Var(&cf.lockQty, "lock", 2_000_000, "先划拨给分桶的额度；0 = 打 DB 路径")
	root.PersistentFlags().IntVar(&cf.buckets, "buckets", 10, "划拨时切几个桶")
	root.PersistentFlags().BoolVar(&cf.noLock, "no-lock", false, "等价于 --lock 0，显式对比 DB 路径")
	root.PersistentFlags().DurationVar(&cf.timeout, "timeout", 3*time.Second, "客户端单请求超时（服务端另有自己的超时配置）")
	root.PersistentFlags().DurationVar(&cf.readyTimeout, "ready-timeout", 60*time.Second, "等目标服务就绪的最长时间（容器刚起时端口通了不代表能处理请求）")
	root.PersistentFlags().DurationVar(&cf.progress, "progress", 5*time.Second, "进度打印间隔；0 = 不打印")
	root.PersistentFlags().StringVar(&cf.csv, "csv", "", "把时序写到 csv")
	root.PersistentFlags().DurationVar(&cf.settleWait, "settle-wait", 2*time.Second,
		"压测结束后等待在途明细落账的时间（服务端 quiet_period + 批量 flush 需要一点时间）")

	root.PersistentFlags().Float64Var(&cf.mixEdit, "mix-edit", 0,
		"混合写配比：每 1/N 笔扣减附带一次编辑库存（N=该值，如 0.02 表示 2%）；0 = 只读不写")
	root.PersistentFlags().Int64Var(&cf.mixDelta, "mix-edit-delta", 50,
		"编辑库存时往上加的幅度上限（target = 当前 sq + 1..N）")

	root.AddCommand(newLoadCmd(cf), newSoakCmd(cf))
	return root
}

// newMix 把 --mix-edit 变成计划：0 或 1/N 取整为 0 时返回 nil（= 纯读）。
func (cf *commonFlags) newMix(c loadClient, invID int64) *mixPlan {
	if cf.mixEdit <= 0 || cf.mixEdit > 1 {
		return nil
	}
	every := int64(1 / cf.mixEdit)
	if every < 1 {
		every = 1
	}
	return &mixPlan{
		every: every, delta: cf.mixDelta, invID: invID, client: c,
		reasons: map[string]int64{}, modes: map[string]int64{},
	}
}

func (cf *commonFlags) resolveAddr() string {
	if cf.addr != "" {
		return cf.addr
	}
	if cf.proto == "http" {
		return "127.0.0.1:8000"
	}
	return "127.0.0.1:9000"
}

// waitReady 等目标"真的能服务"再开始备料。
//
// grpc.NewClient 是懒连接，端口刚映射出来、容器还在 health: starting 时，
// 第一次 AddInventory 会直接吃一个 5s 超时——报错信息是"备料失败"，
// 看起来像业务问题，其实只是服务还没起来。这里先做一次探活，把这类噪音消掉。
func waitReady(c loadClient, timeout time.Duration) error {
	begin := time.Now()
	deadline := begin.Add(timeout)
	ctx := context.Background()
	var last error
	for waiting := false; ; waiting = true {
		pctx, cancel := context.WithTimeout(ctx, 2*time.Second)
		last = c.Probe(pctx)
		cancel()
		if last == nil {
			if waiting {
				fmt.Printf("服务已就绪（等了 %s）\n", time.Since(begin).Round(100*time.Millisecond))
			}
			return nil
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("等待服务就绪超时（%s）：%w\n"+
				"提示: 端口通不代表 handler 就绪；容器反复重启时用 make logs | grep \"config loaded\" 看它连的是哪个库", timeout, last)
		}
		if !waiting {
			fmt.Printf("等待服务就绪（最多 %s）...\n", timeout)
		}
		time.Sleep(300 * time.Millisecond)
	}
}

// prepare 备料并返回 (inventoryID, sku, 路径描述)。
func (cf *commonFlags) prepare(c loadClient) (int64, int64, string, error) {
	ctx := context.Background()
	useSKU := cf.sku
	if useSKU == 0 {
		useSKU = 7000 + time.Now().UnixNano()%100000
	}
	invID, err := c.AddInventory(ctx, &v1.AddInventoryRequest{
		TenantId: cf.tenant, SkuId: useSKU, WarehouseId: cf.warehouse, Sq: cf.sq,
	})
	if err != nil {
		return 0, 0, "", fmt.Errorf("备料 AddInventory 失败: %w", err)
	}
	path := "DB 路径"
	if !cf.noLock && cf.lockQty > 0 {
		size := cf.lockQty / int64(cf.buckets)
		if size < 1 {
			size = 1
		}
		lockID, lerr := c.Lock(ctx, &v1.LockRequest{InventoryId: invID, LockQuantity: cf.lockQty, BucketSize: size})
		if lerr != nil {
			return 0, 0, "", fmt.Errorf("备料 Lock 失败: %w", lerr)
		}
		path = fmt.Sprintf("分桶路径（%d 桶 × %d，lock_order_id=%d）", cf.buckets, size, lockID)
	}
	return invID, useSKU, path, nil
}

func (cf *commonFlags) reqFactory(sku, runID int64, tag string) func(seq int64) (*v1.DeductRequest, string) {
	return newReqFactory(cf.tenant, sku, cf.warehouse, cf.qty, runID, tag)
}

func (cf *commonFlags) newLimiter(qps float64) *rateLimiter {
	if qps <= 0 {
		return nil
	}
	burst := int(qps/4) + 1
	if burst > 10000 {
		burst = 10000
	}
	return newRateLimiter(qps, burst)
}
