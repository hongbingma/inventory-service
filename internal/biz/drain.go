package biz

import (
	"context"
	"log/slog"
	"time"
)

// DrainMetrics 是"收口前排空"的观测出口。可为 nil（测试与纯 DB 路径）。
//
//	result = ok       等到了归零（正常）
//	         timeout  等到 drain_timeout 还在途，放行（会少卖几笔，该看一眼）
//	         stale    计数超过 quiet_period 仍不为零，判定为漂移（进程崩过）
//	         error    读 Redis 失败，不可判定，直接放行
type DrainMetrics interface {
	ObserveDrain(op, result string, seconds float64)
}

// drainBuckets 等这些锁单"已从桶里扣掉、还没落账"的笔数归零。
//
// 为什么不是固定静默期：静默期是"一个桶路径请求的最坏耗时"的猜测值，猜长了编辑要白等，
// 猜短了会漏掉在途（后果是这几笔额度从桶里扣了却没人结算，账面少卖）。而在途计数是
// 一个确定的数：deduct.lua 里 gate 检查与 INCR 在同一个原子脚本内，所以"通过了闸门"
// 等价于"已经计数"—— 等它归零就是在等真实的排空（见 deduct.lua 顶部）。
//
// 三个出口：
//   - 归零 → 立刻返回，典型耗时是一个 RTT（微秒级），最多一个轮询间隔；
//   - 等到 drain_timeout 还在途 → 放行。此时靠事务里的 FOR UPDATE 栅栏与终态拒收保证
//     正确性，代价是那几笔可能少卖（额度从桶里扣掉、明细被拒收）；
//   - 读 Redis 失败 → 不可判定，直接放行（编辑不能因为观测不到就卡死）。
//
// ctx 用 WithoutCancel：调用方的 ctx 此时很可能已经被上游取消或超时，
// 但"已经关闸了"这件事必须继续做完，否则闸门留在那儿等于这个锁单永久 503。
func (u *Usecase) drainBuckets(ctx context.Context, ids []int64, op string) (time.Duration, int64) {
	if u.buckets == nil || len(ids) == 0 {
		return 0, 0
	}
	bctx := context.WithoutCancel(ctx)
	start := time.Now()
	deadline := start.Add(u.drainTimeout)
	for {
		left, err := u.inflightTotal(bctx, ids)
		if err != nil {
			// 读不出来就不等了：继续等只会把编辑拖到超时，而且结论一样是"放行"。
			slog.WarnContext(ctx, "drain: read inflight failed, proceed without waiting",
				"err", err, "lock_orders", len(ids))
			u.observeDrain(op, "error", time.Since(start))
			return time.Since(start), -1
		}
		if left == 0 {
			d := time.Since(start)
			u.observeDrain(op, "ok", d)
			return d, 0
		}
		if !time.Now().Before(deadline) {
			u.observeDrain(op, "timeout", time.Since(start))
			slog.WarnContext(ctx, "drain: still in flight at timeout, proceeding",
				"op", op, "left", left, "lock_orders", len(ids), "timeout", u.drainTimeout)
			return time.Since(start), left
		}
		select {
		case <-time.After(u.drainPoll):
		case <-bctx.Done():
			u.observeDrain(op, "error", time.Since(start))
			return time.Since(start), -1
		}
	}
}

// inflightTotal 把这些锁单的在途笔数加起来。
//
// 逐个 GET 而不是 MGET：键带不同的 hash tag（每个锁单一个 slot），MGET 在 cluster 上
// 会被拆成多个请求，一次 GET 反而更好读；而锁单数是 1–2 个，成本可以忽略。
func (u *Usecase) inflightTotal(ctx context.Context, ids []int64) (int64, error) {
	var total int64
	for _, id := range ids {
		n, err := u.buckets.Inflight(ctx, id)
		if err != nil {
			return 0, err
		}
		total += n
	}
	return total, nil
}

// observeDrain 是 metrics 的防空壳（dm 可为 nil）。
func (u *Usecase) observeDrain(op, result string, d time.Duration) {
	if u.drainMetrics == nil {
		return
	}
	u.drainMetrics.ObserveDrain(op, result, d.Seconds())
}

// staleInflight 判断"这个锁单的在途计数是不是漂移了"：关桶已超过 quiet_period
// 而计数还不为零，只可能是"扣减成功、落账前进程死了"这种漏减。
//
// 判据用关桶时间而不是当前时间：闸门是关桶那一刻关的，从那之后不会再有新的在途产生，
// 所以这段时间足够长就说明剩下的计数是假的。返回 true 时调用方照常收口，
// 差额按少卖处理（额度已经不在桶里，退回去就是超卖）。
func staleInflight(closedAt time.Time, quiet time.Duration) bool {
	if closedAt.IsZero() {
		return false
	}
	return time.Since(closedAt) >= quiet
}
