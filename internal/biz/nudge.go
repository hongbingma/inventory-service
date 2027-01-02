package biz

import (
	"context"
	"log/slog"
	"time"
)

// nudgeBudget 是"打标记"这一步的时间预算。它只有一跳 Redis SET，
// 200ms 已经是最坏情况的 20 倍；给它是为了不把落账路径挂在 Redis 抖动上。
const nudgeBudget = 200 * time.Millisecond

// SettleNudge 是"可能有活要结算"的跨实例提示。
//
// 为什么需要它：结算循环在纯空转时会指数退避到 settle_backoff_max（默认 30s），
// 新明细就得等满这个上限才进 wq。退避本身是对的（波谷不该空转 PG），
// 但它把"有新活"这件事也对齐到了 30s —— 于是低流量时 wq 的滞后比高流量时还大。
//
// 为什么不做事件队列（roadmap 里设想的 ZADD/ZREM 认领）：
// 认领要解决的是"同一条锁单被两个副本重复处理"，而这里的重复处理是幂等的
// （Settle 按 settled_quantity 累加、终态单拒收），危害只是一次多余往返；
// 真正缺的只有"该醒了"这一个信息。所以一个带短 TTL 的布尔标记就够：
// 标记丢了最多多等一个间隔（兜底扫描仍在），重复了也只是多跑一轮。
//
// 它只影响**延迟**，不影响正确性：候选集仍然由 PG 扫描决定。
type SettleNudge interface {
	// Poke 声明"刚刚有活"。它在落账路径上，是热路径的一跳，实现要尽量轻。
	Poke(ctx context.Context) error
	// Take 取走标记：true 表示确实有人在等结算。取走即消费，避免一个标记醒来两轮。
	Take(ctx context.Context) bool
}

// pokeSettle 是落账后的"有活"提示。故意不阻塞、不报错：
// 它是延迟优化，丢了最多让这批明细多等一个间隔（兜底扫描仍在）。
// 用 WithoutCancel + 短超时：批是后台攒出来的，调它来的请求可能早就走人了。
func (u *Usecase) pokeSettle(ctx context.Context) {
	if u.nudge == nil {
		return
	}
	pctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), nudgeBudget)
	defer cancel()
	if err := u.nudge.Poke(pctx); err != nil {
		// 只到 DEBUG：这个标记丢了不影响任何账，不该刷屏。
		slog.DebugContext(pctx, "settle nudge failed", "err", err)
	}
}
