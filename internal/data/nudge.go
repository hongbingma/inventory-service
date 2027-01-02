package data

import (
	"context"
	"errors"
	"time"

	"github.com/redis/go-redis/v9"
)

// nudgeKey 是"有活要结算"的全局标记。
//
// 为什么是全局一个键而不是"每个锁单一个"：它回答的是"现在该不该醒"，
// 不是"该结算哪一条"—— 后者由候选扫描（带游标）决定。一个键的好处是
// 写与读都不随锁单数增长；坏处是完全无法表达"哪一条优先"，
// 而那个优先级本来也用不上（扫描是批量 + 游标轮转，天然公平）。
//
// 它落到哪个 slot 无所谓：不参与任何多键原子脚本，也就没有 CROSSSLOT 风险。
const nudgeKey = "settle:nudge"

// defaultNudgeTTL 是标记的寿命，也是"唤醒信息最多滞后多久"。
//
// 取 1s 而不是更长：它的作用是把退避（最长 30s）压回百毫秒级，
// 而它自己绝不能变成"永久为真"的脏标记 —— 那会让结算循环从此不再退避，
// 波谷里每秒空转一次 PG（正是 ADR-0013 用退避换来的那点成本）。
const defaultNudgeTTL = time.Second

// Nudge 是 biz.SettleNudge 的 Redis 实现。
type Nudge struct {
	rdb redis.UniversalClient
	ttl time.Duration
}

func NewNudge(rdb redis.UniversalClient, ttl time.Duration) *Nudge {
	if ttl <= 0 {
		ttl = defaultNudgeTTL
	}
	return &Nudge{rdb: rdb, ttl: ttl}
}

// Poke 用普通 SET（覆盖写）而不是 SETNX：后来者的"有活"应该把 TTL 续上，
// 否则第一批活在第 900ms 写标记、第 1.1s 又来活时，第二个标记会被 NX 吃掉、
// 1.2s 标记过期、结算循环又回到 30s 退避 —— 丢的正是最新那次活。
func (n *Nudge) Poke(ctx context.Context) error {
	if n == nil || n.rdb == nil {
		return nil
	}
	return n.rdb.Set(ctx, nudgeKey, "1", n.ttl).Err()
}

// Take 取走标记。GETDEL 而不是 GET + DEL：两个副本同时 GET 会都看到 true、
// 都白跑一轮；GETDEL 保证一个标记只唤醒一轮。
func (n *Nudge) Take(ctx context.Context) bool {
	if n == nil || n.rdb == nil {
		return false
	}
	v, err := n.rdb.GetDel(ctx, nudgeKey).Result()
	if err != nil {
		// redis.Nil = 没有标记（正常）；其它错误当"没醒"，靠兜底扫描。
		if errors.Is(err, redis.Nil) {
			return false
		}
		return false
	}
	return v != ""
}
