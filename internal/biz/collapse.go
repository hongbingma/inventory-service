package biz

import (
	"context"
	"errors"
	"log/slog"
	"time"
)

// 收拢回落：桶卖空了、而 DB 侧还有货，就把锁单关掉，让请求改走 DB 全额扣减。
//
// 为什么需要它：桶余是"锁单额度"的一部分，只要锁单还 Active，选路就一直走桶，
// 桶空了以后每个请求都白跑一趟 Redis 才拿到"不足"。更糟的是临界场景——
// 桶里剩 1 件、DB 侧 sq-lq 也剩 1 件、订单要 2 件：两条路径单看都不够，
// 但两边加起来够。收拢把桶余还给 lq（sq 一分不动），锁单关掉之后
// db 可卖就从 1 变成 2，同一笔订单就能在 DB 里一次性扣掉。
//
// 幂等性与"别把额度丢了"两个要求都靠 reclaimOnce 满足：
// 它在一个事务里完成"等掉在途插入 → 结算 → 还额度 → 进终态"，
// 我们只是额外先关闸门，把"关闸之后还会不会有新流量进来"这个问题彻底消掉。
func (u *Usecase) collapseLockOrder(ctx context.Context, lo LockOrder) error {
	// ① 关闸：新请求立刻被挡回（一次 EXISTS，不扣额度），收拢才抢得到行锁。
	if u.buckets != nil {
		if err := u.buckets.SetGate(ctx, lo.ID); err != nil {
			return err
		}
	}

	// ② 屏障：把 batcher 里排队的明细先落库。这一步失败不阻断 ——
	// 收拢的目的是"让后面的请求能走 DB"，不是"账必须现在清完"；
	// 真清不完，reclaimOnce 的 FOR UPDATE 也会把已提交的算进去。
	if u.batcher != nil {
		if err := u.batcher.Flush(ctx); err != nil {
			slog.WarnContext(ctx, "flush before collapse failed", "err", err, "lock_order_id", lo.ID)
		}
	}

	// ③ 收口：结算在途 → 还额度（只动 lq）→ status=2。force 跳过静默期，
	// 因为闸门已经把"静默期要等的那些飞行请求"挡在门外了。
	_, err := retry(ctx, func() (ReclaimResult, error) {
		return u.reclaimOnce(ctx, lo.ID, true)
	})
	if err != nil {
		// 失败必须开闸：闸门留着不会自愈（命中闸门就走不到桶重建），
		// 等于这个锁单永久 503，比"这次扣减失败"严重得多。
		if u.buckets != nil {
			bctx, bcancel := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
			if oerr := u.buckets.OpenGate(bctx, lo.ID); oerr != nil {
				slog.WarnContext(ctx, "reopen gate after collapse failed", "err", oerr, "lock_order_id", lo.ID)
			}
			bcancel()
		}
		return err
	}

	// ④ 删桶。必须无条件做：即使 res.Replayed（别的请求已经收拢完），
	// 我们自己也可能刚建过一个闸门键，不清掉这个锁单就永久 503 了。
	if u.buckets != nil {
		if derr := u.buckets.Drop(ctx, lo.ID); derr != nil {
			slog.WarnContext(ctx, "drop buckets after collapse failed", "err", derr, "lock_order_id", lo.ID)
		}
	}
	return nil
}

// collapseIfPossible 判断"这一笔到底该不该收拢"，收拢成功返回 nil。
//
// bucketRemaining = Lua 返回的桶余总量（-2 分支里的 total），
// dbSellable = 建桶时快照的 sq-lq。两者相加就是这套设计里的"精确可售"：
//
//	精确可售 = Σ桶余 + (sq - lq)
//
// 因为 lq 只由"桶余 + 未结算明细"构成，所以桶路径下 dbSellable 恒等于 sq-lq。
func (u *Usecase) collapseIfPossible(ctx context.Context, lo LockOrder,
	bucketRemaining, dbSellable, qty int64) (bool, error) {
	avail := bucketRemaining + dbSellable
	if avail < qty {
		return false, nil // 真不够，别白折腾
	}
	if err := u.collapseLockOrder(ctx, lo); err != nil {
		// 收拢失败不该把"能卖"变成"报错"：RETRYABLE 的 503 让调用方用同一个键重来，
		// 下一次没准就走 DB 路径了。这里包一层，避免把 500 抛给调用方。
		if errors.Is(err, ErrInvalidState) || errors.Is(err, ErrNotFound) {
			return true, nil // 并发被别人收掉了，锁单已终态，直接当收拢完成
		}
		return false, ErrBucketClosed
	}
	return true, nil
}
