package biz

import (
	"context"
	"errors"
	"log/slog"
	"time"
)

// 阶段 3 的闭环：关桶 → 静默期 → 回收；外加交接（handoff）与桶重建。
//
// 这一层只做"什么时候做、失败了怎么办"，账目全部由问卷里的事务脚本搬。

type CloseInput struct {
	LockOrderID int64
	// HoldForHandoff 声明"要交接"：自动回收会跳过，只能人工 handoff/reclaim 收口。
	// 不声明的话，静默期一过自动回收就把单子收掉了，交接方永远抢不到。
	HoldForHandoff bool
}

type HandoffInput struct {
	LockOrderID int64
	RequestNo   string
	BucketSize  int64
}

// Close 关桶：status 1→0。幂等，已关/已回收都返回当前状态而不报错。
//
// 为什么这里不结算：关桶的瞬间可能还有"Redis 已扣、明细未写"的在途请求，
// 这时结算算出来的 settled 不含它们，回收就会把它们的额度误当未售出还回去。
func (u *Usecase) Close(ctx context.Context, in CloseInput) (CloseResult, error) {
	var out CloseResult
	var invID int64
	err := u.tx.InTx(ctx, func(ctx context.Context) error {
		lo, replayed, err := u.lo.CloseLockOrder(ctx, in.LockOrderID, in.HoldForHandoff)
		if err != nil {
			return err
		}
		invID = lo.InventoryID
		out = CloseResult{LockOrderID: lo.ID, Status: lo.Status, LockQuantity: lo.LockQuantity,
			SettledQuantity: lo.SettledQuantity, HoldForHandoff: in.HoldForHandoff, Replayed: replayed}
		return nil
	})
	if err != nil {
		return CloseResult{}, err
	}
	// 关单改的是"哪张锁单生效"，缓存必须跟着失效（ADR-0021）。
	u.invalidateActiveLockOrder(invID)
	return out, nil
}

// Reclaim 手动回收一个锁单（运营入口）。静默期未过会返回 ErrLockNotReady。
//
// 回收是整套设计里唯一"能凭空改变可售量"的动作，所以它有三道门：
// status 必须是 closed、静默期必须走完、结算必须在同一个事务里做完。
func (u *Usecase) Reclaim(ctx context.Context, lockOrderID int64) (ReclaimResult, error) {
	res, err := retry(ctx, func() (ReclaimResult, error) {
		return u.reclaimOnce(ctx, lockOrderID, false)
	})
	if err != nil {
		return ReclaimResult{}, err
	}
	// 桶里的余量已经随回收作废，不清掉会让下次重建读到旧值
	if u.buckets != nil && !res.Replayed {
		if derr := u.buckets.Drop(ctx, lockOrderID); derr != nil {
			slog.WarnContext(ctx, "drop buckets after reclaim failed", "err", derr, "lock_order_id", lockOrderID)
		}
	}
	return res, nil
}

// notReady 把"还不到时候"翻译成带退避时长的错误。
//
// 三个判据，"谁更确定用谁"：
//   - status 必须是 closed：硬前提，没有等价物；
//   - drained（在途计数已归零）：排空是确定的，不必再等静默期 —— 旧实现只靠时间猜，
//     猜短了会把"桶里已扣、明细未落"的额度当未售出还回去（超卖）；
//   - 计数读不出来或还在途：退回 quiet_period 这个上界。它的新语义不是"等够了"，
//     而是"等这么久还没排空，就当计数漂移（进程崩在扣减与落账之间）强收"，
//     差额按少卖处理（见 drain.go 的 staleInflight）。
func notReady(lo LockOrder, drained bool) error {
	if lo.Status != StatusClosed {
		return ErrLockNotReady
	}
	if drained {
		return nil
	}
	if !lo.Ready {
		return &NotReadyError{RetryAfter: lo.ReadyIn}
	}
	return nil
}

// force=true 跳过静默期检查：只有"编辑库存"用。那边已经在事务内用 GET FOR UPDATE
// 等过所有在途插入（栅栏成立），静默期对它没有额外价值，反而是几分钟的阻塞。
func (u *Usecase) reclaimOnce(ctx context.Context, lockOrderID int64, force bool) (ReclaimResult, error) {
	// 排空判据（替代"复读过的时间猜测"）：桶里扣了、明细还没落的笔数归零就可以收。
	// 放在事务外：这里可能要等几十毫秒，不能攥着行锁等。
	// 归零才 drained=true；>0 或读不出来都退回事务里的时间兜底。
	drained := force
	if !force && u.buckets != nil {
		if _, left := u.drainBuckets(ctx, []int64{lockOrderID}, "reclaim"); left == 0 {
			drained = true
		}
	}

	var out ReclaimResult
	var invID int64
	err := u.tx.InTx(ctx, func(ctx context.Context) error {
		// 跨副本的意图锁：先声明"这张单我来收"，再读行。
		// 顺序不能反 —— 先 for update 再拿意图锁，等于让后到者排队等行锁，
		// 意图锁就失去了 fail-fast 的意义（多副本下两边的超时预算会一起烧掉）。
		// 拿不到说明另一个实例/另一个入口正在收这张单，直接 409 让对方先做完。
		if ok, lerr := u.lo.TryIntentLock(ctx, lockOrderID); lerr != nil {
			return lerr
		} else if !ok {
			return ErrLockNotReady
		}
		lo, err := u.lo.LockLockOrderForClosure(ctx, lockOrderID, u.quiet.Milliseconds())
		if err != nil {
			return err
		}
		out.LockOrderID = lockOrderID
		invID = lo.InventoryID

		if lo.Status == StatusReclaimed {
			lq, err := u.inv.InventoryCredit(ctx, lo.InventoryID)
			if err != nil {
				return err
			}
			out.Settled = lo.SettledQuantity
			out.Released = lo.ReleasedQuantity
			out.RemainingLq = lq
			out.Replayed = true
			return nil
		}
		if !force {
			if err := notReady(lo, drained); err != nil {
				return err
			}
			if !drained && lo.Ready {
				// 静默期已过、计数还挂着 = 漂移（进程崩在"桶已扣、明细未落"之间）。
				// 照常收，但归还量要以**桶余**为上限（见下方 released 的钳法），
				// 否则那几笔会被当成"没卖出去"退回 sq —— 那是超卖，比少卖严重得多。
				slog.WarnContext(ctx, "reclaim with stale inflight, clamping release by bucket remainder",
					"lock_order_id", lockOrderID)
				u.observeDrain("reclaim", "stale", 0)
			}
		}

		// 最后一轮结算：把静默期里落进来的明细全部搬进 sq/wq
		settled, _, err := u.settleInTx(ctx, lo)
		if err != nil {
			return err
		}
		// released 只减 lq，sq 不动：这部分额度从未售出，本来就还在 sq 里
		released := lo.LockQuantity - settled
		// 漂移自保：落账前崩掉的那几笔额度已经从桶里扣掉了，但没进 settled。
		// 直接按 lock-settled 归还等于把它们退回可售区（超卖）。以桶余为事实依据钳一下：
		// 差额留在 lq 里永远不还 —— 代价是少卖那几笔，符合"宁可少卖不可超卖"。
		//
		// 这道钳**不是**只在"在途计数还没归零"时才做。计数是有 TTL 的（inflight_ttl，默认 30s）：
		// 进程崩死之后只要超过 TTL，计数键自己就消失了，drainBuckets 读到 0 会判 drained=true，
		// 于是"桶已扣、明细未落"的那几笔被当成"没卖出去"退回 sq —— 那是超卖，
		// 而且是最坏的一种：客户已经拿到成功回执。少卖只是少赚钱，复活已售出的额度是爽约。
		if u.buckets != nil && lo.BucketCount > 0 {
			remaining, missing, rerr := u.buckets.RemainingDetail(ctx, lo.ID, lo.BucketCount)
			switch {
			case rerr != nil:
				// 读不出桶余就宁可不还：保守到"一件都不还"也比凭空多出卖量安全。
				slog.WarnContext(ctx, "reclaim: read bucket remainder failed, releasing nothing",
					"err", rerr, "lock_order_id", lockOrderID)
				released = 0
			case missing == int(lo.BucketCount):
				// 桶键一把都不在：只可能是 key_ttl（默认 7 天）到期，而这段时间没人卖过它们。
				// 这时"账面 lock-settled"就是真余额，桶余读数（0）反而是假的。
				// 单独留一条日志，因为这条分支和"桶里确实是 0"的读数一模一样、结论正好相反。
				slog.WarnContext(ctx, "reclaim: all bucket keys missing, trusting ledger balance",
					"lock_order_id", lockOrderID, "buckets", lo.BucketCount, "planned", released)
			case remaining < released:
				slog.WarnContext(ctx, "reclaim: clamping release by bucket remainder",
					"lock_order_id", lockOrderID, "planned", released, "remaining", remaining,
					"missing", missing, "locked", lo.LockQuantity, "settled", settled)
				released = remaining
			}
		}
		if released > 0 {
			if err = u.inv.ReleaseCredit(ctx, lo.InventoryID, released); err != nil {
				return err
			}
		}
		if err = u.lo.FinalizeReclaim(ctx, lockOrderID, released, settled); err != nil {
			return err
		}
		lq, err := u.inv.InventoryCredit(ctx, lo.InventoryID)
		if err != nil {
			return err
		}
		out.Settled, out.Released, out.RemainingLq = settled, released, lq
		return nil
	})
	if err == nil {
		u.invalidateActiveLockOrder(invID)
	}
	return out, err
}

// Handoff 交接：把已关桶锁单里没卖出去的额度转给一个新锁单，lq 一分不动。
//
// 前置条件是"已关桶且静默期已过"，所以调用方必须先 Close、等静默期、再 Handoff：
// 这样在途请求的落账窗口和回收完全一致，不会出现"额度搬走了、明细又落回来"。
func (u *Usecase) Handoff(ctx context.Context, in HandoffInput) (HandoffResult, error) {
	if in.LockOrderID <= 0 || in.RequestNo == "" {
		return HandoffResult{}, Invalid("request_no", "锁单 id 与 request-no 都必须给出")
	}
	from, ok, err := u.lo.GetLockOrder(ctx, in.LockOrderID)
	if err != nil {
		return HandoffResult{}, err
	}
	if !ok {
		return HandoffResult{}, ErrNotFound
	}

	// 新单的分桶计划**不能**在这里算：交接量到事务里 settle 完、并按桶余钳制之后才定，
	// 提前用 from.OpenCredit() 算会拿到一个偏大的量，于是新单 lock_quantity=carry、
	// 桶却按更大的 caps 建 —— 多出来的额度卖出去会在结算时撞 lq 不足（结算失败 = 少卖）。
	// 计划在 handoffOnce 里按最终 carry 派生，这里只在事务返回后用同一个函数复算一次建桶。

	// 交接和回收是同一类风险：搬走"没卖出去"的额度，如果有在途还没落账，
	// 它们结算时会撞上终态被拒收（少卖）。所以同样以在途计数为判据。
	drained := false
	if u.buckets != nil {
		if _, left := u.drainBuckets(ctx, []int64{in.LockOrderID}, "handoff"); left == 0 {
			drained = true
		}
	}

	res, err := retry(ctx, func() (HandoffResult, error) {
		return u.handoffOnce(ctx, in, drained)
	})
	if err != nil {
		return HandoffResult{}, err
	}

	if u.buckets != nil && res.ToLockOrderID > 0 && res.Carried > 0 {
		// 用事务里定的同一套参数复算 caps（bucketPlan 是纯函数，同输入必得同输出）。
		// 重放时用新单自己的 bucket_size，避免调用方换了参数就建出尺寸不一致的桶。
		plan := bucketPlan(res.Carried, res.BucketSize)
		// 交接只搬额度、不动 sq/lq 总和，所以新单的 db 可卖量快照就是当前 sq-lq。
		inv, ierr := u.inv.GetInventory(ctx, from.InventoryID)
		if ierr != nil {
			return HandoffResult{}, ierr
		}
		// 新单先建桶，再删旧桶：反过来的话中间有一段时间没有任何桶，
		// 所有请求都会掉进 409 BUCKET_CLOSED。
		if ierr = u.initBuckets(ctx, res.ToLockOrderID, plan, inv.Sellable()); ierr != nil {
			slog.ErrorContext(ctx, "handoff bucket init failed", "err", ierr, "to", res.ToLockOrderID)
			return HandoffResult{}, ErrUnknownOutcome
		}
		if derr := u.buckets.Drop(ctx, in.LockOrderID); derr != nil {
			slog.WarnContext(ctx, "drop old buckets after handoff failed", "err", derr, "from", in.LockOrderID)
		}
	}
	return res, nil
}

func (u *Usecase) handoffOnce(ctx context.Context, in HandoffInput, drained bool) (HandoffResult, error) {
	var out HandoffResult
	var invID int64
	err := u.tx.InTx(ctx, func(ctx context.Context) error {
		// 与 reclaim 同一把意图锁：交接和回收是同一类"搬走没卖出去的额度"的动作，
		// 两者同时在两个副本上跑，一个搬、一个还，账就乱了。
		if ok, lerr := u.lo.TryIntentLock(ctx, in.LockOrderID); lerr != nil {
			return lerr
		} else if !ok {
			return ErrLockNotReady
		}
		lo, err := u.lo.LockLockOrderForClosure(ctx, in.LockOrderID, u.quiet.Milliseconds())
		if err != nil {
			return err
		}
		out = HandoffResult{FromLockOrderID: in.LockOrderID}
		invID = lo.InventoryID

		if lo.Status == StatusReclaimed {
			// 重放：按 request_no 找回上次建的新单
			to, ok, err := u.lo.GetLockOrderByRequestNo(ctx, in.RequestNo)
			if err != nil {
				return err
			}
			if !ok {
				return ErrInvalidState // 已回收且没有对应的新单，不能再交接
			}
			out.ToLockOrderID, out.Carried, out.Replayed = to.ID, to.LockQuantity, true
			out.BucketCount, out.BucketSize = to.BucketCount, to.BucketSize
			return nil
		}
		if err := notReady(lo, drained); err != nil {
			return err
		}

		// 先把残余明细结算干净，剩下的才是"真没卖出去的"
		settled, _, err := u.settleInTx(ctx, lo)
		if err != nil {
			return err
		}
		carry := lo.LockQuantity - settled
		// 和 reclaimOnce 同一把自保，而且同样**不能**看 drained（ADR-0017）：
		// 在途计数自己有 TTL，过期后 drained=true，钳制会被整段跳过 —— 于是
		// "桶已扣、明细未落"的那几笔跟着额度搬到新单上，凭空多出一块可卖量。
		// 交接的后果比回收更重：回收只是少卖，交接是把漏账搬到一张新单上继续卖。
		if u.buckets != nil && lo.BucketCount > 0 {
			remaining, missing, rerr := u.buckets.RemainingDetail(ctx, lo.ID, lo.BucketCount)
			switch {
			case rerr != nil:
				slog.WarnContext(ctx, "handoff: read bucket remainder failed, carrying nothing",
					"err", rerr, "lock_order_id", in.LockOrderID)
				carry = 0
			case missing == int(lo.BucketCount):
				// 桶键一把都不在：key_ttl 到期、这期间没人卖过 → 账面就是真余额。
				slog.WarnContext(ctx, "handoff: all bucket keys missing, trusting ledger balance",
					"lock_order_id", in.LockOrderID, "buckets", lo.BucketCount, "planned", carry)
			case remaining < carry:
				slog.WarnContext(ctx, "handoff: clamping carry by bucket remainder",
					"lock_order_id", in.LockOrderID, "planned", carry, "remaining", remaining,
					"missing", missing, "locked", lo.LockQuantity, "settled", settled)
				carry = remaining
			}
		}
		if carry <= 0 {
			if err = u.lo.FinalizeReclaim(ctx, in.LockOrderID, 0, settled); err != nil {
				return err
			}
			return nil
		}
		// 计划按**最终** carry 派生：这样新单的 lock_quantity 与桶余总量必然相等，
		// 不会出现"锁单写着 15、桶里却按 20 建的"。
		plan := bucketPlan(carry, in.BucketSize)
		toID, err := u.lo.CreateLockOrder(ctx, in.RequestNo, lo.InventoryID, carry, plan.count, plan.size)
		if err != nil {
			return err
		}
		if err = u.lo.FinalizeHandoff(ctx, in.LockOrderID, carry, settled); err != nil {
			return err
		}
		out.ToLockOrderID, out.Carried = toID, carry
		out.BucketCount, out.BucketSize = plan.count, plan.size
		return nil
	})
	if err == nil {
		u.invalidateActiveLockOrder(invID)
	}
	return out, err
}

// BucketRemaining 桶余量总和（诊断/对账/运维视图用，不做准入）。
func (u *Usecase) BucketRemaining(ctx context.Context, lockOrderID int64) (int64, error) {
	if u.buckets == nil {
		return 0, ErrBucketClosed
	}
	lo, ok, err := u.lo.GetLockOrder(ctx, lockOrderID)
	if err != nil {
		return 0, err
	}
	if !ok {
		return 0, ErrNotFound
	}
	return u.buckets.Remaining(ctx, lockOrderID, lo.BucketCount)
}

// Rebuild 桶重建：以 DB 为事实源，把桶恢复到 lock_quantity - 明细总和 应该有的样子。
//
// 重建不是无损的：Redis 里"已扣但未落账"的漏账看不出来，只能按 DB 的明细反推，
// 所以重建后桶总量会略大于真实剩余 —— 这部分多给的额度最终会在回收时被 lq 挡掉
// （lq 不够时 Settle 直接 ErrInvariant），不会静默超卖。
func (u *Usecase) Rebuild(ctx context.Context, lockOrderID int64) (int, int64, error) {
	return u.healer.do(lockOrderID, func() (int, int64, error) {
		return u.rebuildOnce(ctx, lockOrderID)
	})
}

func (u *Usecase) healBuckets(ctx context.Context, lockOrderID int64) (int, int64, error) {
	return u.Rebuild(ctx, lockOrderID)
}

func (u *Usecase) rebuildOnce(ctx context.Context, lockOrderID int64) (int, int64, error) {
	lo, ok, err := u.lo.GetLockOrder(ctx, lockOrderID)
	if err != nil {
		return 0, 0, err
	}
	if !ok {
		return 0, 0, ErrNotFound
	}
	// 只有 Active 的锁单该有桶。已关（Closed）说明桶正在被收口，
	// 这时候重建等于把刚关掉的桶又开回来，和回收/编辑抢同一份额度。
	if lo.Status != StatusActive {
		return 0, 0, ErrInvalidState
	}
	if u.buckets == nil {
		return 0, 0, ErrBucketClosed
	}
	// 桶里真实剩多少 = 划拨量 - 所有明细（含未结算的）。
	// 用 settled_quantity 会多给：已扣未结算的量还没进 settled，但已经离开桶了。
	consumed, err := u.ded.SumDetailsByLockOrder(ctx, lockOrderID)
	if err != nil {
		return 0, 0, err
	}
	remaining := lo.LockQuantity - consumed
	if remaining < 0 {
		return 0, 0, ErrInvariant
	}
	// 桶数必须沿用原值：Admit 的 KEYS 数量由锁单的 bucket_count 决定，
	// 换桶数会让在途请求算出一组不存在的 key。
	n := int(lo.BucketCount)
	if n <= 0 {
		return 0, 0, ErrInvalidState
	}
	caps := splitEvenly(remaining, n, lo.BucketSize)
	// 重建同时刷新 db 可卖量快照：桶路径要靠它把"桶余"折成对外全局剩余。
	inv, err := u.inv.GetInventory(ctx, lo.InventoryID)
	if err != nil {
		return 0, 0, err
	}
	created, err := retry(ctx, func() (int, error) {
		return u.buckets.Rebuild(ctx, lockOrderID, caps, inv.Sellable())
	})
	if err != nil {
		return 0, 0, err
	}
	return created, remaining, nil
}

// -- 回收 loop ---------------------------------------------------------------

func (u *Usecase) reclaimLoop(ctx context.Context, every time.Duration) {
	if every <= 0 {
		return
	}
	t := time.NewTicker(every)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			u.ReclaimOnce(ctx)
		}
	}
}

// ReclaimOnce 跑一轮回收，返回本轮成功回收数与归还总量（测试与运维都靠它）。
func (u *Usecase) ReclaimOnce(ctx context.Context) (count int, released int64) {
	ids, err := u.lo.ListReclaimable(ctx, maxReclaimPerRun)
	if err != nil {
		slog.WarnContext(ctx, "list reclaimable lock orders failed", "err", err)
		return 0, 0
	}
	for _, id := range ids {
		rctx, cancel := context.WithTimeout(ctx, reclaimTimeout)
		res, rerr := u.reclaimOnce(rctx, id, false)
		cancel()
		if rerr != nil {
			if errors.Is(rerr, ErrLockNotReady) {
				continue // 静默期刚好没过，下一轮再来
			}
			slog.WarnContext(ctx, "reclaim failed", "err", rerr, "lock_order_id", id)
			continue
		}
		if res.Replayed {
			continue
		}
		count++
		released += res.Released
		if u.buckets != nil {
			if derr := u.buckets.Drop(ctx, id); derr != nil {
				slog.WarnContext(ctx, "drop buckets failed", "err", derr, "lock_order_id", id)
			}
		}
	}
	return count, released
}
