package biz

import (
	"context"
	"errors"
	"log/slog"
	"time"
)

// 编辑库存（商家语义）：把可售量直接改成给定值。
//
// 和"人工调整"的区别不是实现细节，而是意图：
//
//	AdjustInventory   运营修账：账实不符了，把 sq 挪到对的位置。不该动任何人正在卖的额度。
//	SetInventoryQuantity 商家编辑：我现在只想要 N 件可卖。所有预锁都得先收回来，否则
//	                      Redis 桶里还留着已划出去的额度、DB 的 lq 还占着，改完 sq 两边打架。
//
// 为什么不能"只把 sq 改成 0"：桶里还有额度，请求继续从桶里扣，扣完 settle 又把 sq 往下减，
// 最后 sq 会变成负数被不变量挡住（ErrInvariant），运营看到的是"编辑成功了但库存动不了"。
//
// 收口顺序（前一步在事务外，后面几步同一个事务）：

//	① 屏障：强制 flush 批量落账队列 —— 不然"刚 Admit、还在批里"的条目会在结清之后才落账；
//	② 逐单 GET FOR UPDATE：这一步本身就是栅栏，会等所有"已开始插明细但未提交"的事务结束
//	   （它们持 FOR KEY SHARE），所以结账看到的明细是完整的；
//	③ 结清在途明细：sq -= d, lq -= d, wq += d（和后台 Settle 完全同一段内核）；
//	④ 摘掉未售额度：lq -=（lock_quantity - settled）；
//	⑤ 锁单置终态（status=2）：此后 InsertGated 会拒收任何新明细 —— 这就是 epoch 兜底，
//	   不需要额外的版本列：终态锁单不可能再产生"会减 sq 的明细"；
//	⑥ sq = target、lq = 0（绝对值 + 版本 CAS）+ 审计；
//	⑦ 事务外删桶键：让桶路径彻底失效，下一次扣减自动走 DB 路径。
//
// 失败面：⑤⑥之间崩了会留下"锁单终态、sq 未改"的中间态 —— 重放（同一个 target）能修好，
// 因为每一步都是幂等的（结算幂等、摘额度幂等、置终态幂等）。

// SetQuantityCmd 是编辑库存的入参。
type SetQuantityCmd struct {
	InventoryID     int64
	TargetSq        int64
	ExpectedVersion int64
	Operator        string
	Reason          string
}

// SetQuantityMode 是"这次编辑走的哪条路"。两者对线上流量的影响完全不同，
// 所以必须让调用方（和日志）能分辨。
type SetQuantityMode int32

const (
	SetQuantityUnspecified SetQuantityMode = 0
	// SetQuantityDirect 只改 sq：加货，不动任何人正在卖的额度。
	SetQuantityDirect SetQuantityMode = 1
	// SetQuantitySettleThenSet 先收预锁：改小/归零/有未终态锁单。
	SetQuantitySettleThenSet SetQuantityMode = 2
)

// SetQuantityResult 是编辑库存的回执。三个"被清掉多少"的数字给运营看，
// 用来判断"这次编辑是不是把正在跑的活动一起收了"。
type SetQuantityResult struct {
	InventoryID        int64
	Before             Inventory
	After              Inventory
	ReleasedLockOrders int32
	SettledQuantity    int64
	ReleasedQuantity   int64
	// Replayed 表示"这次什么都没改，上一轮已经改好了"（超时重试的幂等命中）。
	Replayed bool
	Mode     SetQuantityMode
}

// maxEditLockOrders 一次编辑最多收口多少个锁单。正常情况下一个库存同时只有一两个，
// 超过这个数说明上游状态有问题（该报警而不是默默分批）。
const maxEditLockOrders = 100

func (u *Usecase) SetInventoryQuantity(ctx context.Context, cmd SetQuantityCmd) (SetQuantityResult, error) {
	// 商家改数是明确的"可能加货"，先清售完标记。
	defer u.soldout.clear(cmd.InventoryID)
	if cmd.InventoryID <= 0 {
		return SetQuantityResult{}, Invalid("inventory_id", "库存 id 必须为正")
	}
	if cmd.TargetSq < 0 {
		return SetQuantityResult{}, Invalid("target_sq", "可售量不能为负")
	}
	if cmd.Operator == "" {
		return SetQuantityResult{}, Invalid("operator", "必须记录操作人")
	}
	if cmd.Reason == "" {
		return SetQuantityResult{}, Invalid("reason", "必须记录编辑原因")
	}

	// 快速路径：商家只是**加货**（target > 当前 sq），且版本还是他读到的那一版。
	//
	// 这种情况不需要任何收口动作，理由是硬的：
	//   - 只增大 sq，lq <= sq 依然成立，不用动预锁；
	//   - 在途明细不动，不用 flush、不用结算；
	//   - 版本没变 = 没人在同时改这一行，所以一条带版本条件的 UPDATE 就是原子且安全的。
	// 因此不关闸、不抢行锁 —— 补货是商家最常做的动作，不该触发一次秒级重操作。
	// 唯一要补的是桶路径的 db 可卖快照（sq-lq 变了），否则桶卖空时会低估可售。
	if cmd.ExpectedVersion != 0 {
		if res, ok, ferr := u.increaseDirect(ctx, cmd); ferr != nil {
			return SetQuantityResult{}, ferr
		} else if ok {
			return res, nil
		}
		// ok=false：不是加货（或版本已变），落到下面按完整流程处理。
	}

	ids, err := u.lo.ListOpenLockOrdersByInventory(ctx, cmd.InventoryID, maxEditLockOrders)
	if err != nil {
		return SetQuantityResult{}, err
	}

	// ⓪ 先关 Redis 闸门：让新请求立刻被挡回去（一次 EXISTS，不扣额度），流入停下之后
	// DB 侧才拿得到行锁。没有这一步，编辑要和压测源源不断的新明细插入抢锁，
	// 30 并发下实测要 14 秒才拿到，请求预算早就耗光了（而且它本来也不该等这么久）。
	if u.buckets != nil {
		for _, id := range ids {
			if gerr := u.buckets.SetGate(ctx, id); gerr != nil {
				// 关不上闸门就不能继续：继续等于明知会被拖死还去抢锁。
				return SetQuantityResult{}, gerr
			}
		}
	}

	// ① 屏障。放在事务外：batcher 的 flush 自己开事务，塞进外层事务里会自锁。
	// 失败不阻断：flush 超时说明库里慢，此时继续做编辑更危险，直接返回让调用方重试。
	if u.batcher != nil {
		if err := u.batcher.Flush(ctx); err != nil {
			return SetQuantityResult{}, err
		}
	}

	var out SetQuantityResult
	err = u.tx.InTx(ctx, func(ctx context.Context) error {
		// ②③④⑤ 逐单收口。锁序 lock_order(2) → detail(3) → inventory(4)，
		// 和 Reclaim / Settle 完全一致；反过来先锁 inventory 会和它们成环。
		for _, id := range ids {
			lo, err := u.lo.LockLockOrderForUpdate(ctx, id)
			if err != nil {
				if errors.Is(err, ErrNotFound) {
					continue // 并发被别的路径收掉了，不算失败
				}
				return err
			}
			if lo.InventoryID != cmd.InventoryID {
				continue // 列表是读到的快照，行可能已经变了
			}
			if lo.Status == StatusReclaimed {
				continue // 已经是终态，幂等重放走到这里
			}
			settled, delta, err := u.settleInTx(ctx, lo)
			if err != nil {
				return err
			}
			released := lo.LockQuantity - settled
			if released < 0 {
				return ErrInvariant
			}
			if released > 0 {
				if err = u.inv.ReleaseCredit(ctx, lo.InventoryID, released); err != nil {
					return err
				}
			}
			if err = u.lo.FinalizeReclaim(ctx, id, released, settled); err != nil {
				return err
			}
			out.ReleasedLockOrders++
			out.SettledQuantity += delta
			out.ReleasedQuantity += released
		}

		before, err := u.inv.LockInventoryForUpdate(ctx, cmd.InventoryID)
		if err != nil {
			return err
		}
		if cmd.ExpectedVersion != 0 && cmd.ExpectedVersion != before.Version {
			// 版本对不上，但结果可能已经是目标值 —— 上一轮其实提交了、只是响应超时。
			// 这时候报 409 会逼调用方"读到成功后还要当失败处理"，所以先认幂等：
			// sq 已是 target 且 lq 已清空，就直接当成功返回（不再写审计，避免一轮两笔）。
			if before.Sq == cmd.TargetSq && before.Lq == 0 {
				out.InventoryID, out.Before, out.After = cmd.InventoryID, before, before
				out.Replayed = true
				return nil
			}
			return ErrStaleVersion
		}
		after, err := u.inv.SetSqClearLq(ctx, cmd.InventoryID, cmd.TargetSq)
		if err != nil {
			return err
		}
		out.InventoryID, out.Before, out.After = cmd.InventoryID, before, after

		// 审计同样留痕：编辑库存也是一次"凭空改变可售量"，必须能追责。
		// LqDelta 记负的本轮摘掉的额度（before.Lq 到 0），便于对账回溯。
		return u.inv.InsertAdjustAudit(ctx, AdjustAudit{
			InventoryID: cmd.InventoryID, Operator: cmd.Operator, Reason: cmd.Reason,
			Delta:  InventoryDelta{Sq: after.Sq - before.Sq, Lq: after.Lq - before.Lq},
			Before: before, After: after,
		})
	})
	if err != nil {
		// 收口失败必须回滚闸门：留着它这个锁单会永久 503（比编辑失败严重得多）。
		// 用脱离取消的短预算：此刻 ctx 很可能已经超时/被取消。
		if u.buckets != nil {
			bctx, bcancel := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
			for _, id := range ids {
				if oerr := u.buckets.OpenGate(bctx, id); oerr != nil {
					slog.WarnContext(ctx, "reopen gate failed", "err", oerr, "lock_order_id", id)
				}
			}
			bcancel()
		}
		return SetQuantityResult{}, err
	}

	out.Mode = SetQuantitySettleThenSet

	// ⑦ 删桶：必须在事务提交之后。桶键消失后，仍在桶路径上的请求会拿到 ErrBucketLost
	// → 服务端重建一次 → 但锁单已是终态，重建直接拒绝，最终回落成 503 BUCKET_CLOSED，
	// 调用方用同一个键重试就走 DB 路径。
	if u.buckets != nil {
		for _, id := range ids {
			if derr := u.buckets.Drop(ctx, id); derr != nil {
				slog.WarnContext(ctx, "drop buckets after edit failed", "err", derr, "lock_order_id", id)
			}
		}
	}
	return out, nil
}

// increaseDirect 是"加货"的快路径：target_sq > 当前 sq 且版本未变时，一条 UPDATE 完成。
//
// 为什么不去掉 expected_version 也能做？因为它是唯一能证明"没人同时改这一行"的东西。
// 少了它，两个并发的补货会互相覆盖（后写的赢），商家的 N 件就凭空消失。
// 想"不加版本也直接改"的代价是必须加行锁，那就又回到慢路径上了。
//
// 返回 ok=false 表示"这条快路径不适用"（不是加货 / 版本已经变了），由调用方走完整流程；
// 返回 error 表示"版本条件在 UPDATE 时被打败"，直接 409，不再白跑一遍重流程。
func (u *Usecase) increaseDirect(ctx context.Context, cmd SetQuantityCmd) (SetQuantityResult, bool, error) {
	before, err := u.inv.GetInventory(ctx, cmd.InventoryID)
	if err != nil {
		return SetQuantityResult{}, false, err
	}
	if cmd.TargetSq <= before.Sq {
		return SetQuantityResult{}, false, nil // 不是加货：可能还要收预锁，必须走完整流程
	}
	if before.Version != cmd.ExpectedVersion {
		return SetQuantityResult{}, false, nil // 版本已经变了，慢路径会给出准确的 409
	}

	var after Inventory
	err = u.tx.InTx(ctx, func(ctx context.Context) error {
		a, err := u.inv.SetSqCAS(ctx, cmd.InventoryID, cmd.TargetSq, cmd.ExpectedVersion)
		if err != nil {
			return err
		}
		after = a
		// 审计照留：加货同样是"凭空改变可售量"，出问题必须能追到人和原因。
		return u.inv.InsertAdjustAudit(ctx, AdjustAudit{
			InventoryID: cmd.InventoryID, Operator: cmd.Operator, Reason: cmd.Reason,
			Delta:  InventoryDelta{Sq: after.Sq - before.Sq},
			Before: before, After: after,
		})
	})
	if err != nil {
		return SetQuantityResult{}, true, err
	}

	// 桶路径的 db 可卖快照要跟着涨，否则"桶卖空 + 加货"时会把可售量算少。
	u.refreshDBSnapshot(ctx, cmd.InventoryID)
	return SetQuantityResult{InventoryID: cmd.InventoryID, Before: before, After: after,
		Mode: SetQuantityDirect}, true, nil
}
