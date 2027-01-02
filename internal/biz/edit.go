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
//	⑥ sq = max(0, target - 本轮结算量)、lq = 0（绝对值 + 版本 CAS）+ 审计；
//	⑦ 事务外删桶键：让桶路径彻底失效，下一次扣减自动走 DB 路径。
//
// 失败面：⑤⑥之间崩了会留下"锁单终态、sq 未改"的中间态 —— 重放（同一个 target）能修好，
// 因为每一步都是幂等的（结算幂等、摘额度幂等、置终态幂等）。
//
// target 的口径（两条路径必须一致，否则同一个值在有无预锁时会得到不同结果）：
// target 是**仓库总量**，已经卖掉的（含本次刚结算进 wq 的在途）算在它里面。
// 所以收口写完的 sq 是 target - 本轮结算量，而直改路径不结算，写的就是 target 本身；
// 两条路径编辑后"还能卖"都等于 target - 编辑时点尚未落账的销量。详见 ADR-0007。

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
	// SetQuantityDirect 只改 sq：一条 UPDATE，不关闸、不结算、不碰任何人的预锁。
	// 判据是目标值 >= 已划拨额度 lq，所以加货和"没压到预锁以下"的减货都走这条。
	SetQuantityDirect SetQuantityMode = 1
	// SetQuantitySettleThenSet 先收预锁：目标值 < lq 时必须走这条，
	// 否则 sq 会被压到已划拨额度之下，DB 侧的 sq >= lq 直接不成立。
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
	// Mode 是这次实际走的路。Replayed 时没有发生任何写入，所以停在 Unspecified。
	Mode SetQuantityMode
}

// maxEditLockOrders 一次编辑最多收口多少个锁单。正常情况下一个库存同时只有一两个，
// 超过这个数说明上游状态有问题（该报警而不是默默分批）。
const maxEditLockOrders = 100

func (u *Usecase) SetInventoryQuantity(ctx context.Context, cmd SetQuantityCmd) (SetQuantityResult, error) {
	// 商家改数是明确的"可能加货"，先清售完标记。
	defer u.soldout.clear(cmd.InventoryID)
	// 形状（id、target_sq 上下限、operator/reason 必填与限长）在 proto 注解里（ADR-0010）。
	// 这个用例里没有"读库才知道"的入参规则 —— 剩下的都是状态机与记账。

	// 预检：读一次库存，一口气决定三件事 —— 版本是否过期、是不是幂等重放、能不能走直改。
	//
	// 为什么必须放在关闸之前：这三件事都只看一行数据，而关闸 + flush + 收口的事务要跑秒级
	// 并且会把这个 SKU 的桶流量挡成 503。等重操作跑完再判，等于为一个早就注定的结局
	// 白开一次故障窗口（v0.0.10 之前就是这样，带正确版本号的减库存会稳定 409）。
	before, err := u.inv.GetInventory(ctx, cmd.InventoryID)
	if err != nil {
		return SetQuantityResult{}, err
	}
	if cmd.ExpectedVersion != 0 && before.Version != cmd.ExpectedVersion {
		// 版本对不上，但结果可能已经是目标值 —— 上一轮其实提交了、只是响应超时。
		// 这时候报 409 会逼调用方"读到成功后还要当失败处理"，所以先认幂等。
		if before.Sq == cmd.TargetSq && before.Lq == 0 {
			return SetQuantityResult{InventoryID: cmd.InventoryID, Before: before, After: before,
				Replayed: true}, nil
		}
		return SetQuantityResult{}, ErrStaleVersion
	}

	// 直改：只把 sq 设成绝对值，不动预锁、不关闸、不碰桶、不结算。
	//
	// 判据是 target >= lq，**不是** target > 当前 sq。理由是 sq 的定义：
	// sq 是"含已划拨给分桶的那部分"的总可售，lq 里躺着的额度对商家而言仍然是能卖的货。
	// 所以只要新值没有把 sq 压到 lq 之下，DB 侧不变量 sq >= lq 就依然成立，
	// 一笔带版本条件的 UPDATE 就是全部动作 —— 减库存同样能走这条路。
	//
	// 口径写在明处：直改不结算在途，所以"已扣未结"的那几件会被算进新值里，
	// 编辑后能卖 target - 在途。这等价于"商家设完之后又被卖了几件"，
	// 与加法路径同一个口径（sq 永远是含在途的总量），不需要引入"在途量"这个新概念。
	//
	// target < lq 才必须收口：那种情况要把 sq 压到已划拨额度以下，
	// 只有先结清在途、摘掉未售额度、锁单置终态，lq 才会归零。
	if cmd.ExpectedVersion != 0 && cmd.TargetSq >= before.Lq {
		if cmd.TargetSq == before.Sq {
			// 商家确认了一个本来就成立的值：什么都不用做，也不该为它 +1 版本号
			// （那会让别人手里的版本白过期）。
			return SetQuantityResult{InventoryID: cmd.InventoryID, Before: before, After: before,
				Replayed: true, Mode: SetQuantityDirect}, nil
		}
		return u.directSet(ctx, cmd, before)
	}

	ids, err := u.lo.ListOpenLockOrdersByInventory(ctx, cmd.InventoryID, maxEditLockOrders+1)
	if err != nil {
		return SetQuantityResult{}, err
	}
	if len(ids) > maxEditLockOrders {
		// 收口是按 list 里的单子逐个数着做的，而收尾那句 SetSqClearLq 会把 lq 无条件归零。
		// 一旦只处理了一部分，剩下的额度就被凭空抹掉 —— 账不平，且是最难查的那种。
		// 所以宁可不做：这种数量说明上游状态已经不对，该报警由人来看。
		return SetQuantityResult{}, ErrInvalidState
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

	// ⓪·2 等在途排空：闸门只挡住"还没进来"的请求，已经进来的那些是"桶里已经扣了、
	// 明细还没落"的状态 —— 它们手上的 lock_quantity 还没被结算，等它们落完账
	// lq 才是真的不动了。判据用 Redis 在途计数，不用固定的 sleep：
	// BatchWriter 是攒批写，一笔请求"EVAL 已扣"到"落账确认"之间的间隔是未知的，
	// 任何猜出来的静默期都只是概率上够长。
	if u.buckets != nil {
		u.drainBuckets(ctx, ids, "edit")
	}

	// ① 屏障。放在事务外：batcher 的 flush 自己开事务，塞进外层事务里会自锁。
	// 失败不阻断：flush 超时说明库里慢，此时继续做编辑更危险，直接返回让调用方重试。
	if u.batcher != nil {
		if err := u.batcher.Flush(ctx); err != nil {
			return SetQuantityResult{}, err
		}
	}

	var out SetQuantityResult
	// versionBumps 记"这个事务自己把 inventory.version 加了几次"。
	//
	// 收口用的两条语句（SettleInventory / ReleaseInventoryCredit）都会 version+1，
	// 它们是别的路径也在用的共用 SQL，不能为了编辑去掉这一步。所以判断
	// "调用方手里的版本是不是最新的" 时，必须先把本事务自己的增量减掉：
	//   cur.Version - versionBumps == 编辑开始前的版本
	// 否则带正确版本号的减库存会稳定 409（已经发生过：判据用收口之后的版本去比）。
	//
	// 代价是这里必须逐个记准。漏记只会让 CAS 变严格（少卖），不会放行 ——
	// 但新增任何在本事务内改 inventory 的语句，都必须在这里 +1。
	var versionBumps int64
	err = u.tx.InTx(ctx, func(ctx context.Context) error {
		// ②③④⑤ 逐单收口。锁序 lock_order(2) → detail(3) → inventory(4)，
		// 和 Reclaim / Settle 完全一致；反过来先锁 inventory 会和它们成环。
		for _, id := range ids {
			// 每张单先拿意图锁再读行。编辑要"全部收口"，任何一张被别的副本收着
			// 都必须整单放弃 —— 收一半就设值等于把没收口的额度当成没卖出去。
			// 这也是"两个商家同时编辑同一 SKU"时不会互相排队等 15s 的原因。
			if ok, lerr := u.lo.TryIntentLock(ctx, id); lerr != nil {
				return lerr
			} else if !ok {
				return ErrLockNotReady
			}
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
			if delta > 0 {
				versionBumps++ // SettleInventory 改了 inventory
			}
			released := lo.LockQuantity - settled
			if released < 0 {
				return ErrInvariant
			}
			if released > 0 {
				if err = u.inv.ReleaseCredit(ctx, lo.InventoryID, released); err != nil {
					return err
				}
				versionBumps++ // ReleaseInventoryCredit 改了 inventory
			}
			if err = u.lo.FinalizeReclaim(ctx, id, released, settled); err != nil {
				return err
			}
			// 编辑链路把锁单收掉了，本进程的"生效锁单"缓存必须失效（ADR-0021）。
			u.invalidateActiveLockOrder(lo.InventoryID)
			out.ReleasedLockOrders++
			out.SettledQuantity += delta
			out.ReleasedQuantity += released
		}

		before, err := u.inv.LockInventoryForUpdate(ctx, cmd.InventoryID)
		if err != nil {
			return err
		}
		// 收口把在途结算进了 wq，那些量已经从 sq 里扣过一轮。再按 target 覆盖，等于把它们
		// 退回仓库（账上凭空多出"已卖数量"这么多货），而直改路径不结算、写的就是 target。
		// 要让两条路口径一致（target = 含已卖的总量），这里必须减掉本轮结算量。
		// 钳到 0 而不是报错：商家设得比已卖量还少时，"可卖 0、已卖照旧发货"才是他要的结果，
		// 报错反而会让他没法紧急停售。
		newTarget := cmd.TargetSq - out.SettledQuantity
		if newTarget < 0 {
			newTarget = 0
		}
		if cmd.ExpectedVersion != 0 && cmd.ExpectedVersion != before.Version-versionBumps {
			// 版本对不上，但结果可能已经是目标值 —— 上一轮其实提交了、只是响应超时。
			// 判据用 newTarget：有在途被结算的那一轮写进去的就是它。没有在途的重放
			// （settled=0）等价于 before.Sq == target，两种都认。
			if before.Sq == newTarget && before.Lq == 0 {
				out.InventoryID, out.Before, out.After = cmd.InventoryID, before, before
				out.Replayed = true
				return nil
			}
			return ErrStaleVersion
		}
		after, err := u.inv.SetSqClearLq(ctx, cmd.InventoryID, newTarget)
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

	// 重放没有写入任何东西，mode 停在 Unspecified（别让调用方以为又走了一遍收口）。
	if !out.Replayed {
		out.Mode = SetQuantitySettleThenSet
	}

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

// directSet 是"只改 sq"的快路径：一条带版本条件的 UPDATE 完成整件事。
//
// 适用条件由调用方判定（target >= lq、版本未变、确实有变化），这里只负责写。
//
// 为什么不去掉 expected_version 也能做？因为它是唯一能证明"没人同时改这一行"的东西：
// 划拨、DB 扣减、结算都会 version+1，所以版本没变 = 这一行在我们读取之后没人动过。
// 少了它，两个并发的编辑会互相覆盖（后写的赢），商家前一次的 N 件就凭空消失。
// 想"不加版本也直接改"的代价是必须加行锁，那就又回到慢路径上了。
//
// before 是调用方预检时读到的那一版，用于算审计差值，不再重复读一次。
func (u *Usecase) directSet(ctx context.Context, cmd SetQuantityCmd, before Inventory) (SetQuantityResult, error) {
	var after Inventory
	err := u.tx.InTx(ctx, func(ctx context.Context) error {
		a, err := u.inv.SetSqCAS(ctx, cmd.InventoryID, cmd.TargetSq, cmd.ExpectedVersion)
		if err != nil {
			return err
		}
		after = a
		// 审计照留：编辑库存同样是"凭空改变可售量"，出问题必须能追到人和原因。
		// 直改不动预锁，所以 LqDelta 一定是 0。
		return u.inv.InsertAdjustAudit(ctx, AdjustAudit{
			InventoryID: cmd.InventoryID, Operator: cmd.Operator, Reason: cmd.Reason,
			Delta:  InventoryDelta{Sq: after.Sq - before.Sq},
			Before: before, After: after,
		})
	})
	if err != nil {
		return SetQuantityResult{}, err
	}

	// 桶路径的 db 可卖快照（sq-lq）跟着变：涨了不刷会少卖，降了不刷会多卖 ——
	// 两种方向都必须刷。桶卖空后的结算与准入都读这个快照。
	u.refreshDBSnapshot(ctx, cmd.InventoryID)
	return SetQuantityResult{InventoryID: cmd.InventoryID, Before: before, After: after,
		Mode: SetQuantityDirect}, nil
}
