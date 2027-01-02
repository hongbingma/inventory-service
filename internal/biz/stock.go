package biz

import (
	"context"
	"errors"
	"log/slog"
	"time"
)

// 扣减的入参/出参（传输层的 proto 只在 service 层出现，biz 不认识 protobuf）。
type DeductInput struct {
	RequestNo   string
	TenantID    int64
	SKUID       int64
	WarehouseID int64
	OrderNo     string
	Quantity    int64
}

type DeductOutput struct {
	RequestNo string
	Path      Path
	Quantity  int64
	Remaining int64
}

type ConfirmInput struct {
	RequestNo          string
	OrderNo            string
	DeductionRequestNo string
}

type RollbackInput struct {
	RequestNo          string
	OrderNo            string
	DeductionRequestNo string
}

type StateOutput struct {
	RequestNo string
	Quantity  int64
	State     State
	Replayed  bool
}

type DeductResult struct {
	RequestNo string
	Quantity  int64
	Remaining int64
	Path      Path
	State     State
	Replayed  bool
}

// inventoryID 是热路径上的 biz_key→inventory_id 解析：命中进程内缓存就直接返回。
//
// 这个映射不可变（id 是主键、本服务没有删除/重建 SKU 的接口），所以缓存不带 TTL。
func (u *Usecase) inventoryID(ctx context.Context, tenant, sku, warehouse int64) (int64, error) {
	k := bizKey{tenant: tenant, sku: sku, warehouse: warehouse}
	if u.invIDs != nil {
		if id, ok := u.invIDs.get(k); ok {
			return id, nil
		}
	}
	id, err := u.inv.GetIDByBizKey(ctx, tenant, sku, warehouse)
	if err != nil {
		return 0, err
	}
	if u.invIDs != nil {
		u.invIDs.put(k, id)
	}
	return id, nil
}

// activeLockOrder 取"当前生效的锁单"：命中缓存就不查库。
//
// 只缓存正向结果；没有活跃锁单时每次都回源（那种请求本来就慢——走 DB 路径）。
func (u *Usecase) activeLockOrder(ctx context.Context, invID int64) (LockOrder, bool, error) {
	if u.activeLOs != nil {
		if lo, ok := u.activeLOs.get(invID); ok {
			return lo, true, nil
		}
	}
	lo, ok, err := u.lo.GetActiveLockOrder(ctx, invID)
	if err != nil {
		return LockOrder{}, false, err
	}
	if ok && u.activeLOs != nil {
		u.activeLOs.put(invID, lo)
	}
	return lo, ok, nil
}

// reloadActiveLockOrder 是"缓存可能是旧的"时唯一正确的动作：先失效，再回源。
func (u *Usecase) reloadActiveLockOrder(ctx context.Context, invID int64) (LockOrder, bool, error) {
	u.invalidateActiveLockOrder(invID)
	return u.activeLockOrder(ctx, invID)
}

// invalidateActiveLockOrder 在本进程改了"哪张锁单生效"之后调用。跨副本的陈旧窗口
// 由 Deduct 里"收到 BUCKET_CLOSED 就回源重试一次"兜住，不靠主动广播。
func (u *Usecase) invalidateActiveLockOrder(invID int64) {
	if u.activeLOs != nil {
		u.activeLOs.invalidate(invID)
	}
}

// Deduct 是扣减入口：选路（有生效锁单走分桶，否则走 DB）。
//
// 注意这里不做"桶有余额才走桶"的判断 —— 余额判断在 Lua 里原子完成，
// 在 Go 里先查一遍只会引入 TOCTOU。
func (u *Usecase) Deduct(ctx context.Context, in DeductInput) (DeductOutput, error) {
	// 形状（order_no 非空、quantity 在 1..上限）在 proto 注解里（ADR-0010）。
	// 这里刻意不重复校验：热路径上多两次分支没意义，更重要的是别让同一个字段
	// 非法时出现两种 reason（VALIDATOR 与 INVALID_ARGUMENT），那会让违约统计失真。

	invID, err := u.inventoryID(ctx, in.TenantID, in.SKUID, in.WarehouseID)
	if err != nil {
		return DeductOutput{}, err
	}

	// 售完短路：命中就到此为止，Redis 准入和 DB 事务都不必走。
	if u.soldout.hit(invID) {
		return DeductOutput{}, ErrSoldOut
	}

	if u.buckets != nil {
		lo, ok, err := u.activeLockOrder(ctx, invID)
		if err != nil {
			return DeductOutput{}, err
		}
		if ok {
			res, err := u.deductViaBucket(ctx, in, invID, lo)
			// 缓存里的锁单可能已经被换掉了（换代/关单发生在别的副本上）。此时
			// 桶键已经不在，脚本在任何写之前就退了（ErrBucketLost → ErrBucketClosed），
			// "确定没扣"。失效缓存、回源一次，只有换了单才用新单重试一次 ——
			// 同一张单还是 503，让调用方按原样重试（见 ADR-0021）。
			if errors.Is(err, ErrBucketClosed) {
				if cur, ok2, rerr := u.reloadActiveLockOrder(ctx, invID); rerr == nil && ok2 && cur.ID != lo.ID {
					res, err = u.deductViaBucket(ctx, in, invID, cur)
				}
			}
			if err != nil {
				return DeductOutput{}, err
			}
			return DeductOutput{RequestNo: res.RequestNo, Path: res.Path,
				Quantity: res.Quantity, Remaining: res.Remaining}, nil
		}
	}

	res, err := retry(ctx, func() (DeductResult, error) { return u.deductDBOnce(ctx, in, invID) })
	if err != nil {
		return DeductOutput{}, u.classifyShortage(ctx, invID, err)
	}
	return DeductOutput{RequestNo: res.RequestNo, Path: res.Path,
		Quantity: res.Quantity, Remaining: res.Remaining}, nil
}

// classifyShortage 把 DB 路径的"扣不动"分成两种，调用方的动作完全不同：
//
//	库存不足(412)：这一单要得太多，换小单可能成；
//	售完(409)    ：这个 SKU 一件都没有了，重试没有意义，该把商品置灰。
//
// 只在失败路径上多读一次库存（一次主键读），成功路径零成本。
// 不用"售完缓存"：库存回填后一秒内还在报售完，对商家来说比没有缓存更糟。
func (u *Usecase) classifyShortage(ctx context.Context, invID int64, err error) error {
	if !errors.Is(err, ErrInsufficientStock) {
		return err
	}
	inv, ierr := u.inv.GetInventory(ctx, invID)
	if ierr != nil {
		return err // 分类不出来就保留原错，不要用一个新错误盖掉真正的原因
	}
	if inv.Sellable() <= 0 {
		u.soldout.mark(invID)
		return ErrSoldOut
	}
	return err
}

// deductDBOnce 是 DB 路径的完整事务脚本。
//
// 锁序：inventory_deduction(1) → inventory(4)。
//
//	① 单据先占幂等键（并发同键在这里撞 23505，整个事务回滚）
//	② 库存条件更新 sq -> wq（不足则 0 行，不做"先读后判"）
//	③ 把 remaining 写回单据，让同键重放能返回逐字节相同的结果
func (u *Usecase) deductDBOnce(ctx context.Context, in DeductInput, invID int64) (DeductResult, error) {
	// 快路径：同键重放。绝大多数客户端重试都在这里命中，不必开事务。
	if res, ok, err := u.replayDeduction(ctx, in, invID); err != nil {
		return DeductResult{}, err
	} else if ok {
		return res, nil
	}

	var out DeductResult
	err := u.tx.InTx(ctx, func(ctx context.Context) error {
		if err := u.ded.InsertDeduction(ctx, Deduction{
			RequestNo: in.RequestNo, InventoryID: invID, OrderNo: in.OrderNo,
			Quantity: in.Quantity, State: StateDeducted, Path: PathDB, LockOrderID: 0,
		}); err != nil {
			return err
		}
		sq, lq, err := u.inv.DeductToWQ(ctx, invID, in.Quantity)
		if err != nil {
			return err
		}
		remaining := sq - lq
		if err = u.ded.SetDeductionRemaining(ctx, in.RequestNo, remaining); err != nil {
			return err
		}
		out = DeductResult{RequestNo: in.RequestNo, Quantity: in.Quantity,
			Remaining: remaining, Path: PathDB, State: StateDeducted}
		return nil
	})
	if err == nil {
		return out, nil
	}

	// 撞唯一键 = 另一个事务先提交了同一个 request_no。此时**不能**在当前事务里
	// 继续读（PG 已把它标成 aborted），而是回退到快路径，用一条新连接做三态分类。
	if errors.Is(err, ErrDuplicateKey) {
		if res, ok, rerr := u.replayDeduction(ctx, in, invID); rerr != nil {
			return DeductResult{}, rerr
		} else if ok {
			return res, nil
		}
		// 行读不出来：说明 23505 不是单据主键造成的（例如明细唯一索引），
		// 结局不可判定，只能让调用方用同一个键重试。
		return DeductResult{}, ErrCommitUnknown
	}
	return DeductResult{}, err
}

// replayDeduction 做幂等三态分类：
//
//	不存在             -> ok=false，让调用方去开事务真正扣减
//	存在且载荷一致      -> ok=true，返回存储的结果（不重复扣）
//	存在但载荷不一致    -> ErrDuplicateConflict
//	存在但已回补        -> ErrInvalidState
func (u *Usecase) replayDeduction(ctx context.Context, in DeductInput, invID int64) (DeductResult, bool, error) {
	row, ok, err := u.ded.GetDeduction(ctx, in.RequestNo)
	if err != nil {
		return DeductResult{}, false, err
	}
	if !ok {
		return DeductResult{}, false, nil
	}
	if row.InventoryID != invID || row.OrderNo != in.OrderNo || row.Quantity != in.Quantity {
		return DeductResult{}, false, ErrDuplicateConflict
	}
	if row.State == StateRolledBack {
		return DeductResult{}, false, ErrInvalidState
	}
	return DeductResult{RequestNo: row.RequestNo, Quantity: row.Quantity,
		Remaining: row.RemainingAfter, Path: row.Path, State: row.State, Replayed: true}, true, nil
}

// deductViaBucket 的次序是"先准入、后落账"，这是整套设计的核心：
//
//	Redis 扣额度（原子、幂等）→ DB 写单据 + 明细（同一事务）
//
// 两个失败面的后果都被兜住：
//   - Redis 扣了、DB 没写成：额度少了一格、明细少一行；收口回收时按
//     lock_quantity - settled 归还，这笔"漏账"会被自动收回，不会超卖；
//   - 反过来先写 DB 再扣 Redis，如果 Redis 失败，DB 里就有一笔没人认领的
//     扣减 —— 那是真的超卖。所以次序不能反。
func (u *Usecase) deductViaBucket(ctx context.Context, in DeductInput, invID int64, lo LockOrder) (DeductResult, error) {
	req := BucketRequest{LockOrderID: lo.ID, BucketCount: lo.BucketCount,
		RequestNo: in.RequestNo, Quantity: in.Quantity}
	adm, err := u.buckets.Admit(ctx, req)

	// 自愈一：桶 key 丢了（驱逐/Redis 重启）就地按 DB 事实重建，再重试一次。
	if errors.Is(err, ErrBucketLost) && u.autoRebuild {
		if _, _, herr := u.healBuckets(ctx, lo.ID); herr == nil {
			adm, err = u.buckets.Admit(ctx, req)
		}
	}

	// 自愈二：db 可卖量快照缺失。它不是"桶丢了"，成本低得多 ——
	// 读一次 DB 的 sq-lq 写回快照即可，不必重建桶。
	if err == nil && adm.Code == BucketDBSnapshotLost {
		if nerr := u.reseedDBSnapshot(ctx, invID, lo.ID); nerr != nil {
			err = nerr
		} else {
			adm, err = u.buckets.Admit(ctx, req)
		}
	}

	switch {
	case errors.Is(err, ErrBucketLost):
		// 准入不可判定：要求调用方用同一个 request-no 重试
		return DeductResult{}, ErrBucketClosed
	case errors.Is(err, ErrSlotMigrating):
		// 集群把脚本挡回来了（迁 slot / 拓扑变更）：确定没写任何东西，
		// 原样上抛让 service 报 SLOT_MIGRATING，而不是"结局未知"(ADR-0018)。
		return DeductResult{}, err
	case err != nil:
		slog.WarnContext(ctx, "bucket admit outcome unknown", "err", err, "request_no", in.RequestNo)
		return DeductResult{}, ErrUnknownOutcome
	}
	if adm.Code == BucketDBSnapshotLost {
		// 回填失败：状态不可判定，同样要求同键重试
		return DeductResult{}, ErrBucketClosed
	}
	if adm.Code == BucketGated {
		// 锁单正在被收口（编辑库存/强制回收）。额度一分没扣，用同一个键稍后重试即可：
		// 收口完成后锁单进终态，选路会自动改走 DB 路径。
		return DeductResult{}, ErrBucketClosed
	}
	if adm.Code == BucketInsufficient {
		next, done, serr := u.resolveBucketShortage(ctx, in, invID, lo, req, adm)
		if serr != nil {
			return DeductResult{}, serr
		}
		if done != nil {
			return *done, nil
		}
		adm = next
	}

	// 落账：RemainingAfter 直接用 Lua 的返回值，保证"首次响应"与"重放响应"一致。
	// 对外剩余必须是全局口径：桶余 + DB 可卖，只报桶余会把库存说少。
	remaining := adm.Remaining + adm.DBSellable
	cmd := BatchDeductCmd{RequestNo: in.RequestNo, InventoryID: invID,
		OrderNo: in.OrderNo, Quantity: in.Quantity,
		LockOrderID: lo.ID, RemainingAfter: remaining,
		// 只有 lua 真的扣了才计数：重放（code=2）不会新增在途，不能减。
		Counted: adm.Code == BucketOK}

	res, err := u.submitBucketLedger(ctx, cmd)
	if err != nil {
		return DeductResult{}, err
	}
	// 扣成功之后再判定要不要补量：这里读到的桶余已经是扣完之后的（Lua 返回值），
	// 不需要再读一次 Redis。补量是旁路动作，不阻塞本次响应。
	u.maybeTopUp(ctx, lo, adm.Remaining, adm.DBSellable)
	return res, nil
}

// submitBucketLedger 是桶路径的落账出口：配了批量写就走批，否则同步写。
func (u *Usecase) submitBucketLedger(ctx context.Context, cmd BatchDeductCmd) (DeductResult, error) {
	if u.batcher != nil {
		// 批量路径的在途回收在 BatchWriter.flush 里做：一条批一条 DECRBY，
		// 挂在这里会让"某个调用方先走人"的条目漏减。
		return u.batcher.Submit(ctx, cmd)
	}
	res, err := retry(ctx, func() (DeductResult, error) { return u.writeBucketLedger(ctx, cmd) })
	u.ackInflight(ctx, cmd.LockOrderID, cmd.Counted)
	return res, err
}

// ackInflight 是"这一笔已经落完账了"的回收动作。用脱离取消的短预算：
// 走到这里时调用方的 ctx 可能已经超时，但账已经写完，计数必须跟着减。
// 失败只打日志：漏减的后果是收口方多等一会儿，TTL 兜得住，不值得让落账路径失败。
func (u *Usecase) ackInflight(ctx context.Context, lockOrderID int64, counted bool) {
	if !counted || u.buckets == nil {
		return
	}
	actx, cancel := context.WithTimeout(context.WithoutCancel(ctx), time.Second)
	defer cancel()
	if err := u.buckets.AckInflight(actx, lockOrderID, 1); err != nil {
		slog.WarnContext(ctx, "ack inflight failed", "err", err, "lock_order_id", lockOrderID)
	}
}

// resolveBucketShortage 处理"桶余不够这一笔"（Lua 返回 -2）。共三种情况，
// 判据全部来自 Lua 的返回值（桶余是精确值，db 可卖是快照，后者只会偏大、不会偏小）。
//
//	① 两个口袋加起来都不够 → 真的没货：一件都没有报 409 售完，只是这单要太多报 412
//	② DB 侧自己就够这一笔  → 直接走 DB 扣减，桶余原样留给小单继续走 Redis
//	③ DB 侧不够、加起来够  → 把 DB 侧额度**全部**搬进桶（top-up）再扣，不再关桶
//
// 第③种就是这次改动的核心，它同时替掉了老 collapse 的两个用途：
// 临界场景（桶 1 + DB 1、下单 2）与大单（桶 5 + DB 100、下单 20）。
// 之所以"搬完必够"是有保证的：能走到③就意味着 桶余 + (sq-lq) >= qty，
// 而 plan 取的是全部 sq-lq，所以搬完必然 >= qty。唯一失败面是并发的小单
// 抢在前面把新额度扣走 —— 那时返回 503，调用方用同一个 request-no 重试即可（幂等标记兜着）。
//
// 返回值语义：done != nil 表示"这一笔已经扣完"（情况②），调用方直接返回；
// done == nil 时 next 是重新 Admit 之后的回执，调用方继续走落账。
func (u *Usecase) resolveBucketShortage(ctx context.Context, in DeductInput, invID int64,
	lo LockOrder, req BucketRequest, adm BucketResult) (BucketResult, *DeductResult, error) {

	avail := adm.Remaining + adm.DBSellable
	if avail <= 0 {
		// 两个口袋都空了：不碰 DB —— 这时候唯一能给的答案就是"没货"，
		// 再开一次事务只会把 DB 打热、顺便给收银台加几十毫秒。
		u.soldout.mark(invID)
		return adm, nil, ErrSoldOut
	}
	if avail < in.Quantity {
		return adm, nil, ErrInsufficientStock
	}

	// ② DB 侧够：直接扣，桶余保留。少一次"搬额度 + 二次 Admit"的往返，
	// 而桶余还能继续服务后面的小单，不会因为一笔大单被搬空。
	if adm.DBSellable >= in.Quantity {
		res, err := retry(ctx, func() (DeductResult, error) { return u.deductDBOnce(ctx, in, invID) })
		if err != nil {
			return adm, nil, u.classifyShortage(ctx, invID, err)
		}
		// sq 变小了，桶的 db 快照必须跟上：否则下一次"桶余 + 快照"会把可售量报多，
		// 连情况①的判据都会跟着偏乐观。
		u.refreshDBSnapshot(ctx, invID)
		return adm, &res, nil
	}

	// ③ DB 侧不够这一笔，但两个口袋加起来够 → 全部搬进桶。
	if _, _, terr := u.topUpLockOrder(ctx, lo, TopUpBigOrder); terr != nil {
		if errors.Is(terr, ErrBusy) || errors.Is(terr, ErrInvalidState) {
			// 别的实例刚补过 / 这张单刚落终态：用同一个键重来一次就会落在正确路径上。
			return adm, nil, ErrBucketClosed
		}
		return adm, nil, terr
	}

	next, aerr := u.buckets.Admit(ctx, req)
	if aerr != nil {
		// 补完之后的这次准入结局未知：额度可能已经扣了，必须让调用方用同一个键重试。
		return adm, nil, ErrUnknownOutcome
	}
	if next.Code != BucketOK && next.Code != BucketReplayed {
		// 补完还不够（并发抢走了）、或闸门在这中间被关上：都不是"没货"，是同键重试语义。
		return adm, nil, ErrBucketClosed
	}
	return next, nil, nil
}

// reseedDBSnapshot 用 DB 事实回填桶的"db 可卖量"快照（sq-lq）。
//
// sq-lq 在锁单存续期内稳定（结算同时 sq-=x、lq-=x），所以这份快照只在
// 建桶、重建、以及改动 sq/lq 的管理动作之后才会变；缺失即回填，幂等。
func (u *Usecase) reseedDBSnapshot(ctx context.Context, inventoryID, lockOrderID int64) error {
	inv, err := u.inv.GetInventory(ctx, inventoryID)
	if err != nil {
		return err
	}
	return u.buckets.SetDBSellable(ctx, lockOrderID, inv.Sellable())
}

// refreshDBSnapshot 是"某个 SKU 的 sq 或 lq 变了"之后的统一收口：
// 若该 SKU 还有 active 锁单，就把快照刷成最新的 sq-lq。
//
// 为什么必须做：桶路径算的是"桶余 + 快照"，快照落后会让对外剩余报少
// （安全方向，但不准确）。回滚、调整这类低频动作之后调它。
func (u *Usecase) refreshDBSnapshot(ctx context.Context, inventoryID int64) {
	if u.buckets == nil {
		return
	}
	lo, ok, err := u.lo.GetActiveLockOrder(ctx, inventoryID)
	if err != nil || !ok {
		return
	}
	if err = u.reseedDBSnapshot(ctx, inventoryID, lo.ID); err != nil {
		slog.WarnContext(ctx, "refresh db snapshot failed", "err", err,
			"inventory_id", inventoryID, "lock_order_id", lo.ID)
	}
}

// writeBucketLedger 是桶路径的落账事务脚本：单据（带状态栅栏）+ 明细。
func (u *Usecase) writeBucketLedger(ctx context.Context, cmd BatchDeductCmd) (DeductResult, error) {
	var out DeductResult
	err := u.tx.InTx(ctx, func(ctx context.Context) error {
		inserted, err := u.ded.InsertGated(ctx, Deduction{
			RequestNo: cmd.RequestNo, InventoryID: cmd.InventoryID, OrderNo: cmd.OrderNo,
			Quantity: cmd.Quantity, State: StateDeducted, Path: PathRedisBucket,
			LockOrderID: cmd.LockOrderID, RemainingAfter: cmd.RemainingAfter,
		})
		if err != nil {
			return err
		}
		if inserted {
			if err = u.ded.InsertDetail(ctx, cmd.RequestNo, cmd.LockOrderID,
				cmd.InventoryID, cmd.Quantity); err != nil {
				return err
			}
			out = DeductResult{RequestNo: cmd.RequestNo, Quantity: cmd.Quantity,
				Remaining: cmd.RemainingAfter, Path: PathRedisBucket, State: StateDeducted}
			return nil
		}

		// 空返回有两种可能：幂等键已存在（重放），或 gate 把这条挡住了（终态锁单）。
		// 多花一次往返去分辨，但它不在成功路径上。
		row, ok, err := u.ded.GetDeduction(ctx, cmd.RequestNo)
		if err != nil {
			return err
		}
		if !ok {
			st, serr := u.ded.LockOrderStatusForShare(ctx, cmd.LockOrderID)
			if serr != nil {
				return serr
			}
			if st == StatusReclaimed {
				return ErrBucketClosed
			}
			return ErrNotFound
		}
		if row.InventoryID != cmd.InventoryID || row.OrderNo != cmd.OrderNo ||
			row.Quantity != cmd.Quantity || row.LockOrderID != cmd.LockOrderID {
			return ErrDuplicateConflict
		}
		if row.State == StateRolledBack {
			return ErrInvalidState
		}
		out = DeductResult{RequestNo: row.RequestNo, Quantity: row.Quantity,
			Remaining: row.RemainingAfter, Path: row.Path, State: row.State, Replayed: true}
		return nil
	})
	return out, err
}

// Confirm 支付确认：wq -> oq。
func (u *Usecase) Confirm(ctx context.Context, in ConfirmInput) (StateOutput, error) {
	// 桶路径单据必须先结算：这笔量还在明细里、wq 里没有，直接确认会撞 wq 不足。
	if err := u.settleBeforeStateChange(ctx, in.DeductionRequestNo); err != nil {
		return StateOutput{}, err
	}

	res, err := retry(ctx, func() (StateOutput, error) {
		var out StateOutput
		terr := u.tx.InTx(ctx, func(ctx context.Context) error {
			row, err := u.ded.LockDeductionForUpdate(ctx, in.DeductionRequestNo)
			if err != nil {
				return err
			}
			if in.OrderNo != "" && in.OrderNo != row.OrderNo {
				return Invalid("order_no", "订单号与扣减单据不一致")
			}
			switch row.State {
			case StateConfirmed:
				// 重复确认 = no-op：幂等性由状态机提供，不需要额外的幂等表
				out = StateOutput{RequestNo: row.RequestNo, Quantity: row.Quantity,
					State: row.State, Replayed: true}
				return nil
			case StateRolledBack:
				// 钱已经退了，再确认等于凭空占用
				return ErrInvalidState
			}
			if err = u.ded.SetDeductionConfirmed(ctx, row.RequestNo); err != nil {
				return err
			}
			if err = u.inv.ConfirmWQToOQ(ctx, row.InventoryID, row.Quantity); err != nil {
				return err
			}
			out = StateOutput{RequestNo: row.RequestNo, Quantity: row.Quantity, State: StateConfirmed}
			return nil
		})
		return out, terr
	})
	return res, err
}

// Rollback 取消回补：未确认退 wq、已确认退 oq，两者都回 sq（sq+wq+oq 总额不变）。
func (u *Usecase) Rollback(ctx context.Context, in RollbackInput) (StateOutput, error) {
	if err := u.settleBeforeStateChange(ctx, in.DeductionRequestNo); err != nil {
		return StateOutput{}, err
	}

	res, err := retry(ctx, func() (StateOutput, error) {
		var out StateOutput
		var invID int64
		terr := u.tx.InTx(ctx, func(ctx context.Context) error {
			row, err := u.ded.LockDeductionForUpdate(ctx, in.DeductionRequestNo)
			if err != nil {
				return err
			}
			invID = row.InventoryID
			if in.OrderNo != "" && in.OrderNo != row.OrderNo {
				return Invalid("order_no", "订单号与扣减单据不一致")
			}
			if row.State == StateRolledBack {
				out = StateOutput{RequestNo: row.RequestNo, Quantity: row.Quantity,
					State: row.State, Replayed: true}
				return nil
			}
			if err = u.ded.SetDeductionRolledBack(ctx, row.RequestNo); err != nil {
				return err
			}
			if row.State == StateConfirmed {
				err = u.inv.RollbackFromOQ(ctx, row.InventoryID, row.Quantity)
			} else {
				err = u.inv.RollbackFromWQ(ctx, row.InventoryID, row.Quantity)
			}
			if err != nil {
				return err
			}
			out = StateOutput{RequestNo: row.RequestNo, Quantity: row.Quantity, State: StateRolledBack}
			return nil
		})
		if terr == nil && invID > 0 {
			// 回补把 sq 加回来了，而 lq 不动 —— sq-lq 变大。
			// 桶路径的"全局剩余"快照要跟上，否则会一直报少。
			u.refreshDBSnapshot(ctx, invID)
		}
		return out, terr
	})
	return res, err
}

// settleBeforeStateChange 只对桶路径单据做：DB 路径的单据不受影响。
func (u *Usecase) settleBeforeStateChange(ctx context.Context, deductionRequestNo string) error {
	row, ok, err := u.ded.GetDeduction(ctx, deductionRequestNo)
	if err != nil {
		return err
	}
	if !ok || row.LockOrderID == 0 {
		return nil // 不存在就让下一步自己报 NotFound
	}
	_, err = retry(ctx, func() (SettleResult, error) { return u.Settle(ctx, row.LockOrderID) })
	return err
}

// Settle 对一个锁单做一次增量结算。可以随时调用，重复调用安全。
//
// 三件事写在一次事务里，顺序即锁序（lock_order 2 → detail 3 → inventory 4）：
//  1. FOR UPDATE 锁住 lock_order。这就是栅栏：它在等所有"已开始但未提交"的明细
//     插入（那些插入因外键持有 FOR KEY SHARE）先结束。
//  2. 只扫 detail_id > 水位的明细，delta = SUM(quantity)：结算成本与历史量无关。
//  3. 搬账 sq -= delta, lq -= delta, wq += delta，同时前移水位。
//
// 关键性质：sq - lq 不变。所以结算延迟一分钟还是一小时，DB 路径的可售量都不变，
// 也就不会因为"结算没跟上"而多卖 —— 这是整套设计的一致性基础。
func (u *Usecase) Settle(ctx context.Context, lockOrderID int64) (SettleResult, error) {
	var out SettleResult
	err := u.tx.InTx(ctx, func(ctx context.Context) error {
		lo, err := u.lo.LockLockOrderForUpdate(ctx, lockOrderID)
		if err != nil {
			return err
		}
		out = SettleResult{LockOrderID: lockOrderID, Settled: lo.SettledQuantity}
		settled, delta, err := u.settleInTx(ctx, lo)
		if err != nil {
			return err
		}
		out.Settled, out.Delta = settled, delta
		if delta > 0 {
			lq, err := u.inv.InventoryCredit(ctx, lo.InventoryID)
			if err != nil {
				return err
			}
			out.RemainingLq = lq
		}
		return nil
	})
	if err != nil {
		return SettleResult{}, err
	}
	return out, nil
}

// settleInTx 是结算内核，被 Settle / Reclaim / Handoff 三处复用。
//
// 复用不只是省代码：三种场景的账必须由同一段逻辑搬，否则迟早搬出两种口径。
// delta=0 表示没有新明细（幂等）。
func (u *Usecase) settleInTx(ctx context.Context, lo LockOrder) (settled, delta int64, err error) {
	delta, maxDetailID, err := u.ded.SumUnsettled(ctx, lo.ID, lo.SettledDetailID)
	if err != nil {
		return lo.SettledQuantity, 0, err
	}
	if delta <= 0 {
		return lo.SettledQuantity, 0, nil
	}
	if err = u.lo.AdvanceWatermark(ctx, lo.ID, delta, maxDetailID); err != nil {
		return lo.SettledQuantity, 0, err
	}
	if _, err = u.inv.SettleInventory(ctx, lo.InventoryID, delta); err != nil {
		return lo.SettledQuantity, 0, err
	}
	return lo.SettledQuantity + delta, delta, nil
}

// -- 分桶规划 ----------------------------------------------------------------

type bucketPlanResult struct {
	count int32
	size  int64
	caps  []int64
}

// bucketPlan 决定"分几个桶、每个桶多大"。调用方给了 bucket_size 就用它，
// 没给就默认 10 个桶（压测标定的起点）。
func bucketPlan(quantity, size int64) bucketPlanResult {
	if size <= 0 {
		size = (quantity + defaultBuckets - 1) / defaultBuckets
		if size < 1 {
			size = 1
		}
	}
	count := int32((quantity + size - 1) / size)
	if count < 1 {
		count = 1
	}
	caps := make([]int64, count)
	left := quantity
	for i := int32(0); i < count; i++ {
		c := size
		if left < c {
			c = left
		}
		caps[i] = c
		left -= c
	}
	return bucketPlanResult{count: count, size: size, caps: caps}
}

// splitEvenly 把 remaining 摊到 n 个桶，优先按原 bucket_size 填。
// 结果必须精确等于 remaining：多给会撞 lq，少给会让用户少买到货。
func splitEvenly(remaining int64, n int, size int64) []int64 {
	caps := make([]int64, n)
	left := remaining
	if size <= 0 {
		size = (remaining + int64(n) - 1) / int64(n)
	}
	for i := 0; i < n; i++ {
		bucketsLeft := int64(n - i)
		share := (left + bucketsLeft - 1) / bucketsLeft
		c := size
		if c > share {
			c = share
		}
		if c > left {
			c = left
		}
		if c < 0 {
			c = 0
		}
		caps[i] = c
		left -= c
	}
	if left != 0 {
		caps[n-1] += left
	}
	return caps
}

var _ = time.Second
