package biz_test

// 交接（handoff）的端到端用例。
//
// 这条路径一直"留着但没测"：它没有内部调用者、只在手动运维时用，
// 但它是**唯一**会"新建一张锁单并把没卖出去的额度搬过去"的动作 ——
// 搬错了就是凭空多出一块可卖量（超卖），或者搬家途中把桶删光（全量 503）。
// 所以它需要的不是"跑得通"，而是把四个关键事实钉住：
//
//  1. 声明了 hold 的单不会被自动回收抢走（否则交接方永远拿不到）；
//  2. 交接量 = 划拨量 - 已结算量（卖掉的不能跟着搬过去）；
//  3. 旧单进终态、新单 active 且额度对得上，新单立刻可扣；
//  4. 在途没排空时不许交接（否则漏账的几笔会跟着额度搬到新单上）。

import (
	"context"
	"errors"
	"strconv"
	"testing"

	"github.com/hongbingma/inventory-service/internal/biz"
)

func TestHandoffCarriesUnsoldCredit(t *testing.T) {
	uc, _, pool := drainHarness(t)
	ctx := context.Background()

	// sq=100、划 20 进桶（2 桶 × 10），卖掉 5 件 → 没卖出去的应该是 15。
	sku, _, from := seed(t, uc, 100, 20)
	deduct(t, uc, sku, 5, "ho-1")
	if _, err := uc.Settle(ctx, from); err != nil {
		t.Fatalf("结算失败: %v", err)
	}

	// 关桶时必须声明 hold：不声明的话自动回收会把单子收掉，交接就无从谈起。
	if _, err := uc.Close(ctx, biz.CloseInput{LockOrderID: from, HoldForHandoff: true}); err != nil {
		t.Fatalf("关桶失败: %v", err)
	}
	if n, _ := uc.ReclaimOnce(ctx); n != 0 {
		t.Fatalf("声明了 hold 的单被自动回收收走了 %d 张 —— 交接方将永远抢不到", n)
	}

	out, err := uc.Handoff(ctx, biz.HandoffInput{
		LockOrderID: from, RequestNo: "ho-" + strconv.FormatInt(sku, 10), BucketSize: 10,
	})
	if err != nil {
		t.Fatalf("交接失败: %v", err)
	}
	if out.Carried != 15 {
		t.Fatalf("交接量 = %d，want 15（20 划拨 - 5 已卖）；卖掉的量跟着搬过去就是超卖", out.Carried)
	}
	if out.ToLockOrderID <= 0 || out.Replayed {
		t.Fatalf("应当新建一张锁单，实际 to=%d replayed=%v", out.ToLockOrderID, out.Replayed)
	}

	// 旧单终态：released=0（不是回收）、carried=15、settled=5。
	var status, carried, settled int64
	if err := pool.QueryRow(ctx,
		`select status, carried_quantity, settled_quantity from lock_order where lock_order_id = $1`,
		from).Scan(&status, &carried, &settled); err != nil {
		t.Fatalf("查旧单失败: %v", err)
	}
	if status != int64(biz.StatusReclaimed) || carried != 15 || settled != 5 {
		t.Fatalf("旧单终态不对：status=%d carried=%d settled=%d，want 2/15/5", status, carried, settled)
	}

	// 新单 active、额度 = 交接量。
	var newStatus, newLock int64
	if err := pool.QueryRow(ctx,
		`select status, lock_quantity from lock_order where lock_order_id = $1`,
		out.ToLockOrderID).Scan(&newStatus, &newLock); err != nil {
		t.Fatalf("查新单失败: %v", err)
	}
	if newStatus != int64(biz.StatusActive) || newLock != 15 {
		t.Fatalf("新单不对：status=%d lock_quantity=%d，want 1/15", newStatus, newLock)
	}

	// 新桶已经建好并接上了流量：这一步失败说明"先建新桶再删旧桶"的顺序被打断了。
	if out2 := deduct(t, uc, sku, 1, "ho-2"); out2.Path != biz.PathRedisBucket {
		t.Fatalf("交接后应该继续走桶路径，实际 path=%d", out2.Path)
	}

	// 幂等重放：同一个 request_no 再来一次，不能建出第二张新单。
	rep, err := uc.Handoff(ctx, biz.HandoffInput{
		LockOrderID: from, RequestNo: "ho-" + strconv.FormatInt(sku, 10), BucketSize: 10,
	})
	if err != nil {
		t.Fatalf("重放交接失败: %v", err)
	}
	if !rep.Replayed || rep.ToLockOrderID != out.ToLockOrderID {
		t.Fatalf("重放应当回同一张新单：replayed=%v to=%d，want true/%d",
			rep.Replayed, rep.ToLockOrderID, out.ToLockOrderID)
	}
	var cnt int
	if err := pool.QueryRow(ctx,
		`select count(*) from lock_order where request_no = $1`,
		"ho-"+strconv.FormatInt(sku, 10)).Scan(&cnt); err != nil {
		t.Fatalf("计数失败: %v", err)
	}
	if cnt != 1 {
		t.Fatalf("同一个 request_no 建出了 %d 张新单，want 1", cnt)
	}
}

// TestHandoffRefusesWhileInflight：在途没排空时交接必须被拒。
//
// 为什么要单独一条：交接和回收共用排空判据，但回收那条已经有 e2e 了，
// 交接这条路如果绕过判据，漏账的几笔会跟着额度搬到新单上 —— 旧单的 lq 被清、
// 新单凭空多出可卖量，两边的账同时对不上。
func TestHandoffRefusesWhileInflight(t *testing.T) {
	uc, rdb, _ := drainHarness(t)
	ctx := context.Background()

	_, _, from := seed(t, uc, 100, 20)
	if _, err := uc.Close(ctx, biz.CloseInput{LockOrderID: from, HoldForHandoff: true}); err != nil {
		t.Fatalf("关桶失败: %v", err)
	}
	// 造一笔"桶已扣、明细未落"：计数 1，且不会再有人把它减回去。
	if err := rdb.Set(ctx, inflightKeyOf(from), 1, 0).Err(); err != nil {
		t.Fatalf("写在途计数失败: %v", err)
	}

	_, err := uc.Handoff(ctx, biz.HandoffInput{
		LockOrderID: from, RequestNo: "ho-inflight-" + strconv.FormatInt(from, 10), BucketSize: 10,
	})
	var nr *biz.NotReadyError
	if !errors.As(err, &nr) {
		t.Fatalf("在途未排空时交接应当返回 NotReadyError，实际 %v", err)
	}
}

// TestHandoffClampsCarryAfterInflightCounterExpired：在途计数**已经过期**时的钳制。
//
// 与回收是同一个洞（ADR-0017），但后果更重：回收最多把漏账的额度退回可售区（超卖，
// 至少还在原位）；交接是把漏账的额度搬到一张**新单**上继续卖 —— 旧单被清、新单凭空多量，
// 两边的账同时对不上，事后连"哪张单多了"都查不出来。
//
// 事实依据只能是桶余：桶里剩 15，最多只能搬 15。
func TestHandoffClampsCarryAfterInflightCounterExpired(t *testing.T) {
	uc, rdb, pool := drainHarness(t)
	ctx := context.Background()

	_, _, from := seed(t, uc, 100, 20)
	takeFromBucket(t, rdb, from, 5) // 5 笔"桶已扣、明细未落"，且再也不会落账
	// 关键：不留 :if 键（等价于崩溃后过了 inflight_ttl）。drainBuckets 会读到 0、判"已排空"。
	if err := rdb.Del(ctx, inflightKeyOf(from)).Err(); err != nil {
		t.Fatalf("清在途计数: %v", err)
	}
	if _, err := uc.Close(ctx, biz.CloseInput{LockOrderID: from, HoldForHandoff: true}); err != nil {
		t.Fatalf("关桶失败: %v", err)
	}

	out, err := uc.Handoff(ctx, biz.HandoffInput{
		LockOrderID: from, RequestNo: "ho-exp-" + strconv.FormatInt(from, 10), BucketSize: 10,
	})
	if err != nil {
		t.Fatalf("交接失败: %v", err)
	}
	if out.Carried != 15 {
		t.Fatalf("交接量 = %d，want 15（桶里只剩 15；计数已过期也必须按桶余钳制，否则 5 件漏账被搬到新单）", out.Carried)
	}
	var newLock int64
	if err := pool.QueryRow(ctx,
		`select lock_quantity from lock_order where lock_order_id = $1`, out.ToLockOrderID).Scan(&newLock); err != nil {
		t.Fatalf("查新单失败: %v", err)
	}
	if newLock != 15 {
		t.Fatalf("新单 lock_quantity = %d，want 15", newLock)
	}
	if rem, err := uc.BucketRemaining(ctx, out.ToLockOrderID); err != nil || rem != 15 {
		t.Fatalf("新单桶余 = %d (err=%v)，want 15", rem, err)
	}
}

// TestHandoffBucketsMatchLockQuantity：新单的桶余总量必须等于它的 lock_quantity。
//
// 这条钉的是"分桶计划算得太早"：旧实现用事务外的 from.OpenCredit() 算 caps，
// 而真正的交接量要等事务里 settle 完（+ 桶余钳制）才定。只要 settle 又搬进来几笔，
// caps 的和就会大于新单的 lock_quantity —— 多出来的额度卖出去，结算时撞 lq 不足，
// 表现为"卖成功了但记账失败"（少卖，且难查）。
func TestHandoffBucketsMatchLockQuantity(t *testing.T) {
	uc, _, pool := drainHarness(t)
	ctx := context.Background()

	sku, _, from := seed(t, uc, 100, 20)
	// 卖掉 5 笔但**不结算**：让"事务外看到的 OpenCredit"与"事务内 settle 完的余额"不一致。
	deduct(t, uc, sku, 5, "ho-plan-1")
	if _, err := uc.Close(ctx, biz.CloseInput{LockOrderID: from, HoldForHandoff: true}); err != nil {
		t.Fatalf("关桶失败: %v", err)
	}

	out, err := uc.Handoff(ctx, biz.HandoffInput{
		LockOrderID: from, RequestNo: "ho-plan-" + strconv.FormatInt(from, 10), BucketSize: 10,
	})
	if err != nil {
		t.Fatalf("交接失败: %v", err)
	}
	if out.Carried != 15 {
		t.Fatalf("交接量 = %d，want 15", out.Carried)
	}
	var newLock int64
	if err := pool.QueryRow(ctx,
		`select lock_quantity from lock_order where lock_order_id = $1`, out.ToLockOrderID).Scan(&newLock); err != nil {
		t.Fatalf("查新单失败: %v", err)
	}
	rem, err := uc.BucketRemaining(ctx, out.ToLockOrderID)
	if err != nil {
		t.Fatalf("读新单桶余失败: %v", err)
	}
	if rem != newLock {
		t.Fatalf("新单桶余 %d ≠ lock_quantity %d：多出来的额度卖出去会在结算时撞 lq 不足", rem, newLock)
	}
}
