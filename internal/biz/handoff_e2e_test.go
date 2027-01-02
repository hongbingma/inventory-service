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
