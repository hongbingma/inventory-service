package biz_test

// 端到端用例：关桶后"能不能马上收"由在途计数决定，而不是静默期（ADR-0015）。
//
// 需要真 PostgreSQL + 真 Redis：要断言的核心事实是"reclaim 在 close 之后立刻成功"，
// 这个结论只有在前者真的关过 Redis 闸门、后者真的有 :if 计数时才有意义。
//
// quiet_period 特意配成 30 秒：如果还有任何一处偷偷按时间等，用例就会超时或返回 409。

import (
	"context"
	"errors"
	"os"
	"strconv"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/redis/go-redis/v9"

	"github.com/hongbingma/inventory-service/internal/biz"
	"github.com/hongbingma/inventory-service/internal/conf"
	"github.com/hongbingma/inventory-service/internal/data"
	"github.com/hongbingma/inventory-service/internal/data/bucket"
	"google.golang.org/protobuf/types/known/durationpb"
)

const drainQuiet = 30 * time.Second

// drainHarness 单独装配一份 quiet 很大的 Usecase，并把 rdb / pool 交给用例直接摆弄事实。
func drainHarness(t *testing.T) (*biz.Usecase, redis.UniversalClient, *pgxpool.Pool) {
	t.Helper()
	dsn := os.Getenv("INVENTORY_TEST_DSN")
	addr := os.Getenv("INVENTORY_TEST_REDIS")
	if dsn == "" || addr == "" {
		t.Skip("set INVENTORY_TEST_DSN 与 INVENTORY_TEST_REDIS 才跑排空端到端用例")
	}
	pool, err := pgxpool.New(context.Background(), dsn)
	if err != nil {
		t.Fatalf("连库失败: %v", err)
	}
	d, cleanup, err := data.NewData(pool)
	if err != nil {
		t.Fatalf("装配 data 失败: %v", err)
	}
	t.Cleanup(cleanup)

	// 与 topup 用例同一个库（DB 1）：bucket 包的键族用例在 DB 0 上 FlushDB，
	// 两个包并行跑时会把这里写的在途计数清掉。见 topup_e2e_test.go 的 testRedisDB。
	rdb := redis.NewClient(&redis.Options{Addr: addr, DB: testRedisDB})
	t.Cleanup(func() { _ = rdb.Close() })
	store, err := bucket.NewStore(rdb, bucket.Options{InflightTTL: 90 * time.Second})
	if err != nil {
		t.Fatalf("装配 bucket store 失败: %v", err)
	}
	app := &conf.App{
		QuietPeriod: durationpb.New(drainQuiet),
		Topup:       &conf.Topup{Disabled: true, ThresholdRatio: 0.5},
	}
	return biz.NewUsecase(d, d, d, d, d, store, app, nil, nil, nil, nil), rdb, pool
}

func inflightKeyOf(lockOrderID int64) string {
	return "inv:{ld" + strconv.FormatInt(lockOrderID, 10) + "}:if"
}

// takeFromBucket 直接从桶里扣掉 qty 件，模拟"Lua 已经扣了、明细还没落"。
//
// 桶数由划分计划决定，不假设只有 b0：按 SCAN 找到这个锁单的桶依次减。
func takeFromBucket(t *testing.T, rdb redis.UniversalClient, lockOrderID, qty int64) {
	t.Helper()
	ctx := context.Background()
	keys, err := rdb.Keys(ctx, "inv:{ld"+strconv.FormatInt(lockOrderID, 10)+"}:b*").Result()
	if err != nil || len(keys) == 0 {
		t.Fatalf("找不到锁单 %d 的桶: %v", lockOrderID, err)
	}
	left := qty
	for _, k := range keys {
		if left == 0 {
			break
		}
		v, err := rdb.Get(ctx, k).Int64()
		if err != nil {
			t.Fatalf("读桶 %s: %v", k, err)
		}
		take := v
		if take > left {
			take = left
		}
		if take <= 0 {
			continue
		}
		if err := rdb.Set(ctx, k, v-take, 0).Err(); err != nil {
			t.Fatalf("写桶 %s: %v", k, err)
		}
		left -= take
	}
	if left != 0 {
		t.Fatalf("桶里不够扣 %d 件，还差 %d", qty, left)
	}
}

// TestReclaimRightAfterCloseWithoutQuiet：关桶后立刻回收必须成功。
//
// 这是整个改动的目的：旧实现要白等 quiet_period，而这个用例把它配成 30 秒 ——
// 只要有一处还在按时间等，它就挂。
func TestReclaimRightAfterCloseWithoutQuiet(t *testing.T) {
	ctx := context.Background()
	uc, _, _ := drainHarness(t)

	_, invID, lockID := seed(t, uc, 20, 20)
	if _, err := uc.Close(ctx, biz.CloseInput{LockOrderID: lockID}); err != nil {
		t.Fatalf("close: %v", err)
	}

	start := time.Now()
	res, err := uc.Reclaim(ctx, lockID)
	if err != nil {
		t.Fatalf("close 后立刻 reclaim 应当成功（计数为 0），得到 %v", err)
	}
	if elapsed := time.Since(start); elapsed > 2*time.Second {
		t.Fatalf("回收耗时 %s：还在等静默期（quiet=%s）", elapsed, drainQuiet)
	}
	if res.Released != 20 {
		t.Fatalf("released = %d, want 20（一件没卖，额度全还）", res.Released)
	}
	inv := inventoryOf(t, uc, invID)
	if inv.Lq != 0 {
		t.Fatalf("回收后 lq = %d, want 0", inv.Lq)
	}
	if inv.Sellable() != 20 {
		t.Fatalf("回收后可卖 = %d, want 20", inv.Sellable())
	}
}

// TestReclaimWaitsWhileInflight：计数不为零时不许收 —— 这是"不超卖"的那一半。
func TestReclaimWaitsWhileInflight(t *testing.T) {
	ctx := context.Background()
	uc, rdb, _ := drainHarness(t)

	_, invID, lockID := seed(t, uc, 20, 20)
	if _, err := uc.Close(ctx, biz.CloseInput{LockOrderID: lockID}); err != nil {
		t.Fatalf("close: %v", err)
	}
	// 手工造一笔"桶已扣、明细未落"：这正是 reclaim 必须等的东西。
	if err := rdb.Set(ctx, inflightKeyOf(lockID), 1, time.Minute).Err(); err != nil {
		t.Fatalf("造在途计数: %v", err)
	}

	if _, err := uc.Reclaim(ctx, lockID); !errors.Is(err, biz.ErrLockNotReady) {
		t.Fatalf("在途未排空时 reclaim 应返回 ErrLockNotReady，得到 %v", err)
	}
	// 账必须原样：被拒不能留下半截回收。
	if inv := inventoryOf(t, uc, invID); inv.Lq != 20 {
		t.Fatalf("被拒后 lq = %d, want 20（额度不许动）", inv.Lq)
	}

	// 落账完成（计数归零）之后，同一笔回收应该立刻通过。
	if err := rdb.Del(ctx, inflightKeyOf(lockID)).Err(); err != nil {
		t.Fatalf("清在途计数: %v", err)
	}
	res, err := uc.Reclaim(ctx, lockID)
	if err != nil {
		t.Fatalf("排空后 reclaim: %v", err)
	}
	if res.Released != 20 {
		t.Fatalf("released = %d, want 20", res.Released)
	}
}

// TestReclaimClampsReleaseOnStaleInflight：计数漂移（漏减）时的自保 —— 只还桶里真有的。
//
// 场景：桶里扣掉 5 件但明细永远没落（进程崩了），计数也漏了减。
// 若不钳制，回收会把这 5 件当"没卖出去"退回 sq，那 5 件就卖两次。
// 钳制之后差额留在 lq 里：少卖 5 件，但不会超卖。
func TestReclaimClampsReleaseOnStaleInflight(t *testing.T) {
	ctx := context.Background()
	uc, rdb, pool := drainHarness(t)

	_, invID, lockID := seed(t, uc, 20, 20)
	takeFromBucket(t, rdb, lockID, 5) // 5 笔"已扣未落账"
	if err := rdb.Set(ctx, inflightKeyOf(lockID), 1, time.Minute).Err(); err != nil {
		t.Fatalf("造在途计数: %v", err)
	}
	if _, err := uc.Close(ctx, biz.CloseInput{LockOrderID: lockID}); err != nil {
		t.Fatalf("close: %v", err)
	}
	// 把 closed_at 往前拨 1 小时：模拟"等了很久还在途"的漂移判定（quiet=30s）。
	if _, err := pool.Exec(ctx,
		`update lock_order set closed_at = now() - interval '1 hour' where lock_order_id = $1`, lockID); err != nil {
		t.Fatalf("调整 closed_at: %v", err)
	}

	res, err := uc.Reclaim(ctx, lockID)
	if err != nil {
		t.Fatalf("漂移强收应当成功（否则锁单永远收不掉），得到 %v", err)
	}
	if res.Released != 15 {
		t.Fatalf("released = %d, want 15（桶里只剩 15，那 5 件不许退回可售区）", res.Released)
	}
	inv := inventoryOf(t, uc, invID)
	if inv.Lq != 5 {
		t.Fatalf("lq = %d, want 5（漏账差额留在 lq，宁可少卖）", inv.Lq)
	}
	if inv.Sellable() != 15 {
		t.Fatalf("可卖 = %d, want 15", inv.Sellable())
	}
}

// TestReclaimClampsReleaseAfterInflightCounterExpired：在途计数**已经过期**时的钳制。
//
// 这是 kill -9 之后真实会发生的样子：进程死在"桶已扣、明细未落"之间，那几笔再也不会落账。
// inflight_ttl（默认 30s）一过，:if 键自己消失，drainBuckets 读到 0 就判"已经排空"——
// 如果只在"计数还没归零"时才按桶余钳制，这里就会把已经卖掉的 5 件退回可售区（超卖）。
//
// 事实依据只能是桶余：桶里剩 15，最多只能还 15，差额 5 留在 lq 里永远不还（少卖）。
func TestReclaimClampsReleaseAfterInflightCounterExpired(t *testing.T) {
	ctx := context.Background()
	uc, rdb, pool := drainHarness(t)

	_, invID, lockID := seed(t, uc, 20, 20)
	takeFromBucket(t, rdb, lockID, 5) // 5 笔"桶已扣、明细未落"，且再也不会落账
	// 关键：不放 :if 键（或让它 TTL 到期）。这就是"崩溃过了很久"的状态。
	if err := rdb.Del(ctx, inflightKeyOf(lockID)).Err(); err != nil {
		t.Fatalf("清在途计数: %v", err)
	}
	if _, err := uc.Close(ctx, biz.CloseInput{LockOrderID: lockID}); err != nil {
		t.Fatalf("close: %v", err)
	}
	if _, err := pool.Exec(ctx,
		`update lock_order set closed_at = now() - interval '1 hour' where lock_order_id = $1`, lockID); err != nil {
		t.Fatalf("调整 closed_at: %v", err)
	}

	res, err := uc.Reclaim(ctx, lockID)
	if err != nil {
		t.Fatalf("reclaim: %v", err)
	}
	if res.Released != 15 {
		t.Fatalf("released = %d, want 15（计数已过期也必须按桶余钳制，否则那 5 件被复活 = 超卖）", res.Released)
	}
	inv := inventoryOf(t, uc, invID)
	if inv.Lq != 5 {
		t.Fatalf("lq = %d, want 5（漏账差额永远留在 lq）", inv.Lq)
	}
	if inv.Sellable() != 15 {
		t.Fatalf("可卖 = %d, want 15（20 件里 5 件已经卖给客户了）", inv.Sellable())
	}
}

// TestDeductAckLowersInflight：真实扣减路径要自己把计数减回去（否则每个 SKU 都会卡在"在途")。
//
// 这条覆盖 Counted 标记与批量落账的 ackInflight：扣完之后计数必须回到 0，
// 否则后续任何一次编辑/回收都会白等到 drain_timeout。
func TestDeductAckLowersInflight(t *testing.T) {
	ctx := context.Background()
	uc, rdb, _ := drainHarness(t)

	sku, _, lockID := seed(t, uc, 20, 20)
	out, err := uc.Deduct(ctx, biz.DeductInput{
		RequestNo: "ack-" + strconv.FormatInt(time.Now().UnixNano(), 10),
		TenantID:  1, SKUID: sku, WarehouseID: 1,
		OrderNo: "ack-order", Quantity: 1,
	})
	if err != nil {
		t.Fatalf("扣减: %v", err)
	}
	if out.Remaining < 0 {
		t.Fatalf("剩余异常: %d", out.Remaining)
	}
	// 落账是同步等确认的（BatchWriter.Submit），所以这里应当已经是 0。
	n, err := rdb.Get(ctx, inflightKeyOf(lockID)).Int64()
	if err != nil && !errors.Is(err, redis.Nil) {
		t.Fatalf("读在途计数: %v", err)
	}
	if n != 0 {
		t.Fatalf("扣减落账后在途计数 = %d，want 0（漏了 ack 会让收口永远等不到排空）", n)
	}
}
