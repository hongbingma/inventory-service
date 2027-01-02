package biz_test

import (
	"context"
	"os"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/redis/go-redis/v9"

	"github.com/hongbingma/inventory-service/internal/biz"
	"github.com/hongbingma/inventory-service/internal/conf"
	"github.com/hongbingma/inventory-service/internal/data"
	"github.com/hongbingma/inventory-service/internal/data/bucket"
)

// 端到端用例：真 PostgreSQL + 真 Redis，走完整装配（biz → data → bucket）。
//
// 为什么必须在这一层测：这三种场景的正确性全部落在"DB 事务 + Lua 脚本 + 记账恒等式"
// 三者的交界上，任何一层单独测都测不出来 —— 比如"补量之后桶余恰好等于
// lock_quantity - settled"这条，只有跑真的 Lua 才成立。
//
// 自动补量在这里被关掉（Topup.Disabled=true），只留大单兜底：
// 旁路补量是异步 goroutine，断言它会让用例变脆；它的判定逻辑由 topup_test.go 的单测钉住。

// testRedisDB 让 biz 的端到端用例独占一个 Redis 库。
//
// 为什么必须分开：`internal/data/bucket` 的键族用例每条都 `FlushDB`（它测的就是键生命周期，
// 没有更细的清理方式），而 `go test ./...` 是**按包并行**的 —— 两个包落在同一个库上时，
// bucket 包的 FlushDB 会把 biz 用例刚写进去的在途计数 / 桶值清掉。
// 症状很隐蔽：`TestReclaimWaitsWhileInflight` 偶发地拿到"已排空"，只有在 -race 变慢时才稳定复现。
var testRedisDB = 1

var skuSeq int64

func uniq() int64 { return time.Now().UnixNano()%1e9 + atomic.AddInt64(&skuSeq, 1) }

func newHarness(t *testing.T) *biz.Usecase { return harness(t, true) }

// harness 是带参数的装配：disabled=true 只关自动补量，大单兜底照旧。
func harness(t *testing.T, disabled bool) *biz.Usecase {
	t.Helper()
	dsn := os.Getenv("INVENTORY_TEST_DSN")
	addr := os.Getenv("INVENTORY_TEST_REDIS")
	if dsn == "" || addr == "" {
		t.Skip("set INVENTORY_TEST_DSN 与 INVENTORY_TEST_REDIS 才跑 top-up 端到端用例")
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

	rdb := redis.NewClient(&redis.Options{Addr: addr, DB: testRedisDB})
	t.Cleanup(func() { _ = rdb.Close() })
	store, err := bucket.NewStore(rdb, bucket.Options{})
	if err != nil {
		t.Fatalf("装配 bucket store 失败: %v", err)
	}

	app := &conf.App{Topup: &conf.Topup{
		Disabled:       disabled,
		ThresholdRatio: 0.5,
	}}
	// settle loop 不启动：用例里显式调 Settle，这样"合并前 / 合并后"两个状态都能断言。
	// 排空指标传 nil：这些用例不关闸，drain 走不到（observeDrain 对 nil 是空壳）。
	return biz.NewUsecase(d, d, d, d, d, store, app, nil, nil, nil, nil)
}

// seed 建一条库存并划走一块额度给分桶，返回 (sku, inventoryID, 锁单 id)。
func seed(t *testing.T, uc *biz.Usecase, sq, lock int64) (int64, int64, int64) {
	t.Helper()
	ctx := context.Background()
	sku := uniq()
	inv, _, err := uc.AddInventory(ctx, biz.NewInventory{
		TenantID: 1, SKUID: sku, WarehouseID: 1, Sq: sq,
	})
	if err != nil {
		t.Fatalf("建库存失败: %v", err)
	}
	lo, err := uc.Lock(ctx, biz.LockInput{
		RequestNo: "lock-" + strconv.FormatInt(sku, 10), InventoryID: inv.ID,
		LockQuantity: lock, BucketSize: 10,
	})
	if err != nil {
		t.Fatalf("划拨额度失败: %v", err)
	}
	return sku, inv.ID, lo.LockOrderID
}

func deduct(t *testing.T, uc *biz.Usecase, sku, qty int64, tag string) biz.DeductOutput {
	t.Helper()
	out, err := uc.Deduct(context.Background(), biz.DeductInput{
		RequestNo: "req-" + strconv.FormatInt(sku, 10) + "-" + tag,
		TenantID:  1, SKUID: sku, WarehouseID: 1,
		OrderNo: "order-" + tag, Quantity: qty,
	})
	if err != nil {
		t.Fatalf("扣减 %d 件失败（%s）: %v", qty, tag, err)
	}
	return out
}

func inventoryOf(t *testing.T, uc *biz.Usecase, invID int64) biz.Inventory {
	t.Helper()
	out, err := uc.Get(context.Background(), invID)
	if err != nil {
		t.Fatalf("读库存失败: %v", err)
	}
	return out.Inventory
}

// TestBigOrderAbsorbsDBCredit 是这次改动的核心场景：
//
//	DB 侧 sq=20、lq=10（桶里 10 件、DB 侧可卖 10 件），下单 15 件。
//
// 老逻辑会"关桶 → 排空 → 回收 → 走 DB"；新逻辑把 DB 侧那 10 件全部搬进桶（lq 变 20、
// lock_quantity 变 20、桶变 20），然后直接在桶里扣 15 —— 锁单 id 不变、桶没有一刻停止服务。
func TestBigOrderAbsorbsDBCredit(t *testing.T) {
	uc := newHarness(t)
	ctx := context.Background()

	sku, invID, loID := seed(t, uc, 20, 10)

	if out := deduct(t, uc, sku, 15, "big"); out.Path != biz.PathRedisBucket {
		t.Fatalf("这笔大单应该落在桶路径上（补量后桶里够扣），实际 path=%d", out.Path)
	}

	rem, err := uc.BucketRemaining(ctx, loID)
	if err != nil {
		t.Fatalf("读桶余失败: %v", err)
	}
	if rem != 5 {
		t.Fatalf("补 10 件后桶里有 20 件，扣掉 15 应剩 5，实际 %d", rem)
	}

	// 划拨量必须已经长到 20，且累计补量记了 10 —— 否则 base 的语义就断了。
	rep, err := uc.ReconcileLockOrder(ctx, loID)
	if err != nil {
		t.Fatalf("对账失败: %v", err)
	}
	if rep.LockQuantity != 20 || rep.ToppedUpQuantity != 10 {
		t.Fatalf("划拨量应补到 20、累计补量 10，实际 lock=%d topped=%d",
			rep.LockQuantity, rep.ToppedUpQuantity)
	}

	// 结算之后账必须是平的：桶余 == lock_quantity - settled，且 sq+wq+oq 守恒。
	if _, err = uc.Settle(ctx, loID); err != nil {
		t.Fatalf("结算失败: %v", err)
	}
	if rep, err = uc.ReconcileLockOrder(ctx, loID); err != nil {
		t.Fatalf("结算后对账失败: %v", err)
	} else if !rep.OK {
		t.Fatalf("结算后对账不平: %+v", rep.Findings)
	}

	inv := inventoryOf(t, uc, invID)
	if inv.Sq != 5 || inv.Lq != 5 || inv.Wq != 15 || inv.Oq != 0 {
		t.Fatalf("结算后应为 sq=5 lq=5 wq=15 oq=0，实际 sq=%d lq=%d wq=%d oq=%d",
			inv.Sq, inv.Lq, inv.Wq, inv.Oq)
	}
	if inv.Sq+inv.Wq+inv.Oq != 20 {
		t.Fatalf("sq+wq+oq 必须守恒在 20，实际 %d", inv.Sq+inv.Wq+inv.Oq)
	}
}

// TestCriticalTwoPockets 是最容易被写错的临界场景：
//
//	桶里 1 件、DB 侧可卖 1 件，下单 2 件。
//
// 单看任一边都不够。老实现靠"收拢"（把桶余还给 lq 再走 DB）；新实现靠补量
// （把 DB 侧那 1 件搬进桶）—— 两条路都能成，但补量不动锁单、不排空。
func TestCriticalTwoPockets(t *testing.T) {
	uc := newHarness(t)
	ctx := context.Background()

	sku, invID, loID := seed(t, uc, 2, 1)

	if out := deduct(t, uc, sku, 2, "critical"); out.Path != biz.PathRedisBucket {
		t.Fatalf("临界场景也应该在桶路径上解决，实际 path=%d", out.Path)
	}
	rem, err := uc.BucketRemaining(ctx, loID)
	if err != nil {
		t.Fatalf("读桶余失败: %v", err)
	}
	if rem != 0 {
		t.Fatalf("扣完 2 件后桶应为 0，实际 %d", rem)
	}

	if _, err = uc.Settle(ctx, loID); err != nil {
		t.Fatalf("结算失败: %v", err)
	}
	if rep, rerr := uc.ReconcileLockOrder(ctx, loID); rerr != nil {
		t.Fatalf("对账失败: %v", rerr)
	} else if !rep.OK {
		t.Fatalf("对账不平: %+v", rep.Findings)
	}

	inv := inventoryOf(t, uc, invID)
	if inv.Sq != 0 || inv.Wq != 2 || inv.Lq != 0 {
		t.Fatalf("应为 sq=0 wq=2 lq=0，实际 sq=%d wq=%d lq=%d", inv.Sq, inv.Wq, inv.Lq)
	}
}

// TestTopUpKeepsSellableInvariant 连扣多笔（含跨桶、含补量），每轮都验两条不变量：
//
//	精确可售 = Σ桶余 + (sq - lq)   恒等于 sku 的真实剩余
//	sq + wq + oq                   恒等于初始总量
func TestTopUpKeepsSellableInvariant(t *testing.T) {
	uc := newHarness(t)
	ctx := context.Background()

	const total = 100
	sku, invID, loID := seed(t, uc, total, 40)

	sold := int64(0)
	for i, qty := range []int64{5, 9, 1, 7, 3} {
		deduct(t, uc, sku, qty, "seq-"+strconv.Itoa(i))
		sold += qty

		if _, err := uc.Settle(ctx, loID); err != nil {
			t.Fatalf("第 %d 轮结算失败: %v", i, err)
		}
		rep, err := uc.ReconcileLockOrder(ctx, loID)
		if err != nil {
			t.Fatalf("第 %d 轮对账失败: %v", i, err)
		}
		if !rep.OK {
			t.Fatalf("第 %d 轮对账不平: %+v", i, rep.Findings)
		}
		inv := inventoryOf(t, uc, invID)
		if inv.Sq+inv.Wq+inv.Oq != total {
			t.Fatalf("第 %d 轮 sq+wq+oq 应恒为 %d，实际 %d", i, total, inv.Sq+inv.Wq+inv.Oq)
		}
		rem, err := uc.BucketRemaining(ctx, loID)
		if err != nil {
			t.Fatalf("第 %d 轮读桶余失败: %v", i, err)
		}
		// 精确可售 = 桶余 + (sq - lq)
		if got := rem + inv.Sq - inv.Lq; got != total-sold {
			t.Fatalf("第 %d 轮精确可售应为 %d（已卖 %d），实际 %d（桶余 %d, sq %d, lq %d）",
				i, total-sold, sold, got, rem, inv.Sq, inv.Lq)
		}
	}
}

// TestAutoTopUpRefillsBuckets 验证旁路补量真的会跑：
//
//	base=40（桶里 40、DB 侧可卖 60），threshold_ratio=0.5 → 桶余跌到 20 就该补，
//	补量 = base × (1-ratio) = 20，补完桶又回到 40。
//
// 它是异步 goroutine，所以这里只能轮询等待（本地 Redis 通常 200ms 内完成，给 3s 上限）。
// 这段恰好覆盖了"补量额度按 base 算"与"补完刷新 db 快照"两件事——
// 如果快照没刷，下一次判定的 dbSellable 会偏大，桶水位就补不回 base。
func TestAutoTopUpRefillsBuckets(t *testing.T) {
	uc := harness(t, false)
	ctx := context.Background()

	sku, invID, loID := seed(t, uc, 100, 40)

	// 4 件 × 5 笔 = 20 件，正好把桶从 40 打到 20（跌破水位）。
	for i := 0; i < 5; i++ {
		deduct(t, uc, sku, 4, "auto-"+strconv.Itoa(i))
	}

	deadline := time.Now().Add(3 * time.Second)
	var rem int64
	for {
		rem, _ = uc.BucketRemaining(ctx, loID)
		if rem > 20 || time.Now().After(deadline) {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	if rem != 40 {
		t.Fatalf("跌破水位后应补满到 40（补 20 件），实际桶余 %d", rem)
	}

	// 补量把 DB 侧额度搬走了 20 件：sq-lq 应从 60 变成 40。
	inv := inventoryOf(t, uc, invID)
	if got := inv.Sellable(); got != 40 {
		t.Fatalf("补 20 件之后 DB 侧可卖应为 40，实际 %d（sq %d lq %d）", got, inv.Sq, inv.Lq)
	}
	// 精确可售必须还是 80（卖了 20 件）：桶 40 + DB 侧 40。
	if got := rem + inv.Sellable(); got != 80 {
		t.Fatalf("精确可售应为 80，实际 %d", got)
	}
}
