package biz

// 热路径只读缓存（ADR-0021）的用例。
//
// 这里钉的是三件事：
//  1. 缓存命中就不查库（省的是"每请求两次 SELECT"里的那一次，别再退回去）；
//  2. 负结果不缓存（新建库存/锁单必须立刻生效，不能被旧结论压住）；
//  3. 缓存里的锁单被换掉时，扣减是"失效 → 回源 → 用新单重试一次"，不是 503，也不是无限重试。

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestIDCacheEvictsOldestWhenFull(t *testing.T) {
	c := newIDCache()
	for i := 0; i < idCacheCapacity+1; i++ {
		c.put(bizKey{tenant: 1, sku: int64(i), warehouse: 1}, int64(i))
	}
	if got := c.size(); got != idCacheCapacity {
		t.Fatalf("容量应封顶在 %d，实际 %d", idCacheCapacity, got)
	}
	// 最早那个（sku=0）应该已经被淘汰；最后一个一定还在。
	if _, ok := c.get(bizKey{tenant: 1, sku: 0, warehouse: 1}); ok {
		t.Fatal("最久未用的条目应该被淘汰")
	}
	if id, ok := c.get(bizKey{tenant: 1, sku: int64(idCacheCapacity), warehouse: 1}); !ok || id != int64(idCacheCapacity) {
		t.Fatalf("最后写入的条目应该还在，got=%d ok=%v", id, ok)
	}
}

func TestIDCacheTouchesOnGet(t *testing.T) {
	c := newIDCache()
	c.put(bizKey{tenant: 1, sku: 1, warehouse: 1}, 11)
	c.put(bizKey{tenant: 1, sku: 2, warehouse: 1}, 22)
	// 摸一下 sku=1，让它变成"最近使用"，再塞满容量把 sku=2 挤掉。
	if _, ok := c.get(bizKey{tenant: 1, sku: 1, warehouse: 1}); !ok {
		t.Fatal("应命中")
	}
	// 再塞 capacity-1 条：总量刚好多出 1 条，只会触发一次淘汰（正好淘汰没被摸过的那个）。
	for i := 0; i < idCacheCapacity-1; i++ {
		c.put(bizKey{tenant: 2, sku: int64(i), warehouse: 9}, int64(1000+i))
	}
	if _, ok := c.get(bizKey{tenant: 1, sku: 2, warehouse: 1}); ok {
		t.Fatal("没被摸过的条目应该先被淘汰")
	}
	if _, ok := c.get(bizKey{tenant: 1, sku: 1, warehouse: 1}); !ok {
		t.Fatal("刚摸过的条目不该被淘汰")
	}
}

func TestActiveLOCacheExpiresAndInvalidates(t *testing.T) {
	c := newLOCache(time.Second)
	now := time.Unix(0, 0)
	c.now = func() time.Time { return now }

	c.put(7, LockOrder{ID: 70, InventoryID: 7, BucketCount: 10})
	if lo, ok := c.get(7); !ok || lo.ID != 70 {
		t.Fatalf("应命中，got=%+v ok=%v", lo, ok)
	}

	// 过了 TTL 就当作没有：跨副本换单只能靠"过期回源"兜住，不能靠广播。
	now = now.Add(2 * time.Second)
	if _, ok := c.get(7); ok {
		t.Fatal("过期后不该命中")
	}

	c.put(7, LockOrder{ID: 70, InventoryID: 7})
	c.invalidate(7)
	if _, ok := c.get(7); ok {
		t.Fatal("显式失效后不该命中")
	}
}

// --- 扣减路径：用桩仓储把"缓存里的旧锁单"这件事造出来 ---

func TestInventoryIDCachedAndNotFoundNotCached(t *testing.T) {
	inv := &stubInv{id: 42}
	u := newTestUsecase(inv, nil, nil)

	ctx := context.Background()
	for i := 0; i < 5; i++ {
		id, err := u.inventoryID(ctx, 1, 2, 3)
		if err != nil || id != 42 {
			t.Fatalf("解析失败: id=%d err=%v", id, err)
		}
	}
	if inv.keyCalls != 1 {
		t.Fatalf("同一个业务键应只查一次库，实际 %d 次", inv.keyCalls)
	}

	// 查不到（404）不进缓存：负结果会把"刚建好的库存"压住。
	inv.err = ErrNotFound
	if _, err := u.inventoryID(ctx, 1, 2, 4); !errors.Is(err, ErrNotFound) {
		t.Fatalf("应回 ErrNotFound，got=%v", err)
	}
	before := inv.keyCalls
	for i := 0; i < 3; i++ {
		_, _ = u.inventoryID(ctx, 1, 2, 4)
	}
	if inv.keyCalls-before != 3 {
		t.Fatalf("负结果不该被缓存：期望每次都回源，实际只多查了 %d 次", inv.keyCalls-before)
	}
}

// 缓存里是旧锁单（已被换掉）：脚本在任何写之前就退（ErrBucketLost），
// 扣减必须失效缓存、回源、用新单重试成功 —— 不是把 503 抛给调用方，也不是拿旧单硬扣。
func TestDeductReloadsLockOrderWhenCachedOneRotated(t *testing.T) {
	oldLO := LockOrder{ID: 100, InventoryID: 42, BucketCount: 10, BucketSize: 100, LockQuantity: 1000, Status: StatusActive}
	newLO := LockOrder{ID: 200, InventoryID: 42, BucketCount: 10, BucketSize: 100, LockQuantity: 900, Status: StatusActive}

	lo := &stubLO{rows: []LockOrder{oldLO, newLO}}
	bs := &stubBuckets{answer: map[int64]BucketResult{
		100: {}, // 旧单：返回 ErrBucketLost（桶键已被删）
		200: {Code: BucketOK, Remaining: 899, DBSellable: 0},
	}, lost: map[int64]bool{100: true}}
	u := newTestUsecase(&stubInv{id: 42}, lo, bs)
	u.autoRebuild = false // 关掉重建，让"桶丢了"直接变成 ErrBucketClosed
	u.topupDisabled = true

	// 先预热缓存：第一笔走旧单（这里让它报 503 都不行，所以用一次读取把旧单装进缓存）
	if _, ok, err := u.activeLockOrder(context.Background(), 42); err != nil || !ok {
		t.Fatalf("预热失败: ok=%v err=%v", ok, err)
	}

	out, err := u.Deduct(context.Background(), DeductInput{
		TenantID: 1, SKUID: 2, WarehouseID: 3, OrderNo: "O-1", RequestNo: "REQ-0001", Quantity: 1,
	})
	if err != nil {
		t.Fatalf("换了锁单应该重试成功，实际 %v", err)
	}
	if out.Path != PathRedisBucket {
		t.Fatalf("应走分桶路径，实际 %v", out.Path)
	}
	if lo.calls != 2 {
		t.Fatalf("换单后应回源一次（共 2 次），实际 %d 次", lo.calls)
	}
	if bs.admits != 2 {
		t.Fatalf("应对两张锁单各准入一次，实际 %d 次", bs.admits)
	}
}

// 回源之后发现还是同一张单：说明不是换单，是这张单自己的桶真丢了。
// 这种情况必须原样返回 503（调用方同键重试），不能循环重试烧预算。
func TestDeductDoesNotRetryWhenSameLockOrder(t *testing.T) {
	same := LockOrder{ID: 100, InventoryID: 42, BucketCount: 10, LockQuantity: 1000, Status: StatusActive}
	lo := &stubLO{rows: []LockOrder{same}} // 一直返回同一张单
	bs := &stubBuckets{
		answer: map[int64]BucketResult{100: {}},
		lost:   map[int64]bool{100: true},
	}
	u := newTestUsecase(&stubInv{id: 42}, lo, bs)
	u.autoRebuild = false
	u.topupDisabled = true

	_, err := u.Deduct(context.Background(), DeductInput{
		TenantID: 1, SKUID: 2, WarehouseID: 3, OrderNo: "O-1", RequestNo: "REQ-0002", Quantity: 1,
	})
	if !errors.Is(err, ErrBucketClosed) {
		t.Fatalf("应原样报 ErrBucketClosed，实际 %v", err)
	}
	if bs.admits != 1 {
		t.Fatalf("同一张单不该重试，实际准入 %d 次", bs.admits)
	}
}

// --- 桩 ---

type stubInv struct {
	InventoryRepo
	id       int64
	err      error
	keyCalls int
}

func (s *stubInv) GetIDByBizKey(context.Context, int64, int64, int64) (int64, error) {
	s.keyCalls++
	return s.id, s.err
}

// stubLO 按顺序吐锁单行，用来模拟"缓存是旧的、库里已经换了单"。
type stubLO struct {
	LockOrderRepo
	rows  []LockOrder
	calls int
}

func (s *stubLO) GetActiveLockOrder(context.Context, int64) (LockOrder, bool, error) {
	s.calls++
	if len(s.rows) == 0 {
		return LockOrder{}, false, nil
	}
	i := s.calls - 1
	if i >= len(s.rows) {
		i = len(s.rows) - 1
	}
	return s.rows[i], true, nil
}

type stubBuckets struct {
	BucketStore
	answer map[int64]BucketResult
	lost   map[int64]bool
	admits int
}

func (s *stubBuckets) AckInflight(context.Context, int64, int64) error { return nil }

func (s *stubBuckets) Admit(_ context.Context, req BucketRequest) (BucketResult, error) {
	s.admits++
	if s.lost[req.LockOrderID] {
		return BucketResult{}, ErrBucketLost
	}
	return s.answer[req.LockOrderID], nil
}

func newTestUsecase(inv InventoryRepo, lo LockOrderRepo, bs BucketStore) *Usecase {
	u := NewUsecase(inv, &stubDed{}, lo, nil, stubTx{}, bs, nil, nil, nil, nil, nil)
	return u
}

// stubTx 直接跑闭包，不做真事务：这些用例只关心选路与缓存，不关心落盘。
type stubTx struct{}

func (stubTx) InTx(ctx context.Context, fn func(context.Context) error) error { return fn(ctx) }
func (stubTx) InSavepoint(ctx context.Context, fn func(context.Context) error) error {
	return fn(ctx)
}

type stubDed struct{ DeductionRepo }

func (stubDed) InsertGated(context.Context, Deduction) (bool, error)            { return true, nil }
func (stubDed) SetDeductionRemaining(context.Context, string, int64) error      { return nil }
func (stubDed) InsertDetail(context.Context, string, int64, int64, int64) error { return nil }
