package bucket

// 在途计数（:if）的契约测试。
//
// 这个计数器替代了"关闸后 sleep 一个静默期"的排空判据，所以它只有两个要求，
// 但两个都是正确性要求，必须是测试而不是注释：
//
//  1. **只给真正扣掉额度的那一笔计数**。重放、闸门挡住、桶丢了、余量不足都不产生
//     新的在途 —— 多计会让收口方白等甚至永远等不到（少卖），少计会让收口方误判
//     "已排空"（超卖）。
//  2. **一定能自己回到 0**。落账前的进程崩溃没人来减，靠 TTL 自愈。
//
// 需要真 Redis（Lua 的原子性与返回码分支没法用内存假件测）。

import (
	"context"
	"errors"
	"os"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/hongbingma/inventory-service/internal/biz"
)

func openInflightTest(t *testing.T, opt Options) (*Bucket, context.Context) {
	t.Helper()
	addr := os.Getenv("INVENTORY_TEST_REDIS")
	if addr == "" {
		t.Skip("set INVENTORY_TEST_REDIS=127.0.0.1:6379 to run redis key lifecycle tests")
	}
	rdb := redis.NewClient(&redis.Options{Addr: addr})
	t.Cleanup(func() { _ = rdb.Close() })
	if err := rdb.Ping(context.Background()).Err(); err != nil {
		t.Skipf("redis ping: %v", err)
	}
	b, err := NewBucket(rdb, opt)
	if err != nil {
		t.Fatalf("new bucket: %v", err)
	}
	t.Cleanup(func() { _ = rdb.FlushDB(context.Background()).Err() })
	return b, context.Background()
}

func mustInflight(t *testing.T, b *Bucket, ctx context.Context, lockOrderID int64) int64 {
	t.Helper()
	n, err := b.Inflight(ctx, lockOrderID)
	if err != nil {
		t.Fatalf("inflight: %v", err)
	}
	return n
}

// TestInflightCountsOnlyAdmitted：五个返回码里只有 code=0 计数。
func TestInflightCountsOnlyAdmitted(t *testing.T) {
	b, ctx := openInflightTest(t, Options{})
	const lo = int64(201)
	if _, err := b.Init(ctx, lo, []int64{1, 1}, 100); err != nil {
		t.Fatalf("init: %v", err)
	}
	req := biz.BucketRequest{LockOrderID: lo, BucketCount: 2, RequestNo: "if-admit-1", Quantity: 1}

	// ① code=0：扣掉了，计 1。
	adm, err := b.Admit(ctx, req)
	if err != nil {
		t.Fatalf("admit: %v", err)
	}
	if adm.Code != biz.BucketOK {
		t.Fatalf("code = %d, want OK", adm.Code)
	}
	if n := mustInflight(t, b, ctx, lo); n != 1 {
		t.Fatalf("after admit inflight = %d, want 1", n)
	}

	// ② code=2 同键重放：没有新的额度被扣，不能再计一次。
	adm, err = b.Admit(ctx, req)
	if err != nil {
		t.Fatalf("replay admit: %v", err)
	}
	if adm.Code != biz.BucketReplayed {
		t.Fatalf("replay code = %d, want Replayed", adm.Code)
	}
	if n := mustInflight(t, b, ctx, lo); n != 1 {
		t.Fatalf("after replay inflight = %d, want 1 (replay must not count)", n)
	}

	// ③ code=4 闸门挡住：一分没扣。
	if err := b.SetGate(ctx, lo); err != nil {
		t.Fatalf("set gate: %v", err)
	}
	adm, err = b.Admit(ctx, biz.BucketRequest{LockOrderID: lo, BucketCount: 2, RequestNo: "if-gated-1", Quantity: 1})
	if err != nil {
		t.Fatalf("gated admit: %v", err)
	}
	if adm.Code != biz.BucketGated {
		t.Fatalf("gated code = %d, want Gated", adm.Code)
	}
	if n := mustInflight(t, b, ctx, lo); n != 1 {
		t.Fatalf("after gated inflight = %d, want 1 (gate must not count)", n)
	}
	if err := b.OpenGate(ctx, lo); err != nil {
		t.Fatalf("open gate: %v", err)
	}

	// ④ code=-2 余量不足：脚本在写桶之前就返回了。
	adm, err = b.Admit(ctx, biz.BucketRequest{LockOrderID: lo, BucketCount: 2, RequestNo: "if-insufficient-1", Quantity: 99})
	if err != nil {
		t.Fatalf("insufficient admit: %v", err)
	}
	if adm.Code != biz.BucketInsufficient {
		t.Fatalf("insufficient code = %d, want Insufficient", adm.Code)
	}
	if n := mustInflight(t, b, ctx, lo); n != 1 {
		t.Fatalf("after insufficient inflight = %d, want 1 (shortage must not count)", n)
	}

	// ⑤ code=-1 桶 key 丢了（驱逐/重启）：扣与没扣都说不清，但**没有额度被扣**，
	//    所以不能计数（否则收口方要等一个永远不会被减掉的 1）。
	if err := b.rdb.Del(ctx, bucketKey(lo, 0), bucketKey(lo, 1)).Err(); err != nil {
		t.Fatalf("drop buckets: %v", err)
	}
	adm, err = b.Admit(ctx, biz.BucketRequest{LockOrderID: lo, BucketCount: 2, RequestNo: "if-lost-1", Quantity: 1})
	if !errors.Is(err, biz.ErrBucketLost) {
		t.Fatalf("lost admit err = %v, want ErrBucketLost", err)
	}
	if adm.Code != biz.BucketLost {
		t.Fatalf("lost code = %d, want Lost", adm.Code)
	}
	if n := mustInflight(t, b, ctx, lo); n != 1 {
		t.Fatalf("after bucket-lost inflight = %d, want 1 (lost must not count)", n)
	}

	// ⑥ code=3 db 快照缺失：同样在扣之前返回。
	if _, err := b.Init(ctx, lo, []int64{5, 5}, 100); err != nil {
		t.Fatalf("re-init: %v", err)
	}
	if err := b.rdb.Del(ctx, dbKey(lo)).Err(); err != nil {
		t.Fatalf("drop snapshot: %v", err)
	}
	adm, err = b.Admit(ctx, biz.BucketRequest{LockOrderID: lo, BucketCount: 2, RequestNo: "if-nosnap-1", Quantity: 1})
	if err != nil {
		t.Fatalf("snapshot-lost admit: %v", err)
	}
	if adm.Code != biz.BucketDBSnapshotLost {
		t.Fatalf("snapshot code = %d, want DBSnapshotLost", adm.Code)
	}
	if n := mustInflight(t, b, ctx, lo); n != 1 {
		t.Fatalf("after snapshot-lost inflight = %d, want 1", n)
	}
}

// TestInflightAckDropsKeyAtZero：减到 0 要删键。
//
// 不删也不会算错（GET 读不到就是 0），但孤儿巡检按"键是否存在"扫，
// 留着会让每个卖完的锁单永久留一个键。
func TestInflightAckDropsKeyAtZero(t *testing.T) {
	b, ctx := openInflightTest(t, Options{})
	const lo = int64(202)
	if _, err := b.Init(ctx, lo, []int64{5}, 100); err != nil {
		t.Fatalf("init: %v", err)
	}
	for i, no := range []string{"ack-1", "ack-2", "ack-3"} {
		if _, err := b.Admit(ctx, biz.BucketRequest{LockOrderID: lo, BucketCount: 1, RequestNo: no, Quantity: 1}); err != nil {
			t.Fatalf("admit %d: %v", i, err)
		}
	}
	if n := mustInflight(t, b, ctx, lo); n != 3 {
		t.Fatalf("inflight = %d, want 3", n)
	}

	if err := b.AckInflight(ctx, lo, 2); err != nil {
		t.Fatalf("ack 2: %v", err)
	}
	if n := mustInflight(t, b, ctx, lo); n != 1 {
		t.Fatalf("after ack 2 inflight = %d, want 1", n)
	}
	if err := b.AckInflight(ctx, lo, 1); err != nil {
		t.Fatalf("ack 1: %v", err)
	}
	if n := mustInflight(t, b, ctx, lo); n != 0 {
		t.Fatalf("after ack all inflight = %d, want 0", n)
	}
	if exists, err := b.rdb.Exists(ctx, inflightKey(lo)).Result(); err != nil || exists != 0 {
		t.Fatalf("inflight key exists = %d (err %v), want deleted", exists, err)
	}

	// 多减（重复 ack）不能让计数变成负数：负数在 GET 侧已经被钳成 0，
	// 但脚本自己也要保证不会一路减下去。
	if err := b.AckInflight(ctx, lo, 5); err != nil {
		t.Fatalf("over-ack: %v", err)
	}
	if n := mustInflight(t, b, ctx, lo); n != 0 {
		t.Fatalf("after over-ack inflight = %d, want 0", n)
	}
}

// TestInflightKeyCarriesTTL：计数键必须有寿命，它是"进程崩在扣减与落账之间"的唯一出路。
func TestInflightKeyCarriesTTL(t *testing.T) {
	const ttl = 90 * time.Second
	b, ctx := openInflightTest(t, Options{InflightTTL: ttl})
	const lo = int64(203)
	if _, err := b.Init(ctx, lo, []int64{5}, 100); err != nil {
		t.Fatalf("init: %v", err)
	}
	if _, err := b.Admit(ctx, biz.BucketRequest{LockOrderID: lo, BucketCount: 1, RequestNo: "ttl-1", Quantity: 1}); err != nil {
		t.Fatalf("admit: %v", err)
	}
	got := ttlOf(t, b.rdb, inflightKey(lo))
	if got <= 0 || got > ttl {
		t.Fatalf("inflight ttl = %s, want (0, %s]", got, ttl)
	}
	if got < ttl-5*time.Second {
		t.Fatalf("inflight ttl = %s, want ≈ %s (not renewed by every admit?)", got, ttl)
	}
}

// TestInflightTTLSelfHeals：漏减的计数终会自己消失，收口方不会永久卡住。
func TestInflightTTLSelfHeals(t *testing.T) {
	b, ctx := openInflightTest(t, Options{InflightTTL: 120 * time.Millisecond})
	const lo = int64(204)
	if _, err := b.Init(ctx, lo, []int64{5}, 100); err != nil {
		t.Fatalf("init: %v", err)
	}
	if _, err := b.Admit(ctx, biz.BucketRequest{LockOrderID: lo, BucketCount: 1, RequestNo: "heal-1", Quantity: 1}); err != nil {
		t.Fatalf("admit: %v", err)
	}
	if n := mustInflight(t, b, ctx, lo); n != 1 {
		t.Fatalf("inflight = %d, want 1", n)
	}
	time.Sleep(300 * time.Millisecond)
	if n := mustInflight(t, b, ctx, lo); n != 0 {
		t.Fatalf("after ttl inflight = %d, want 0 (self heal)", n)
	}
}
