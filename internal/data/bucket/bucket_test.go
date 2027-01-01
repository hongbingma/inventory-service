package bucket

// 键族 TTL 的契约测试。
//
// 这三条 TTL 里只有 marker_ttl 是"配错会改语义"的（同键重放会二次扣桶额度），
// 所以每条都必须有测试钉住，而不是靠注释保证：
//
//   - 桶键与 db 快照：建桶时写入 TTL，且**每次扣减滑动续期**（活跃锁单永不过期）；
//   - 幂等标记：TTL ≈ marker_ttl（不是桶的寿命），并且 Drop 不删它；
//   - 闸门：TTL ≈ gate_ttl（60s 量级），不是 24h —— 误留闸门只该是一次小事故。
//
// 需要真 Redis（Lua 语义没法用内存假件测）：不给 INVENTORY_TEST_REDIS 就 skip。

import (
	"context"
	"os"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/hongbingma/inventory-service/internal/biz"
)

func openTestBucket(t *testing.T, opt Options) *Bucket {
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
	return b
}

func ttlOf(t *testing.T, rdb redis.UniversalClient, key string) time.Duration {
	t.Helper()
	d, err := rdb.TTL(context.Background(), key).Result()
	if err != nil {
		t.Fatalf("ttl %s: %v", key, err)
	}
	return d
}

// TestInitWritesTTLOnBucketsAndSnapshot 钉住"建桶就带上兜底寿命"。
func TestInitWritesTTLOnBucketsAndSnapshot(t *testing.T) {
	const keyTTL = 7 * 24 * time.Hour
	b := openTestBucket(t, Options{KeyTTL: keyTTL, MarkerTTL: 5 * time.Minute, GateTTL: time.Minute})
	ctx := context.Background()

	if _, err := b.Init(ctx, 101, []int64{10, 10}, 500); err != nil {
		t.Fatalf("init: %v", err)
	}
	for _, k := range []string{bucketKey(101, 0), bucketKey(101, 1), dbKey(101)} {
		d := ttlOf(t, b.rdb, k)
		if d <= 0 || d > keyTTL {
			t.Fatalf("%s ttl=%v，期望 (0, %v]：没有 TTL 就会变成永久孤儿", k, d, keyTTL)
		}
	}
	// 闸门在建桶时被清掉：建桶的语义是"重新开放"
	if n := b.rdb.Exists(ctx, gateKey(101)).Val(); n != 0 {
		t.Fatalf("init 之后 gate 不该存在")
	}
}

// TestDeductSlidesBucketTTL 钉住"扣一次续一次"：否则热点锁单会在 key_ttl 到点时被硬删，
// 而它明明还在服务。
func TestDeductSlidesBucketTTL(t *testing.T) {
	const keyTTL = 2 * time.Hour
	b := openTestBucket(t, Options{KeyTTL: keyTTL, MarkerTTL: 5 * time.Minute, GateTTL: time.Minute})
	ctx := context.Background()
	const lo = int64(202)

	if _, err := b.Init(ctx, lo, []int64{10}, 0); err != nil {
		t.Fatalf("init: %v", err)
	}
	// 人为把桶压到只剩 5s，模拟"这个锁单很久没动"
	if err := b.rdb.Expire(ctx, bucketKey(lo, 0), 5*time.Second).Err(); err != nil {
		t.Fatalf("expire: %v", err)
	}

	if _, err := b.Admit(ctx, biz.BucketRequest{LockOrderID: lo, BucketCount: 1, RequestNo: "req-1", Quantity: 3}); err != nil {
		t.Fatalf("admit: %v", err)
	}
	if d := ttlOf(t, b.rdb, bucketKey(lo, 0)); d < keyTTL-time.Minute {
		t.Fatalf("扣减后桶 TTL=%v，期望重新回到 ≈%v：没有滑动续期，活跃锁单会被误删", d, keyTTL)
	}
}

// TestMarkerCarriesOwnTTLAndSurvivesDrop 钉住两件事：
// 标记的寿命由 marker_ttl 决定（不是桶的）；Drop 之后标记还在。
func TestMarkerCarriesOwnTTLAndSurvivesDrop(t *testing.T) {
	const markerTTL = 5 * time.Minute
	b := openTestBucket(t, Options{KeyTTL: 48 * time.Hour, MarkerTTL: markerTTL, GateTTL: time.Minute})
	ctx := context.Background()
	const lo = int64(303)

	if _, err := b.Init(ctx, lo, []int64{10}, 0); err != nil {
		t.Fatalf("init: %v", err)
	}
	if _, err := b.Admit(ctx, biz.BucketRequest{LockOrderID: lo, BucketCount: 1, RequestNo: "req-9", Quantity: 1}); err != nil {
		t.Fatalf("admit: %v", err)
	}
	mk := markerKey(lo, "req-9")
	if d := ttlOf(t, b.rdb, mk); d <= 0 || d > markerTTL {
		t.Fatalf("marker ttl=%v，期望 (0, %v]", d, markerTTL)
	}

	if err := b.Drop(ctx, lo); err != nil {
		t.Fatalf("drop: %v", err)
	}
	if n := b.rdb.Exists(ctx, mk).Val(); n != 1 {
		t.Fatal("Drop 把幂等标记删了：回收后同键重放会再扣一次额度")
	}
	if n := b.rdb.Exists(ctx, bucketKey(lo, 0)).Val(); n != 0 {
		t.Fatal("Drop 没删掉桶键")
	}
}

// TestGateUsesGateTTL 钉住闸门用的是自己的短 TTL：
// 之前它和 marker 共用 24h，一次"忘了开闸"= 这个锁单 24h 全 503。
func TestGateUsesGateTTL(t *testing.T) {
	const gateTTL = 90 * time.Second
	b := openTestBucket(t, Options{KeyTTL: 48 * time.Hour, MarkerTTL: 5 * time.Minute, GateTTL: gateTTL})
	ctx := context.Background()
	const lo = int64(404)

	if err := b.SetGate(ctx, lo); err != nil {
		t.Fatalf("set gate: %v", err)
	}
	if d := ttlOf(t, b.rdb, gateKey(lo)); d <= 0 || d > gateTTL {
		t.Fatalf("gate ttl=%v，期望 (0, %v]：闸门只该活一次编辑的时长", d, gateTTL)
	}
}

// TestParseFamily 覆盖键名解析的边界：keyspace 里可能混进别的 inv: 键。
func TestParseFamily(t *testing.T) {
	cases := []struct {
		key  string
		want int64
		ok   bool
	}{
		{"inv:{ld123}:b0", 123, true},
		{"inv:{ld123}:db", 123, true},
		{"inv:{ld123}:gate", 123, true},
		{"inv:{ld123}:r:abc", 123, true},
		{"inv:{ld}:b0", 0, false},
		{"inv:{ld0}:b0", 0, false},
		{"other:{ld5}:b0", 0, false},
		{"inv:ld5:b0", 0, false},
		{"", 0, false},
	}
	for _, c := range cases {
		got, ok := ParseFamily(c.key)
		if ok != c.ok || got != c.want {
			t.Errorf("ParseFamily(%q) = (%d,%v)，期望 (%d,%v)", c.key, got, ok, c.want, c.ok)
		}
	}
}

// TestDropFamilyRemovesMarkers：孤儿回收和 Drop 的区别就在这里 —— 终态锁单的标记也没用了。
func TestDropFamilyRemovesMarkers(t *testing.T) {
	b := openTestBucket(t, Options{})
	ctx := context.Background()
	const lo = int64(505)

	if _, err := b.Init(ctx, lo, []int64{5}, 0); err != nil {
		t.Fatalf("init: %v", err)
	}
	if _, err := b.Admit(ctx, biz.BucketRequest{LockOrderID: lo, BucketCount: 1, RequestNo: "req-x", Quantity: 1}); err != nil {
		t.Fatalf("admit: %v", err)
	}
	if err := DropFamily(ctx, b.rdb, lo); err != nil {
		t.Fatalf("drop family: %v", err)
	}
	left, err := b.rdb.Keys(ctx, keyPrefix+tag(lo)+":*").Result()
	if err != nil {
		t.Fatalf("keys: %v", err)
	}
	if len(left) != 0 {
		t.Fatalf("DropFamily 之后还有残留键：%v", left)
	}
}
