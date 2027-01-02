package bucket

// 真集群下的 slot 迁移行为（ADR-0018）。
//
// 这条测试跑的是"有人在 reshard"这件事本身：把某个锁单所在的 slot 从一台 master
// 搬到另一台，中间停在三个状态上，逐个断言我们的多键脚本被怎么对待。
//
// 需要一套真 Cluster（3 主即可）：
//
//	INVENTORY_TEST_CLUSTER=127.0.0.1:7001,127.0.0.1:7002,127.0.0.1:7003 \
//	  go test ./internal/data/bucket/ -run TestClusterSlotMigration -count=1
//
// 不给就 skip：单机 Redis 没有 MIGRATING/IMPORTING 这两个状态，测不了。

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/hongbingma/inventory-service/internal/biz"
)

type clusterRig struct {
	cc      *redis.ClusterClient
	masters map[string]string // addr → node id
}

func openTestCluster(t *testing.T) *clusterRig {
	t.Helper()
	raw := os.Getenv("INVENTORY_TEST_CLUSTER")
	if raw == "" {
		t.Skip("set INVENTORY_TEST_CLUSTER=addr1,addr2,addr3 to run slot migration tests")
	}
	addrs := strings.Split(raw, ",")
	cc := redis.NewClusterClient(&redis.ClusterOptions{Addrs: addrs, MaxRetries: 2})
	t.Cleanup(func() { _ = cc.Close() })
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := cc.Ping(ctx).Err(); err != nil {
		t.Skipf("cluster ping: %v", err)
	}
	slots, err := cc.ClusterSlots(ctx).Result()
	if err != nil {
		t.Fatalf("cluster slots: %v", err)
	}
	rig := &clusterRig{cc: cc, masters: map[string]string{}}
	for _, s := range slots {
		for _, n := range s.Nodes {
			rig.masters[n.Addr] = n.ID
		}
	}
	if len(rig.masters) < 2 {
		t.Skip("需要至少 2 台 master 才能演练搬迁")
	}
	return rig
}

func (r *clusterRig) client(t *testing.T, addr string) *redis.Client {
	t.Helper()
	c := redis.NewClient(&redis.Options{Addr: addr})
	t.Cleanup(func() { _ = c.Close() })
	return c
}

// ownerOf 返回"槽当前归谁"，顺带挑一台不是它的 master 当搬迁目标。
func (r *clusterRig) ownerOf(t *testing.T, slot int) (ownerAddr, targetAddr string) {
	t.Helper()
	slots, err := r.cc.ClusterSlots(context.Background()).Result()
	if err != nil {
		t.Fatalf("cluster slots: %v", err)
	}
	for _, s := range slots {
		if slot >= s.Start && slot <= s.End {
			ownerAddr = s.Nodes[0].Addr
			break
		}
	}
	if ownerAddr == "" {
		t.Fatalf("找不到 slot %d 的归属节点", slot)
	}
	for addr := range r.masters {
		if addr != ownerAddr {
			return ownerAddr, addr
		}
	}
	t.Fatalf("没有第二台 master 可用")
	return "", ""
}

// finalize 收尾：先把两台节点的 MIGRATING/IMPORTING 旗标清掉，再把归属定到键实际所在的节点。
//
// 这一步不是形式主义：实测发现 `CLUSTER SETSLOT <slot> NODE <自己>` **不会** 清掉
// MIGRATING 旗标（Redis 只清 IMPORTING），留下旗标的节点会永远对缺失的键回 ASK，
// 于是那个锁单永久不可用，而客户端看到的是"可重试"的 503。必须显式 STABLE。
func (r *clusterRig) cleanup(t *testing.T, slot int, ld int64) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	for addr := range r.masters {
		_ = r.client(t, addr).Do(ctx, "CLUSTER", "SETSLOT", strconv.Itoa(slot), "STABLE").Err()
	}
	// 归属给"键还在哪台"，找不到键就给任意一台。
	owner := ""
	for addr := range r.masters {
		n, err := r.client(t, addr).Exists(ctx, bucketKey(ld, 0)).Result()
		if err == nil && n == 1 {
			owner = addr
			break
		}
	}
	if owner == "" {
		for addr := range r.masters {
			owner = addr
			break
		}
	}
	for addr := range r.masters {
		_ = r.client(t, addr).Do(ctx, "CLUSTER", "SETSLOT", strconv.Itoa(slot), "NODE", r.masters[owner]).Err()
	}
	_ = r.client(t, owner).Do(ctx, "CLUSTER", "SETSLOT", strconv.Itoa(slot), "STABLE").Err()
}

func (r *clusterRig) keySlot(t *testing.T, key string) int {
	t.Helper()
	for addr := range r.masters {
		v, err := r.client(t, addr).Do(context.Background(), "CLUSTER", "KEYSLOT", key).Int()
		if err == nil {
			return v
		}
	}
	t.Fatalf("cluster keyslot 失败")
	return 0
}

func (r *clusterRig) familyKeys(t *testing.T, addr string, ld int64) []string {
	t.Helper()
	c := r.client(t, addr)
	var out []string
	var cur uint64
	for {
		keys, next, err := c.Scan(context.Background(), cur, fmt.Sprintf("inv:{ld%d}:*", ld), 500).Result()
		if err != nil {
			t.Fatalf("scan: %v", err)
		}
		out = append(out, keys...)
		if next == 0 {
			return out
		}
		cur = next
	}
}

func (r *clusterRig) migrate(t *testing.T, from, to string, keys ...string) {
	t.Helper()
	host, port, err := splitHostPort(to)
	if err != nil {
		t.Fatalf("target addr %q: %v", to, err)
	}
	args := []any{"MIGRATE", host, port, "", 0, 5000}
	args = append(args, "KEYS")
	for _, k := range keys {
		args = append(args, k)
	}
	if err := r.client(t, from).Do(context.Background(), args...).Err(); err != nil {
		t.Fatalf("migrate %v: %v", keys, err)
	}
}

func splitHostPort(addr string) (string, string, error) {
	i := strings.LastIndex(addr, ":")
	if i < 0 {
		return "", "", fmt.Errorf("缺端口")
	}
	return addr[:i], addr[i+1:], nil
}

func bucketSum(t *testing.T, cc *redis.ClusterClient, ld int64, n int) int64 {
	t.Helper()
	var sum int64
	for i := 0; i < n; i++ {
		v, err := cc.Get(context.Background(), bucketKey(ld, i)).Int64()
		if err != nil {
			t.Fatalf("get bucket %d: %v", i, err)
		}
		sum += v
	}
	return sum
}

// TestClusterSlotMigrationDuringDeduct 是本次验证的主用例。
//
// 三个状态逐个钉（实测结论与直觉不同，见 ADR-0018）：
//  1. 只声明 MIGRATING/IMPORTING、一把键都没搬 —— **就已经全失败了**。
//     原因不是键分裂，而是每笔扣减都要新建两个键（:r: 幂等标记、:if 在途计数），
//     而 MIGRATING 状态的源节点对"自己没有的键"不接受写入：多键脚本一律 TRYAGAIN。
//     所以迁移窗口的起点是"声明搬迁"，不是"开始搬键"；
//  2. 键搬了一半（分裂）—— 同样失败，必须归为"确定未执行"(ErrSlotMigrating)，
//     且**不能有任何写入**（标记没建、桶余没动）；
//  3. 键搬完、槽还没定案（源对缺失键回 ASK）—— 客户端透明跟进 ASKING，
//     同一个 request-no 成功且只扣一次。
func TestClusterSlotMigrationDuringDeduct(t *testing.T) {
	rig := openTestCluster(t)
	cc := rig.cc
	ctx := context.Background()

	b, err := NewBucket(cc, Options{KeyTTL: time.Hour, MarkerTTL: 5 * time.Minute, GateTTL: time.Minute})
	if err != nil {
		t.Fatalf("new bucket: %v", err)
	}
	const n = 3
	ld := int64(880000 + time.Now().UnixNano()%100000)
	t.Cleanup(func() { _ = DropFamily(context.Background(), cc, ld) })
	if _, err := b.Init(ctx, ld, []int64{10, 10, 10}, 500); err != nil {
		t.Fatalf("init: %v", err)
	}

	slot := rig.keySlot(t, bucketKey(ld, 0))
	owner, target := rig.ownerOf(t, slot)
	t.Cleanup(func() { rig.cleanup(t, slot, ld) })

	ownerID, targetID := rig.masters[owner], rig.masters[target]
	must := func(c *redis.Client, args ...any) {
		t.Helper()
		if err := c.Do(ctx, args...).Err(); err != nil {
			t.Fatalf("%v: %v", args, err)
		}
	}

	// 状态 0：健康态基线。
	base, err := b.Admit(ctx, biz.BucketRequest{LockOrderID: ld, BucketCount: n, RequestNo: "MIG-BASE-0001", Quantity: 1})
	if err != nil || base.Code != 0 {
		t.Fatalf("基线扣减失败: code=%d err=%v", base.Code, err)
	}
	before := bucketSum(t, cc, ld, n)
	if before != 29 {
		t.Fatalf("基线桶余 = %d, want 29", before)
	}

	// 状态 1：只声明搬迁，键一把没动 —— 扣减必须立刻就开始失败，而不是等键分裂。
	//
	// 这条断言的价值在于它否掉了"迁移窗口 = 搬键的那几秒"这个直觉：
	// 每笔扣减都要 SET 一个新的 :r: 标记（以及可能的 :if），源节点在 MIGRATING 状态下
	// 不接受"自己不存在的键"，于是多键脚本在脚本入口就被 TRYAGAIN 挡回来了。
	must(rig.client(t, target), "CLUSTER", "SETSLOT", strconv.Itoa(slot), "IMPORTING", ownerID)
	must(rig.client(t, owner), "CLUSTER", "SETSLOT", strconv.Itoa(slot), "MIGRATING", targetID)
	if _, err := b.Admit(ctx, biz.BucketRequest{LockOrderID: ld, BucketCount: n, RequestNo: "MIG-ALLKEYS-01", Quantity: 1}); !errors.Is(err, biz.ErrSlotMigrating) {
		t.Fatalf("声明搬迁后应立刻报 ErrSlotMigrating（每笔扣减都要建新键），得到 %v", err)
	}
	if n, err := cc.Exists(ctx, markerKey(ld, "MIG-ALLKEYS-01")).Result(); err != nil || n != 0 {
		t.Fatalf("失败的那次留下了幂等标记: n=%d err=%v", n, err)
	}

	// 状态 2：搬走一把桶键 —— 这一刻这个锁单的键分裂在两台机器上。
	keys := rig.familyKeys(t, owner, ld)
	if len(keys) < n {
		t.Fatalf("家族键太少: %v", keys)
	}
	rig.migrate(t, owner, target, bucketKey(ld, 0))
	before = bucketSum(t, cc, ld, n)
	_, err = b.Admit(ctx, biz.BucketRequest{LockOrderID: ld, BucketCount: n, RequestNo: "MIG-SPLIT-0001", Quantity: 1})
	if !errors.Is(err, biz.ErrSlotMigrating) {
		t.Fatalf("分裂态应报 ErrSlotMigrating（确定未执行），得到 %v", err)
	}
	if errors.Is(err, biz.ErrBucketUnavailable) {
		t.Fatalf("不能混成「结局未知」：%v", err)
	}
	if after := bucketSum(t, cc, ld, n); after != before {
		t.Fatalf("失败的那次改了桶余: %d → %d", before, after)
	}
	if n, err := cc.Exists(ctx, markerKey(ld, "MIG-SPLIT-0001")).Result(); err != nil || n != 0 {
		t.Fatalf("失败的那次留下了幂等标记: n=%d err=%v", n, err)
	}

	// 状态 3：把剩下的键搬完，槽仍未定案（源对缺失键回 ASK）—— 仍然失败。
	//
	// 这一条是本次验证最反直觉的结论：目标节点在 IMPORTING 下拿到 ASKING 也只能服务
	// "键全在"的请求，而我们这笔要新建 :r: 标记，所以 ASK 这条路救不了它。
	// 换句话说，只要槽处在搬迁态（从 SETSLOT MIGRATING 到定案），分桶扣减就是全停。
	for _, k := range rig.familyKeys(t, owner, ld) {
		rig.migrate(t, owner, target, k)
	}
	if _, err := b.Admit(ctx, biz.BucketRequest{LockOrderID: ld, BucketCount: n, RequestNo: "MIG-SPLIT-0001", Quantity: 1}); !errors.Is(err, biz.ErrSlotMigrating) {
		t.Fatalf("键搬完但未定案时也应报 ErrSlotMigrating（要建新键），得到 %v", err)
	}
	if after := bucketSum(t, cc, ld, n); after != before {
		t.Fatalf("失败的那次改了桶余: %d → %d", before, after)
	}

	// 对照：同一个窗口里，**只读**脚本能过。这证明失败来自"要建键"，
	// 而不是"这个 slot 整个不可用" —— 也正是我们没法靠 ASK 透明跟进的原因。
	readOnly := redis.NewScript(`local s=0
for i=1,#KEYS do s = s + (tonumber(redis.call('GET',KEYS[i])) or 0) end
return s`)
	if v, err := readOnly.Run(ctx, cc, []string{bucketKey(ld, 0), bucketKey(ld, 1), bucketKey(ld, 2)}).Int64(); err != nil || v != before {
		t.Fatalf("只读多键脚本在 ASK 窗口应成功: v=%d err=%v", v, err)
	}

	// 状态 4：定案（三台 master 都要知道），同一个 request-no 重放应恰好扣一次。
	for addr := range rig.masters {
		must(rig.client(t, addr), "CLUSTER", "SETSLOT", strconv.Itoa(slot), "NODE", targetID)
	}
	res, err := b.Admit(ctx, biz.BucketRequest{LockOrderID: ld, BucketCount: n, RequestNo: "MIG-SPLIT-0001", Quantity: 1})
	if err != nil || res.Code != 0 {
		t.Fatalf("定案后同一个 request-no 应成功: code=%d err=%v", res.Code, err)
	}
	if after := bucketSum(t, cc, ld, n); after != before-1 {
		t.Fatalf("同一个 request-no 重放应恰好扣一次: %d → %d", before, after)
	}
	// 再放一次：幂等标记必须挡住第二次扣减。
	if res, err := b.Admit(ctx, biz.BucketRequest{LockOrderID: ld, BucketCount: n, RequestNo: "MIG-SPLIT-0001", Quantity: 1}); err != nil || res.Code != biz.BucketReplayed {
		t.Fatalf("第二次重放应返回 REPLAYED: code=%d err=%v", res.Code, err)
	}
	if after := bucketSum(t, cc, ld, n); after != before-1 {
		t.Fatalf("重放改了桶余: %d → %d", before, after)
	}
}
