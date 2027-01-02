package bucket

// 集群下的 keyspace 巡检。
//
// 这里钉两件事，都是踩过的：
//  1. ForEachMaster 回调是**并发**的（每台 master 一个 goroutine），共享的 seen/out 必须有锁 ——
//     否则是 fatal error: concurrent map writes，进程直接死（不是可 recover 的 panic）。
//     所以这条测试必须在 -race 下跑才有意义；
//  2. 游标是每节点独立的，ScanFamilies 必须把每台 master 都扫完再返回，
//     不能只扫初始连接的那台（那会漏掉 2/3 的孤儿键，之前修过一次）。

import (
	"context"
	"fmt"
	"testing"
	"time"
)

func TestClusterScanFamiliesCoversAllMasters(t *testing.T) {
	rig := openTestCluster(t)
	ctx := context.Background()

	// 造 12 个锁单家族：它们会按 hash tag 散到不同 master 上。
	const families = 12
	base := int64(870000 + time.Now().UnixNano()%100000)
	ids := make([]int64, 0, families)
	type nodeKey struct {
		addr string
		id   int64
	}
	var placed []nodeKey
	for i := 0; i < families; i++ {
		id := base + int64(i)
		ids = append(ids, id)
		addr := rig.ownerNode(t, "inv:{ld"+fmt.Sprint(id)+"}:b0")
		placed = append(placed, nodeKey{addr, id})
		if err := rig.client(t, addr).Set(ctx, bucketKey(id, 0), 1, time.Minute).Err(); err != nil {
			t.Fatalf("set %d: %v", id, err)
		}
		t.Cleanup(func() { _ = rig.client(t, addr).Del(context.Background(), bucketKey(id, 0)).Err() })
	}

	// 至少两台 master 上有键，否则这条测试证明不了"扫全部节点"。
	distinct := map[string]struct{}{}
	for _, p := range placed {
		distinct[p.addr] = struct{}{}
	}
	if len(distinct) < 2 {
		t.Skipf("12 个家族恰好落在同一台 master（%v），换一批 id 再跑", distinct)
	}

	got, next, err := ScanFamilies(ctx, rig.cc, 0, 500)
	if err != nil {
		t.Fatalf("scan families: %v", err)
	}
	if next != 0 {
		t.Fatalf("集群模式 next 应为 0（一轮扫完），得到 %d", next)
	}
	seen := make(map[int64]struct{}, len(got))
	for _, id := range got {
		seen[id] = struct{}{}
	}
	for _, id := range ids {
		if _, ok := seen[id]; !ok {
			t.Fatalf("漏扫锁单 %d（散布在 %d 台 master 上）", id, len(distinct))
		}
	}
}

// ownerNode 返回某个键当前所在（拥有其槽）的节点地址。
func (r *clusterRig) ownerNode(t *testing.T, key string) string {
	t.Helper()
	v, err := r.cc.Do(context.Background(), "CLUSTER", "KEYSLOT", key).Int()
	if err != nil {
		t.Fatalf("keyslot: %v", err)
	}
	owner, _ := r.ownerOf(t, v)
	return owner
}
