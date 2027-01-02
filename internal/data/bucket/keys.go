package bucket

// 键族的批量视图：孤儿巡检用这两个函数，而不是给 *Bucket 再挂一个"运维模式"的方法。
//
// 为什么是自由函数（吃 rdb）而不是方法：巡检是控制面任务，它需要的能力只有
// "扫一段 keyspace"和"删一个家族"，跟 Bucket 的准入语义无关。做成自由函数后
// maintenance 不需要认识 biz.BucketStore，测试里也不必构造整个 Bucket。

import (
	"context"
	"fmt"
	"strconv"
	"strings"
	"sync"

	"github.com/redis/go-redis/v9"

	"github.com/hongbingma/inventory-service/internal/biz"
)

// scanError 把 Redis 错误归一到"桶不可用"这个哨兵，和包内其它方法保持一致的语义。
func scanError(what string, err error) error {
	return fmt.Errorf("%w: %s: %v", biz.ErrBucketUnavailable, what, err)
}

// ParseFamily 从一个键名里取出锁单 id。
//
// 键形如 inv:{ld<id>}:b0 / :db / :gate / :r:<reqNo>。解析失败返回 ok=false ——
// keyspace 里可能有别的服务的 inv: 前缀键（或人工调试留下的），跳过比报错好。
func ParseFamily(key string) (int64, bool) {
	if !strings.HasPrefix(key, keyPrefix+"{ld") {
		return 0, false
	}
	rest := key[len(keyPrefix)+len("{ld"):]
	end := strings.IndexByte(rest, '}')
	if end <= 0 {
		return 0, false
	}
	id, err := strconv.ParseInt(rest[:end], 10, 64)
	if err != nil || id <= 0 {
		return 0, false
	}
	return id, true
}

// ScanFamilies 扫描一段 keyspace，返回其中出现的锁单 id（已去重）与下一个游标。
//
// 用 SCAN 而不是 KEYS：后者在大 keyspace 上是 O(N) 阻塞主线程，生产上等于自杀。
// count 只是"每次向 Redis 要多少"的提示，返回的 id 数可能多于或少于它。
func ScanFamilies(ctx context.Context, rdb redis.UniversalClient, cursor uint64, count int64) ([]int64, uint64, error) {
	if rdb == nil {
		return nil, 0, nil
	}
	if count <= 0 {
		count = 500
	}
	// collect 会被 ForEachMaster **并发**调用（每台 master 一个 goroutine），
	// 而它写的是同一个 seen map 和 out 切片 —— 不加锁就是 fatal error: concurrent map writes，
	// 直接打挂进程（实测：服务连上集群后第一次孤儿巡检就崩，见 ADR-0018）。
	var mu sync.Mutex
	seen := make(map[int64]struct{})
	out := make([]int64, 0, 64)
	collect := func(keys []string) {
		mu.Lock()
		defer mu.Unlock()
		for _, k := range keys {
			id, ok := ParseFamily(k)
			if !ok {
				continue
			}
			if _, dup := seen[id]; dup {
				continue
			}
			seen[id] = struct{}{}
			out = append(out, id)
		}
	}

	// 集群：游标是**每节点独立**的，跨节点没法合成一个统一游标。
	// 所以这里退化成"一轮把所有 master 都扫完、返回 next=0"。
	// 孤儿巡检是低频后台任务，多扫几次不心疼；换来的是"集群下不会漏扫 2/3 的节点"。
	if cc, ok := rdb.(*redis.ClusterClient); ok {
		err := cc.ForEachMaster(ctx, func(ctx context.Context, node *redis.Client) error {
			var cur uint64
			for {
				keys, next, err := node.Scan(ctx, cur, keyPrefix+"*", count).Result()
				if err != nil {
					return scanError("scan families", err)
				}
				collect(keys)
				if next == 0 {
					return nil
				}
				cur = next
			}
		})
		if err != nil {
			return nil, 0, err
		}
		return out, 0, nil
	}

	keys, next, err := rdb.Scan(ctx, cursor, keyPrefix+"*", count).Result()
	if err != nil {
		return nil, 0, scanError("scan families", err)
	}
	collect(keys)
	return out, next, nil
}

// DropFamily 删掉一个锁单的全部键，**包括幂等标记**。
//
// 与 Drop 的区别就是标记：Drop 是"锁单还在用、只是桶作废"（回收/编辑/收拢后的正常路径），
// 必须留着标记防止同键重放再扣；DropFamily 是"锁单已经终态、这一族键就是纯垃圾"，
// 标记留着也没人会再来问，反而白占内存。
func DropFamily(ctx context.Context, rdb redis.UniversalClient, lockOrderID int64) error {
	if rdb == nil {
		return nil
	}
	if lockOrderID <= 0 {
		return fmt.Errorf("%w: drop family: 非法锁单 id %d", biz.ErrBucketUnavailable, lockOrderID)
	}
	return scanDel(ctx, rdb, keyPrefix+tag(lockOrderID)+":*")
}
