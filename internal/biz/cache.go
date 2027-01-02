package biz

// 热路径上的两条只读查询各配一个进程内缓存（ADR-0021）。
//
// 为什么值得做：实测每请求 2.18 条 `SELECT`、DB 时间 2.1~2.3ms/请求，是攒批摊不掉的
// 硬成本（docs/capacity.md §3）。两条查询的可变性差一个量级，所以分开处理：
//
//	GetIDByBizKey     biz_key → inventory_id   不可变（id 是主键），永不过期，只做容量淘汰
//	GetActiveLockOrder  库存 → 当前生效的锁单    换代/关单就变，带 TTL + 显式失效 + 出错回源
//
// 这里刻意不用 singleflight：冷启动那一瞬间同一个 key 多查几次库只是一次性成本，
// 而"缓存里没有就回源"这条路径必须保证简单到能一眼看穿 —— 它在扣减热路径上。

import (
	"container/list"
	"sync"
	"time"
)

// bizKey 是"租户 + SKU + 仓"的三元组，对应 inventory 表的业务唯一键。
type bizKey struct {
	tenant    int64
	sku       int64
	warehouse int64
}

// idCacheCapacity 是 biz_key→id 的容量上限。按 SKU 数量估：一个实例管 8k 个 SKU
// 足够覆盖热点，超了就从最久未用的开始淘汰（淘汰只是多一次 SELECT，不丢正确性）。
const idCacheCapacity = 8192

// lockOrderCacheTTLDefault 是活跃锁单缓存的默认 TTL（可由 app.lock_order_cache_ttl 覆盖）。
//
// 取值理由：TTL 越长，省下来的 SELECT 越多；TTL 也是"跨副本换单后还拿旧单"的
// 最坏窗口 —— 那个窗口里每笔都会多一次"503 → 失效回源 → 重试成功"，是延迟不是错误。
// 1s 在 6k QPS 下能把这条 SELECT 从 2.2 次/请求压到 ~0.01 次/请求。
const lockOrderCacheTTLDefault = time.Second

// idCache 是 biz_key→inventory_id 的定长 LRU。值不可变，所以没有 TTL、没有失效。
type idCache struct {
	mu  sync.Mutex
	lru *list.List // front = 最近使用
	m   map[bizKey]*list.Element
}

type idEntry struct {
	k  bizKey
	id int64
}

func newIDCache() *idCache {
	return &idCache{lru: list.New(), m: make(map[bizKey]*list.Element, 128)}
}

func (c *idCache) get(k bizKey) (int64, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if el, ok := c.m[k]; ok {
		c.lru.MoveToFront(el)
		return el.Value.(*idEntry).id, true
	}
	return 0, false
}

// put 只接受正向结果：查不到库存（404）不缓存，否则新建库存后还会继续 404 一个 TTL。
func (c *idCache) put(k bizKey, id int64) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if el, ok := c.m[k]; ok {
		c.lru.MoveToFront(el)
		el.Value.(*idEntry).id = id
		return
	}
	c.m[k] = c.lru.PushFront(&idEntry{k: k, id: id})
	for c.lru.Len() > idCacheCapacity {
		old := c.lru.Back()
		if old == nil {
			break
		}
		c.lru.Remove(old)
		delete(c.m, old.Value.(*idEntry).k)
	}
}

func (c *idCache) size() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.lru.Len()
}

// loCache 缓存"这个库存当前哪张锁单在生效"，带 TTL 与显式失效。
//
// 只缓存正向结果：不缓存"没有活跃锁单"。否则刚建出来的锁单会被旧结论带着走一会儿
// DB 路径 —— 那条路径能卖的是 `sq-lq`（桶外余量），行为上不算错但会让桶饿着，
// 而且"新建锁单立刻生效"是调用方看得见的事实，不值得为省一次 SELECT 去破坏它。
type loCache struct {
	mu  sync.Mutex
	ttl time.Duration
	m   map[int64]loEntry
	now func() time.Time // 测试可替换
}

type loEntry struct {
	lo  LockOrder
	exp time.Time
}

func newLOCache(ttl time.Duration) *loCache {
	return &loCache{ttl: ttl, m: make(map[int64]loEntry, 128), now: time.Now}
}

func (c *loCache) get(invID int64) (LockOrder, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	e, ok := c.m[invID]
	if !ok {
		return LockOrder{}, false
	}
	if !c.now().Before(e.exp) {
		delete(c.m, invID)
		return LockOrder{}, false
	}
	return e.lo, true
}

func (c *loCache) put(invID int64, lo LockOrder) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.m[invID] = loEntry{lo: lo, exp: c.now().Add(c.ttl)}
}

func (c *loCache) invalidate(invID int64) {
	c.mu.Lock()
	defer c.mu.Unlock()
	delete(c.m, invID)
}

func (c *loCache) size() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.m)
}
