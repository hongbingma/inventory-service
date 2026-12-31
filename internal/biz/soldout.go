package biz

import (
	"sync"
	"time"
)

// soldOutTTL 是"售完标记"的有效期。
//
// 标记只在进程内，用来免掉售完 SKU 上的重试风暴：一次命中就返回 SOLD_OUT，
// 不必再走一遍 Redis 准入 + DB 事务。本地写操作（建库存、调整、编辑、开锁单、
// 回收）会立刻清掉它，所以 TTL 只需要兜住"别的副本上有人加货"这一种情况。
const soldOutTTL = time.Second

// soldOutMark 是"这个库存现在一件都没有"的进程内标记。
//
// 为什么值得做：售完之后的流量是最难看的流量 —— 客户端按指数退避重试，
// 每个请求都要打一次 Redis 准入、再开一次必定回滚的 DB 事务。压测里
// 售完 SKU 上单机只能扛 400/s，而带上标记后是纯内存路径。
//
// 代价是可能"多报一秒的售完"（另一个副本刚加货）。对一个电商接口来说，
// 一秒的售完比每秒钟几万次无效事务更划算，而且加货走的是同一套写接口，
// 单副本部署下根本不会出现。
type soldOutMark struct {
	mu   sync.Mutex
	seen map[int64]time.Time
	now  func() time.Time
}

func newSoldOutMark() *soldOutMark {
	return &soldOutMark{seen: make(map[int64]time.Time), now: time.Now}
}

// hit 返回该库存当前是否处于"售完"状态。过期的条目顺手清掉。
func (m *soldOutMark) hit(inventoryID int64) bool {
	if m == nil {
		return false
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	until, ok := m.seen[inventoryID]
	if !ok {
		return false
	}
	if m.now().After(until) {
		delete(m.seen, inventoryID)
		return false
	}
	return true
}

func (m *soldOutMark) mark(inventoryID int64) {
	if m == nil {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.seen[inventoryID] = m.now().Add(soldOutTTL)
}

// clear 在"可能加货"的写操作成功后调用。必须清，否则加货后最多一秒钟还在报售完。
func (m *soldOutMark) clear(inventoryID int64) {
	if m == nil {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	delete(m.seen, inventoryID)
}
