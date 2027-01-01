package maintenance

// 孤儿巡检的逻辑测试：全部用 fake，不依赖 Redis 与 PG。
//
// 需要真库的是"状态查询"那一层（一条 SQL），它由集成测试与冒烟间接覆盖；
// 这里要钉的是**判断逻辑**：哪些家族该删、哪些必须留、以及"扫不完就下轮继续"。

import (
	"context"
	"errors"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

// fakeWorld 是一个假 keyspace：id → 是否存在键族，以及状态表。
type fakeWorld struct {
	keys     map[int64]bool  // 键族是否存在
	statuses map[int64]int16 // 锁单状态（不在表里 = 不存在）
	pages    [][]int64       // 每次 scan 返回的内容（模拟 SCAN 分页）
	cursor   int
	dropped  []int64
	dropErr  map[int64]error
}

func (w *fakeWorld) scan(_ context.Context, cursor uint64, _ int64) ([]int64, uint64, error) {
	if w.cursor >= len(w.pages) {
		return nil, 0, nil
	}
	ids := w.pages[w.cursor]
	w.cursor++
	next := uint64(w.cursor)
	if w.cursor >= len(w.pages) {
		next = 0 // 0 表示遍历结束
	}
	return ids, next, nil
}

func (w *fakeWorld) drop(_ context.Context, id int64) error {
	if err := w.dropErr[id]; err != nil {
		return err
	}
	w.dropped = append(w.dropped, id)
	delete(w.keys, id)
	return nil
}

// reaperFor 造一个只含"判断逻辑"的 Reaper：pool 为 nil 时 lookup 走 fake。
func reaperFor(w *fakeWorld, cfg OrphanConfig) *Reaper {
	r := &Reaper{scan: w.scan, drop: w.drop, cfg: cfg.withDefaults()}
	r.lookupOverride = func(_ context.Context, ids []int64) (map[int64]struct{}, error) {
		out := make(map[int64]struct{}, len(ids))
		for _, id := range ids {
			if st, ok := w.statuses[id]; ok && st != statusReclaimed {
				out[id] = struct{}{}
			}
		}
		return out, nil
	}
	return r
}

// TestReapDropsOnlyTerminalOrMissing 是这套巡检的核心语义：
// active(1) 与 closed(0) 必须留，reclaimed(2) 与"查不到"必须删。
func TestReapDropsOnlyTerminalOrMissing(t *testing.T) {
	w := &fakeWorld{
		keys: map[int64]bool{11: true, 12: true, 13: true, 14: true},
		statuses: map[int64]int16{
			11: 1, // active：留着
			12: 0, // closed，等静默期结算：留着
			13: 2, // reclaimed：删
			// 14 不存在：删
		},
		pages: [][]int64{{11, 12, 13, 14}},
	}
	r := reaperFor(w, OrphanConfig{})
	rep, err := r.reapLocked(context.Background())
	if err != nil {
		t.Fatalf("reap: %v", err)
	}
	if rep.Kept != 2 {
		t.Fatalf("kept=%d，期望 2（active + closed）", rep.Kept)
	}
	if len(rep.Dropped) != 2 || rep.Dropped[0] != 13 || rep.Dropped[1] != 14 {
		t.Fatalf("dropped=%v，期望 [13 14]", rep.Dropped)
	}
	if w.keys[11] != true || w.keys[12] != true {
		t.Fatal("活着家族的键被删了")
	}
}

// TestReapIsBoundedByBatch 钉住"有界"：一轮不能因为 keyspace 大就一直扫。
func TestReapIsBoundedByBatch(t *testing.T) {
	w := &fakeWorld{
		keys:     map[int64]bool{1: true, 2: true, 3: true, 4: true},
		statuses: map[int64]int16{1: 1, 2: 1, 3: 1, 4: 1},
		pages:    [][]int64{{1, 2}, {3, 4}},
	}
	r := reaperFor(w, OrphanConfig{Batch: 2})
	rep, err := r.reapLocked(context.Background())
	if err != nil {
		t.Fatalf("reap: %v", err)
	}
	if rep.Families != 2 {
		t.Fatalf("families=%d，期望被 batch=2 截住", rep.Families)
	}
}

// TestReapToleratesDuplicateScanResults：SCAN 是弱一致遍历，同一个键会被返回多次。
func TestReapToleratesDuplicateScanResults(t *testing.T) {
	w := &fakeWorld{
		keys:     map[int64]bool{7: true},
		statuses: map[int64]int16{7: 2},
		pages:    [][]int64{{7}, {7, 7}},
	}
	r := reaperFor(w, OrphanConfig{Batch: 10})
	rep, err := r.reapLocked(context.Background())
	if err != nil {
		t.Fatalf("reap: %v", err)
	}
	if len(rep.Dropped) != 1 {
		t.Fatalf("dropped=%v，同一个家族被重复处理了", rep.Dropped)
	}
}

// TestReapContinuesAfterDropFailure：单个家族删失败不该中断整轮。
func TestReapContinuesAfterDropFailure(t *testing.T) {
	w := &fakeWorld{
		keys:     map[int64]bool{21: true, 22: true},
		statuses: map[int64]int16{21: 2, 22: 2},
		pages:    [][]int64{{21, 22}},
		dropErr:  map[int64]error{21: errors.New("redis timeout")},
	}
	r := reaperFor(w, OrphanConfig{})
	rep, err := r.reapLocked(context.Background())
	if err != nil {
		t.Fatalf("reap: %v", err)
	}
	if len(rep.Issues) != 1 {
		t.Fatalf("issues=%v，期望记录一次删除失败", rep.Issues)
	}
	if len(rep.Dropped) != 1 || rep.Dropped[0] != 22 {
		t.Fatalf("dropped=%v，期望 21 失败后仍继续删 22", rep.Dropped)
	}
}

// TestLookupStatusesAgainstRealDB 用真库钉住那条 SQL 的语义（拼错了不会有人报警，
// 只会安静地把活着的锁单当成孤儿删掉）。
//
// 不与 Reap 合并测：Reap 还要 advisory lock，而这条只需要"状态查询对不对"。
func TestLookupStatusesAgainstRealDB(t *testing.T) {
	dsn := os.Getenv("INVENTORY_TEST_DSN")
	if dsn == "" {
		t.Skip("set INVENTORY_TEST_DSN to run lock_order status lookup test")
	}
	ctx := context.Background()
	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	t.Cleanup(pool.Close)

	// 三种状态各一行：active 必须保留、closed 必须保留、reclaimed 必须删。
	const prefix = "orphan-test-"
	ids := make([]int64, 0, 3)
	for i, st := range []int16{1, 0, 2} {
		var id int64
		err := pool.QueryRow(ctx,
			`insert into lock_order (request_no, inventory_id, lock_quantity, status)
			 values ($1, 1, 1, $2) returning lock_order_id`,
			fmt.Sprintf("%s%d-%d", prefix, time.Now().UnixNano(), i), st).Scan(&id)
		if err != nil {
			t.Fatalf("insert: %v", err)
		}
		ids = append(ids, id)
	}
	t.Cleanup(func() {
		_, _ = pool.Exec(context.Background(), `delete from lock_order where request_no like $1`, prefix+"%")
	})

	// 外加一个不存在的 id：查不到就该被当成孤儿。
	ids = append(ids, 900000000000001)

	r := &Reaper{pool: pool, cfg: OrphanConfig{}.withDefaults()}
	alive, err := r.lookupStatuses(ctx, ids)
	if err != nil {
		t.Fatalf("lookup: %v", err)
	}
	if _, ok := alive[ids[0]]; !ok {
		t.Fatal("active(1) 被当成孤儿了")
	}
	if _, ok := alive[ids[1]]; !ok {
		t.Fatal("closed(0) 被当成孤儿了：静默期结算还没走完，桶必须留")
	}
	if _, ok := alive[ids[2]]; ok {
		t.Fatal("reclaimed(2) 被当成活着的了：这一族键已经没用了")
	}
	if _, ok := alive[ids[3]]; ok {
		t.Fatal("不存在的锁单被当成活着的了")
	}
}
