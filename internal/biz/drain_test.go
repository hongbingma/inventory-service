package biz

// 排空判据（关闸后等"已通过闸门的请求"落完账）的测试。
//
// 这里要钉住的不是"等得够不够久"，而是四个出口各自的行为：
// 归零就走、超时放行、读不出来也放行、多锁单要相加。
// 因为替代掉的是一段固定 sleep，一旦这里等错了方向，后果是两个方向的账错：
// 等短了 → 额度从桶里扣了没人结算（少卖）；等长了 → 编辑超预算（可用性）。

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"
)

// fakeBucketStore 只实现排空用到的两个方法。
//
// 嵌一个 nil 接口是故意的：其余方法在 drain 路径上不该被调用，
// 真被调到了就 panic —— 比"悄悄返回零值让测试变绿"好。
type fakeBucketStore struct {
	BucketStore

	// mu 保护下面三个字段：go test -race 会盯"测试协程改、被测协程读"。
	// 排空本身就发生在两个协程之间（调用方轮询 + 真落账协程计数），
	// 假实现必须同样加锁，否则测的就不是产品逻辑而是测试自己的数据竞争。
	mu       sync.Mutex
	inflight map[int64]int64
	err      error
	calls    int
}

func (f *fakeBucketStore) Inflight(_ context.Context, lockOrderID int64) (int64, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls++
	if f.err != nil {
		return 0, f.err
	}
	return f.inflight[lockOrderID], nil
}

// setInflight 模拟"落账协程把计数减下来"，必须与 Inflight 走同一把锁。
func (f *fakeBucketStore) setInflight(lockOrderID, n int64) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.inflight[lockOrderID] = n
}

func (f *fakeBucketStore) AckInflight(context.Context, int64, int64) error { return nil }

type drainRec struct {
	op, result string
	seconds    float64
}

type fakeDrainMetrics struct{ recs []drainRec }

func (m *fakeDrainMetrics) ObserveDrain(op, result string, seconds float64) {
	m.recs = append(m.recs, drainRec{op: op, result: result, seconds: seconds})
}

func drainUsecase(store *fakeBucketStore, m *fakeDrainMetrics, timeout, poll time.Duration) *Usecase {
	return &Usecase{buckets: store, drainMetrics: m, drainTimeout: timeout, drainPoll: poll}
}

// TestDrainReturnsImmediatelyWhenZero：没有在途就不该等。
//
// 这一条是替换静默期的全部意义：把"每次编辑都要等 10 秒"变成"没事就走"。
func TestDrainReturnsImmediatelyWhenZero(t *testing.T) {
	store := &fakeBucketStore{inflight: map[int64]int64{1: 0, 2: 0}}
	m := &fakeDrainMetrics{}
	u := drainUsecase(store, m, 200*time.Millisecond, 2*time.Millisecond)

	d, left := u.drainBuckets(context.Background(), []int64{1, 2}, "edit")
	if left != 0 {
		t.Fatalf("left = %d, want 0", left)
	}
	if d > 20*time.Millisecond {
		t.Fatalf("归零后不该等，耗时 %s", d)
	}
	if len(m.recs) != 1 || m.recs[0].result != "ok" || m.recs[0].op != "edit" {
		t.Fatalf("metrics = %+v, want 一条 edit/ok", m.recs)
	}
}

// TestDrainWaitsForInFlightToClear：计数先从 3 掉到 0，排空就该在掉到 0 时结束，
// 而不是等满 drain_timeout —— 判据是"数"，不是"时间"。
func TestDrainWaitsForInFlightToClear(t *testing.T) {
	store := &fakeBucketStore{inflight: map[int64]int64{7: 3}}
	m := &fakeDrainMetrics{}
	u := drainUsecase(store, m, 500*time.Millisecond, 5*time.Millisecond)

	go func() {
		time.Sleep(20 * time.Millisecond)
		store.setInflight(7, 0)
	}()

	start := time.Now()
	_, left := u.drainBuckets(context.Background(), []int64{7}, "edit")
	elapsed := time.Since(start)

	if left != 0 {
		t.Fatalf("left = %d, want 0", left)
	}
	if elapsed < 20*time.Millisecond || elapsed > 200*time.Millisecond {
		t.Fatalf("应在计数归零时返回（约 20ms），实际 %s", elapsed)
	}
	if len(m.recs) != 1 || m.recs[0].result != "ok" {
		t.Fatalf("metrics = %+v, want ok", m.recs)
	}
}

// TestDrainTimesOutAndProceeds：等到超时必须放行。
//
// 卡死在这里的后果比"少卖几笔"严重得多：闸门已经关了，编辑不做完，
// 这个锁单就一直 503。所以超时一定放行，并留下 timeout 信号。
func TestDrainTimesOutAndProceeds(t *testing.T) {
	store := &fakeBucketStore{inflight: map[int64]int64{9: 2}}
	m := &fakeDrainMetrics{}
	u := drainUsecase(store, m, 30*time.Millisecond, 5*time.Millisecond)

	start := time.Now()
	_, left := u.drainBuckets(context.Background(), []int64{9}, "reclaim")
	elapsed := time.Since(start)

	if left != 2 {
		t.Fatalf("left = %d, want 2（放行时把剩余数交给调用方打日志）", left)
	}
	if elapsed < 30*time.Millisecond {
		t.Fatalf("应当等满 drain_timeout（30ms），实际 %s", elapsed)
	}
	if len(m.recs) != 1 || m.recs[0].result != "timeout" {
		t.Fatalf("metrics = %+v, want timeout", m.recs)
	}
}

// TestDrainProceedsOnReadError：Redis 读不出来就不等了。
//
// 观测不到不等于不能做：这时退回"按时间"没有额外价值（时间判据本来就不可靠），
// 而卡住编辑是确定的可用性损失。
func TestDrainProceedsOnReadError(t *testing.T) {
	store := &fakeBucketStore{err: errors.New("redis down")}
	m := &fakeDrainMetrics{}
	u := drainUsecase(store, m, 500*time.Millisecond, 2*time.Millisecond)

	start := time.Now()
	_, left := u.drainBuckets(context.Background(), []int64{1}, "edit")
	if left != -1 {
		t.Fatalf("left = %d, want -1（不可判定）", left)
	}
	if time.Since(start) > 50*time.Millisecond {
		t.Fatalf("读失败不该重试到超时")
	}
	if len(m.recs) != 1 || m.recs[0].result != "error" {
		t.Fatalf("metrics = %+v, want error", m.recs)
	}
	if store.calls != 1 {
		t.Fatalf("读失败只该试一次，实际 %d 次", store.calls)
	}
}

// TestDrainSumsAcrossLockOrders：一个库存可能有两三个在途锁单（滚动换代），必须相加。
// 只看一个的后果是：旧的还在途就放行（超卖）。
func TestDrainSumsAcrossLockOrders(t *testing.T) {
	store := &fakeBucketStore{inflight: map[int64]int64{1: 0, 2: 1}}
	m := &fakeDrainMetrics{}
	u := drainUsecase(store, m, 20*time.Millisecond, 5*time.Millisecond)

	_, left := u.drainBuckets(context.Background(), []int64{1, 2}, "edit")
	if left != 1 {
		t.Fatalf("left = %d, want 1", left)
	}
}

// TestDrainNoBucketsIsNoop：纯 DB 路径（没配 Redis）不该有任何等待与指标。
func TestDrainNoBucketsIsNoop(t *testing.T) {
	m := &fakeDrainMetrics{}
	// buckets 留 nil 接口（不要塞 typed-nil）：这就是"没配 Redis"时 NewStore 的返回值，
	// 也正是 drainBuckets 必须最先判空的原因。
	u := &Usecase{drainMetrics: m, drainTimeout: time.Second, drainPoll: time.Second}

	d, left := u.drainBuckets(context.Background(), []int64{1}, "edit")
	if d != 0 || left != 0 || len(m.recs) != 0 {
		t.Fatalf("d = %s, left = %d, metrics = %+v; want 全空", d, left, m.recs)
	}
}

// TestStaleInflight：计数漂移的判定用"关桶时长"，不是"现在几点"。
func TestStaleInflight(t *testing.T) {
	quiet := 10 * time.Second
	if staleInflight(time.Time{}, quiet) {
		t.Fatal("还没关桶不可能是漂移")
	}
	if staleInflight(time.Now().Add(-time.Second), quiet) {
		t.Fatal("刚关 1 秒就判漂移，会把真的在途当垃圾收掉（超卖）")
	}
	if !staleInflight(time.Now().Add(-11*time.Second), quiet) {
		t.Fatal("关桶 11 秒还没排空，必须判漂移，否则这个锁单永远收不掉")
	}
}
