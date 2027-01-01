package biz

import (
	"context"
	"errors"
	"testing"
	"time"
)

// fakeSettleDB 用两个闭包模拟"按游标取一批"的仓储语义：
// 只有 id > after 的行才会被返回，最多 limit 条，升序。
// 这样测的是 settleBatch 的轮转逻辑本身，不必伪造整个 LockOrderRepo。
type fakeSettleDB struct {
	ids     []int64
	visited []int64 // 实际被结算过的 id，按调用顺序
	errs    map[int64]error
}

func (f *fakeSettleDB) list(_ context.Context, after int64, limit int32) ([]int64, error) {
	out := make([]int64, 0, limit)
	for _, id := range f.ids {
		if id <= after {
			continue
		}
		out = append(out, id)
		if int32(len(out)) == limit {
			break
		}
	}
	return out, nil
}

func (f *fakeSettleDB) settle(_ context.Context, id int64) (SettleResult, error) {
	f.visited = append(f.visited, id)
	if err := f.errs[id]; err != nil {
		return SettleResult{}, err
	}
	return SettleResult{LockOrderID: id, Delta: 1}, nil
}

// run 连跑 rounds 轮，返回每一轮的统计。
func (f *fakeSettleDB) run(sw *settleSweep, batch int32, budget time.Duration, rounds int) []settleRound {
	out := make([]settleRound, 0, rounds)
	for i := 0; i < rounds; i++ {
		out = append(out, settleBatch(context.Background(), sw, batch, budget,
			f.list, f.settle))
	}
	return out
}

func seq(from, to int64) []int64 {
	out := make([]int64, 0, to-from+1)
	for i := from; i <= to; i++ {
		out = append(out, i)
	}
	return out
}

func assertAllVisitedOnce(t *testing.T, want, got []int64) {
	t.Helper()
	seen := make(map[int64]int, len(got))
	for _, id := range got {
		seen[id]++
	}
	if len(seen) != len(want) {
		t.Fatalf("覆盖了 %d 个锁单，期望 %d", len(seen), len(want))
	}
	for _, id := range want {
		if seen[id] != 1 {
			t.Fatalf("id=%d 被结算了 %d 次，期望恰好 1 次", id, seen[id])
		}
	}
}

// TestSettleSweepCoversEveryOrderWithinOneCycle 是这次改动的核心断言。
// 250 个活跃锁单、每轮 50 个：不带游标时第 51 个起永远轮不到；
// 带游标时 5 轮走完、第 6 轮回绕。这条测试就是"不再饿死"的证明。
func TestSettleSweepCoversEveryOrderWithinOneCycle(t *testing.T) {
	const (
		active = 250
		batch  = 50
	)
	f := &fakeSettleDB{ids: seq(1, active)}
	var sw settleSweep

	rounds := f.run(&sw, batch, time.Second, 6)

	assertAllVisitedOnce(t, f.ids, f.visited)

	// 前 5 轮各取满 50 个，都不是"走到末尾"——末尾要等到第 6 轮取空才知道。
	for i := 0; i < 5; i++ {
		if rounds[i].Wrapped {
			t.Fatalf("第 %d 轮不该回绕：取满 %d 条说明后面可能还有", i+1, batch)
		}
		if rounds[i].Read != batch {
			t.Fatalf("第 %d 轮取到 %d 条，期望 %d", i+1, rounds[i].Read, batch)
		}
	}
	if !rounds[5].Wrapped {
		t.Fatal("第 6 轮取空后必须回绕，否则游标停在表尾再也不回头")
	}
	if rounds[5].Cycle <= 0 {
		t.Fatal("走完一圈必须记下这一圈的耗时（它是单条锁单延迟的上界）")
	}
	if sw.next != 0 {
		t.Fatalf("回绕后游标应归零，实际 %d", sw.next)
	}
}

// TestSettleSweepWrapsAtBatchBoundary 钉住一个容易写错的边界：
// 活跃集末尾恰好是一个满批时，本轮不能判"到末尾"（因为还可能有一条不满足条件的行
// 之外还有更多），只有下一轮取空才知道。多回绕一次无害，少回绕一次就永久停在表尾。
func TestSettleSweepWrapsAtBatchBoundary(t *testing.T) {
	f := &fakeSettleDB{ids: seq(1, 100)} // 恰好两个满批
	var sw settleSweep

	rounds := f.run(&sw, 50, time.Second, 3)

	if rounds[0].Wrapped || rounds[1].Wrapped {
		t.Fatal("满批不能判回绕")
	}
	if !rounds[2].Wrapped {
		t.Fatal("取空后必须回绕")
	}
	assertAllVisitedOnce(t, f.ids, f.visited)
}

// TestSettleSweepAdvancesPastFailingOrders 是"游标必须前进"的反面案例：
// 若某个锁单必然失败就不推进游标，它会把整圈卡死 —— 那正是这次要消灭的问题。
func TestSettleSweepAdvancesPastFailingOrders(t *testing.T) {
	f := &fakeSettleDB{ids: seq(1, 30), errs: map[int64]error{}}
	for _, id := range f.ids {
		f.errs[id] = errors.New("boom")
	}
	var sw settleSweep

	rounds := f.run(&sw, 10, time.Second, 4)

	if rounds[0].Failed != 10 {
		t.Fatalf("本轮失败数 %d，期望 10", rounds[0].Failed)
	}
	if rounds[0].Settled != 0 {
		t.Fatal("全失败的一轮不该计成功")
	}
	if !rounds[3].Wrapped {
		t.Fatal("失败也要推进游标，否则整圈卡在第一个失败的单上")
	}
	assertAllVisitedOnce(t, f.ids, f.visited)
}

// TestSettleSweepBusyIsNotFailure 钉住 ErrBusy 的分类：多 pod 抢同一个单是正常现象，
// 不能让它进 failed 指标（否则告警会被正常争用打爆）。
func TestSettleSweepBusyIsNotFailure(t *testing.T) {
	f := &fakeSettleDB{ids: seq(1, 5), errs: map[int64]error{3: ErrBusy}}
	var sw settleSweep

	r := settleBatch(context.Background(), &sw, 10, time.Second, f.list, f.settle)

	if r.Busy != 1 || r.Failed != 0 {
		t.Fatalf("busy=%d failed=%d，期望 busy=1 failed=0", r.Busy, r.Failed)
	}
	if r.Settled != 4 || r.Delta != 4 {
		t.Fatalf("settled=%d delta=%d，期望 4/4", r.Settled, r.Delta)
	}
}

// TestSettleSweepRoundBudgetStopsWithoutLosingProgress：单轮预算到点就收工，
// 但游标必须停在"已处理的那一个"上，且此时**不能**回绕 —— 否则没处理完的候选
// 要白等一整圈。用 0 预算把行为压成"每轮只处理一个"，最容易看出推进是否正确。
func TestSettleSweepRoundBudgetStopsWithoutLosingProgress(t *testing.T) {
	f := &fakeSettleDB{ids: seq(1, 120)}
	var sw settleSweep

	first := settleBatch(context.Background(), &sw, 50, 0, f.list, f.settle)
	if first.Settled != 1 {
		t.Fatalf("0 预算每轮只该处理 1 个，实际 %d", first.Settled)
	}
	if first.Wrapped {
		t.Fatal("预算收工时即使这批没取满也不能回绕")
	}
	if sw.next != 1 {
		t.Fatalf("游标应停在已处理的那个 id 上，实际 %d", sw.next)
	}

	// 继续跑：0 预算退化成"每轮一个"。剩下 119 个锁单在 119 轮内全部轮到，
	// 且最后一轮取到的是 1 条（< 50）—— 这一批吃完了就要回绕，与预算无关。
	rest := f.run(&sw, 50, 0, 119)
	assertAllVisitedOnce(t, f.ids, f.visited)
	if !rest[118].Wrapped {
		t.Fatal("吃完活跃集尾部后应回绕")
	}
	if sw.next != 0 {
		t.Fatalf("回绕后游标应归零，实际 %d", sw.next)
	}
}

// TestSettleSweepIdleCycleIsNotRecorded：没有活跃锁单时每 200ms 空跑一次，
// 若也记 cycle 样本，cycle_seconds 的 p50 会被压成接近 0，指标彻底失去意义。
func TestSettleSweepIdleCycleIsNotRecorded(t *testing.T) {
	f := &fakeSettleDB{}
	var sw settleSweep

	rounds := f.run(&sw, 50, time.Second, 3)

	for i, r := range rounds {
		if !r.Wrapped {
			t.Fatalf("第 %d 轮取空应判回绕（游标归零）", i+1)
		}
		if r.Cycle != 0 {
			t.Fatalf("第 %d 轮空转不该记 cycle，实际 %v", i+1, r.Cycle)
		}
		if r.Read != 0 {
			t.Fatalf("第 %d 轮不该取到候选", i+1)
		}
	}
	if len(f.visited) != 0 {
		t.Fatal("没有活跃锁单时不该尝试结算")
	}
}

// TestSettleSweepBatchOverLimitIsClamped：limit 由 data 层夹到 500，
// 这里钉住"夹取不会让 len(ids) < batch 的判定失真"——否则永远判不成回绕。
func TestSettleSweepSurvivesHugeBatch(t *testing.T) {
	f := &fakeSettleDB{ids: seq(1, 3)}
	var sw settleSweep

	r := settleBatch(context.Background(), &sw, 500, time.Second, f.list, f.settle)

	if !r.Wrapped {
		t.Fatal("取到 3 条（< 500）应判回绕")
	}
	if r.Settled != 3 {
		t.Fatalf("应结算 3 个，实际 %d", r.Settled)
	}
}
