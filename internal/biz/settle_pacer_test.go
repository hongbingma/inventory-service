package biz

import (
	"context"
	"testing"
	"time"
)

// TestSettlePacerDoublesUntilCapThenResets 钉住退避序列：
// 空转一轮翻一倍、到上限停住、一旦搬了账立刻回最小间隔。
func TestSettlePacerDoublesUntilCapThenResets(t *testing.T) {
	p := newSettlePacer(200*time.Millisecond, 30*time.Second)

	want := []time.Duration{
		400 * time.Millisecond,   // 空转 1
		800 * time.Millisecond,   // 2
		1600 * time.Millisecond,  // 3
		3200 * time.Millisecond,  // 4
		6400 * time.Millisecond,  // 5
		12800 * time.Millisecond, // 6
		25600 * time.Millisecond, // 7
		30 * time.Second,         // 8：51200 > 30000，封顶
		30 * time.Second,         // 9：到顶后保持不变
	}
	for i, w := range want {
		if got := p.next(true); got != w {
			t.Fatalf("第 %d 次空转后间隔 %v，期望 %v", i+1, got, w)
		}
	}
	if got := p.next(false); got != 200*time.Millisecond {
		t.Fatalf("搬了账应立即回到最小间隔，实际 %v", got)
	}
	// 回到最小间隔之后重新开始翻倍，而不是接着上次的位置
	if got := p.next(true); got != 400*time.Millisecond {
		t.Fatalf("重置后再空转应为 400ms，实际 %v", got)
	}
}

// TestSettlePacerDisabledWhenCapNotAboveMin：上限 <= 下限等于关退避（每轮都按最小间隔）。
// 这个形态有用：想回到"固定 200ms 心跳"只需把 settle_backoff_max 配成 0.2s。
func TestSettlePacerDisabledWhenCapNotAboveMin(t *testing.T) {
	for _, max := range []time.Duration{0, 100 * time.Millisecond, 200 * time.Millisecond} {
		p := newSettlePacer(200*time.Millisecond, max)
		for i := 0; i < 5; i++ {
			if got := p.next(true); got != 200*time.Millisecond {
				t.Fatalf("max=%v 时应恒为最小间隔，第 %d 次得到 %v", max, i+1, got)
			}
		}
	}
}

// TestSettlePacerDefaultsOnZero 兜住"配置里写了 0"或"没配"：最小间隔用默认值，
// 不能让 0 变成"每轮立刻重跑"（那是 CPU 100% 的形态）。
func TestSettlePacerDefaultsOnZero(t *testing.T) {
	p := newSettlePacer(0, 0)
	if p.min != defaultSettleInterval || p.cur != defaultSettleInterval {
		t.Fatalf("min/cur 应回落默认值，实际 min=%v cur=%v", p.min, p.cur)
	}
	if p.max != defaultSettleInterval {
		t.Fatalf("max 不该小于 min，实际 %v", p.max)
	}
}

// TestDriveSettleLoopBacksOffAndResets 用真 loop 钉住"序列"这一面：
// round 恒为空转时，onWait 收到的间隔必须单调不减、封顶在上限；
// 中间出现一次"有活"，间隔必须立刻回到最小。
//
// 这个用例不看时间、只看 onWait 的序列，所以机器快慢不影响结论：
// 真定时器只决定节奏，不决定序列。
func TestDriveSettleLoopBacksOffAndResets(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	const min, max = 2 * time.Millisecond, 8 * time.Millisecond
	p := newSettlePacer(min, max)

	var waits []time.Duration
	rounds := 0
	round := func(context.Context) settleRound {
		rounds++
		switch rounds {
		case 5: // 第 5 轮干成一件：这一刻间隔必须回落到最小
			return settleRound{Settled: 1, Delta: 1}
		case 12:
			cancel() // 跑够就收工
		}
		return settleRound{Read: 3} // 取到候选但没搬账 = 空转
	}

	// 最后一个 nil 是 poke：本测试只钉退避序列，不关心唤醒（见 nudge_test.go）。
	driveSettleLoop(ctx, p, round, func(d time.Duration) { waits = append(waits, d) }, nil)

	if len(waits) < 8 {
		t.Fatalf("onWait 只被调了 %d 次，序列太短", len(waits))
	}
	if waits[0] != min {
		t.Fatalf("首轮应是最小间隔，实际 %v", waits[0])
	}
	// waits[0] 是首轮之前的等待；waits[i] 是"第 i 轮跑完之后决定的等待"。
	// 第 1~4 轮都空转：2 → 4 → 8（封顶）→ 顶住。
	for i, want := range []time.Duration{2 * min, max, max, max} {
		if waits[i+1] != want {
			t.Fatalf("第 %d 个间隔 %v，期望 %v", i+1, waits[i+1], want)
		}
	}
	if got := waits[5]; got != min { // 第 5 轮搬了账 → 下一轮立刻回到最小
		t.Fatalf("搬账后下一轮间隔应回 %v，实际 %v", min, got)
	}
	for _, w := range waits {
		if w > max || w < min {
			t.Fatalf("间隔 %v 越界 [%v, %v]", w, min, max)
		}
	}
}

// TestSettleRoundIdleOnlyWhenNothingHappened：busy/failed 也算"有东西在动"，
// 不能因为它们把间隔拉到 30s —— 那会把"抢锁严重"和"结算出错"藏进最长的等待里。
func TestSettleRoundIdleOnlyWhenNothingHappened(t *testing.T) {
	cases := []struct {
		name  string
		round settleRound
		idle  bool
	}{
		{"什么都没取到", settleRound{}, true},
		{"取到候选但没搬账", settleRound{Read: 5}, true},
		{"搬了账", settleRound{Read: 5, Settled: 1, Delta: 3}, false},
		{"被抢锁", settleRound{Read: 5, Busy: 1}, false},
		{"出错", settleRound{Read: 5, Failed: 1}, false},
	}
	for _, c := range cases {
		if got := c.round.idle(); got != c.idle {
			t.Fatalf("%s: idle=%v，期望 %v", c.name, got, c.idle)
		}
	}
}
