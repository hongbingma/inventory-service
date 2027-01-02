package biz

// 结算唤醒（nudge）的等待语义。
//
// 要钉住的不是"醒得有多快"，而是三件容易写错的事：
// 没退避时不该轮询（否则会把 settle_interval 这条最小间隔悄悄改掉）、
// 退避时能被叫醒、以及没人叫醒时一定要等满（不能变成忙等）。

import (
	"context"
	"testing"
	"time"
)

// TestWaitSettleDoesNotPollBeforeBackoff：还没退避时，poke 一次都不该被调用。
//
// 这条是"最小间隔"的守卫：如果在 settle_interval 内部也去问 Redis，
// 等于把 200ms 的节奏变成 100ms，而且每次多一次往返。
func TestWaitSettleDoesNotPollBeforeBackoff(t *testing.T) {
	calls := 0
	poke := func(context.Context) bool { calls++; return true }

	start := time.Now()
	woke := waitSettle(context.Background(), 150*time.Millisecond, false, poke)
	elapsed := time.Since(start)

	if woke {
		t.Fatal("没退避时不该被唤醒")
	}
	if calls != 0 {
		t.Fatalf("没退避时不该轮询，poke 被调了 %d 次", calls)
	}
	if elapsed < 140*time.Millisecond {
		t.Fatalf("应当等满 150ms，实际 %s", elapsed)
	}
}

// TestWaitSettleWakesEarlyWhenPoked：退避中被叫醒，要立刻返回 true。
func TestWaitSettleWakesEarlyWhenPoked(t *testing.T) {
	poke := func(context.Context) bool { return true }

	start := time.Now()
	woke := waitSettle(context.Background(), 5*time.Second, true, poke)
	elapsed := time.Since(start)

	if !woke {
		t.Fatal("退避中被打标记应当立刻醒")
	}
	// 一个 nudgePoll 就是唤醒的滞后上界。
	if elapsed > 3*nudgePoll {
		t.Fatalf("唤醒滞后 %s，超过 3×nudgePoll(%s)", elapsed, nudgePoll)
	}
}

// TestWaitSettleTimesOutWithoutPoke：没人叫醒就必须等满，不能空转。
func TestWaitSettleTimesOutWithoutPoke(t *testing.T) {
	calls := 0
	poke := func(context.Context) bool { calls++; return false }

	start := time.Now()
	woke := waitSettle(context.Background(), 250*time.Millisecond, true, poke)
	elapsed := time.Since(start)

	if woke {
		t.Fatal("没有人打标记时不该返回 true")
	}
	if elapsed < 240*time.Millisecond {
		t.Fatalf("应当等满 250ms，实际 %s", elapsed)
	}
	// 250ms / 100ms 的切片：2~3 次，绝不能是"每次醒来都问一遍"的量级。
	if calls < 2 || calls > 4 {
		t.Fatalf("轮询次数 %d 不合理（预期 2~4 次）", calls)
	}
}

// TestWaitSettleHonorsCancel：取消要比唤醒和超时都优先。
func TestWaitSettleHonorsCancel(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	go func() { time.Sleep(50 * time.Millisecond); cancel() }()

	start := time.Now()
	woke := waitSettle(ctx, 5*time.Second, true, func(context.Context) bool { return false })
	if woke {
		t.Fatal("取消不该被当成唤醒")
	}
	if time.Since(start) > time.Second {
		t.Fatal("取消后应当立刻返回")
	}
}
