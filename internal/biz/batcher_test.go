package biz

import (
	"context"
	"errors"
	"testing"
	"time"
)

// 调用方在"条目已进批、还没拿到结果"时取消：错误链上必须同时留下两个事实。
//
//   - ErrUnknownOutcome：条目已经进批，写盘一定会发生，同键重试是安全的；
//   - context.Canceled：是调用方先走的，不是服务端算错了。
//
// 少了后者，service 会把它映射成 500 INTERNAL（压测收尾时成片假 500 的来源）。
func TestBatchSubmitCancelKeepsBothFacts(t *testing.T) {
	// 用"事务卡住"来稳定构造"条目已进批、flush 正在写、结果还没回来"这一刻。
	// 旧写法是"window 拉到 10s 所以不会 flush"，自适应窗口上线后这个前提就不成立了
	// （队列空时单笔会立刻落账），而且那种写法本来就在赌调度时序。
	gate := make(chan struct{})
	b := newBatchWriter(&Usecase{tx: blockTx{gate: gate}}, 8, 10*time.Second)
	defer b.Stop() // LIFO：先放行事务，Stop 才不会卡在 flush 上
	defer close(gate)

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		_, err := b.Submit(ctx, BatchDeductCmd{})
		done <- err
	}()

	// 入批是同步完成的（b.in 有缓冲）；此刻 flush 已开始并卡在事务里。
	time.Sleep(20 * time.Millisecond)
	cancel()

	select {
	case err := <-done:
		if !errors.Is(err, ErrUnknownOutcome) {
			t.Fatalf("err 未标记结局未知: %v", err)
		}
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("err 未保留取消事实: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Submit 没有在取消后返回")
	}
}

// blockTx 让事务一直卡在 gate 上，直到测试关掉它 —— 用来稳定复现"写盘进行中"。
type blockTx struct{ gate chan struct{} }

func (t blockTx) InTx(_ context.Context, fn func(context.Context) error) error {
	<-t.gate
	_ = fn
	return nil
}

func (t blockTx) InSavepoint(_ context.Context, fn func(context.Context) error) error {
	<-t.gate
	_ = fn
	return nil
}

// errTx 是 Transaction 的桩：开事务即失败，用来把 batch 的 flush 变成"整批失败"，
// 这样测试可以只关注 Submit 的取消语义，不需要真库。
type errTx struct{}

func (errTx) InTx(context.Context, func(context.Context) error) error {
	return errors.New("test: tx unavailable")
}

func (errTx) InSavepoint(context.Context, func(context.Context) error) error {
	return errors.New("test: tx unavailable")
}

// TestBatchWriterNoWaitWhenIdle 钉住"低并发不等窗口"。
//
// 背景（实测，别删）：同一台 2 核机上 batch=64/并发 5 只有 1031 QPS，而 batch=2（等于逐笔）
// 有 1914 —— 批攒不起来时，那个 window 就是每笔请求白睡 3ms。
// 所以队列里没有别人在等时必须立刻落账；这条一旦回退，低并发吞吐会立刻掉一半。
func TestBatchWriterNoWaitWhenIdle(t *testing.T) {
	b := newBatchWriter(&Usecase{tx: errTx{}}, 64, 40*time.Millisecond)
	defer b.Stop()

	start := time.Now()
	// 串行提交：没有并发，队列里不会有第二笔。
	_, err := b.Submit(context.Background(), BatchDeductCmd{})
	elapsed := time.Since(start)

	if err == nil {
		t.Fatal("桩事务应该报错，这里只关心耗时")
	}
	if elapsed > 20*time.Millisecond {
		t.Fatalf("串行提交等了 %v（window=40ms）：说明又在白等窗口，低并发吞吐会腰斩", elapsed)
	}
}
