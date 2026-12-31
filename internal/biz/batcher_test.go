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
	// window 拉到 10s：批不会被 flush，条目会一直停在"已进批、等结果"的状态。
	// tx 用一个直连报错的桩：Stop 时 run 会 flush 一次，有它就不会碰 nil 仓储。
	b := newBatchWriter(&Usecase{tx: errTx{}}, 8, 10*time.Second)
	defer b.Stop()

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		_, err := b.Submit(ctx, BatchDeductCmd{})
		done <- err
	}()

	// 让它先完成入批（b.in 有缓冲，入批是同步完成的），再取消。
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

// errTx 是 Transaction 的桩：开事务即失败，用来把 batch 的 flush 变成"整批失败"，
// 这样测试可以只关注 Submit 的取消语义，不需要真库。
type errTx struct{}

func (errTx) InTx(context.Context, func(context.Context) error) error {
	return errors.New("test: tx unavailable")
}

func (errTx) InSavepoint(context.Context, func(context.Context) error) error {
	return errors.New("test: tx unavailable")
}
