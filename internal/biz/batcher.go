package biz

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sort"
	"sync"
	"time"
)

// BatchWriter 把同一小段时间内的桶路径落账请求攒成一批，一次事务写库。
//
// 为什么值得做：桶路径每次扣减是一次 Redis + 一次 PG 事务。热点上 PG 是瓶颈，
// 而它的大部分开销是"事务数与 RTT"，不是行数。一次事务写 32 行单据 + 32 行明细，
// 比 32 次单行事务省一个数量级。
//
// 为什么可以合并：每个请求的幂等与账都在自己那一行里，批只是"写盘的方式"变了；
// 批内某条冲突（重放/参数不一致）只影响它自己，不连坐整批。
//
// 代价是"攒批才有的延迟"：**队列里还有别人在等**时才等一个 window（默认 3ms），
// 队列空就直接落账 —— 否则低并发下每笔请求白等 3ms，把吞吐钉死在一个与并发无关的值上
// （实测同一台 2 核机：batch=64/并发 5 只有 1031 QPS，batch=2 反而 1914；差的就是这 3ms）。
type BatchWriter struct {
	u       *Usecase
	size    int
	window  time.Duration
	timeout time.Duration
	// win / winMin / target 是自适应窗口的三个状态（见 run() 里的解释）：
	// 窗口从 winMin 起，按"上一批攒到了几行"反馈调节，天花板是配置的 window。
	win    time.Duration
	winMin time.Duration
	target int

	in chan *batchItem
	// bar 是"屏障"通道：塞进去一个 ack，run 循环会先把手里的批写完、
	// 把 in 里积压的条目也取干净，再关掉 ack。编辑库存/收口前必须用一次，
	// 否则"刚 Admit 完、还在批里排队"的那些条目会在我们结清之后才落账。
	bar  chan chan struct{}
	quit chan struct{}
	once sync.Once
	wg   sync.WaitGroup
}

type batchItem struct {
	cmd  BatchDeductCmd
	resp chan batchResp
}

type batchResp struct {
	res DeductResult
	err error
}

func newBatchWriter(u *Usecase, size int, window time.Duration) *BatchWriter {
	if size < 2 {
		size = 2
	}
	if window <= 0 {
		window = 3 * time.Millisecond
	}
	// target：一批"攒够多少行"才算没白等。它不是 size（size 是上限，可能配到 256，
	// 而实际并发只够攒 5 行）；16 是"提交成本 vs 延迟"的折中：25 行/批时提交已摊薄到 0.04 次/请求。
	target := 16
	if target > size {
		target = size
	}
	winMin := window / 16
	if winMin > 200*time.Microsecond || winMin <= 0 {
		winMin = 200 * time.Microsecond
	}
	b := &BatchWriter{
		u: u, size: size, window: window, timeout: 5 * time.Second,
		win: winMin, winMin: winMin, target: target,
		in: make(chan *batchItem, size*4), bar: make(chan chan struct{}), quit: make(chan struct{}),
	}
	b.wg.Add(1)
	go b.run()
	return b
}

// Submit 提交一条落账并等它所在批次的结果。
// 调用方 ctx 取消后可以走人：条目已经进批，仍会被写入（幂等键在，重试安全）。
func (b *BatchWriter) Submit(ctx context.Context, cmd BatchDeductCmd) (DeductResult, error) {
	it := &batchItem{cmd: cmd, resp: make(chan batchResp, 1)}
	select {
	case b.in <- it:
	case <-ctx.Done():
		return DeductResult{}, ctx.Err()
	case <-b.quit:
		return DeductResult{}, ErrRetryable
	}
	select {
	case r := <-it.resp:
		return r.res, r.err
	case <-ctx.Done():
		// 走到这里说明条目**已经进批**（run 循环取走了它，写盘一定会发生），
		// 只是我们没等到结果 —— 对调用方来说是"结局未知"。
		//
		// 两个事实都要留在错误链上：ErrUnknownOutcome 表示"可能已落账、同键重试安全"，
		// ctx.Err() 表示"是它先走的"。service 侧按 ctx 优先映射成 499/504（可重试的
		// 调用方/预算语义），日志与测试仍能用 errors.Is 认出"可能已落账"。
		return DeductResult{}, fmt.Errorf("%w: %w", ErrUnknownOutcome, ctx.Err())
	case <-b.quit:
		return DeductResult{}, ErrRetryable
	}
}

// Flush 等"此刻已经进批的条目"全部写完。语义是屏障，不是取消：
// 返回 nil 表示调用时刻之前提交的那些条目都已经有结论（写成功或写失败）。
func (b *BatchWriter) Flush(ctx context.Context) error {
	ack := make(chan struct{})
	select {
	case b.bar <- ack:
	case <-ctx.Done():
		return ctx.Err()
	case <-b.quit:
		return ErrRetryable
	}
	select {
	case <-ack:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	case <-b.quit:
		return ErrRetryable
	}
}

func (b *BatchWriter) Stop() {
	b.once.Do(func() {
		close(b.quit)
		b.wg.Wait()
	})
}

func (b *BatchWriter) run() {
	defer b.wg.Done()
	batch := make([]*batchItem, 0, b.size)
	timer := time.NewTimer(b.win)
	if !timer.Stop() {
		<-timer.C
	}
	for {
		select {
		case <-b.quit:
			b.flush(batch)
			return
		case ack := <-b.bar:
			// 屏障：先把积压的 in 取干净（不阻塞），再flush，最后才放行。
			for {
				select {
				case it := <-b.in:
					batch = append(batch, it)
					if len(batch) >= b.size {
						b.flush(batch)
						batch = batch[:0]
					}
					continue
				default:
				}
				break
			}
			b.flush(batch)
			batch = batch[:0]
			close(ack)
		case it := <-b.in:
			batch = append(batch, it)
			if len(batch) >= b.size {
				b.flush(batch)
				batch = batch[:0]
				continue
			}
			if len(batch) == 1 {
				// 队列里没有别人在等（串行调用）时，等一个窗口是纯损失：批攒不起来，
				// 只让这一笔白睡。这是"真空闲"的快路径 —— 注意并发 5 时它几乎不触发
				// （队列总是有货），真正的调节在下面的反馈里。
				//
				// len(b.in) 只是启发式快照（并发下随时会变），只决定"要不要等"，
				// 不影响正确性：早落账、晚落账都是同一批原子写。
				if len(b.in) == 0 {
					b.flush(batch)
					batch = batch[:0]
					continue
				}
				timer.Reset(b.win)
			}
		case <-timer.C:
			// 反馈调节窗口：目标是"一批攒到 target 行"。
			//
			// 攒到了 → 说明等待换来了合批，窗口可以再放大（上限是配置的 window）；
			// 攒不到 → 到达率撑不起这么大的窗口，每笔都在白等，窗口减半（下限 winMin）。
			//
			// 为什么必须这样：同一台 2 核机实测 batch=64/并发 5 = 1031 QPS，
			// 而 batch=2（逐笔提交）= 1914 —— 固定 3ms 窗口在低并发下把吞吐砍半，
			// 攒起来的批还只有 5 行。窗口跟着到达率走，两种并发才都能拿到好结果。
			n := len(batch)
			b.flush(batch)
			batch = batch[:0]
			if n >= b.target {
				if b.win *= 2; b.win > b.window {
					b.win = b.window
				}
			} else if b.win /= 2; b.win < b.winMin {
				b.win = b.winMin
			}
		}
	}
}

func (b *BatchWriter) flush(items []*batchItem) {
	if len(items) == 0 {
		return
	}
	cmds := make([]BatchDeductCmd, len(items))
	for i, it := range items {
		cmds[i] = it.cmd
	}
	// 写盘不能用某个调用方的 ctx：批里混着多个请求，任何一个取消都不该拖垮整批。
	ctx, cancel := context.WithTimeout(context.Background(), b.timeout)
	outs, err := b.u.deductBucketBatch(ctx, cmds)
	cancel()

	// 在途回收必须紧跟在"写盘已有结论"之后，且与成败无关：
	//   - INCR 是在 deduct.lua 里做的（只对 code=0 的条目），它代表"这笔已从桶里扣掉"；
	//   - 无论明细写成功还是被终态拒收，这笔都不会再"在途"了（后者是少卖，账面上回不来，
	//     但继续挂着只会让收口方永远等不到排空）。
	// 所以这里按锁单汇总、一条 DECRBY 减完，而不是一个条目一个往返。
	b.ackInflight(items)
	// 有账落下了 = 有新明细可结算：打个唤醒标记，别让它们等满退避上限（默认 30s）。
	// 一次 flush 一个标记，摊到整批上可以忽略。
	b.u.pokeSettle(context.Background())

	if err != nil {
		slog.Warn("batch ledger write failed", "err", err, "size", len(items))
	}
	for i, it := range items {
		if err != nil {
			it.resp <- batchResp{err: err}
			continue
		}
		o := outs[i]
		it.resp <- batchResp{err: o.Err, res: DeductResult{
			RequestNo: o.RequestNo, Quantity: o.Quantity, Remaining: o.Remaining,
			Path: PathRedisBucket, State: o.State, Replayed: o.Replayed,
		}}
	}
}

// ackInflight 把这些条目对应的在途计数减回去（按锁单汇总）。
//
// 用独立 ctx：批是后台攒出来的，这时调它来的请求可能早就超时走人了。
// 失败只打日志 —— 漏减的后果是收口方多等一段时间，TTL 会兜住；
// 反过来让落账流程为它失败，会把"已经扣掉的额度"变成"结果未知"，更糟。
func (b *BatchWriter) ackInflight(items []*batchItem) {
	if b.u.buckets == nil {
		return
	}
	counts := make(map[int64]int64, 2)
	for _, it := range items {
		if it.cmd.Counted {
			counts[it.cmd.LockOrderID]++
		}
	}
	if len(counts) == 0 {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	for id, n := range counts {
		if err := b.u.buckets.AckInflight(ctx, id, n); err != nil {
			slog.Warn("ack inflight failed", "err", err, "lock_order_id", id, "count", n)
		}
	}
}

// deductBucketBatch 一次事务落 N 条桶路径的账。整批原子，逐条给业务结论。
//
// 批内的"重放/冲突/终态拒绝"逐条返回，不连坐整批；整批只在 DB 层失败时回滚。
func (u *Usecase) deductBucketBatch(ctx context.Context, cmds []BatchDeductCmd) ([]BatchDeductOutcome, error) {
	out := make([]BatchDeductOutcome, len(cmds))
	if len(cmds) == 0 {
		return out, nil
	}
	err := u.tx.InTx(ctx, func(ctx context.Context) error {
		// ① 状态栅栏：FOR SHARE，堵死"读到 active、回收抢先提交、我们再落账"的窗口
		statuses := make(map[int64]Status, len(cmds))
		for _, id := range uniqueLockIDs(cmds) {
			st, err := u.ded.LockOrderStatusForShare(ctx, id)
			if err != nil {
				if errors.Is(err, ErrNotFound) {
					statuses[id] = StatusReclaimed // 单子没了：等同终态，挡掉
					continue
				}
				return err
			}
			statuses[id] = st
		}

		seen := make(map[batchKey]int, len(cmds))
		firstIdx := make(map[string]int, len(cmds))
		batch := make([]BatchDeductCmd, 0, len(cmds))
		batchIdx := make([]int, 0, len(cmds))

		for i, cmd := range cmds {
			if cmd.Quantity <= 0 {
				out[i].Err = Invalid("quantity", "扣减数量必须为正")
				continue
			}
			k := batchKey{cmd.RequestNo, cmd.LockOrderID}
			if prev, ok := seen[k]; ok {
				out[i] = BatchDeductOutcome{RequestNo: cmd.RequestNo, Quantity: cmd.Quantity,
					Remaining: cmds[prev].RemainingAfter, Path: PathRedisBucket, Replayed: true}
				continue
			}
			seen[k] = i
			if _, ok := firstIdx[cmd.RequestNo]; ok {
				// 同一 request-no 落到不同锁单：参数冲突
				out[i].Err = ErrDuplicateConflict
				continue
			}
			firstIdx[cmd.RequestNo] = i
			if st, ok := statuses[cmd.LockOrderID]; !ok || st == StatusReclaimed {
				out[i].Err = ErrBucketClosed
				continue
			}
			batch = append(batch, cmd)
			batchIdx = append(batchIdx, i)
		}
		if len(batch) == 0 {
			return nil
		}

		// ② 单据批量插入：RETURNING 只回真正新插进去的那些
		inserted, err := u.ded.InsertDeductionBatch(ctx, batch)
		if err != nil {
			return err
		}
		written := make(map[string]struct{}, len(inserted))
		for _, r := range inserted {
			written[r] = struct{}{}
		}

		// ③ 只给"确实新插进去"的写明细
		if len(written) > 0 {
			fresh := make([]BatchDeductCmd, 0, len(written))
			for _, cmd := range batch {
				if _, ok := written[cmd.RequestNo]; !ok {
					continue
				}
				fresh = append(fresh, cmd)
				idx := indexOfReq(batchIdx, batch, cmd.RequestNo)
				out[idx] = BatchDeductOutcome{RequestNo: cmd.RequestNo, Quantity: cmd.Quantity,
					Remaining: cmd.RemainingAfter, Path: PathRedisBucket, State: StateDeducted}
			}
			if err = u.ded.InsertDetailBatch(ctx, fresh); err != nil {
				return err
			}
		}

		// ④ 没插进去的 = 冲突条目，回读一次校验参数并回填上次固化的 remaining
		var missReq []string
		for _, cmd := range batch {
			if _, ok := written[cmd.RequestNo]; !ok {
				missReq = append(missReq, cmd.RequestNo)
			}
		}
		if len(missReq) == 0 {
			return nil
		}
		rows, err := u.ded.ReadDeductions(ctx, missReq)
		if err != nil {
			return err
		}
		existing := make(map[string]Deduction, len(rows))
		for _, r := range rows {
			existing[r.RequestNo] = r
		}
		for _, cmd := range batch {
			if _, ok := written[cmd.RequestNo]; ok {
				continue
			}
			idx := indexOfReq(batchIdx, batch, cmd.RequestNo)
			row, ok := existing[cmd.RequestNo]
			if !ok {
				out[idx].Err = ErrRetryable
				continue
			}
			if row.InventoryID != cmd.InventoryID || row.OrderNo != cmd.OrderNo ||
				row.Quantity != cmd.Quantity || row.LockOrderID != cmd.LockOrderID {
				out[idx].Err = ErrDuplicateConflict
				continue
			}
			if row.State == StateRolledBack {
				out[idx].Err = ErrInvalidState
				continue
			}
			out[idx] = BatchDeductOutcome{RequestNo: row.RequestNo, Quantity: row.Quantity,
				Remaining: row.RemainingAfter, Path: row.Path, State: row.State, Replayed: true}
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

type batchKey struct {
	RequestNo   string
	LockOrderID int64
}

// uniqueLockIDs 排序只为让 FOR SHARE 的行锁顺序稳定：
// 多个批次同时锁两个锁单时不至于成环。
func uniqueLockIDs(cmds []BatchDeductCmd) []int64 {
	seen := make(map[int64]struct{}, 4)
	ids := make([]int64, 0, 4)
	for _, c := range cmds {
		if _, ok := seen[c.LockOrderID]; ok {
			continue
		}
		seen[c.LockOrderID] = struct{}{}
		ids = append(ids, c.LockOrderID)
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	return ids
}

// indexOfReq 把"批里第几条"映射回"输入里的第几条"。
func indexOfReq(idx []int, batch []BatchDeductCmd, reqNo string) int {
	for j := range batch {
		if batch[j].RequestNo == reqNo {
			return idx[j]
		}
	}
	return 0
}
