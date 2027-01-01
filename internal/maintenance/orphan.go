// 孤儿键巡检（控制面任务）：按 lock_order 的真实状态，回收"Drop 没删干净"的 Redis 键族。
//
// 为什么需要它：桶键原本永久驻留，而所有 Drop 调用点失败时都只 WARN 一句就继续
// （回收循环、编辑库存、交接、收拢回落、运维强制动作共 6 处）。也就是说
// "键活得比锁单久"这件事在代码里没有兜底 —— 一个删失败的家族会一直躺在 Redis 里。
// 现在有两层：TTL 当安全网（key_ttl 滑动过期），巡检当止损（终态立即清）。
//
// 三条设计纪律，和分区 janitor 一致：
//
//  1. **以 DB 为准**：Redis 里哪些键不该存在，只能由 lock_order 的状态判断，
//     不能靠"键有多老"来猜 —— 老键可能是热点锁单。
//  2. **单实例**：多副本同时 SCAN+DEL 会互相做无用功（而且 DEL 是幂等的，
//     所以危害不大，但白烧 Redis）。用事务级 advisory lock 选主，拿不到就跳过这轮。
//  3. **有界**：每轮最多处理 cfg.Batch 个键族。巡检是后台任务，不该为了"扫干净"
//     长时间占住游标和 Redis CPU —— 扫不完下一轮继续，反正 TTL 也在兜。
package maintenance

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"
)

// 锁单状态的终态判定：只有 reclaimed(2) 才是"这一族键 pure 垃圾"。
// closed(0) 仍可能在等静默期结算，active(1) 正在服务，两者都必须留着。
const statusReclaimed int16 = 2

// OrphanConfig 是巡检参数，由 conf.App.Bucket.Orphan 映射进来。
type OrphanConfig struct {
	Interval time.Duration // 巡检间隔，默认 1h
	Batch    int           // 每轮最多处理的键族数，默认 200
}

func (c OrphanConfig) withDefaults() OrphanConfig {
	if c.Interval <= 0 {
		c.Interval = time.Hour
	}
	if c.Batch <= 0 {
		c.Batch = 200
	}
	return c
}

// ScanFunc 扫一段 keyspace，返回其中的锁单 id 与下一个游标（data/bucket 提供）。
type ScanFunc func(ctx context.Context, cursor uint64, count int64) ([]int64, uint64, error)

// DropFunc 删掉一个锁单的全部键（含幂等标记）。
type DropFunc func(ctx context.Context, lockOrderID int64) error

// OrphanReport 是一轮巡检的结果，给日志与测试用。
type OrphanReport struct {
	Busy     bool    // 没拿到 advisory lock，本轮跳过
	Families int     // 本轮看到的不同键族数
	Dropped  []int64 // 已删除的键族
	Kept     int     // 活着（0/1）而保留的键族数
	Issues   []string
}

// Reaper 是孤儿键巡检执行器。
type Reaper struct {
	pool *pgxpool.Pool
	scan ScanFunc
	drop DropFunc
	cfg  OrphanConfig
	log  *slog.Logger

	// lookupOverride 是测试缝：状态查询需要真库，而"该删谁"的判断逻辑不需要。
	// 生产路径永远走 pool；测试注入一个假状态表，就能在 make test 里跑完整个判断。
	lookupOverride func(ctx context.Context, ids []int64) (map[int64]struct{}, error)

	orphans prometheus.Gauge
	dropped *prometheus.CounterVec
}

// NewReaper 构造巡检器。reg 为 nil 时不注册指标（单测方便）。
func NewReaper(pool *pgxpool.Pool, scan ScanFunc, drop DropFunc, cfg OrphanConfig, log *slog.Logger, reg *prometheus.Registry) *Reaper {
	if log == nil {
		log = slog.Default()
	}
	// advisory lock 用固定字符串哈希（不是数字序号）：与分区 janitor 的键空间分开，
	// 两者互不阻塞。
	r := &Reaper{
		pool: pool, scan: scan, drop: drop,
		cfg: cfg.withDefaults(), log: log,
	}
	if reg != nil {
		r.orphans = prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "inventory_redis_orphan_families",
			Help: "上一轮巡检发现的孤儿键族数量（锁单已终态或已不存在）。",
		})
		r.dropped = prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "inventory_redis_orphan_dropped_total",
			Help: "已回收的孤儿键族数量，按结果分组。",
		}, []string{"result"})
		reg.MustRegister(r.orphans, r.dropped)
	}
	return r
}

// Start 先立即跑一轮，再按间隔巡检。返回的 stop 会等当前这轮结束。
func (r *Reaper) Start(ctx context.Context) func() {
	ctx, cancel := context.WithCancel(ctx)
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		r.runOnce(ctx)
		t := time.NewTicker(r.cfg.Interval)
		defer t.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-t.C:
				r.runOnce(ctx)
			}
		}
	}()
	return func() {
		cancel()
		wg.Wait()
	}
}

func (r *Reaper) runOnce(ctx context.Context) {
	started := time.Now()
	rep, err := r.Reap(ctx)
	if err != nil {
		if errors.Is(err, context.Canceled) {
			return
		}
		r.log.Warn("redis orphan reaper failed", "err", err)
		return
	}
	if rep.Busy {
		r.log.Debug("redis orphan reaper skipped: another instance holds the lock")
		return
	}
	if rep.Families == 0 {
		return
	}
	args := []any{
		"families", rep.Families, "kept", rep.Kept, "dropped", len(rep.Dropped),
		"elapsed_ms", time.Since(started).Milliseconds(),
	}
	if len(rep.Dropped) > 0 {
		args = append(args, "dropped_ids", rep.Dropped)
	}
	r.log.Info("redis orphan reaper done", args...)
	for _, issue := range rep.Issues {
		r.log.Warn("redis orphan reap issue", "detail", issue)
	}
}

// Reap 做一轮有界巡检：SCAN 一段 keyspace → 查状态 → 删终态/不存在的键族。
//
// 全程在一个事务里持 advisory lock：提交即释放，进程崩了也不会留死锁。
// 状态查询走独立连接（不在这个事务里）是有意的 —— 只要锁还在，读哪个快照都不影响
// "删不删"的判断：最多把刚被回收的家族留到下一轮。
func (r *Reaper) Reap(ctx context.Context) (OrphanReport, error) {
	var rep OrphanReport
	ctx, cancel := context.WithTimeout(ctx, 120*time.Second)
	defer cancel()

	tx, err := r.pool.Begin(ctx)
	if err != nil {
		return rep, fmt.Errorf("begin: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	var got bool
	if err := tx.QueryRow(ctx,
		"select pg_try_advisory_xact_lock(hashtext($1))", "inventory_redis_orphan").Scan(&got); err != nil {
		return rep, fmt.Errorf("advisory lock: %w", err)
	}
	if !got {
		rep.Busy = true
		return rep, nil
	}

	rep, err = r.reapLocked(ctx)
	if err != nil {
		return rep, err
	}
	if err := tx.Commit(ctx); err != nil {
		return rep, fmt.Errorf("commit: %w", err)
	}
	return rep, nil
}

// reapLocked 是持锁之后的实际工作：有界扫描 + 分类删除。
// 与 Reap 分开是为了让判断逻辑可以不连库就被测到。
func (r *Reaper) reapLocked(ctx context.Context) (OrphanReport, error) {
	var rep OrphanReport

	// 本轮已处理的家族：SCAN 是弱一致遍历，同一个键可能被返回多次，
	// 不去重会对同一个家族重复 DEL / 重复计数。
	seen := make(map[int64]struct{}, r.cfg.Batch)
	var cursor uint64
	for len(seen) < r.cfg.Batch {
		ids, next, err := r.scan(ctx, cursor, int64(r.cfg.Batch))
		if err != nil {
			rep.Issues = append(rep.Issues, "scan: "+err.Error())
			break
		}
		if len(ids) > 0 {
			fresh := make([]int64, 0, len(ids))
			for _, id := range ids {
				if _, dup := seen[id]; dup {
					continue
				}
				seen[id] = struct{}{}
				fresh = append(fresh, id)
			}
			if len(fresh) > 0 {
				if err := r.classify(ctx, fresh, &rep); err != nil {
					rep.Issues = append(rep.Issues, "lookup: "+err.Error())
					break
				}
			}
		}
		if next == 0 || len(seen) >= r.cfg.Batch {
			break
		}
		cursor = next
	}

	rep.Families = len(seen)
	if r.orphans != nil {
		r.orphans.Set(float64(len(rep.Dropped)))
	}
	return rep, nil
}

// classify 把一批家族分成"活着"与"该删"，并逐个删除。
func (r *Reaper) classify(ctx context.Context, ids []int64, rep *OrphanReport) error {
	alive, err := r.lookupStatuses(ctx, ids)
	if err != nil {
		return err
	}
	for _, id := range ids {
		if _, ok := alive[id]; ok {
			rep.Kept++
			continue
		}
		// 不存在，或存在但已是终态（reclaimed）
		if err := r.drop(ctx, id); err != nil {
			rep.Issues = append(rep.Issues, fmt.Sprintf("drop %d: %v", id, err))
			if r.dropped != nil {
				r.dropped.WithLabelValues("error").Inc()
			}
			continue
		}
		rep.Dropped = append(rep.Dropped, id)
		if r.dropped != nil {
			r.dropped.WithLabelValues("ok").Inc()
		}
	}
	return nil
}

// lookupStatuses 返回"仍要保留"的 id 集合（状态 0 或 1）。
func (r *Reaper) lookupStatuses(ctx context.Context, ids []int64) (map[int64]struct{}, error) {
	if r.lookupOverride != nil {
		return r.lookupOverride(ctx, ids)
	}
	rows, err := r.pool.Query(ctx,
		`select lock_order_id, status from lock_order where lock_order_id = any($1::bigint[])`, ids)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	out := make(map[int64]struct{}, len(ids))
	for rows.Next() {
		var id int64
		var st int16
		if err := rows.Scan(&id, &st); err != nil {
			return nil, err
		}
		if st != statusReclaimed {
			out[id] = struct{}{}
		}
	}
	return out, rows.Err()
}
