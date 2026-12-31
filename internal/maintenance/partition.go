// Package maintenance 放"控制面"任务：它们不参与请求路径，只做周期性收敛。
//
// 第一个成员是分区滚动（Janitor）。设计上的三条纪律：
//
//  1. **声明式**：不写"每月执行一次"的脚本，而是每轮对比"应有的分区集合"与
//     "实际的分区集合"，只补差额。跑多少次、什么时候跑，结果都一样（幂等）。
//  2. **单实例**：多副本同时建分区会互相撞 DDL 锁。用事务级 advisory lock 选主，
//     拿不到就直接跳过这一轮——比"抢锁重试"简单，也不会堆积等待。
//  3. **失败不放大**：每个 DDL 套 SAVEPOINT，一张失败不影响其它张；
//     失败原因进日志与指标，下一轮自动重来。分区表上没有"需要回滚整个批次"的语义。
package maintenance

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"regexp"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"
)

// Config 是 janitor 的运行参数，由 conf.App.Partition 映射进来。
type Config struct {
	Schema   string
	Table    string
	Ahead    int
	Retain   int
	Interval time.Duration
}

func (c Config) withDefaults() Config {
	if c.Schema == "" {
		c.Schema = "public"
	}
	if c.Table == "" {
		c.Table = "inventory_deduction_detail"
	}
	if c.Ahead <= 0 {
		c.Ahead = 3
	}
	// retain <= 0 表示"不做归档"：默认值只在配置缺省时给，显式 0 视为关闭由调用方裁掉。
	if c.Interval <= 0 {
		c.Interval = time.Hour
	}
	return c
}

// Range 是一个分区的时间范围。Name 不含 schema。
type Range struct {
	Name string
	From time.Time
	To   time.Time
}

// Report 是一轮巡检的结果，给日志与测试用。
type Report struct {
	Busy       bool     // 没拿到 advisory lock，本轮跳过
	Existing   int      // 已存在的月分区数（不含 default）
	Created    []string // 本轮新建
	Detached   []string // 本轮摘除（归档）
	DefaultHit bool     // 兜底分区里**有数据**：说明 janitor 曾失效，必须人工处理
	Issues     []string // 单条 DDL 的失败原因
}

// Janitor 是分区滚动执行器。
type Janitor struct {
	pool *pgxpool.Pool
	cfg  Config
	log  *slog.Logger

	// now 可注入：测试要把"当前时间"钉在月末/跨年这些边界上。
	now func() time.Time

	partitions prometheus.Gauge
	defaultHit prometheus.Gauge
	ddl        *prometheus.CounterVec
}

// New 构造 janitor。reg 为 nil 时不注册指标（单测方便）。
func New(pool *pgxpool.Pool, cfg Config, log *slog.Logger, reg *prometheus.Registry) *Janitor {
	if log == nil {
		log = slog.Default()
	}
	j := &Janitor{pool: pool, cfg: cfg.withDefaults(), log: log, now: time.Now}
	if reg != nil {
		j.partitions = prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "inventory_partition_month_count",
			Help: "明细表的月分区数量（不含 default 分区）。",
		})
		j.defaultHit = prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "inventory_partition_default_rows",
			Help: "兜底分区是否有数据：1 表示有（janitor 曾失效），0 表示干净。",
		})
		j.ddl = prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "inventory_partition_ddl_total",
			Help: "分区 DDL 次数，按动作与结果分组。",
		}, []string{"action", "result"})
		reg.MustRegister(j.partitions, j.defaultHit, j.ddl)
	}
	return j
}

// Start 先立即跑一轮，再按间隔巡检。返回的 stop 会等当前这轮结束。
func (j *Janitor) Start(ctx context.Context) func() {
	ctx, cancel := context.WithCancel(ctx)
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		j.runOnce(ctx)
		t := time.NewTicker(j.cfg.Interval)
		defer t.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-t.C:
				j.runOnce(ctx)
			}
		}
	}()
	return func() {
		cancel()
		wg.Wait()
	}
}

func (j *Janitor) runOnce(ctx context.Context) {
	started := time.Now()
	rep, err := j.Ensure(ctx)
	if err != nil {
		if errors.Is(err, context.Canceled) {
			return
		}
		j.log.Warn("partition janitor failed", "err", err)
		return
	}
	if rep.Busy {
		j.log.Debug("partition janitor skipped: another instance holds the lock")
		return
	}
	args := []any{
		"existing", rep.Existing,
		"created", len(rep.Created),
		"detached", len(rep.Detached),
		"default_hit", rep.DefaultHit,
		"elapsed_ms", time.Since(started).Milliseconds(),
	}
	if len(rep.Created) > 0 {
		args = append(args, "created_names", rep.Created)
	}
	if len(rep.Detached) > 0 {
		args = append(args, "detached_names", rep.Detached)
	}
	// 兜底分区有数据是"必须被看见"的状态：用 ERROR，别让它安静地躺在 debug 里。
	if rep.DefaultHit {
		j.log.Error("partition default holds rows: janitor was disabled too long, manual migration required", args...)
	} else {
		j.log.Info("partition janitor done", args...)
	}
	for _, issue := range rep.Issues {
		j.log.Warn("partition ddl issue", "detail", issue)
	}
}

// Ensure 做一轮声明式收敛：补齐未来 ahead 个月的分区，摘除超过 retain 个月的分区。
//
// 所有 DDL 在**同一个事务**里，靠事务级 advisory lock 串行化；
// 单条失败只回滚到自己的 SAVEPOINT，不影响其它条。
func (j *Janitor) Ensure(ctx context.Context) (Report, error) {
	ctx, cancel := context.WithTimeout(ctx, 60*time.Second)
	defer cancel()

	var rep Report
	tx, err := j.pool.Begin(ctx)
	if err != nil {
		return rep, fmt.Errorf("begin: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	// DDL 拿不到锁就快速失败：宁可这轮不做，也不要让 CREATE PARTITION 排在长事务后面，
	// 那会把整张明细表的写入一起堵死。
	if _, err := tx.Exec(ctx, "set local lock_timeout = '3s'"); err != nil {
		return rep, fmt.Errorf("set lock_timeout: %w", err)
	}
	if _, err := tx.Exec(ctx, "set local statement_timeout = '45s'"); err != nil {
		return rep, fmt.Errorf("set statement_timeout: %w", err)
	}

	// 事务级锁：提交/回滚即释放，进程崩了也不会留死锁。
	var got bool
	if err := tx.QueryRow(ctx,
		"select pg_try_advisory_xact_lock(hashtext($1))", j.lockKey()).Scan(&got); err != nil {
		return rep, fmt.Errorf("advisory lock: %w", err)
	}
	if !got {
		rep.Busy = true
		return rep, nil
	}

	existing, err := j.loadRanges(ctx, tx)
	if err != nil {
		return rep, err
	}
	rep.Existing = len(existing)

	now := j.now().UTC()
	want := planMonths(j.cfg.Table, existing, now, j.cfg.Ahead)
	if err != nil {
		return rep, err
	}

	known := make(map[string]struct{}, len(existing))
	for _, r := range existing {
		known[r.Name] = struct{}{}
	}
	for _, w := range want {
		if _, ok := known[w.Name]; ok {
			continue
		}
		created, cerr := j.createWithSavepoint(ctx, tx, w)
		j.countDDL("create", cerr)
		if cerr != nil {
			// 最常见的两种失败：
			//  - default 分区里有该月的数据（DDL 会拒绝，必须先搬迁）；
			//  - lock_timeout 触发（写入太忙）。
			// 两者都不是"代码 bug"，记录下来下一轮再来，同时让人看见。
			rep.Issues = append(rep.Issues, fmt.Sprintf("create %s: %v", w.Name, cerr))
			continue
		}
		if created {
			rep.Created = append(rep.Created, w.Name)
		}
	}

	if j.cfg.Retain > 0 {
		cutoff := now.AddDate(0, -j.cfg.Retain, 0)
		for _, r := range existing {
			if r.To.After(cutoff) {
				continue
			}
			detached, derr := j.detachWithSavepoint(ctx, tx, r.Name)
			j.countDDL("detach", derr)
			if derr != nil {
				rep.Issues = append(rep.Issues, fmt.Sprintf("detach %s: %v", r.Name, derr))
				continue
			}
			if detached {
				rep.Detached = append(rep.Detached, r.Name)
			}
		}
	}

	// 兜底分区有数据 = janitor 曾漏建或被人手工插过 → 必须人工把行搬到对应月分区，
	// 否则那座"桥"会一直挡住后续月份的 ATTACH/CREATE。
	hit, err := j.defaultHasRows(ctx, tx)
	if err != nil {
		rep.Issues = append(rep.Issues, fmt.Sprintf("check default: %v", err))
	}
	rep.DefaultHit = hit

	if err := tx.Commit(ctx); err != nil {
		return rep, fmt.Errorf("commit: %w", err)
	}

	if j.partitions != nil {
		j.partitions.Set(float64(rep.Existing + len(rep.Created) - len(rep.Detached)))
		if hit {
			j.defaultHit.Set(1)
		} else {
			j.defaultHit.Set(0)
		}
	}
	return rep, nil
}

func (j *Janitor) lockKey() string {
	return fmt.Sprintf("inventory:partition:janitor:%s.%s", j.cfg.Schema, j.cfg.Table)
}

func (j *Janitor) countDDL(action string, err error) {
	if j.ddl == nil {
		return
	}
	result := "ok"
	if err != nil {
		result = "error"
	}
	j.ddl.WithLabelValues(action, result).Inc()
}

func (j *Janitor) parent() string {
	return pgx.Identifier{j.cfg.Schema, j.cfg.Table}.Sanitize()
}

func (j *Janitor) qualified(name string) string {
	return pgx.Identifier{j.cfg.Schema, name}.Sanitize()
}

// loadRanges 读出当前所有月分区及其时间范围。default 分区没有范围，直接跳过。
//
// 为什么解析 pg_get_expr 的文本而不查别的目录：PostgreSQL 没有把分区边界
// 暴露成可查询的行；pg_get_expr(relpartbound) 是唯一稳定来源，
// 它会把边界按创建时的字面量（含时区偏移）打印出来，正好能还原成时间点。
func (j *Janitor) loadRanges(ctx context.Context, tx pgx.Tx) ([]Range, error) {
	const q = `
select c.relname, pg_get_expr(c.relpartbound, c.oid) as bound
  from pg_inherits i
  join pg_class c on c.oid = i.inhrelid
  join pg_class p on p.oid = i.inhparent
  join pg_namespace n on n.oid = p.relnamespace
 where n.nspname = $1 and p.relname = $2
 order by c.relname`
	rows, err := tx.Query(ctx, q, j.cfg.Schema, j.cfg.Table)
	if err != nil {
		return nil, fmt.Errorf("list partitions: %w", err)
	}
	defer rows.Close()

	var out []Range
	for rows.Next() {
		var name, bound string
		if err := rows.Scan(&name, &bound); err != nil {
			return nil, err
		}
		from, to, ok := parseBound(bound)
		if !ok {
			continue // default 分区，或边界形态不认识（交给人工）
		}
		out = append(out, Range{Name: name, From: from, To: to})
	}
	return out, rows.Err()
}

var boundRE = regexp.MustCompile(`FROM \('([^']+)'\) TO \('([^']+)'\)`)

// boundLayouts 覆盖 PostgreSQL 打印边界的几种形态（带偏移 / 带微秒 / 纯日期）。
var boundLayouts = []string{
	"2006-01-02 15:04:05.999999-07",
	"2006-01-02 15:04:05-07",
	"2006-01-02 15:04:05.999999-07:00",
	"2006-01-02 15:04:05-07:00",
	"2006-01-02",
}

func parseBound(bound string) (from, to time.Time, ok bool) {
	m := boundRE.FindStringSubmatch(bound)
	if m == nil {
		return time.Time{}, time.Time{}, false
	}
	f, ok1 := parseTS(m[1])
	t, ok2 := parseTS(m[2])
	if !ok1 || !ok2 {
		return time.Time{}, time.Time{}, false
	}
	return f, t, true
}

func parseTS(s string) (time.Time, bool) {
	for _, layout := range boundLayouts {
		if t, err := time.Parse(layout, s); err == nil {
			return t, true
		}
	}
	return time.Time{}, false
}

// planMonths 从"已有分区的最大上界"开始，逐月补到 now + ahead 个月。
//
// 关键点：**不按"当前月"重新起算**，而是接在已有边界后面。
// 历史分区可能是在别的时区会话里建的（schema 里写的是裸日期 '2026-12-01'，
// 实际时间点取决于当时的 TimeZone），如果 janitor 自己按 UTC 重新算，
// 就会在两个月分区之间留下 8 小时的缝——那段时间的数据全掉进 default。
// 接在已有上界之后，边界永远连续，与历史时区无关。
func planMonths(table string, existing []Range, now time.Time, ahead int) []Range {
	if ahead < 1 {
		ahead = 1
	}
	anchor := time.Time{}
	for _, r := range existing {
		if r.To.After(anchor) {
			anchor = r.To
		}
	}
	if anchor.IsZero() {
		// 空表：从 now 所在月的月初起算，用 UTC 明确偏移（新库从此统一 UTC 边界）。
		anchor = time.Date(now.Year(), now.Month(), 1, 0, 0, 0, 0, time.UTC)
	}
	// 关键细节：月份边界要在**锚点自己的时区**里算。
	// 若拿 UTC 的月初去和 +08 的边界比较，同一"月份"会错开 8 小时，
	// 结果要么多建一张（无害但浪费），要么少建一张（真实风险：月末掉进 default）。
	loc := anchor.Location()
	localNow := now.In(loc)
	monthStart := time.Date(localNow.Year(), localNow.Month(), 1, 0, 0, 0, 0, loc)
	// ahead = 除当前月之外还要预建的月数，所以上界是 monthStart + (ahead+1) 个月：
	// ahead=3 在今天（12 月）意味着分区要盖到次年 4 月 1 日（含 1/2/3 月）。
	limit := monthStart.AddDate(0, ahead+1, 0)

	var out []Range
	cur := anchor
	// 上限兜底：避免配置错误导致一次建几十张表（ahead 被写成 120 这种）。
	for i := 0; i < 64 && cur.Before(limit); i++ {
		next := cur.AddDate(0, 1, 0)
		out = append(out, Range{
			Name: fmt.Sprintf("%s_%s", table, cur.Format("2006_01")),
			From: cur,
			To:   next,
		})
		cur = next
	}
	return out
}

// createWithSavepoint 建一张月分区。SAVEPOINT 让单张失败不连累同批次其它张。
func (j *Janitor) createWithSavepoint(ctx context.Context, tx pgx.Tx, r Range) (bool, error) {
	if _, err := tx.Exec(ctx, "savepoint sp_create"); err != nil {
		return false, err
	}
	// 用带偏移的字面量，不受会话 TimeZone 影响。
	stmt := fmt.Sprintf(
		"create table if not exists %s partition of %s for values from (%s) to (%s)",
		j.qualified(r.Name), j.parent(), lit(r.From), lit(r.To))
	if _, err := tx.Exec(ctx, stmt); err != nil {
		_, _ = tx.Exec(ctx, "rollback to savepoint sp_create")
		return false, err
	}
	_, _ = tx.Exec(ctx, "release savepoint sp_create")
	return true, nil
}

func (j *Janitor) detachWithSavepoint(ctx context.Context, tx pgx.Tx, name string) (bool, error) {
	if _, err := tx.Exec(ctx, "savepoint sp_detach"); err != nil {
		return false, err
	}
	stmt := fmt.Sprintf("alter table %s detach partition %s", j.parent(), j.qualified(name))
	if _, err := tx.Exec(ctx, stmt); err != nil {
		_, _ = tx.Exec(ctx, "rollback to savepoint sp_detach")
		return false, err
	}
	_, _ = tx.Exec(ctx, "release savepoint sp_detach")
	return true, nil
}

// lit 生成 SQL 时间字面量：带偏移、无歧义。
func lit(t time.Time) string {
	return "'" + t.Format("2006-01-02 15:04:05-07:00") + "'"
}

// defaultHasRows 只做存在性判断：兜底分区可能是百万行，count(*) 在巡检里不可接受。
func (j *Janitor) defaultHasRows(ctx context.Context, tx pgx.Tx) (bool, error) {
	name := j.cfg.Table + "_default"
	var exists bool
	q := fmt.Sprintf("select exists (select 1 from %s)", j.qualified(name))
	if err := tx.QueryRow(ctx, q).Scan(&exists); err != nil {
		// default 分区不存在（有人手工删了）也算问题，交给调用方记 Issue。
		return false, err
	}
	return exists, nil
}
