// Package data 是数据访问层：sqlc 生成的查询 + 少量手写 SQL + Redis 分桶。
//
// 它只提供"一条语句一个方法"的原子操作，事务的组合权在 biz。
// 唯一例外是批量落账的三条多列 unnest 语句（sqlc 的单参数 unnest 解析限制），
// 它们各自仍是一条语句，见 docs/ADR-0002。
package data

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/redis/go-redis/v9"

	"github.com/hongbingma/inventory-service/internal/biz"
	"github.com/hongbingma/inventory-service/internal/data/db"
)

// 这组断言就是原来 wire.Bind 的位置：把"谁能当谁"从生成期搬到编译期，
// 只要 *Data 少实现一个方法，go build 立刻失败，而不是等到 wire 生成时才报。
var (
	_ biz.Transaction   = (*Data)(nil)
	_ biz.InventoryRepo = (*Data)(nil)
	_ biz.DeductionRepo = (*Data)(nil)
	_ biz.LockOrderRepo = (*Data)(nil)
	_ biz.PlanRepo      = (*Data)(nil)
)

// Data 同时实现 biz 的四个仓储接口。它是无状态的（连接池 + 查询器），
// 所以每次请求都可以安全复用同一个实例。
type Data struct {
	pool *pgxpool.Pool
	q    *db.Queries
}

func NewData(pool *pgxpool.Pool) (*Data, func(), error) {
	cleanup := func() { pool.Close() }
	return &Data{pool: pool, q: db.New(pool)}, cleanup, nil
}

// NewPgxPool 建连接池。maxConns 必须 > 0：热点路径上连接数就是并发上限。
//
// inst 里的 tracer 必须在这里挂到 ConnConfig 上、**在建池之前**：
// pgx 是在建连时把 Tracer 拷给每个 conn 的，池建完再改没人会看。
func NewPgxPool(dsn string, maxConns int32, inst Instrumentation) (*pgxpool.Pool, error) {
	cfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		return nil, err
	}
	if maxConns > 0 {
		cfg.MaxConns = maxConns
	}
	cfg.ConnConfig.Tracer = newPgxTracer(inst)
	pool, err := pgxpool.NewWithConfig(context.Background(), cfg)
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(context.Background(), defaultPingTimeout)
	defer cancel()
	if err = pool.Ping(ctx); err != nil {
		pool.Close()
		return nil, err
	}
	return pool, nil
}

// NewRedis 建 Redis 客户端。addrs 为空表示"只用 DB 路径"，
// 这时返回 nil 接口，biz 靠 u.buckets != nil 判空后自动只走 DB 路径。
//
// 单地址用 NewClient、多地址用 NewClusterClient（见 NewUniversalClient）：
// 前者不需要 cluster 拓扑发现，后者会周期性刷新 slot 映射 —— 用错的那一侧
// 都不会立刻报错，而是把"MOVED"错误留到运行期才炸。
//
// 唯一要求：集群模式下所有多键脚本的键必须落同一 slot。这一条由键布局保证
// （每个锁单的所有键共享 {ld<id>} tag，见 docs/adr/0011），不是靠调用方自觉。
func NewRedis(addrs []string, inst Instrumentation) (redis.UniversalClient, func(), error) {
	addrs = compactAddrs(addrs)
	if len(addrs) == 0 {
		return nil, func() {}, nil
	}
	opts := &redis.UniversalOptions{
		Addrs:        addrs,
		PoolSize:     64,
		MinIdleConns: 8,
	}
	if len(addrs) > 1 {
		// 集群模式下把重试收紧：这里的重试只用来"换一次节点/再问一次拓扑"，
		// 不值得为它烧掉整个请求预算。
		//
		// 实测（ADR-0018）：默认退避是 8/16/32ms，而请求预算是 30ms —— 迁 slot 期间
		// 每次重试都撞 deadline，于是同一件事被报成两种语义：一部分 SLOT_MIGRATING
		// （重试耗尽，真实错误浮出来），一部分 OUTCOME_UNKNOWN（先撞 deadline）。
		// 收紧到 1~5ms 后，真实错误能在预算内浮出来，调用方拿到的是"确定没执行 + 退避 5s"。
		opts.MaxRetries = 2
		opts.MinRetryBackoff = time.Millisecond
		opts.MaxRetryBackoff = 5 * time.Millisecond
	}
	rdb := redis.NewUniversalClient(opts)
	rdb.AddHook(newRedisHook(inst))
	cleanup := func() { _ = rdb.Close() }
	ctx, cancel := context.WithTimeout(context.Background(), defaultPingTimeout)
	defer cancel()
	if err := rdb.Ping(ctx).Err(); err != nil {
		_ = rdb.Close()
		return nil, nil, err
	}
	return rdb, cleanup, nil
}

// compactAddrs 去掉空白项：配置文件里留空行是常事，
// 而一个空字符串会被当成"某台主机名是空"，报错信息会难看得多。
func compactAddrs(in []string) []string {
	out := make([]string, 0, len(in))
	for _, a := range in {
		if a != "" {
			out = append(out, a)
		}
	}
	return out
}

// -- 错误收敛 ----------------------------------------------------------------

// mapErr 把 pg 错误收敛成 biz 的哨兵错误，让上层永远不需要 import pgconn。
//
// 用 errors.Join 而不是直接返回哨兵：errors.Is 能匹配，
// 同时日志里留得住 pg 的 code/message —— 排查锁等待时必须看得到是谁被锁住了。
func mapErr(err error) error {
	if err == nil {
		return nil
	}
	if errors.Is(err, pgx.ErrNoRows) {
		return err
	}
	var pgErr *pgconn.PgError
	if !errors.As(err, &pgErr) {
		return err
	}
	switch pgErr.Code {
	case "55P03", "57014": // lock_not_available / query_canceled
		return errors.Join(biz.ErrBusy, err)
	case "40001", "40P01": // serialization_failure / deadlock_detected
		return errors.Join(biz.ErrRetryable, err)
	case "23505": // unique_violation
		return errors.Join(biz.ErrDuplicateKey, err)
	}
	return err
}
