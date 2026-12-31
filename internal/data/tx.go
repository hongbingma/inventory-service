package data

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/hongbingma/inventory-service/internal/biz"
	"github.com/hongbingma/inventory-service/internal/data/db"
)

const defaultPingTimeout = 5 * time.Second

// 事务预算：结算/回收必须在锁等待时快速失败，而不是等到 statement_timeout。
// 55P03 触发后由 mapErr 收敛成 biz.ErrBusy -> "跳过本轮，下轮再来"。
//
// 一条 SELECT 设两个参数（SET 一次只能设一个参数，那是 MySQL 语法）：
// 一次落账事务的固定成本几乎全是往返次数，少一次就是少一次 RTT。
const setTxBudget = `select set_config('lock_timeout', '200ms', true),
                          set_config('statement_timeout', '2s', true)`

type txKey struct{}

// TxFromContext 供仓储方法取事务；取不到即说明有人在事务外写库（应当报错而不是静默直连）。
func TxFromContext(ctx context.Context) (pgx.Tx, bool) {
	tx, ok := ctx.Value(txKey{}).(pgx.Tx)
	return tx, ok
}

// queries 返回绑定到当前事务的查询器：ctx 里有 tx 就用 tx，否则用连接池。
//
// 这是"读方法两处复用"的关键：同一个 sqlc 查询，既能被 biz 的事务调用，
// 也能被只读路径直接调用，不用写两份。
func (d *Data) queries(ctx context.Context) *db.Queries {
	if tx, ok := TxFromContext(ctx); ok {
		return d.q.WithTx(tx)
	}
	return d.q
}

// InSavepoint 实现 biz.Transaction：在已开启的事务里套一层 SAVEPOINT。
//
// fn 失败时只回滚到 savepoint，外层事务继续可用 —— 这是"批量接口逐条给结论"
// 能成立的前提（PG 里一条语句失败会让整个事务 abort，不包 savepoint 就没法继续）。
// savepoint 名字固定、可重复使用：rollback to 永远回到最近一次同名的那个。
func (d *Data) InSavepoint(ctx context.Context, fn func(ctx context.Context) error) error {
	tx, ok := TxFromContext(ctx)
	if !ok {
		return errors.New("data: InSavepoint 必须在 InTx 内调用")
	}
	if _, err := tx.Exec(ctx, "savepoint "+savepointName); err != nil {
		return mapErr(err)
	}
	err := fn(ctx)
	if err != nil {
		// 回滚也要用 WithoutCancel：请求 ctx 已取消时仍要能把事务拉回可用状态。
		if _, rerr := tx.Exec(context.WithoutCancel(ctx), "rollback to savepoint "+savepointName); rerr != nil {
			// 回滚失败说明事务已经不可用（连接断了/被杀了），这时只能让外层整体失败。
			return mapErr(errors.Join(err, rerr))
		}
		return err
	}
	if _, err = tx.Exec(ctx, "release savepoint "+savepointName); err != nil {
		return mapErr(err)
	}
	return nil
}

// savepointName 全局固定：不嵌套使用，rollback to 取最近一次同名 savepoint 即可。
const savepointName = "sp_nested"

// InTx 实现 biz.Transaction：Begin -> 设预算 -> fn -> Commit。
func (d *Data) InTx(ctx context.Context, fn func(ctx context.Context) error) error {
	tx, err := d.pool.Begin(ctx) // 默认 READ COMMITTED，结算栅栏依赖这一点，不要改成 RR
	if err != nil {
		return mapErr(err)
	}
	// 关键：回滚不能用请求 ctx —— 请求超时后 tx.Rollback(ctx) 会立即失败，
	// 连接会带着未结束的事务被还回池里。
	defer func() { _ = tx.Rollback(context.WithoutCancel(ctx)) }()

	if _, err = tx.Exec(ctx, setTxBudget); err != nil {
		return mapErr(err)
	}
	if err = fn(context.WithValue(ctx, txKey{}, tx)); err != nil {
		return mapErr(err)
	}
	return d.commit(ctx, tx)
}

// commit 区分"commit 确定失败"与"commit 结局未知"。
//
// 这一步是整套幂等设计的分水岭：事务已提交但没拿到回执时，如果当失败返回，
// 调用方会用**新的** request-no 重试 —— 于是同一笔订单扣两次，超卖。
// 所以不可判定必须归成 ErrCommitUnknown，让上层回到幂等键上判真相。
func (d *Data) commit(ctx context.Context, tx pgx.Tx) error {
	err := tx.Commit(ctx)
	if err == nil {
		return nil
	}
	if mapped := mapErr(err); errors.Is(mapped, biz.ErrRetryable) ||
		errors.Is(mapped, biz.ErrDuplicateKey) ||
		errors.Is(mapped, biz.ErrBusy) {
		return mapped
	}
	return errors.Join(biz.ErrCommitUnknown, err)
}

// mustTx 在事务外调用写方法时立即报错（编程错误，不要静默降级成直连）。
func mustTx(ctx context.Context) error {
	if _, ok := TxFromContext(ctx); !ok {
		return errors.Join(biz.ErrInvariant, errors.New("data: 写方法在事务外被调用"))
	}
	return nil
}
