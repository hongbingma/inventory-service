package data

import (
	"context"
	"errors"
	"os"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"
)

// openTestData 连集成测试库。没有 INVENTORY_TEST_DSN 就 skip —— 单元层不依赖外部服务。
func openTestData(t *testing.T) *Data {
	t.Helper()
	dsn := os.Getenv("INVENTORY_TEST_DSN")
	if dsn == "" {
		t.Skip("set INVENTORY_TEST_DSN to run savepoint integration tests")
	}
	pool, err := pgxpool.New(context.Background(), dsn)
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	d, cleanup, err := NewData(pool)
	if err != nil {
		t.Fatalf("new data: %v", err)
	}
	t.Cleanup(cleanup)
	return d
}

// TestInSavepointToRollbackOnlyThatStatement 钉住这条语义：
// PostgreSQL 里一条语句报错会把整个事务标成 aborted，之后每条语句都只回
// "current transaction is aborted"，直到整事务回滚 —— 这正是 BatchAddInventory
// 曾经"单条失败不连坐整批"只是假象的原因。包了 SAVEPOINT 之后，坏的那条只回滚自己，
// 后面的语句照常执行，commit 也能成功。
func TestInSavepointToRollbackOnlyThatStatement(t *testing.T) {
	d := openTestData(t)
	ctx := context.Background()

	const tbl = "sp_probe"
	if _, err := d.pool.Exec(ctx, "drop table if exists "+tbl+"; create table "+tbl+" (id int primary key)"); err != nil {
		t.Fatalf("setup: %v", err)
	}
	t.Cleanup(func() { _, _ = d.pool.Exec(context.Background(), "drop table if exists "+tbl) })
	if _, err := d.pool.Exec(ctx, "insert into "+tbl+" values (1)"); err != nil {
		t.Fatalf("seed: %v", err)
	}

	err := d.InTx(ctx, func(ctx context.Context) error {
		// 1) 正常一条
		if err := d.InSavepoint(ctx, func(ctx context.Context) error {
			tx, ok := TxFromContext(ctx)
			if !ok {
				t.Fatal("TxFromContext 在 InTx 内取不到事务")
			}
			_, e := tx.Exec(ctx, "insert into "+tbl+" values (2)")
			return e
		}); err != nil {
			t.Fatalf("第一条不该失败: %v", err)
		}

		// 2) 主键冲突（事务必须仍然可用）
		var bizErr error
		_ = d.InSavepoint(ctx, func(ctx context.Context) error {
			tx, _ := TxFromContext(ctx)
			_, e := tx.Exec(ctx, "insert into "+tbl+" values (1)")
			bizErr = e
			return e
		})
		if bizErr == nil {
			t.Fatal("主键冲突居然没报错")
		}

		// 3) 坏的那条之后，事务还能继续写 —— 这就是 SAVEPOINT 的全部价值
		return d.InSavepoint(ctx, func(ctx context.Context) error {
			tx, _ := TxFromContext(ctx)
			_, e := tx.Exec(ctx, "insert into "+tbl+" values (3)")
			return e
		})
	})
	if err != nil {
		t.Fatalf("外层事务不该失败（坏的那条已被 savepoint 隔离）: %v", err)
	}

	var n int
	if err := d.pool.QueryRow(ctx, "select count(*) from "+tbl).Scan(&n); err != nil {
		t.Fatal(err)
	}
	// 1(seed) + 2 + 3 = 3；冲突的那条没落库，也没有把后面的 3 连带回滚
	if n != 3 {
		t.Fatalf("落库行数 = %d，期望 3（坏的那条回滚、好的两条提交）", n)
	}
}

// TestInSavepointOutsideTx 在事务外调用必须报错，而不是静默新建一个事务 ——
// 否则"忘了包事务"就会变成没人发现的实现错误。
func TestInSavepointOutsideTx(t *testing.T) {
	d := openTestData(t)
	err := d.InSavepoint(context.Background(), func(context.Context) error { return nil })
	if err == nil {
		t.Fatal("事务外调用 InSavepoint 必须报错")
	}
	if errors.Is(err, context.Canceled) {
		t.Fatalf("错误类型不对: %v", err)
	}
}
