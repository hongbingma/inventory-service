package data

import (
	"context"
	"os"
	"strings"
	"testing"
)

// TestSettleCursorIndexIsPresent 钉住 0006 迁移真的建出了结算游标索引。
//
// 为什么值得单独立一条测试：这个索引不是"性能优化"而是"成本不随时间增长"的前提。
// 少了它，结算游标回绕那一轮会沿主键扫过**全部历史终态行**（回收过的锁单永不删除），
// 线上跑一年后每圈白扫几十万条索引项；这类退化在功能测试里完全看不出来，
// 只会表现为"P99 正常、但 settle_cycle_seconds 慢慢涨"。
func TestSettleCursorIndexIsPresent(t *testing.T) {
	dsn := os.Getenv("INVENTORY_TEST_DSN")
	if dsn == "" {
		t.Skip("set INVENTORY_TEST_DSN to run index integration test")
	}
	d := openTestData(t)
	ctx := context.Background()

	var def string
	err := d.pool.QueryRow(ctx,
		`select indexdef from pg_indexes where tablename = 'lock_order' and indexname = 'ix_lock_order_settle'`,
	).Scan(&def)
	if err != nil {
		t.Fatalf("结算游标索引缺失（跑 make migrate）: %v", err)
	}
	if !strings.Contains(def, "lock_order_id") {
		t.Fatalf("索引列不对，期望按 lock_order_id 排：%s", def)
	}
	// 关键在 partial：不带 where status = 1 的话，索引里全是终态行，等于没建。
	if !strings.Contains(def, "status = 1") {
		t.Fatalf("索引必须带 where status = 1，否则历史终态行也会进索引：%s", def)
	}
}
