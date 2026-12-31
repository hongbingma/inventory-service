package observability

import (
	"io"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

// 连接池指标读的是 pool.Stat()，接口定义在本包、实现是 pgxpool 的 ——
// 这条断言保证哪天 pgx 改了方法签名，这里先编译失败。
var _ PoolStat = (*pgxpool.Stat)(nil)

type fakePoolStat struct{}

func (fakePoolStat) AcquireCount() int64            { return 10 }
func (fakePoolStat) AcquireDuration() time.Duration { return 250 * time.Millisecond }
func (fakePoolStat) EmptyAcquireCount() int64       { return 3 }
func (fakePoolStat) CanceledAcquireCount() int64    { return 1 }
func (fakePoolStat) TotalConns() int32              { return 8 }
func (fakePoolStat) IdleConns() int32               { return 2 }
func (fakePoolStat) MaxConns() int32                { return 16 }

// TestStorageMetrics 断言存储层指标真的挂上了 registry，且能出现在 /metrics 文本里。
// 名字写死在断言里：指标名是对外面板/告警的契约，改名必须响一声。
func TestStorageMetrics(t *testing.T) {
	reg := prometheus.NewRegistry()
	m := newMetrics(reg, "test")

	m.ObserveDB("UPDATE", 0.003)
	m.ObserveRedis("eval", 0.001)
	m.RegisterDBPool(func() PoolStat { return fakePoolStat{} })

	out := httptest.NewRecorder()
	promhttp.HandlerFor(reg, promhttp.HandlerOpts{}).ServeHTTP(out, httptest.NewRequest("GET", "/metrics", nil))
	body, err := io.ReadAll(out.Result().Body)
	if err != nil {
		t.Fatalf("读 /metrics: %v", err)
	}
	for _, want := range []string{
		`inventory_db_query_seconds_count{op="UPDATE"} 1`,
		`inventory_redis_cmd_seconds_count{cmd="eval"} 1`,
		`inventory_db_pool_acquire_total 10`,
		`inventory_db_pool_acquire_seconds_total 0.25`,
		`inventory_db_pool_empty_acquire_total 3`,
		`inventory_db_pool_canceled_acquire_total 1`,
		`inventory_db_pool_conns_max 16`,
		`inventory_db_pool_conns_total 8`,
		`inventory_db_pool_conns_idle 2`,
	} {
		if !strings.Contains(string(body), want) {
			t.Errorf("/metrics 里缺: %s", want)
		}
	}
}

// TestMetricsNilSafe 断言 nil *Metrics 时埋点不 panic：装配出错时宁可丢指标也别拖垮请求。
func TestMetricsNilSafe(t *testing.T) {
	var m *Metrics
	m.ObserveDB("SELECT", 0.001)
	m.ObserveRedis("get", 0.001)
	m.RegisterDBPool(func() PoolStat { return fakePoolStat{} })
}
