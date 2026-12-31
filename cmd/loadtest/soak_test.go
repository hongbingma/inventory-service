package main

import (
	"strings"
	"testing"
	"time"
)

// /metrics 的解析看着简单，但打错一个前缀就会让 soak 永远"样本不足"，
// 所以这里用一段真实的 exposition 文本（含 label 与科学计数法）钉住行为。
func TestParseMetrics(t *testing.T) {
	text := `# HELP go_goroutines Number of goroutines that currently exist.
# TYPE go_goroutines gauge
go_goroutines 21
process_resident_memory_bytes 2.8696576e+07
go_memstats_heap_alloc_bytes 3.164024e+06
inventory_server_inflight_requests{kind="http"} 2
inventory_server_inflight_requests{kind="grpc"} 3
inventory_server_handled_total{kind="http",code="0",operation="/inventory.v1.Inventory/Deduct",reason="OK"} 10
inventory_server_handled_total{kind="grpc",code="409",operation="/inventory.v1.Inventory/Deduct",reason="LOCK_NOT_READY"} 5
`
	m, err := parseMetrics(strings.NewReader(text))
	if err != nil {
		t.Fatalf("解析失败: %v", err)
	}
	if m.goroutines != 21 {
		t.Fatalf("goroutines = %v", m.goroutines)
	}
	if m.rssMB < 27 || m.rssMB > 28 {
		t.Fatalf("rssMB = %v", m.rssMB)
	}
	if m.inflight != 5 {
		t.Fatalf("inflight 应该按 kind 求和 = 5, got %v", m.inflight)
	}
	if m.handled != 15 {
		t.Fatalf("handled 应该求和 = 15, got %v", m.handled)
	}
}

func TestParseMetricsRejectsWrongTarget(t *testing.T) {
	if _, err := parseMetrics(strings.NewReader("<html>not metrics</html>")); err == nil {
		t.Fatalf("非 /metrics 响应应当报错，否则 soak 会静默地「没有数据」")
	}
}

// 泄漏判定的门槛必须既能抓住"单调爬升"，又不会被 GC 抖动误触发。
func TestLeakVerdict(t *testing.T) {
	steady := make([]sample, 0, 10)
	for i := 0; i < 10; i++ {
		steady = append(steady, sample{
			at: time.Duration(i) * 10 * time.Second, gotSrv: true,
			gorouts: 100 + float64(i%3), rssMB: 50 + float64(i%2), inflight: 30,
		})
	}
	if v, leak := leakVerdict(steady); leak {
		t.Fatalf("稳态不该判泄漏: %s", v)
	}

	grow := make([]sample, 0, 10)
	for i := 0; i < 10; i++ {
		grow = append(grow, sample{
			at: time.Duration(i) * 10 * time.Second, gotSrv: true,
			gorouts: 100 + float64(i*10), rssMB: 50, inflight: 30,
		})
	}
	if v, leak := leakVerdict(grow); !leak {
		t.Fatalf("goroutine 单调上升应判泄漏: %s", v)
	}

	memGrow := make([]sample, 0, 10)
	for i := 0; i < 10; i++ {
		memGrow = append(memGrow, sample{
			at: time.Duration(i) * 10 * time.Second, gotSrv: true,
			gorouts: 100, rssMB: 50 + float64(i*4), inflight: 30,
		})
	}
	if v, leak := leakVerdict(memGrow); !leak {
		t.Fatalf("RSS 持续上涨应判泄漏: %s", v)
	}

	if _, leak := leakVerdict(steady[:2]); leak {
		t.Fatalf("样本不足时不能给结论")
	}
}
