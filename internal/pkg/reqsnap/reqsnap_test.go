package reqsnap_test

import (
	"encoding/json"
	"log/slog"
	"strings"
	"testing"

	v1 "github.com/hongbingma/inventory-service/api/inventory/v1"
	"github.com/hongbingma/inventory-service/internal/pkg/reqsnap"
)

// 敏感字段必须打码：这是"日志里能不能带参数"的前提。
// 一旦某个 token 漏进日志，整套观测栈（Promtail→Loki→Grafana，甚至分享出去的截图）都成了泄露面。
func TestAttrsMasksSensitiveFields(t *testing.T) {
	msg := &v1.SetInventoryQuantityRequest{
		InventoryId: 7,
		Operator:    "alice",
		Reason:      "盘盈",
		TargetSq:    110,
	}
	s := reqsnap.New("http", "/inventory.v1.Inventory/SetInventoryQuantity", msg)
	s.Meta = map[string]string{"x-request-no": "set-1"}

	got := renderJSON(t, s)
	if !strings.Contains(got, `"target_sq":"110"`) {
		t.Fatalf("proto 字段名应为 proto name: %s", got)
	}
	// 非敏感业务字段必须保留，否则查问题时看不到任何有用信息。
	if !strings.Contains(got, `"operator":"alice"`) || !strings.Contains(got, `"reason":"盘盈"`) {
		t.Fatalf("业务字段被误删: %s", got)
	}
	if !strings.Contains(got, `"meta":{"x-request-no":"set-1"}`) {
		t.Fatalf("meta 缺失: %s", got)
	}

	// 含凭证的对象（例如将来加了 token 字段、或非 proto 的请求结构）必须打码。
	s2 := reqsnap.New("http", "/x", map[string]any{
		"token": "super-secret-token", "operator": "alice",
		"nested": map[string]any{"refreshToken": "nope", "ok": 1},
	})
	got2 := renderJSON(t, s2)
	for _, leak := range []string{"super-secret-token", "nope"} {
		if strings.Contains(got2, leak) {
			t.Fatalf("凭证泄露: %s", got2)
		}
	}
	if !strings.Contains(got2, `"ok":1`) {
		t.Fatalf("嵌套里的非敏感字段应保留: %s", got2)
	}
}

// 批量接口不能把日志撑爆：输出要有界、且仍是合法 JSON（否则采集端解析失败，整行丢掉）。
func TestAttrsTruncatesHugeRequest(t *testing.T) {
	items := make([]*v1.AddInventoryItem, 0, 300)
	for i := 0; i < 300; i++ {
		items = append(items, &v1.AddInventoryItem{SkuId: int64(i), Sq: 10})
	}
	s := reqsnap.New("grpc", "/inventory.v1.Inventory/BatchAdd", &v1.BatchAddInventoryRequest{Items: items})

	raw := renderJSON(t, s)
	if len(raw) > 4096 {
		t.Fatalf("参数体过大: %d bytes", len(raw))
	}
	var tree map[string]any
	if err := json.Unmarshal([]byte(strings.SplitN(raw, "\u0000", 2)[0]), &tree); err != nil {
		t.Fatalf("截断后不是合法 JSON: %v / %s", err, raw)
	}
	if _, ok := tree["__omitted"]; ok {
		return // 整段省略也是合法降级
	}
	// items 被削成前 N 条时必须记账，否则看日志的人会以为真的只有这么几条。
	if kept, ok := tree["items__kept"]; !ok {
		t.Fatalf("应保留前 N 条并记账: %s", raw)
	} else if total, ok := tree["items__total"]; !ok || total.(float64) != 300 {
		t.Fatalf("总条数应记录: %s", raw)
	} else if kept.(float64) >= 300 {
		t.Fatalf("应当真的截断: %s", raw)
	}
}

// 非 proto 的请求对象（比如 kratos 内部转发/未来换结构）不该 panic：
// 能 JSON 化就照样输出，不能就安静地少一段。
func TestAttrsNonProtoIsSafe(t *testing.T) {
	s := reqsnap.New("http", "/x", struct{ A int }{A: 1})
	if len(s.Attrs()) != 1 {
		t.Fatalf("可 JSON 化的结构应输出 req: %v", s.Attrs())
	}
	if len(reqsnap.New("http", "/x", make(chan int)).Attrs()) != 0 {
		t.Fatalf("不可序列化对象不该产出字段")
	}
	var nilSnap *reqsnap.Snapshot
	if got := nilSnap.Attrs(); got != nil {
		t.Fatalf("nil 快照不该产出字段")
	}
}

func TestPickMetaWhitelist(t *testing.T) {
	h := map[string]string{
		"x-request-id":  "rid-1",
		"authorization": "Bearer leak-me",
		"x-api-key":     "leak-me-too",
		"user-agent":    strings.Repeat("u", 400),
	}
	got := reqsnap.PickMeta(func(k string) string { return h[k] })
	if got["x-request-id"] != "rid-1" {
		t.Fatalf("白名单键应保留: %v", got)
	}
	for _, bad := range []string{"authorization", "x-api-key"} {
		if _, ok := got[bad]; ok {
			t.Fatalf("%s 不该进日志: %v", bad, got)
		}
	}
	if len([]rune(got["user-agent"])) > 300 {
		t.Fatalf("user-agent 未截断")
	}
}

// renderJSON 把 Attrs() 里的 req 取出来，模拟 JSON handler 的落盘形态。
func renderJSON(t *testing.T, s *reqsnap.Snapshot) string { //nolint:gocritic
	t.Helper()
	var buf strings.Builder
	h := slog.NewJSONHandler(&buf, &slog.HandlerOptions{Level: slog.LevelDebug})
	logger := slog.New(h)

	args := []any{"kind", s.Kind, "operation", s.Operation}
	args = append(args, s.Attrs()...)
	logger.Warn("request rejected", args...)

	var line map[string]any
	out := buf.String()
	if err := json.Unmarshal([]byte(out), &line); err != nil {
		t.Fatalf("日志不是合法 JSON: %v / %s", err, out)
	}
	req, ok := line["req"]
	if !ok {
		t.Fatalf("缺少 req: %s", out)
	}
	b, err := json.Marshal(req)
	if err != nil {
		t.Fatalf("req 不可序列化: %v", err)
	}
	return string(b) + "\u0000" + out // 前半段断言 req，后半段断言 meta/整行
}
