package errs

import (
	"errors"
	"strings"
	"testing"

	kerrors "github.com/go-kratos/kratos/v3/errors"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	grpccodes "google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	v1 "github.com/hongbingma/inventory-service/api/inventory/v1"
)

// 这些测试守的是"契约只有一份真源"：状态码写在对外的 proto 注解里，
// Go 侧只能从注解读。任何一边漏改，这里就会失败 —— 而不是等调用方
// 按错的状态码写重试逻辑。

// 除保留值外，每个枚举都必须挂 (errors.code)，且必须是合法的 HTTP 语义码。
func TestEveryReasonHasCode(t *testing.T) {
	for r := range v1.ErrorReason_name {
		reason := v1.ErrorReason(r)
		if reason == v1.ErrorReason_ERROR_REASON_UNSPECIFIED {
			continue
		}
		code, ok := Status(reason)
		if !ok {
			t.Errorf("%s 没有挂 (errors.code) 注解", Reason(reason))
			continue
		}
		if code < 400 || code > 599 {
			t.Errorf("%s 的注解状态码 %d 不是合法 HTTP 语义码", Reason(reason), code)
		}
	}
}

// 渲染出来的错误必须带注解里的状态码和对外 reason。
func TestNewUsesAnnotatedCode(t *testing.T) {
	err := New(v1.ErrorReason_ERROR_REASON_INSUFFICIENT_STOCK)
	e := kerrors.FromError(err)
	if e.Code != 412 {
		t.Fatalf("INSUFFICIENT_STOCK 应为 412，实际 %d", e.Code)
	}
	if e.Reason != "INSUFFICIENT_STOCK" {
		t.Fatalf("reason 应为去掉前缀的 INSUFFICIENT_STOCK，实际 %q", e.Reason)
	}
	if !strings.Contains(e.Message, "库存") {
		t.Fatalf("文案丢了：%q", e.Message)
	}
}

// Catalog 与枚举集合必须一一对应（不能有"表里有、proto 里没有"的幽灵码）。
func TestCatalogMatchesEnum(t *testing.T) {
	cat := Catalog()
	for r := range cat {
		if _, ok := v1.ErrorReason_name[int32(r)]; !ok {
			t.Errorf("Catalog 里有 %v，但枚举里没有", r)
		}
	}
	for r := range v1.ErrorReason_name {
		if v1.ErrorReason(r) == v1.ErrorReason_ERROR_REASON_UNSPECIFIED {
			continue
		}
		if _, ok := cat[v1.ErrorReason(r)]; !ok {
			t.Errorf("%s 在枚举里但没有被 Catalog 收录", v1.ErrorReason(r))
		}
	}
}

// 未登记的枚举必须降级成 INTERNAL，不能把陌生码透给调用方。
func TestUnknownReasonFallsBack(t *testing.T) {
	e := kerrors.FromError(New(v1.ErrorReason(99999)))
	if e.Reason != "INTERNAL" || e.Code != 500 {
		t.Fatalf("未知枚举应降级为 INTERNAL/500，实际 %s/%d", e.Reason, e.Code)
	}
}

// 文案覆盖：除了保留值，每个码都要有默认中文说明，
// 否则线上只能看到空 message —— 这类"静默缺文案"最容易漏。
func TestMessagesCovered(t *testing.T) {
	for r := range Catalog() {
		if _, ok := messages[r]; !ok {
			t.Errorf("%s 没有默认文案", Reason(r))
		}
	}
}

// metadata 是"机器可读的那一半"：字段名 / 退避秒数只能靠它传给调用方，
// message 里塞一句"稍后重试"机器解析不了（也不该解析）。
func TestNewMetaCarriesMetadata(t *testing.T) {
	err := NewMeta(v1.ErrorReason_ERROR_REASON_LOCK_NOT_READY, map[string]string{MetaRetryAfter: "3"})
	e := kerrors.FromError(err)
	if e.Metadata[MetaRetryAfter] != "3" {
		t.Fatalf("metadata 丢了：%v", e.Metadata)
	}
	if e.Code != 409 {
		t.Fatalf("状态码应仍是注解里的 409，实际 %d", e.Code)
	}
}

// WithMeta 必须是合并而不是覆盖：一次映射里可能先挂 field 再挂别的。
func TestWithMetaMerges(t *testing.T) {
	base := NewMeta(v1.ErrorReason_ERROR_REASON_INVALID_ARGUMENT, map[string]string{MetaField: "sq"})
	got := kerrors.FromError(WithMeta(base, map[string]string{MetaRetryAfter: "1"}))
	if got.Metadata[MetaField] != "sq" || got.Metadata[MetaRetryAfter] != "1" {
		t.Fatalf("合并结果不对：%v", got.Metadata)
	}
	// 非 kratos 错误原样返回，别把它吞掉
	plain := errors.New("boom")
	if WithMeta(plain, map[string]string{MetaField: "x"}) != plain {
		t.Fatal("非 kratos 错误不该被改写")
	}
}

// BUCKET_CLOSED 现在是 503：它的正确动作是"拿同一个键稍后重试"，
// 而 409 读作"资源状态不允许该操作"，两者语义相反。
func TestBucketClosedIsRetryable503(t *testing.T) {
	code, ok := Status(v1.ErrorReason_ERROR_REASON_BUCKET_CLOSED)
	if !ok || code != 503 {
		t.Fatalf("BUCKET_CLOSED 应为 503，实际 %d (ok=%v)", code, ok)
	}
}

// gRPC 下 metadata 走 google.rpc.ErrorInfo 详情：HTTP 与 gRPC 两个协议必须能拿到同一份 key，
// 否则调用方要为"用哪个协议"写两套解析。
func TestMetadataReachesGRPCStatus(t *testing.T) {
	err := NewMeta(v1.ErrorReason_ERROR_REASON_LOCK_NOT_READY, map[string]string{MetaRetryAfter: "7"})
	st, ok := status.FromError(err)
	if !ok {
		t.Fatalf("不是合法的 gRPC status: %v", err)
	}
	if st.Code() != grpccodes.Unavailable && st.Code() != grpccodes.Aborted {
		t.Logf("gRPC code = %v（由 HTTP 码映射，409/503 都属可重试语义）", st.Code())
	}
	var info *errdetails.ErrorInfo
	for _, d := range st.Details() {
		if x, ok := d.(*errdetails.ErrorInfo); ok {
			info = x
		}
	}
	if info == nil {
		t.Fatal("status 里没有 ErrorInfo 详情")
	}
	if info.Reason != "LOCK_NOT_READY" || info.Metadata[MetaRetryAfter] != "7" {
		t.Fatalf("ErrorInfo 不对：reason=%q metadata=%v", info.Reason, info.Metadata)
	}
}
