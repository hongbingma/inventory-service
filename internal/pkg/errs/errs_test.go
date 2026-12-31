package errs

import (
	"strings"
	"testing"

	kerrors "github.com/go-kratos/kratos/v3/errors"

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
