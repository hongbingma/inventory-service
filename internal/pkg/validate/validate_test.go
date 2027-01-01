package validate_test

import (
	"context"
	"errors"
	"strings"
	"testing"

	kerrors "github.com/go-kratos/kratos/v3/errors"
	"google.golang.org/protobuf/types/known/emptypb"

	v1 "github.com/hongbingma/inventory-service/api/inventory/v1"
	"github.com/hongbingma/inventory-service/internal/pkg/errs"
	"github.com/hongbingma/inventory-service/internal/pkg/validate"
)

func asKratosError(t *testing.T, err error) *kerrors.Error {
	t.Helper()
	var ke *kerrors.Error
	if !errors.As(err, &ke) {
		t.Fatalf("期望 kratos error，拿到 %T %v", err, err)
	}
	return ke
}

// 规则来自 proto 注解，所以这里断言"注解确实生效，且违反项被翻成了我们的契约"。
func TestValidateMapsViolationToContract(t *testing.T) {
	cases := []struct {
		name  string
		req   *v1.DeductRequest
		field string
		hint  string
	}{
		{"quantity=0", &v1.DeductRequest{TenantId: 1, SkuId: 1, WarehouseId: 1, Quantity: 0, OrderNo: "X"},
			"quantity", "int64.gte_lte"},
		{"quantity 超过单次上限", &v1.DeductRequest{TenantId: 1, SkuId: 1, WarehouseId: 1, Quantity: 1_000_001, OrderNo: "X"},
			"quantity", "int64.gte_lte"},
		{"order_no 超长", &v1.DeductRequest{TenantId: 1, SkuId: 1, WarehouseId: 1, Quantity: 1, OrderNo: strings.Repeat("A", 65)},
			"order_no", "string.max_len"},
		{"tenant_id=0", &v1.DeductRequest{TenantId: 0, SkuId: 1, WarehouseId: 1, Quantity: 1, OrderNo: "X"},
			"tenant_id", "int64.gt"},
	}
	for _, c := range cases {
		ke := asKratosError(t, validate.Validate(c.req))
		if ke.Code != 400 {
			t.Fatalf("%s: code=%d 期望 400", c.name, ke.Code)
		}
		if got := ke.Reason; got != errs.Reason(v1.ErrorReason_ERROR_REASON_VALIDATOR) {
			t.Fatalf("%s: reason=%q 期望 VALIDATOR", c.name, got)
		}
		if got := ke.Metadata[errs.MetaField]; got != c.field {
			t.Fatalf("%s: field=%q 期望 %q（metadata=%v）", c.name, got, c.field, ke.Metadata)
		}
		if got := ke.Metadata[errs.MetaHint]; got != c.hint {
			t.Fatalf("%s: hint=%q 期望 %q（metadata=%v）", c.name, got, c.hint, ke.Metadata)
		}
	}

	// 合法请求必须放行
	ok := &v1.DeductRequest{TenantId: 1, SkuId: 1, WarehouseId: 1, Quantity: 1, OrderNo: "ORDER-1"}
	if err := validate.Validate(ok); err != nil {
		t.Fatalf("合法请求被判错: %v", err)
	}
	// 非 protobuf 消息 / 无规则消息一律放行（中间件不该对未知类型报错）
	if err := validate.Validate(struct{}{}); err != nil {
		t.Fatalf("非 proto 消息应放行: %v", err)
	}
	if err := validate.Validate(&emptypb.Empty{}); err != nil {
		t.Fatalf("无规则消息应放行: %v", err)
	}
}

// 嵌套路径：批量查询里某条 id 非法时，field 要指到具体下标。
func TestValidateNestedFieldPath(t *testing.T) {
	ke := asKratosError(t, validate.Validate(&v1.BatchGetInventoryRequest{
		InventoryIds: []int64{7, 0, 9},
	}))
	if got := ke.Metadata[errs.MetaField]; got != "inventory_ids[1]" {
		t.Fatalf("field=%q 期望 inventory_ids[1]（metadata=%v）", got, ke.Metadata)
	}
	if got := ke.Metadata[errs.MetaHint]; got != "int64.gt" {
		t.Fatalf("hint=%q 期望 int64.gt", got)
	}
}

// 中间件必须原样透传错误：metadata 不能在包装里丢掉。
func TestMiddlewareKeepsMetadata(t *testing.T) {
	mw := validate.Middleware(validate.Validate)
	called := false
	next := mw(func(_ context.Context, _ any) (any, error) {
		called = true
		return "ok", nil
	})

	_, err := next(context.Background(), &v1.DeductRequest{TenantId: 1, SkuId: 1, WarehouseId: 1, OrderNo: "X"})
	ke := asKratosError(t, err)
	if ke.Metadata[errs.MetaField] != "quantity" {
		t.Fatalf("metadata 丢了: %v", ke.Metadata)
	}
	if called {
		t.Fatal("校验失败时 handler 不该被执行")
	}

	if _, err := next(context.Background(), &v1.DeductRequest{TenantId: 1, SkuId: 1, WarehouseId: 1, Quantity: 1, OrderNo: "X"}); err != nil {
		t.Fatalf("合法请求应放行: %v", err)
	}
	if !called {
		t.Fatal("合法请求必须走到 handler")
	}
}
