package validate_test

import (
	"testing"

	v1 "github.com/hongbingma/inventory-service/api/inventory/v1"
	"github.com/hongbingma/inventory-service/internal/pkg/validate"
)

// 校验是每个请求都要付的成本，必须知道它值多少钱 —— 这样"要不要换成
// AOT 生成器（protoc-gen-easyvalidate 之类）"才有依据，而不是靠印象。
func BenchmarkValidateDeductValid(b *testing.B) {
	req := &v1.DeductRequest{TenantId: 1, SkuId: 1, WarehouseId: 1, Quantity: 1, OrderNo: "ORDER-1"}
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		if err := validate.Validate(req); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkValidateDeductInvalid(b *testing.B) {
	req := &v1.DeductRequest{TenantId: 1, SkuId: 1, WarehouseId: 1, Quantity: 0, OrderNo: "ORDER-1"}
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		if err := validate.Validate(req); err == nil {
			b.Fatal("应当被拒")
		}
	}
}

// 200 条批量是我们在注解里允许的上限，最坏情况的分配压力在这一条上。
func BenchmarkValidateBatchGet200(b *testing.B) {
	ids := make([]int64, 200)
	for i := range ids {
		ids[i] = int64(i + 1)
	}
	req := &v1.BatchGetInventoryRequest{InventoryIds: ids}
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		if err := validate.Validate(req); err != nil {
			b.Fatal(err)
		}
	}
}
