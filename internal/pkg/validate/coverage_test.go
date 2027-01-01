package validate_test

import (
	"strings"
	"testing"

	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"
	"google.golang.org/protobuf/types/dynamicpb"

	v1 "github.com/hongbingma/inventory-service/api/inventory/v1"
	"github.com/hongbingma/inventory-service/internal/pkg/validate"
)

// 这条测试是"注解不会漏"的保险：它用 proto 反射遍历 Inventory 的每个方法，
// 拿全零请求跑一遍校验，要求**必须**被挡住。
//
// 规则写在 proto 里之后，漏掉注解不会报错 —— 只会静默放行。所以用"零值请求应被拒"
// 当作最低门槛：一个请求只要有一条必填/范围约束，零值必然违反。新加 RPC 忘了写注解，
// 这条测试立刻红。
func TestEveryRPCRejectsZeroRequest(t *testing.T) {
	// 只有这两条消息的零值是**合法**的（0 有语义），所以必须显式列出并说明理由，
	// 而不是让它们悄悄通过。
	zeroIsValid := map[string]string{
		"RecycleInventoryRequest":  "inventory_id=0 表示全部库存",
		"ListAutoLockPlansRequest": "limit=0 表示取默认页大小",
	}

	svc := v1.File_inventory_v1_inventory_proto.Services().ByName("Inventory")
	if svc == nil {
		t.Fatal("proto 里找不到 Inventory 服务")
	}

	var missing []string
	for i := 0; i < svc.Methods().Len(); i++ {
		m := svc.Methods().Get(i)
		name := string(m.Input().Name())
		if _, ok := zeroIsValid[name]; ok {
			continue
		}
		mt, err := protoregistry.GlobalTypes.FindMessageByName(m.Input().FullName())
		if err != nil {
			t.Fatalf("%s: 找不到消息类型: %v", name, err)
		}
		zero := mt.New().Interface()
		if validate.Validate(zero) == nil {
			missing = append(missing, string(m.Name())+"("+name+")")
		}
	}
	if len(missing) > 0 {
		t.Errorf("这些 RPC 的零值请求没有被挡住（八成是 proto 里漏了 (buf.validate.field) 注解）：\n%s",
			strings.Join(missing, "\n"))
	}

	// 反向校验：allowlist 里的两条，零值确实放行（防止白名单写错而掩盖真问题）
	for name, why := range zeroIsValid {
		md := v1.File_inventory_v1_inventory_proto.Messages().ByName(protoreflect.Name(name))
		if md == nil {
			t.Fatalf("allowlist 里的 %s 在 proto 里不存在（%s）", name, why)
		}
		if err := validate.Validate(dynamicpb.NewMessage(md)); err != nil {
			t.Errorf("%s 的零值本应合法（%s），却被拒: %v", name, why, err)
		}
	}
}
