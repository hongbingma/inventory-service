// Package validate 是"契约守门"：在 handler 之前按 proto 注解把请求形状校验掉。
//
// 规则不写在 Go 里，而是写在 proto 上（`(buf.validate.field)`），由
// buf.build/go/protovalidate 运行时按 descriptor 求值。这样：
//   - 规则与消息同源，加字段就在它旁边写约束，不存在"忘记注册"这种状态；
//   - 同一份注解能给别的语言复用（protovalidate 有 es 等实现）；
//   - 这里只剩"把违反项翻成我们的错误契约"这一件事。
//
// 不接 kratos 自带的 middleware/validate 的原因没变：它内部是
//
//	errors.BadRequest("VALIDATOR", err.Error()).WithCause(err)
//
// 即新建一个错误、把内层降级成 cause，我们要放进 metadata 的 field/hint 全丢；
// 而且它拿到的只是 Validate() 的字符串，这里拿到的是结构化的违反项。
// 所以只借它的位置（handler 之前），不借它的包装：校验函数返回什么，
// 中间件原样透传什么。
package validate

import (
	"context"
	"errors"
	"fmt"
	"sync"

	"buf.build/go/protovalidate"
	"github.com/go-kratos/kratos/v3/middleware"
	"google.golang.org/protobuf/proto"

	v1 "github.com/hongbingma/inventory-service/api/inventory/v1"
	"github.com/hongbingma/inventory-service/internal/pkg/errs"
)

// Check 是"这个请求形状合法吗"。返回 nil 放行，返回错误则直接短路成响应。
//
// 纪律：确定性、无副作用、不读库。需要 repository/权限/事务的判断属于 use case，
// 放在这里是错的（它会在每个请求上并发执行，而且把业务依赖塞进传输层）。
type Check func(req any) error

var (
	once    sync.Once
	val     protovalidate.Validator
	initErr error
)

// validator 懒初始化：protovalidate.New 要建 CEL 环境（一次性几毫秒），
// 放启动路径上拖慢 readiness，放第一次请求上又只有一次尖峰 —— 用 Once 折中。
func validator() (protovalidate.Validator, error) {
	once.Do(func() {
		// FailFast：只报第一个违反项。与"一次改一个字段"一致，也省掉多 violations 的分配。
		val, initErr = protovalidate.New(protovalidate.WithFailFast())
	})
	if initErr != nil {
		return nil, fmt.Errorf("初始化 protovalidate 失败: %w", initErr)
	}
	return val, nil
}

// Validate 就是 Check 的实现，直接挂中间件。
func Validate(req any) error {
	msg, ok := req.(proto.Message)
	if !ok {
		return nil // 不是 protobuf 消息（理论上不会发生），交给 handler
	}
	v, err := validator()
	if err != nil {
		// 校验器自身坏了不该把全部流量打成 400：放行，让 handler 跑。
		return nil
	}
	verr := v.Validate(msg)
	if verr == nil {
		return nil
	}

	var ve *protovalidate.ValidationError
	if !errors.As(verr, &ve) || len(ve.Violations) == 0 {
		// 编译/运行期错误（注解本身写错）是我们自己的 bug，不该变成调用方的 400。
		return nil
	}

	first := ve.Violations[0]
	return errs.NewMeta(v1.ErrorReason_ERROR_REASON_VALIDATOR, map[string]string{
		// 点号路径，嵌套带下标：items[0].sq
		errs.MetaField: protovalidate.FieldPathString(first.Proto.GetField()),
		// rule_id 是稳定的机器码（string.min_len / int64.gt_lte / int64.gte），
		// 不走"英文句子 → 中文文案"的映射表，所以不会漂移。
		errs.MetaHint: first.Proto.GetRuleId(),
	})
}

// Middleware 把 Check 挂进 kratos 链。
//
// 位置很讲究：必须插在 timeout 之后、handler 之前（最里层），这样 metrics 与 accesslog
// 仍然看得到这次"被校验拒掉"的请求；插在外层就会统计成"没发生过"。
func Middleware(check Check) middleware.Middleware {
	return func(handler middleware.Handler) middleware.Handler {
		return func(ctx context.Context, req any) (any, error) {
			if err := check(req); err != nil {
				// 原样返回：调用方构造的是 VALIDATOR + metadata{field,hint}，
				// 这里再包一层就会把 metadata 包没了。
				return nil, err
			}
			return handler(ctx, req)
		}
	}
}
