// Package platform 提供与传输层无关的横切能力：内核一份，HTTP/gRPC 各一个薄适配。
package requestno

import (
	"context"
	"strconv"

	kerrors "github.com/go-kratos/kratos/v3/errors"

	"github.com/go-kratos/kratos/v3/middleware"
	"github.com/go-kratos/kratos/v3/transport"
	v1 "github.com/hongbingma/inventory-service/api/inventory/v1"
	"github.com/hongbingma/inventory-service/internal/pkg/errs"
)

// HeaderRequestNo 是幂等键在两个协议上的唯一入口：
// gRPC 走 metadata，HTTP 走同名 header（大小写不敏感，gRPC 侧统一小写）。
const HeaderRequestNo = "x-request-no"

const maxRequestNoLen = 64

// ErrRequestNoMissing 属于传输层错误（请求本身不合法），不属于业务错误。
// 幂等键相关的错误也带 field：客户端拿到 400 就知道是自己漏了哪个 header，
// 不用去正则里猜 message。
var ErrRequestNoMissing = errs.NewMeta(v1.ErrorReason_ERROR_REASON_REQUEST_NO_MISSING,
	map[string]string{errs.MetaField: HeaderRequestNo})

var ErrRequestNoInvalid = errs.NewMeta(v1.ErrorReason_ERROR_REASON_REQUEST_NO_INVALID,
	map[string]string{errs.MetaField: HeaderRequestNo})

type requestNoKey struct{}

// DerivedRequestNo 生成服务端派生的幂等键（交接等"重试必须落到同一个对象"的场景）。
//
// 为什么不让调用方传：交接如果按调用方的键，重试换了键就会建出第二个新单，
// 额度被复制一份。派生键只由"被作用对象的 id"决定，天然幂等。
// 结果长度落在 8..64 且只用 [A-Za-z0-9-_]，与 HeaderRequestNo 的校验规则一致。
func DerivedRequestNo(prefix string, id int64) string {
	return prefix + "-" + strconv.FormatInt(id, 10)
}

// RequestNo 提取幂等键：**存在即校验**，但不强制存在。
//
// 挂全局，两个理由：① 语法错误在解析 body 之前就被拒（HTTP 上这层比
// ctx.Bind 更早）；② 一份实现同时服务 HTTP 与 gRPC。
//
// 只读接口可以不带键 —— 强制存在由 RequireRequestNo 在写接口上按 operation 施加，
// 保证"读不要求幂等键"这条语义在两个协议上一致，而不是靠 HTTP Method 猜。
func RequestNo() middleware.Middleware {
	return func(next middleware.Handler) middleware.Handler {
		return func(ctx context.Context, req any) (any, error) {
			v, err := pullRequestNo(ctx)
			if err != nil {
				// 只有"缺失"可放行（只读接口）；格式非法一律拒。
				if !kerrors.Is(err, ErrRequestNoMissing) {
					return nil, err
				}
				return next(ctx, req)
			}
			return next(context.WithValue(ctx, requestNoKey{}, v), req)
		}
	}
}

// RequireRequestNo 强制要求幂等键，只挂在写接口（operation 级）。
func RequireRequestNo() middleware.Middleware {
	return func(next middleware.Handler) middleware.Handler {
		return func(ctx context.Context, req any) (any, error) {
			v, err := pullRequestNo(ctx)
			if err != nil {
				return nil, err
			}
			return next(context.WithValue(ctx, requestNoKey{}, v), req)
		}
	}
}

func pullRequestNo(ctx context.Context) (string, error) {
	if v, ok := RequestNoFromContext(ctx); ok && v != "" {
		return v, nil
	}
	tr, ok := transport.FromServerContext(ctx)
	if !ok {
		return "", ErrRequestNoMissing
	}
	v := tr.RequestHeader().Get(HeaderRequestNo)
	if err := validRequestNo(v); err != nil {
		return "", err
	}
	return v, nil
}

func validRequestNo(v string) error {
	if v == "" {
		return ErrRequestNoMissing
	}
	if len(v) < 8 || len(v) > maxRequestNoLen {
		return ErrRequestNoInvalid
	}
	for i := 0; i < len(v); i++ {
		c := v[i]
		switch {
		case c >= 'a' && c <= 'z', c >= 'A' && c <= 'Z', c >= '0' && c <= '9', c == '-', c == '_':
		default:
			return ErrRequestNoInvalid
		}
	}
	return nil
}

// RequestNoFromContext 取已校验过的幂等键。
func RequestNoFromContext(ctx context.Context) (string, bool) {
	v, ok := ctx.Value(requestNoKey{}).(string)
	return v, ok
}
