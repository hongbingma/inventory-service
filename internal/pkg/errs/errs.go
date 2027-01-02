// Package errs 把错误目录渲染成 kratos error。
//
// 真源只有一个：api/inventory/v1/errors.proto。
//   - 有哪些码、HTTP 状态码、语义、调用方动作 → 全在 proto 里
//     （状态码用 kratos 官方注解 `(errors.code)`，不是靠注释文本）
//   - 中文默认文案 → 仍在 Go 侧（proto 没有"给枚举值挂长文案"的标准位置）
//
// 状态码不是手抄的：启动时从枚举描述符里读 `(errors.code)` 注解并缓存。
// 所以新增/调整错误码只需改 proto + 重新生成，Go 侧不会与契约漂移。
package errs

import (
	"strings"
	"sync"

	kerrors "github.com/go-kratos/kratos/v3/errors"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/descriptorpb"

	v1 "github.com/hongbingma/inventory-service/api/inventory/v1"
)

// ReasonPrefix 是对外契约与 proto 命名规范之间的唯一缝隙：
// lint 要求枚举值带 ERROR_REASON_ 前缀，对外 reason 只暴露简称。
const ReasonPrefix = "ERROR_REASON_"

// messages 只是"给人看的中文说明"，可以随文案迭代；
// 状态码/失败语义一律以 proto 注解为准，不要在这里再写一遍。
var messages = map[v1.ErrorReason]string{
	v1.ErrorReason_ERROR_REASON_INSUFFICIENT_STOCK: "库存不足",
	v1.ErrorReason_ERROR_REASON_SOLD_OUT:           "库存已售完",
	v1.ErrorReason_ERROR_REASON_VALIDATOR:          "请求参数不合法",
	v1.ErrorReason_ERROR_REASON_BUCKET_CLOSED:      "分桶已关闭，请用同一 x-request-no 重试",
	v1.ErrorReason_ERROR_REASON_DUPLICATE_CONFLICT: "幂等键重复但请求参数不一致",
	v1.ErrorReason_ERROR_REASON_OUTCOME_UNKNOWN:    "结局未知，请用同一 x-request-no 重试",
	v1.ErrorReason_ERROR_REASON_NOT_FOUND:          "库存不存在",
	v1.ErrorReason_ERROR_REASON_STATE_CONFLICT:     "单据状态不允许该操作",
	v1.ErrorReason_ERROR_REASON_INVALID_ARGUMENT:   "请求参数不合法",
	v1.ErrorReason_ERROR_REASON_LOCK_NOT_READY:     "静默期未过，稍后重试",
	v1.ErrorReason_ERROR_REASON_LOCK_BUSY:          "库存行正忙，请用同一 x-request-no 重试",
	v1.ErrorReason_ERROR_REASON_REQUEST_NO_MISSING: "缺少幂等键 x-request-no",
	v1.ErrorReason_ERROR_REASON_REQUEST_NO_INVALID: "幂等键 x-request-no 不合法：仅允许字母数字与 -_，长度 8..64",
	v1.ErrorReason_ERROR_REASON_RATE_LIMITED:       "请求受限，请退避后用同一 x-request-no 重试",
	v1.ErrorReason_ERROR_REASON_INTERNAL:           "内部错误",
	v1.ErrorReason_ERROR_REASON_CLIENT_CLOSED:      "调用方已关闭请求",
	v1.ErrorReason_ERROR_REASON_TIMEOUT:            "请求超出预算，请用同一 x-request-no 重试",
	v1.ErrorReason_ERROR_REASON_STALE_VERSION:      "版本号已过期，请重新读取后再调整",
	v1.ErrorReason_ERROR_REASON_SLOT_MIGRATING:     "集群正在迁移该分片（slot），请稍后用同一 x-request-no 重试",
}

var (
	codesOnce sync.Once
	codes     map[v1.ErrorReason]int32
)

// loadCodes 从枚举描述符里读 kratos 的 `(errors.code)` 注解。
//
// 为什么不用 protoc-gen-go-errors 生成：它每个码生成一对函数，但 reason 串直接取
// 枚举名原样（带 ERROR_REASON_ 前缀会破坏对外契约），也不产出任何文档。
// 读注解能得到同一份信息，代价只是一次描述符遍历（13 次）。
func loadCodes() {
	codes = make(map[v1.ErrorReason]int32, 16)
	desc := v1.ErrorReason(0).Descriptor()
	for i := 0; i < desc.Values().Len(); i++ {
		val := desc.Values().Get(i)
		opts, ok := val.Options().(*descriptorpb.EnumValueOptions)
		if !ok || opts == nil {
			continue
		}
		if !proto.HasExtension(opts, kerrors.E_Code) {
			continue
		}
		code, _ := proto.GetExtension(opts, kerrors.E_Code).(int32)
		codes[v1.ErrorReason(val.Number())] = code
	}
}

// 错误 metadata 的键名。它是契约的一部分（调用方按 key 取值），
// 所以字面量只在这里写一次，service / middleware 都引用它。
//
// 为什么要有 metadata：message 是"给人看的"，会改；机器不该去 parse 一句话。
// 字段名、退避秒数这类"调用方要据此做决定"的东西必须是独立字段。
const (
	// MetaField：INVALID_ARGUMENT 里出问题的字段名（点号表示嵌套，如 items[2].sq）。
	MetaField = "field"
	// MetaHint：VALIDATOR 上"错在哪一类"的机器可读短码（required / too_long /
	// must_be_positive / out_of_range / too_many_items）。它是给代码看的分支键，
	// 不是给人看的句子——文案改了不影响它，SDK 可以按它做统一的提示文案。
	MetaHint = "hint"
	// MetaRetryAfter：建议退避的秒数（整数、字符串形式）。出现在 LOCK_NOT_READY /
	// RATE_LIMITED / BUCKET_CLOSED 上——这三个都是"稍后重试能成功"，不给数字调用方只能瞎猜。
	MetaRetryAfter = "retry_after"
)

// Reason 返回对外的稳定 reason 串（去掉 proto 前缀）。
func Reason(r v1.ErrorReason) string {
	s := r.String()
	if strings.HasPrefix(s, ReasonPrefix) {
		return strings.TrimPrefix(s, ReasonPrefix)
	}
	return s
}

// Status 返回注解里声明的 HTTP 语义码。
func Status(r v1.ErrorReason) (int32, bool) {
	codesOnce.Do(loadCodes)
	c, ok := codes[r]
	return c, ok
}

// New 按目录渲染一个错误；没挂注解的枚举一律降级为 INTERNAL，
// 以免把未定义的码透给调用方（未定义就是实现 bug，不是契约）。
func New(r v1.ErrorReason, overrideMessage ...string) error {
	codesOnce.Do(loadCodes)
	code, ok := codes[r]
	if !ok || code == 0 {
		r = v1.ErrorReason_ERROR_REASON_INTERNAL
		code = codes[r]
	}
	if code == 0 {
		code = 500
	}
	msg := messages[r]
	if len(overrideMessage) > 0 && overrideMessage[0] != "" {
		msg = overrideMessage[0]
	}
	return kerrors.New(int(code), Reason(r), msg)
}

// NewMeta 渲染一个带 metadata 的目录错误。
//
// kratos 的 Error.Metadata 会同时出现在：HTTP 响应体的 metadata 字段、
// gRPC 的 google.rpc.ErrorInfo 详情里。所以调用方两个协议下取法一致。
func NewMeta(r v1.ErrorReason, meta map[string]string, overrideMessage ...string) error {
	e, ok := New(r, overrideMessage...).(*kerrors.Error)
	if !ok || len(meta) == 0 {
		return e
	}
	return e.WithMetadata(meta)
}

// WithMeta 给已构造好的错误补 metadata（已经是 kratos error 就合并，不是就包一层）。
func WithMeta(err error, meta map[string]string) error {
	if err == nil || len(meta) == 0 {
		return err
	}
	if e, ok := err.(*kerrors.Error); ok {
		merged := make(map[string]string, len(e.Metadata)+len(meta))
		for k, v := range e.Metadata {
			merged[k] = v
		}
		for k, v := range meta {
			merged[k] = v
		}
		return e.WithMetadata(merged)
	}
	return err
}

// NewCause 渲染并保留原始错误链：errors.Is / 日志里的 cause 都还在，
// 对外只暴露目录里的 reason 与文案。
func NewCause(r v1.ErrorReason, cause error) error {
	return New(r).(*kerrors.Error).WithCause(cause)
}

// NewMetaCause 渲染错误，同时带 metadata 与 cause。
//
// 为什么要有它而不是让调用方先 NewCause 再 WithMeta：kratos 的 *Error 是不可变的，
// WithMetadata 返回的是**新对象**，所以任何"先挂 cause、后合并 metadata"的写法都会
// 把 cause 留在旧对象上 —— 最终日志里就是 cause = <nil>（ADR-0018 实测到的那一条）。
func NewMetaCause(r v1.ErrorReason, meta map[string]string, cause error) error {
	return New(r).(*kerrors.Error).WithMetadata(meta).WithCause(cause)
}

// Catalog 返回"枚举 → 注解状态码"，供文档生成与测试遍历。
func Catalog() map[v1.ErrorReason]int32 {
	codesOnce.Do(loadCodes)
	out := make(map[v1.ErrorReason]int32, len(codes))
	for k, v := range codes {
		out[k] = v
	}
	return out
}
