// Package reqsnap 给"失败的请求"配一份可读的参数快照。
//
// 为什么单独一个包、而不是直接在中间件里拼字符串：
//   - 参数是 proto 消息（可能是 *v1.BatchAddInventoryRequest 这种大对象），
//     拼成字符串会丢掉结构、也会让日志变成一大坨难以搜的文本；这里直接落成 JSON 对象。
//   - 渲染只在"真的要打日志"时才发生（WARN/ERROR/慢请求），正常请求一次 JSON 都不序列化。
//   - 脱敏、截断、字段白名单集中在一个文件里，比散落在十几个 handler 里可靠得多。
package reqsnap

import (
	"encoding/json"
	"log/slog"
	"strings"

	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
)

// maxJSONBytes 单条日志里参数体的上限。
// 批量接口（BatchAddInventory 一批上千条）不打这个闸，一条日志就能把日志采集打爆。
const maxJSONBytes = 2048

// sensitiveKeys 命中即整值打码，不看原值。
// 判断标准是"这个字段出现在日志里会不会让人拿到凭证/身份"，不是"它是不是业务主键"。
var sensitiveKeys = map[string]bool{
	// 键名已归一化（小写 + 去掉 _ 与 -），所以 accessToken / access_token 命中同一条。
	"token": true, "accesstoken": true, "refreshtoken": true, "idtoken": true,
	"secret": true, "password": true, "passwd": true, "credential": true, "credentials": true,
	"authorization": true, "cookie": true, "setcookie": true, "apikey": true,
	"idcard": true, "phone": true, "mobile": true,
	"email": true, "bankcard": true, "address": true,
}

// normalizeKey 把 user_name / userName / userName-x 统一成 username 形态，
// 这样同一份名单能同时覆盖 proto（snake_case）与 JSON（camelCase）两种写法。
func normalizeKey(k string) string {
	return strings.NewReplacer("_", "", "-", "").Replace(strings.ToLower(k))
}

// Snapshot 是一次请求的"可打印视图"。
// 只在 AccessLog 中间件里构造，service/biz 层不需要关心它。
type Snapshot struct {
	Kind      string
	Operation string
	// Meta 只放白名单里的 header/metadata，见 metadataAllowed。
	Meta map[string]string
	Msg  any
}

// New 构造快照；msg 通常就是 kratos 解码后的请求对象（中间件拿到的 req）。
// 不是 proto 消息就只留 kind/operation/meta，退化成"没有参数"而不是 panic。
func New(kind, operation string, msg any) *Snapshot {
	return &Snapshot{Kind: kind, Operation: operation, Msg: msg}
}

// Attrs 返回要挂到日志上的两个字段：req（参数体 JSON）与 meta（白名单元数据）。
// 任何一步失败都只是少打一段，绝不影响请求返回。
func (s *Snapshot) Attrs() []any {
	if s == nil {
		return nil
	}
	var out []any
	if body, ok := render(s.Msg); ok {
		out = append(out, slog.Any("req", json.RawMessage(body)))
	}
	if len(s.Meta) > 0 {
		out = append(out, slog.Any("meta", s.Meta))
	}
	return out
}

// render 把请求对象转成脱敏 + 截断后的 JSON。
//
// proto 消息走 protojson（保留 proto 字段名）；其他可 JSON 化的对象走 encoding/json，
// 这样未来换成非 proto 的请求结构也不用改这里。
func render(msg any) ([]byte, bool) {
	var raw []byte
	var err error
	switch m := msg.(type) {
	case nil:
		return nil, false
	case proto.Message:
		raw, err = protojson.MarshalOptions{UseProtoNames: true, EmitUnpopulated: false}.Marshal(m)
	default:
		raw, err = json.Marshal(m)
	}
	if err != nil || len(raw) == 0 || raw[0] != '{' {
		// 只接受 JSON 对象：标量/数组形态的 req 打出来没有诊断价值。
		return nil, false
	}

	// 先解成通用结构再打码：proto 字段名和 JSON 名不一致（user_name / userName），
	// 直接在字节上做正则替换容易漏，解成 map 后按 key 大小写无关匹配最稳。
	var tree map[string]any
	if err = json.Unmarshal(raw, &tree); err != nil {
		// 解不开（理论上不会发生）就退化成"只报大小"，至少日志行仍是合法 JSON。
		return sizeOnly(len(raw)), true
	}
	mask("", tree)
	shrinkStrings(tree)
	return limit(tree), true
}

// shrinkStrings 先把超长字符串削掉：批量接口里最占体积的通常是备注/原因这类长文本，
// 削完往往就够小了，比直接丢字段损失更少。
func shrinkStrings(v any) {
	switch t := v.(type) {
	case map[string]any:
		for k, val := range t {
			if s, ok := val.(string); ok && len(s) > 128 {
				t[k] = s[:128] + "…"
				continue
			}
			shrinkStrings(val)
		}
	case []any:
		for _, item := range t {
			shrinkStrings(item)
		}
	}
}

// limit 保证输出既不超过 maxJSONBytes、又是合法 JSON。
//
// 做法：逐个字段往结果里放，放不下的整字段丢弃并在 __truncated_fields 里记账——
// 这样"哪个字段被丢了"本身也是信息，而不是一句无声的省略号。
func limit(tree map[string]any) []byte {
	kept := make(map[string]any, len(tree))
	dropped := make([]string, 0, 2)
	fits := func() bool {
		b, err := json.Marshal(kept)
		return err == nil && len(b) <= maxJSONBytes-256
	}
	for k, v := range tree {
		kept[k] = v
		if fits() {
			continue
		}
		// 数组字段（批量接口的 items）先试着"保留前 N 条"：
		// 直接整段丢掉的话，日志就只剩一句"太大"，排查时等于没有。
		if arr, ok := v.([]any); ok {
			keep := len(arr) / 2
			for keep > 0 {
				kept[k] = arr[:keep]
				if fits() {
					kept[k+"__kept"] = keep
					kept[k+"__total"] = len(arr)
					break
				}
				keep /= 2
			}
			if keep > 0 {
				continue
			}
			kept[k] = "…(" + itoa(len(arr)) + " items omitted)"
			continue
		}
		delete(kept, k)
		dropped = append(dropped, k)
	}
	if len(dropped) > 0 {
		kept["__truncated_fields"] = dropped
	}
	b, err := json.Marshal(kept)
	if err != nil || len(b) > maxJSONBytes {
		return sizeOnly(len(b))
	}
	return b
}

func sizeOnly(n int) []byte {
	return []byte(`{"__omitted":true,"__size_bytes":` + itoa(n) + `}`)
}

func itoa(n int) string {
	if n == 0 {
		return "0"
	}
	var buf [20]byte
	i := len(buf)
	for n > 0 {
		i--
		buf[i] = byte('0' + n%10)
		n /= 10
	}
	return string(buf[i:])
}

// mask 递归遍历，命中敏感 key 就把值换成 "***"。
func mask(parent string, v any) {
	switch t := v.(type) {
	case map[string]any:
		for k, val := range t {
			if sensitiveKeys[normalizeKey(k)] {
				t[k] = "***"
				continue
			}
			mask(k, val)
		}
	case []any:
		for _, item := range t {
			mask(parent, item)
		}
	}
}

// MetadataAllowed 是元数据白名单：只放"能用来定位问题、又不含凭证"的键。
//
// 故意不放的东西：
//   - authorization / cookie / x-api-key：凭证，日志一旦外流就是事故；
//   - x-forwarded-for 全链路：属于个人数据，排查时用 trace_id 关联即可；
//   - 任意自定义 header：允许的话迟早会有人把 token 塞进来。
var MetadataAllowed = []string{
	"x-request-id", "x-request-no", "x-tenant-id", "x-user-id",
	"user-agent", "content-type", "accept",
}

// PickMeta 按白名单从 getter 里取值（getter 屏蔽 HTTP header 与 gRPC metadata 的差异）。
func PickMeta(get func(string) string) map[string]string {
	out := make(map[string]string, len(MetadataAllowed))
	for _, k := range MetadataAllowed {
		if v := strings.TrimSpace(get(k)); v != "" {
			if len(v) > 256 { // user-agent 可能很长，别让它主导日志
				v = v[:256] + "…"
			}
			out[k] = v
		}
	}
	return out
}
