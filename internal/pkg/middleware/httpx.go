// Package middleware 放横切关注点：幂等键、超时、限流、HTTP 编解码。
package middleware

import (
	"bytes"
	"io"
	"net/http"

	khttp "github.com/go-kratos/kratos/v3/transport/http"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
)

// maxBodyBytes 是请求体上限。热路径请求只有几十字节，64KB 足够，
// 超出直接 400：不把带宽和内存留给"随手构造的巨大 JSON"。
const maxBodyBytes = 64 << 10

// DecodeRequest 是 proto-first 的 HTTP 请求解码。
//
// kratos v3 把 encoding/json 与 encoding/protojson 拆成两个 codec，而
// Content-Type: application/json 默认落到 encoding/json —— 用它 Unmarshal 一个
// *xxxRequest（proto 消息）会直接返回 CODEC/400。本服务所有请求体都是 proto 消息，
// 所以统一走 protojson；非 proto 值（例如健康检查的 map）回退默认实现。
//
// 用 khttp.RequestDecoder(platform.DecodeRequest) 装上，不要指望 "_ \"encoding/protojson\"" 兜底：
// 它注册的 subtype 不是 "json"。
func DecodeRequest(r *http.Request, v any) error {
	msg, ok := v.(proto.Message)
	if !ok {
		return khttp.DefaultRequestDecoder(r, v)
	}
	r.Body = http.MaxBytesReader(nil, r.Body, maxBodyBytes) // 先封顶，再读
	data, err := io.ReadAll(r.Body)
	r.Body = io.NopCloser(bytes.NewReader(data)) // 允许后续再次读取
	if err != nil {
		return err
	}
	if len(data) == 0 {
		return nil
	}
	// 不 DiscardUnknown：契约阶段宁可 400，也不要静默吞掉调用方拼错的字段。
	return protojson.UnmarshalOptions{DiscardUnknown: false}.Unmarshal(data, msg)
}

// EncodeResponse 与之对称：protojson + proto 原名（request_no 而不是 requestNo）。
func EncodeResponse(w http.ResponseWriter, r *http.Request, v any) error {
	msg, ok := v.(proto.Message)
	if !ok {
		return khttp.DefaultResponseEncoder(w, r, v)
	}
	data, err := protojson.MarshalOptions{UseProtoNames: true, EmitUnpopulated: true}.Marshal(msg)
	if err != nil {
		return err
	}
	w.Header().Set("Content-Type", "application/json")
	_, err = w.Write(data)
	return err
}
