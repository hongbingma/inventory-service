package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/go-kratos/kratos/v3/errors"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"

	v1 "github.com/hongbingma/inventory-service/api/inventory/v1"
)

// loadClient 是两个协议共用的最小面：备料 + 扣减 + 读库存。
// 统一成这一层，是为了让 load / soak 的统计口径不因协议不同而漂移。
type loadClient interface {
	AddInventory(ctx context.Context, in *v1.AddInventoryRequest) (int64, error)
	Lock(ctx context.Context, in *v1.LockRequest) (int64, error)
	// Deduct 返回 reason 字符串（"OK" 表示成功）。
	Deduct(ctx context.Context, in *v1.DeductRequest, requestNo string) string
	Get(ctx context.Context, inventoryID int64) (*v1.GetReply, error)
	// ReconcileInventory 走运维面接口读全量四个记账量。商户面 Get 只剩一个 sq，
	// 压测要判断"扣了没记账"必须看 wq，所以这里单独开一条读。
	ReconcileInventory(ctx context.Context, inventoryID int64) (*v1.ReconcileInventoryReply, error)
	// SetQuantity 编辑库存（写绝对值）。混合压测用它模拟"商家补货"：
	// 只往上加，走直改快路径，不关桶、不影响正在跑的扣减。
	// 返回 (mode, reason)：mode 是服务端回报的路径（DIRECT/COLLECT…），reason == "OK" 表示成功。
	SetQuantity(ctx context.Context, in *v1.SetInventoryQuantityRequest, requestNo string) (string, string)
	// Probe 判断"服务是否已经在响应"。读一个不存在的 id 即可：
	// 只要回的是业务错误（NOT_FOUND）就算就绪，只有连接层错误才算没起来。
	Probe(ctx context.Context) error
	Close()
}

func dial(kind, addr string, timeout time.Duration) (loadClient, error) {
	if kind == "http" {
		return &httpClient{base: "http://" + addr, timeout: timeout, hc: &http.Client{
			Timeout: timeout,
			Transport: &http.Transport{
				MaxIdleConns:        2048,
				MaxIdleConnsPerHost: 2048,
				IdleConnTimeout:     90 * time.Second,
			},
		}}, nil
	}
	conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return nil, err
	}
	return &grpcClient{cc: conn, c: v1.NewInventoryClient(conn), timeout: timeout}, nil
}

type grpcClient struct {
	cc      *grpc.ClientConn
	c       v1.InventoryClient
	timeout time.Duration
}

func (g *grpcClient) AddInventory(ctx context.Context, in *v1.AddInventoryRequest) (int64, error) {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	ctx = metadata.AppendToOutgoingContext(ctx, "x-request-no", newRequestNo("add"))
	rep, err := g.c.AddInventory(ctx, in)
	if err != nil {
		return 0, err
	}
	return rep.GetInventoryId(), nil
}

func (g *grpcClient) Lock(ctx context.Context, in *v1.LockRequest) (int64, error) {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	ctx = metadata.AppendToOutgoingContext(ctx, "x-request-no", newRequestNo("lock"))
	rep, err := g.c.Lock(ctx, in)
	if err != nil {
		return 0, err
	}
	return rep.GetLockOrderId(), nil
}

func (g *grpcClient) Deduct(ctx context.Context, in *v1.DeductRequest, requestNo string) string {
	// 关键：请求自己的 deadline 不能继承"压测窗口 deadline"。
	// 继承的话，窗口结束前最后几微秒发出的请求，gRPC 会把一个"马上就要到期"的 deadline
	// 传给服务端，服务端立刻报 504 TIMEOUT（延迟只有几毫秒），客户端又把它当真实失败统计，
	// 于是收尾那一瞬间凭空冒出几百条 504，把错误率统计搞脏。
	// 这里改成"脱离窗口取消 + 自己的超时"：在途请求要么真的成功、要么真的超时。
	rctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), g.timeout)
	defer cancel()
	rctx = metadata.AppendToOutgoingContext(rctx, "x-request-no", requestNo)
	_, err := g.c.Deduct(rctx, in)
	return reasonOf(err)
}

func (g *grpcClient) SetQuantity(ctx context.Context, in *v1.SetInventoryQuantityRequest, requestNo string) (string, string) {
	// 同 Deduct：脱离压测窗口的取消，只留自己的超时。
	rctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), g.timeout)
	defer cancel()
	rctx = metadata.AppendToOutgoingContext(rctx, "x-request-no", requestNo)
	rep, err := g.c.SetInventoryQuantity(rctx, in)
	if err != nil {
		return "", reasonOf(err)
	}
	return rep.GetMode().String(), "OK"
}

func (g *grpcClient) Get(ctx context.Context, id int64) (*v1.GetReply, error) {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	return g.c.Get(ctx, &v1.GetRequest{InventoryId: id})
}

func (g *grpcClient) ReconcileInventory(ctx context.Context, id int64) (*v1.ReconcileInventoryReply, error) {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	return g.c.ReconcileInventory(ctx, &v1.ReconcileInventoryRequest{InventoryId: id})
}

func (g *grpcClient) Probe(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	_, err := g.c.Get(ctx, &v1.GetRequest{InventoryId: -1})
	if err == nil {
		return nil
	}
	if st, ok := status.FromError(err); ok && st.Code() == codes.Unavailable {
		return err
	}
	return nil
}

func (g *grpcClient) Close() { _ = g.cc.Close() }

type httpClient struct {
	base    string
	hc      *http.Client
	timeout time.Duration
}

func (h *httpClient) post(ctx context.Context, path string, in proto.Message, out proto.Message, requestNo string) error {
	body, err := protojson.MarshalOptions{UseProtoNames: false}.Marshal(in)
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, h.base+path, bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("content-type", "application/json")
	if requestNo != "" {
		req.Header.Set("x-request-no", requestNo)
	}
	resp, err := h.hc.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	raw, _ := io.ReadAll(resp.Body)
	if resp.StatusCode == http.StatusOK {
		if out == nil {
			return nil
		}
		return protojson.Unmarshal(raw, out)
	}
	// kratos 的错误体是 {"code":409,"reason":"...","message":"..."}：
	// 还原成 reason，让两种协议的统计口径完全一致。
	var e struct {
		Code    int    `json:"code"`
		Reason  string `json:"reason"`
		Message string `json:"message"`
	}
	if jerr := json.Unmarshal(raw, &e); jerr != nil || e.Reason == "" {
		return &httpReasonError{reason: "TRANSPORT", detail: fmt.Sprintf("HTTP %d %s", resp.StatusCode, strings.TrimSpace(string(raw)))}
	}
	return &httpReasonError{reason: e.Reason, detail: e.Message}
}

func (h *httpClient) get(ctx context.Context, path string, out proto.Message) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, h.base+path, nil)
	if err != nil {
		return err
	}
	resp, err := h.hc.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	raw, _ := io.ReadAll(resp.Body)
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("HTTP %d %s", resp.StatusCode, strings.TrimSpace(string(raw)))
	}
	return protojson.Unmarshal(raw, out)
}

func (h *httpClient) AddInventory(ctx context.Context, in *v1.AddInventoryRequest) (int64, error) {
	var out v1.AddInventoryReply
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if err := h.post(ctx, "/api/v1/inventory", in, &out, newRequestNo("add")); err != nil {
		return 0, err
	}
	return out.GetInventoryId(), nil
}

func (h *httpClient) Lock(ctx context.Context, in *v1.LockRequest) (int64, error) {
	var out v1.LockReply
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if err := h.post(ctx, "/api/v1/inventory/lock", in, &out, newRequestNo("lock")); err != nil {
		return 0, err
	}
	return out.GetLockOrderId(), nil
}

func (h *httpClient) Deduct(ctx context.Context, in *v1.DeductRequest, requestNo string) string {
	var out v1.DeductReply
	// 同上：不要继承压测窗口的 deadline（见 grpcClient.Deduct 的说明）。
	rctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), h.timeout)
	defer cancel()
	if err := h.post(rctx, "/api/v1/inventory/deduct", in, &out, requestNo); err != nil {
		if re, ok := err.(*httpReasonError); ok {
			return re.reason
		}
		return "TRANSPORT"
	}
	return "OK"
}

func (h *httpClient) SetQuantity(ctx context.Context, in *v1.SetInventoryQuantityRequest, requestNo string) (string, string) {
	var out v1.SetInventoryQuantityReply
	rctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), h.timeout)
	defer cancel()
	path := fmt.Sprintf("/api/v1/inventory/%d/quantity", in.GetInventoryId())
	if err := h.post(rctx, path, in, &out, requestNo); err != nil {
		if re, ok := err.(*httpReasonError); ok {
			return "", re.reason
		}
		return "", "TRANSPORT"
	}
	return out.GetMode().String(), "OK"
}

func (h *httpClient) Get(ctx context.Context, id int64) (*v1.GetReply, error) {
	var out v1.GetReply
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if err := h.get(ctx, fmt.Sprintf("/api/v1/inventory/%d", id), &out); err != nil {
		return nil, err
	}
	return &out, nil
}

func (h *httpClient) ReconcileInventory(ctx context.Context, id int64) (*v1.ReconcileInventoryReply, error) {
	var out v1.ReconcileInventoryReply
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if err := h.post(ctx, fmt.Sprintf("/api/v1/inventory/%d/reconcile", id), &v1.ReconcileInventoryRequest{InventoryId: id}, &out, newRequestNo("rec")); err != nil {
		return nil, err
	}
	return &out, nil
}

func (h *httpClient) Probe(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, h.base+"/api/v1/inventory/-1", nil)
	if err != nil {
		return err
	}
	resp, err := h.hc.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	_, _ = io.Copy(io.Discard, resp.Body)
	return nil // 有任何 HTTP 响应就说明 handler 在跑
}

func (h *httpClient) Close() { h.hc.CloseIdleConnections() }

// httpReasonError 只用来把 reason 从 HTTP 错误体里带出来，不做别的。
type httpReasonError struct {
	reason string
	detail string
}

func (e *httpReasonError) Error() string { return e.reason + ": " + e.detail }

// newRequestNo 给备料类调用产生幂等键；压测主循环用的是 reqFactory 里的派生键。
func newRequestNo(prefix string) string {
	return fmt.Sprintf("%s-%d", prefix, time.Now().UnixNano())
}

func reasonOf(err error) string {
	if err == nil {
		return "OK"
	}
	if e := errors.FromError(err); e != nil {
		if e.Reason != "" {
			return e.Reason
		}
		return fmt.Sprintf("CODE_%d", e.Code)
	}
	return "TRANSPORT"
}
