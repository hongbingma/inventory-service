package observability

import (
	"context"
	"errors"
	"log/slog"
	"net"
	"net/http"
	"net/http/pprof"
	"time"

	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/go-kratos/kratos/v3/transport"
)

// DiagServer 是诊断端口，实现 kratos 的 transport.Server 接口，
// 因此可以直接塞进 kratos.Server(hs, gs, diag) —— 生命周期由 kratos.App 统一管，
// 不需要在 main 里手动起 goroutine（手动起的那个往往忘了优雅停）。
//
// 为什么必须独立端口：/metrics 与 pprof 是"给运维和 Profile 用的"，不能和业务端口混在一起。
// 混在一起意味着：业务端口的鉴权/限流会挡住运维；或者反过来，运维端口成了绕过业务网关的后门。
// 只监听 127.0.0.1 或内网地址，永远不对公网暴露。
type DiagServer struct {
	addr   string
	logger *slog.Logger
	srv    *http.Server
	ln     net.Listener
}

// NewDiagServer 组装 /metrics、/livez、/debug/pprof。
func NewDiagServer(addr string, p *Provider, logger *slog.Logger) *DiagServer {
	mux := http.NewServeMux()
	mux.Handle("/metrics", promhttp.HandlerFor(p.Registry, promhttp.HandlerOpts{
		// 采集过程中的错误也要暴露，否则指标静默缺失比报错更危险。
		ErrorHandling: promhttp.ContinueOnError,
	}))
	mux.HandleFunc("/livez", func(w http.ResponseWriter, _ *http.Request) {
		// 只证明"进程还能响应"，不查外部依赖：依赖挂了应该是业务接口的 503，
		// 而不是触发 k8s 重启（重启一个健康进程救不了 PG）。
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok"))
	})
	// pprof 显式注册到独立 mux，而不是 import _ "net/http/pprof" 挂到 DefaultServeMux：
	// 后者会让任何用 DefaultServeMux 的 handler 意外暴露 /debug/pprof。
	mux.HandleFunc("/debug/pprof/", pprof.Index)
	mux.HandleFunc("/debug/pprof/cmdline", pprof.Cmdline)
	mux.HandleFunc("/debug/pprof/profile", pprof.Profile)
	mux.HandleFunc("/debug/pprof/symbol", pprof.Symbol)
	mux.HandleFunc("/debug/pprof/trace", pprof.Trace)

	return &DiagServer{
		addr:   addr,
		logger: logger,
		srv: &http.Server{
			Addr:              addr,
			Handler:           mux,
			ReadHeaderTimeout: 5 * time.Second,
		},
	}
}

// Start 阻塞到服务结束，符合 kratos transport.Server 的约定。
func (d *DiagServer) Start(_ context.Context) error {
	ln, err := net.Listen("tcp", d.addr)
	if err != nil {
		return err
	}
	d.ln = ln
	d.logger.Info("diag server listening", "addr", ln.Addr().String(), "path", "/metrics,/livez,/debug/pprof")
	if err := d.srv.Serve(ln); err != nil && !errors.Is(err, http.ErrServerClosed) {
		return err
	}
	return nil
}

// Stop 优雅停：诊断端口没什么在途请求，给 2s 足够。
func (d *DiagServer) Stop(ctx context.Context) error {
	if d.ln == nil {
		return nil
	}
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	return d.srv.Shutdown(ctx)
}

// 编译期断言：DiagServer 能被 kratos.App 当成一个 server 管起来。
var _ transport.Server = (*DiagServer)(nil)
