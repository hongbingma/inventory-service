// 服务入口：只做三件事 —— 读配置、调 internal/app、跑 kratos。
//
// 所有装配（连接池、仓储、用例、中间件、路由）都在 internal/app 里，
// 这个文件刻意不含任何业务细节。
package main

import (
	"context"
	"flag"
	"fmt"
	"log/slog"
	"net/url"
	"os"
	"strings"

	kconfig "github.com/go-kratos/kratos/v3/config"
	"github.com/go-kratos/kratos/v3/config/env"
	"github.com/go-kratos/kratos/v3/config/file"

	"github.com/hongbingma/inventory-service/internal/app"
	"github.com/hongbingma/inventory-service/internal/conf"
	"github.com/hongbingma/inventory-service/internal/observability"
)

// version 进 resource、kratos.Version 与 build_info 指标：链路和指标里都要能回答
// "这条慢的是哪版"。它是 var 而不是 const，因为要在编译期由 ldflags 注入：
//
//	go build -ldflags "-X main.version=$(git describe --tags --always --dirty)"
//
// 硬编码常量的问题是它永远不随 tag 变，最后谁也不知道线上跑的到底是哪一版。
var version = "dev"

var (
	flagconf string
	flagpid  string
)

func init() {
	flag.StringVar(&flagconf, "conf", "../../configs", "config path, eg: -conf configs")
	// pid 文件：给"真崩溃"演练用。
	//
	// 为什么不是运维辅助：容器/云主机里进程名会被截到 15 字符（inventory-servi），
	// pgrep -x 匹配不上、ss -ltnp 又因为权限拿不到 pid，于是"kill -9 造漂移"这种
	// 演练永远跑不起来。自己写一个 pid 文件是唯一不依赖外部工具的做法。
	flag.StringVar(&flagpid, "pid-file", "", "启动后把 pid 写到该文件，退出时删除（崩溃演练/运维定位）")
}

func main() {
	flag.Parse()
	bc := loadConfig()

	// 日志级别的来源是配置（启动时定，不热改）：跨服务排查时"哪一版开了 debug"必须可复现。
	level := observability.LogLevel(slog.Default(), bc.GetObservability().GetLogLevel())
	logger := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: level}))
	slog.SetDefault(logger)
	logConfigSource(logger, bc)

	// 可观测性先于业务初始化：业务一起来就有 trace_id 和 /metrics，
	// 否则前几秒的请求是"黑盒"，而这几秒往往正是发布出问题的时候。
	obs, err := observability.New(context.Background(), bc.GetObservability(), version)
	if err != nil {
		panic(err)
	}
	defer func() {
		// 冲刷未导出的 span；这里用独立 ctx，不能被已取消的 ctx 带死。
		if cerr := obs.Close(context.Background()); cerr != nil {
			logger.Warn("observability shutdown", "err", cerr)
		}
	}()

	kapp, cleanup, err := app.New(bc.Server, bc.Data, bc.App, bc.GetObservability(), logger, obs, version)
	if err != nil {
		panic(err)
	}
	defer cleanup()

	logger.Info("inventory-service starting",
		"http", bc.GetServer().GetHttp().GetAddr(),
		"grpc", bc.GetServer().GetGrpc().GetAddr(),
		// 集群模式下 addr 是空的，只看 addr 会打出一条 "redis": false 的误导日志。
		"redis_addr", bc.GetData().GetRedis().GetAddr(),
		"redis_addrs", strings.Join(bc.GetData().GetRedis().GetAddrs(), ","),
		"metrics", bc.GetObservability().GetMetricsAddr(),
		"trace_endpoint", bc.GetObservability().GetTrace().GetEndpoint(),
		"version", kapp.Version())

	// pid 文件写在 Run 之前：Run 会阻塞到收到信号为止，写在后面等于永远不写。
	// 它**不保证被删除**——kill -9 没有 defer 可跑，残留的 pid 属于预期，读的人要自己校验存活。
	if flagpid != "" {
		if werr := os.WriteFile(flagpid, []byte(fmt.Sprintf("%d\n", os.Getpid())), 0o644); werr != nil {
			logger.Warn("write pid file failed", "path", flagpid, "err", werr)
		} else {
			logger.Info("pid file written", "path", flagpid, "pid", os.Getpid())
		}
	}

	if err := kapp.Run(); err != nil {
		logger.Error("app run failed", "err", err)
		panic(err)
	}
}

// loadConfig 的优先级：环境变量 > 配置文件 > 代码默认值。
//
// v3 的 config API 是 New + Load + Scan（不再有顶层 Load 函数）。
// file source 用 protojson 解析 YAML（DiscardUnknown），所以 Duration 必须写成
// "10s" 这种字符串；env source 会把 INVENTORY_ 前缀剥掉后按键合并，
// 因此 INVENTORY_DATA_DATABASE_SOURCE 这类嵌套键也能覆盖配置文件。
func loadConfig() *conf.Bootstrap {
	guardConfigPath(flagconf)
	var bc conf.Bootstrap
	c := kconfig.New(
		kconfig.WithSource(
			file.NewSource(flagconf),
			env.NewSource("INVENTORY_"),
		),
	)
	if err := c.Load(); err != nil {
		if !os.IsNotExist(err) {
			panic(fmt.Sprintf("读取配置失败: %v", err))
		}
		slog.Default().Warn("config file not found, fallback to env", "path", flagconf)
	}
	if err := c.Scan(&bc); err != nil {
		panic(fmt.Sprintf("解析配置失败: %v", err))
	}
	_ = c.Close()
	applyDefaults(&bc)
	return &bc
}

// guardConfigPath 拦住 `-conf <目录>` 这种写法。
//
// kratos 的 file source 遇到目录会把目录下**所有**非隐藏文件读进来按文件名顺序合并，
// configs/ 里同时有 config.yaml（本机 unix socket）和 config.docker.yaml（compose 服务名）时，
// 谁赢取决于文件名排序，症状是"容器起来了但连的是宿主的 /tmp/invpg"。
// 这种错误不报出来，排查要从"为什么 DSN 不对"一路问到 source 实现，代价太高。
func guardConfigPath(path string) {
	fi, err := os.Stat(path)
	if err != nil || !fi.IsDir() {
		return
	}
	entries, _ := os.ReadDir(path)
	var names []string
	for _, e := range entries {
		if !e.IsDir() && !strings.HasPrefix(e.Name(), ".") {
			names = append(names, e.Name())
		}
	}
	if len(names) > 1 {
		panic(fmt.Sprintf("配置路径 %q 是目录且含 %d 个文件 %v，会被合并（后加载的覆盖前面的）。"+
			"请指到具体文件，例如 -conf %s/config.yaml", path, len(names), names, path))
	}
}

// logConfigSource 把"实际加载了哪份配置、连的是哪个库"打一行出来。
// 容器里最常见的翻车就是配置指错文件，日志里有这一行，一眼就能对。
func logConfigSource(logger *slog.Logger, bc *conf.Bootstrap) {
	logger.Info("config loaded",
		"path", flagconf,
		"db", redactDSN(bc.GetData().GetDatabase().GetSource()),
		"redis", bc.GetData().GetRedis().GetAddr(),
		"rate_limit", bc.GetApp().GetRateLimit(),
		"request_timeout", bc.GetApp().GetRequestTimeout().AsDuration().String(),
	)
}

// redactDSN 只保留"哪个 host/哪个库"，密码一律抹掉：日志会被 Promtail 收走并落盘。
func redactDSN(dsn string) string {
	if dsn == "" {
		return ""
	}
	// 含 unix socket 形式（postgresql://user@/db?host=/tmp/invpg，Host 为空），
	// 所以不能只走 u.Redacted()——那样会原样吐出带密码的 DSN。
	if u, err := url.Parse(dsn); err == nil && u.Scheme != "" {
		if u.User != nil {
			u.User = url.User(u.User.Username())
		}
		return u.String()
	}
	return dsn
}

// applyDefaults 把"能跑起来"的最小默认值补齐。
//
// 保留 proto 的 GetXxx 语义（nil 表示未配置），只在启动时兜底一次，
// 这样运行期所有读取路径都不需要反复判空。
func applyDefaults(bc *conf.Bootstrap) {
	if bc.Server == nil {
		bc.Server = &conf.Server{}
	}
	if bc.Server.Http == nil {
		bc.Server.Http = &conf.Server_HTTP{}
	}
	if bc.Server.Grpc == nil {
		bc.Server.Grpc = &conf.Server_GRPC{}
	}
	if bc.Data == nil {
		bc.Data = &conf.Data{}
	}
	if bc.App == nil {
		bc.App = &conf.App{}
	}
	if bc.Observability == nil {
		bc.Observability = &conf.Observability{}
	}
	// 诊断端口只给本机/内网：默认绑 127.0.0.1，容器里由部署覆盖成 0.0.0.0 并靠网络策略隔离。
	if bc.Observability.MetricsAddr == "" {
		bc.Observability.MetricsAddr = "127.0.0.1:6060"
	}
	if bc.Observability.LogLevel == "" {
		bc.Observability.LogLevel = "info"
	}
	// INVENTORY_DSN 是 v1 就有的老约定，容器/脚本按它跑；这里保持兼容。
	if v := os.Getenv("INVENTORY_DSN"); v != "" {
		bc.Data.Database = &conf.Data_Database{Source: v}
	}
}
