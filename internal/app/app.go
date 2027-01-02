// Package app 是唯一的装配入口：把配置变成可运行的 kratos.App。
//
// 这里刻意手写，不用代码生成器（google/wire 已于 2025-08 归档，且在新 Go 版本
// 上会 panic）。手写的收益很直接：依赖顺序、错误传播、清理顺序都是可见的源码，
// 出问题时看这一个文件就够，不需要"生成物与源码是否同步"这类问题。
//
// 装配顺序 = 依赖顺序：
//
//	conf → pgxpool → redis → data → bucket store → biz → service
//	     → middleware set → http/grpc server → kratos.App
//
// 清理顺序 = 装配的逆序，且**先停后台循环**再关连接池：
// 反过来的话，loop 会在池已关闭后继续尝试写库。
package app

import (
	"context"
	"log/slog"
	"time"

	"github.com/go-kratos/kratos/v3"
	kgrpc "github.com/go-kratos/kratos/v3/transport/grpc"
	khttp "github.com/go-kratos/kratos/v3/transport/http"
	"google.golang.org/protobuf/types/known/durationpb"

	"github.com/hongbingma/inventory-service/internal/biz"
	"github.com/hongbingma/inventory-service/internal/conf"
	"github.com/hongbingma/inventory-service/internal/data"
	"github.com/hongbingma/inventory-service/internal/data/bucket"
	"github.com/hongbingma/inventory-service/internal/maintenance"
	"github.com/hongbingma/inventory-service/internal/observability"
	"github.com/hongbingma/inventory-service/internal/server"
	"github.com/hongbingma/inventory-service/internal/service"
)

// New 组装整个服务。
//
// 返回的 cleanup 是"进程退出前必须调用一次"的清理链，main 里 defer 它。
// 若中途任何一步失败，已经建立的资源会在这里就地回滚，不会泄漏连接池/Redis。
func New(cServer *conf.Server, cData *conf.Data, cApp *conf.App, cObs *conf.Observability, logger *slog.Logger, obs *observability.Provider, version string) (*kratos.App, func(), error) {
	// 存储层插桩只取两样东西：tracer（开子 span）与 metrics（记直方图）。
	// 传接口而不是整个 Provider，data 因此不需要认识 kratos/conf。
	inst := data.Instrumentation{Tracer: obs.Tracer(), Metrics: obs.Metrics}

	pool, err := data.NewPgxPool(cData.GetDatabase().GetSource(), cData.GetDatabase().GetMaxConns(), inst)
	if err != nil {
		return nil, nil, err
	}
	// 连接池排队时长走 pool.Stat()：pgx 的 QueryTracer 从拿到连接才计时，
	// "卡在等连接"这一段它看不见，只能从池子的累计量里算。
	obs.Metrics.RegisterDBPool(func() observability.PoolStat { return pool.Stat() })

	// addrs 优先，addr 兜底：多节点没法用单地址表达，但单节点配置不该被迫写数组。
	redisAddrs := cData.GetRedis().GetAddrs()
	if len(redisAddrs) == 0 && cData.GetRedis().GetAddr() != "" {
		redisAddrs = []string{cData.GetRedis().GetAddr()}
	}
	rdb, cleanupRedis, err := data.NewRedis(redisAddrs, inst)
	if err != nil {
		pool.Close()
		return nil, nil, err
	}

	// NewData 的 cleanup 已经包含 pool.Close()，所以下面不再重复关池。
	d, cleanupData, err := data.NewData(pool)
	if err != nil {
		cleanupRedis()
		pool.Close()
		return nil, nil, err
	}

	// 键族 TTL 是运维参数（conf.App.Bucket），三个分开配：key/marker/gate
	// 回答三个不同的问题，其中一个（marker）配错会改语义。见 docs/adr/0011。
	bopt := bucket.Options{
		KeyTTL:      durOf(cApp.GetBucket().GetKeyTtl()),
		MarkerTTL:   durOf(cApp.GetBucket().GetMarkerTtl()),
		GateTTL:     durOf(cApp.GetBucket().GetGateTtl()),
		InflightTTL: durOf(cApp.GetBucket().GetInflightTtl()),
	}
	for _, w := range bopt.Warnings() {
		logger.Warn("bucket ttl config: " + w)
	}

	// rdb 为 nil 时返回 nil 接口（而非 typed-nil），biz 靠它判空走纯 DB 路径。
	store, err := bucket.NewStore(rdb, bopt)
	if err != nil {
		cleanupData()
		cleanupRedis()
		return nil, nil, err
	}

	// *Data 一个实例同时充当 Transaction 与四个仓储（见 internal/data 的接口断言）。
	// obs.Metrics 满足 biz.SettleMetrics（结构化接口，biz 不认识 prometheus）。
	// 结算循环停摆是"对外看不出来"的故障：扣减照常成功，只有 wq 不涨。
	// obs.Metrics 同时满足 biz.DrainMetrics：收口前的排空属于"后台维护"，和结算一样
	// 平时看不见（只体现为编辑变慢或偶发少卖），必须自己在 /metrics 上留信号。
	// nudge 把"落账了该结算"从退避上限（30s）压回百毫秒级（见 biz/nudge.go）。
	// rdb 为 nil 时 NewNudge 收 nil，biz 侧靠 u.nudge == nil 判空 —— 纯 DB 路径不受影响。
	uc := biz.NewUsecase(d, d, d, d, d, store, cApp, obs.Metrics, obs.Metrics, obs.Metrics,
		data.NewNudge(rdb, 0))

	// 分区滚动是控制面任务：与请求路径无关，放在最终装配处，和后台 loop 一起管生命周期。
	// 用独立的 *Janitor 而不是塞进 Usecase：它的依赖只有连接池，塞进 biz 会把
	// "DDL 权限" 混进业务对象里（biz 应当连 pgx 都不认识）。
	var stopJanitor func()
	if cApp.GetPartition().GetEnabled() {
		pc := cApp.GetPartition()
		var interval time.Duration
		if d := pc.GetInterval(); d != nil {
			interval = time.Duration(d.GetSeconds())*time.Second + time.Duration(d.GetNanos())
		}
		jan := maintenance.New(pool, maintenance.Config{
			Schema:   pc.GetSchema(),
			Table:    pc.GetTable(),
			Ahead:    int(pc.GetAheadMonths()),
			Retain:   int(pc.GetRetainMonths()),
			Interval: interval,
		}, logger, obs.Registry)
		stopJanitor = jan.Start(context.Background())
	}
	// 孤儿键巡检：TTL 是安全网，巡检是止损。以 lock_order 的终态为准，
	// 回收"Drop 失败"留下的键族；单实例（advisory lock）+ 有界（batch）。
	var stopReaper func()
	oc := cApp.GetBucket().GetOrphan()
	if rdb != nil && !oc.GetDisabled() {
		rp := maintenance.NewReaper(pool,
			func(ctx context.Context, cursor uint64, count int64) ([]int64, uint64, error) {
				return bucket.ScanFamilies(ctx, rdb, cursor, count)
			},
			func(ctx context.Context, lockOrderID int64) error {
				return bucket.DropFamily(ctx, rdb, lockOrderID)
			},
			maintenance.OrphanConfig{
				Interval: durOf(oc.GetInterval()),
				Batch:    int(oc.GetBatch()),
			}, logger, obs.Registry)
		stopReaper = rp.Start(context.Background())
	}

	svc := service.New(uc)
	mws := server.NewMiddlewareSet(cApp, cObs, obs, logger)

	hs := server.NewHTTPServer(cServer, cApp, svc, mws)
	gs := server.NewGRPCServer(cServer, cApp, svc, mws)
	// 诊断端口当成一个普通 kratos server 管：生命周期、优雅停机全部复用 kratos.App，
	// 不在 main 里手起 goroutine（那样最容易漏掉停）。
	diag := observability.NewDiagServer(cObs.GetMetricsAddr(), obs, logger)

	// 后台循环（落账/回收/排期/对账）在这里启动，返回的 stop 挂到 BeforeStop：
	// 收到 SIGTERM 后先停循环、再停传输层，避免"HTTP 已关但仍在写库"的半截状态。
	stopLoops := uc.Start(context.Background(), cApp)

	kapp := newKratosApp(logger, version, hs, gs, diag, stopLoops)

	cleanup := func() {
		stopLoops()
		if stopJanitor != nil {
			stopJanitor()
		}
		if stopReaper != nil {
			stopReaper()
		}
		cleanupData() // 内部会 pool.Close()
		cleanupRedis()
	}
	return kapp, cleanup, nil
}

// durOf 把 proto 的 Duration 折成 time.Duration；nil 返回 0，由下游各自取默认值
// （默认值只在 data/bucket 与 maintenance 的 withDefaults 里定义一次，避免两处不一致）。
func durOf(d *durationpb.Duration) time.Duration {
	if d == nil {
		return 0
	}
	return d.AsDuration()
}

func newKratosApp(logger *slog.Logger, version string, hs *khttp.Server, gs *kgrpc.Server, diag *observability.DiagServer, stopLoops func()) *kratos.App {
	return kratos.New(
		kratos.Name("inventory-service"),
		kratos.Version(version),
		kratos.Logger(logger),
		kratos.Server(hs, gs, diag),
		// StopTimeout 是"优雅停机最多等多久"，必须短于平台的 stop_grace_period
		// （compose 里是 20s）—— 否则平台先 SIGKILL，我们等的这 15s 白等，
		// 而且在途请求是被硬杀而不是被拒绝。
		kratos.StopTimeout(15*time.Second),
		kratos.BeforeStop(func(context.Context) error {
			// stop 幂等：BeforeStop 与 cleanup 都可能触发，重复调用是安全的
			stopLoops()
			return nil
		}),
	)
}
