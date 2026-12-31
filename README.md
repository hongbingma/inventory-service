# inventory-kratos —— kratos v3 + sqlc 版库存服务

同一套业务语义（v1 的 `inventory-service`）按 kratos v3 的 canonical 布局 + sqlc 重写。
目的不是"再写一遍"，而是把 v1 里混在一起的**边界**显式拆开：传输层 / 用例层 / 数据层 / 编排事务。

> 19 个 RPC，18 个 HTTP 路由，45 个 Go 文件，全部 `go build` 通过，`test/http/smoke.sh` 45 项断言全绿。

## 一、目录结构与分层

```
api/inventory/v1/          proto + 三件生成物（pb / grpc / http）
internal/conf/             conf.proto + 配置类型（kratos "配置即 proto"）
internal/app/              **唯一装配入口**：conf → pool → redis → data → biz → service → server → App
internal/server/           传输层装配：地址、超时、中间件链、registerOps、/docs
internal/service/          薄 handler：参数校验 + 错误映射，不碰 SQL
internal/biz/              领域模型 + 仓储接口 + **事务编排** + 后台循环
internal/data/             sqlc 查询实现 + 手写批量 SQL + Redis 分桶
internal/data/db/          sqlc 生成物（不要手改）
internal/pkg/errs/         错误目录渲染（枚举 → HTTP 码 + 文案）
internal/pkg/requestno/    幂等键中间件
internal/pkg/middleware/   超时、限流、protojson 编解码
sqlc/{schema,queries}      建表脚本 + 查询定义（唯一 SQL 真源）
test/http/smoke.sh         HTTP 契约冒烟（curl，45 断言）
docs/{openapi.json,swagger.html,errors.md,adr}
scripts/gen_error_doc.py  从 errors.proto 生成错误文档并注入 openapi
```

职责边界（这是本次重写的核心，其它都是配菜）：

| 层 | 有 | 绝不有 |
|---|---|---|
| service | 字段校验、proto ↔ 领域类型映射、错误码 | SQL、事务、Redis |
| biz | 不变量判定、状态机、跨仓储的语句序列（事务边界） | pgx / redis 的 import |
| data | 一条语句一个方法、分桶 Lua、错误收敛 | "先读再写再更新"的业务判断 |

## 二、事务为什么在 biz，而不是 data

v1 的做法是 `usecase.Ports`（函数集）+ `store.Store`（大接口），事务脚本沉在 store 里，
结果"业务规则"和"SQL 顺序"焊死，换存储就得重写规则。

v2 明确切开：

```go
// internal/biz/repo.go
type Transaction interface {
    InTx(ctx context.Context, fn func(ctx context.Context) error) error
}
```

- data 只提供**原子动作**：`LockInventoryForUpdate`、`SettleInventory`、`AdvanceWatermark`…每一条都是 sqlc 生成查询。
- 事务边界由 biz 用 `tx.InTx(ctx, fn)` 划定，`fn` 里的每个 repo 调用都会自动从 ctx 取到同一个 `*db.Queries`（`internal/data/tx.go`）。
- 在事务外调用写方法直接报错（`mustTx()`），杜绝"以为在事务里其实不在"。

这条约束把"kratos 强制 `service→biz→data` 的风险点"变成了显式收益：
**数据层不承载业务顺序，用例层不 import 具体数据库**，测试可以只替换 repo 接口。

## 三、sqlc 的覆盖范围与唯一例外

读路径 + 所有单语句写，全部由 sqlc 生成（`internal/data/db/*.sql.go`）。
**唯一例外**：批量落账的 3 条多列 `unnest` 语句（`internal/data/batch.go` 手写）。

原因很具体：sqlc 的 postgres 解析器不支持多参数 `unnest`，写 `unnest($1::bigint[], $2::bigint[])`
会直接报 `function unnest(unknown, ...) does not exist`。与其把批量拆成 N 次往返（正是 v1 想避免的
"批量化反而更慢"），不如保留 3 条手写语句，并在 `docs/adr/0002` 里写清边界。

调整查询也踩了个坑：sqlc 对**复用同一参数**的语句会按首个匹配列命名参数
（`sq = sq - $2 ... where sq - lq >= $2` 会把 `$2` 叫成 `Sq`），所以统一改成
`sqlc.arg(quantity)` 显式命名，生成的结构体字段才稳定。

## 四、跑起来

前置：Go 1.27、PG、Redis（Redis 可缺省，服务会自动只走 DB 路径）。

```bash
# 1) 建表（sqlc 只解析不执行，迁移要自己跑）
make migrate DSN='postgresql://postgres@/inventory_test?host=/tmp/invpg'

# 2) 编译 + 起服务
make build            # 等价：go build -tags http2legacy ./cmd/inventory-service
make run

# 3) 契约冒烟
make test-http        # 45 项断言
```

### 容器方式（不装 Go / PG / Redis 也能直接跑）

```bash
make up            # = docker compose up -d --build --wait，最后打印三个入口
# 或者：docker compose up --build          # 前台，能直接看日志
```

起来之后（宿主端口全部只绑 127.0.0.1）：

| 入口 | 地址 | 说明 |
| --- | --- | --- |
| HTTP | http://127.0.0.1:8000 | protojson；`/docs/swagger.html` 是自带文档 |
| gRPC | 127.0.0.1:9000 | 与 HTTP 同一份 service、同一套中间件 |
| 诊断 | http://127.0.0.1:6060 | `/metrics`、`/livez`、`/debug/pprof/` |
| **Grafana** | http://127.0.0.1:3000 | 指标 + 日志 + 链路一个面上看；看板 `inventory / inventory-service 总览`（匿名 Admin，仅本地） |
| Prometheus | http://127.0.0.1:9090 | 抓 `inventory:6060/metrics`，5s 一次 |
| Tempo | 127.0.0.1:4317（OTLP）/ 3200（查询） | 服务配置里 `trace.endpoint=tempo:4317`、本地采样 1.0 |
| Loki + Promtail | 127.0.0.1:3100 | Promtail 经 docker socket 抓本项目容器 stdout |
| PG | 127.0.0.1:15432 | 用户/库都是 `inventory`，密码 `inventory`（避开宿主机 5432 冲突） |
| Redis | 127.0.0.1:16379 | 无持久化，重启即空 |

首次启动时 PG 会自动执行 `sqlc/schema/*.sql`（挂到 `docker-entrypoint-initdb.d`），**不需要再跑 `make migrate`**。
（已在本机 PG 16.2 上以 `inventory` 用户逐文件验证过 5 个脚本可按序执行、产出 10 张表。）

端口被占用时不用改文件，用环境变量覆盖宿主侧即可：

```bash
HTTP_PORT=18000 DIAG_PORT=16060 PG_PORT=25432 make up
```

需要 Docker Compose v2.17+（`up --wait` 与顶层 `name:` 是 v2.17/v2.3 引入的）。

### 容器起不来怎么查（两个必看的位置）

1. **启动日志里的 `config loaded` 这一行**。它直接告诉你容器读的是哪份配置、连的哪个库：

   ```bash
   make logs | grep "config loaded"
   # {"msg":"config loaded","path":"/app/configs/config.docker.yaml",
   #  "db":"postgresql://inventory@postgres:5432/inventory","redis":"redis:6379","rate_limit":100000,...}
   ```

   如果 `path` 不是 `config.docker.yaml`，或 `db` 里出现 `/tmp/invpg`、`127.0.0.1:5432` 这类宿主地址，
   说明配置指错了文件——容器里连宿主 unix socket 必然 `no such file or directory` 然后 panic 重启。

2. **`-conf` 永远指到文件，别指目录**。kratos 的 file source 遇到目录会把目录下所有文件合并
   （`config.bench.yaml` → `config.docker.yaml` → `config.yaml`），后加载者覆盖前者。
   现在两处都做了防御：镜像里只放 `config.docker.yaml`；`-conf <目录>`（且目录里不止一个文件）启动即报错并列出文件名。

需要 Docker Compose v2.17+（`up --wait` 与顶层 `name:` 是 v2.17/v2.3 引入的）。

```bash
make test-http     # 45 项契约断言，打的就是 127.0.0.1:8000
make logs          # 跟服务日志（只看失败与慢请求，成功请求不打）
make down          # 停掉，保留数据卷
make reset         # 连数据卷删掉，重建干净库（改了 schema 后用这个）
```

并发压测见 `cmd/loadtest`：`make load CONCURRENCY=200 DURATION=30s`（吞吐/分位）、
`make soak CONCURRENCY=100 DURATION=30m`（长稳/泄漏），参数与读数说明在 `docs/loadtest.md`。

**压测要用压测配置起服务**：`make run-bench`（= `-conf configs/config.bench.yaml`，限流 100000、超时 1s）。
默认 `configs/config.yaml` 的 `rate_limit: 200` 与 `timeout: 0.03s` 是保护阈值，拿它压测
只会得到 95% 的 `RATE_LIMITED`——那不是容量，是限流器在工作。`-conf` 必须指到文件，指目录会把
同目录的多个配置合并，后加载的把前一个盖掉。

失败/慢请求日志会带**请求参数与白名单元数据**（自动脱敏、2KB 上限、配置可关），
字段说明见 `docs/observability.md` 第 10 节。

观测栈（Prometheus / Grafana / Tempo / Loki / Promtail）的选型理由、数据流、联动用法、
PromQL/LogQL/TraceQL 示例与边界，见 `docs/observability.md` 第 9 节。

容器内跑的是 `configs/config.docker.yaml`（`data.database.source` 指向服务名 `postgres`，
诊断端口监听 `0.0.0.0:6060` 再由 compose 只 publish 到宿主环回）。

**`-tags http2legacy` 不能省**：Go 1.27 下 `golang.org/x/net` 的 http2 实现被
`//go:build !(go1.27 && !http2legacy)` 排除，不带 tag 时 `http2.TrailerPrefix` 未定义，
grpc 直接编译失败。Makefile、Dockerfile、CI 三处都已固定。

## 五、接口一览（19 RPC / 18 路由）

| 域 | RPC | HTTP |
|---|---|---|
| 扣减闭环 | Deduct / Confirm / Rollback | POST /api/v1/inventory/{deduct,confirm,rollback} |
| 预锁 | Lock | POST /api/v1/inventory/lock |
| 查询 | Get / BatchGetInventory | GET /api/v1/inventory/{id}、POST /batch-get |
| 关桶 | CloseLockOrder / ReclaimLockOrder / HandoffLockOrder | POST /lock/{id}/{close,reclaim,handoff} |
| 分桶运维 | RebuildBuckets | POST /lock/{id}/buckets/rebuild |
| 对账 | ReconcileLockOrder / ReconcileInventory | POST /lock/{id}/reconcile、/{id}/reconcile |
| 排期 | CreateAutoLockPlan / ListAutoLockPlans | POST /plans、GET /auto-lock-plans |
| 库存维护 | AddInventory / BatchAddInventory / AdjustInventory | POST /inventory、/batch、/adjust |
| 运营 | MergeInventory / RecycleInventory | POST /{id}/merge、/{id}/recycle |

错误码统一在 `api/inventory/v1/errors.proto` 定义（13 个码），
文档见 `/docs/errors.md`，openapi 里也能看到每个操作可能返回哪些码：
412 库存不足 / 409 桶已关 / 400 幂等键重复 / 409 状态冲突 / 409 锁忙 / 409 未就绪 /
503 结果未知 / 400 参数非法（带字段名）/ 404 不存在 / 429 限流。

## 六、与 v1 的关键差异

| 维度 | v1 | v2（本工程） |
|---|---|---|
| 分层 | usecase.Ports 函数集 + store 大接口 | biz 领域接口（6 个）+ data 实现 |
| 事务 | 沉在 store 方法里 | `Transaction.InTx` 由 biz 编排 |
| SQL | 手写 SQL 常量 | sqlc 生成，3 条批量语句例外 |
| 参数校验 | 手写 validate.go | 保留手写，但改为 kratos 中间件挂载点（ADR-0004 待办：protovalidate） |
| 配置 | 一堆环境变量 + 手写解析 | `conf.proto` + `config.yaml` + env 源 |
| 装配 | 手写 main 拼装 | 显式装配函数 `internal/app`（无代码生成、无 DI 容器） |
| 中间件 | 自建 platform 包 | kratos 原生 middleware + `srv.Use` 作用域挂载 |

## 七、已知坑（踩过，别重复踩）

1. **Duration 只能写秒**：protojson 不认 `3ms`，必须 `0.003s`。写错启动即 panic。
2. **`srv.Use` 对同 selector 是覆盖**：同一 operation 的多个中间件必须一次传入，分两次调用会静默丢前一批，表现为"幂等键校验莫名失效"。
3. **不再使用 wire**：google/wire 已于 2025-08 归档，且在 Go 1.27 下 `go/types.StdSizes` nil panic。装配改为 `internal/app` 手写，见 ADR-0003。
4. **env 配置源是平铺 key**：`INVENTORY_DATA_DATABASE_SOURCE` 覆盖不进嵌套字段，容器里换 `config.docker.yaml`。
5. **桶接口判空必须用 nil 接口**：`bucket.NewStore` 在 rdb 为 nil 时返回 nil 接口，否则 typed-nil 装进接口后 `!= nil` 成立，请求打到 nil 指针 panic。

更多设计取舍见 `docs/adr/`：
- `0001` 分层与事务归属
- `0002` sqlc 边界与手写批量 SQL
- `0003` 装配方式与工具链（为什么从 wire 改为显式装配，含 http2legacy）
- `0004` 错误码归属：全部定义在 errors.proto，文档由脚本生成

## 八、可观测性（日志 / 指标 / 链路）

三件事统一在 `internal/observability` 初始化一次，通过 `internal/pkg/middleware` 的三个 kratos 中间件
（`Tracing` / `Metrics` / `AccessLog`）注入 **HTTP 与 gRPC 同一段链**：

```
recovery → tracing → metrics → accesslog → requestno → timeout → handler
```

- 指标：`inventory_server_handled_total{kind,operation,code,reason}`、`handling_seconds{kind,operation}`、
  `inflight_requests{kind}`、`build_info{version}`，独立 registry，从诊断端口 `127.0.0.1:6061/metrics` 暴露。
  **label 只有这四个有界维度**，sku/tenant/order_no 一律不进指标。
- 链路：SDK + OTLP/gRPC，`ParentBased(TraceIDRatioBased(ratio))`，span 名用 kratos 的 operation，
  只有 5xx 标 Error（4xx 是业务分支）；`trace.endpoint` 为空则不导出，但 trace_id 仍进日志。
- 日志：只记失败与慢请求。5xx→ERROR、4xx→WARN、成功且 >50ms→WARN `slow request`，
  每条带 `trace_id`（和链路同一个 ID）与 `request_no`。
- 诊断端口 `observability.DiagServer` 实现 kratos 的 `transport.Server`，直接进 `kratos.Server(hs, gs, diag)`，
  生命周期复用 `kratos.App`；提供 `/metrics`、`/livez`、`/debug/pprof/*`，只绑内网。

完整口径、验证命令与未做项见 `docs/observability.md`。
