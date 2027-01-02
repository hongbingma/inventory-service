# 可观测性（kratos v3）

三件事：**日志、指标、链路**。三者都在 `internal/observability` 初始化一次，通过 `internal/pkg/middleware` 里的三个 kratos 中间件注入到 HTTP 与 gRPC —— 一份实现、两个协议共用，不存在"gRPC 有 trace、HTTP 没有"的漂移。

## 1. 配置

```yaml
observability:
  metrics_addr: "127.0.0.1:6060"   # 诊断端口：/metrics /livez /debug/pprof，只给内网
  log_level: "info"                # debug/info/warn/error，空 = info（启动时定，不热改）
  trace:
    endpoint: ""                   # OTLP/gRPC collector 的 host:port；空 = 不导出
    ratio: 0.05                    # 采样比，0 取默认 5%，上限 1.0
    service_name: "inventory-service"
```

都能被 `INVENTORY_` 前缀环境变量覆盖（kratos 的 env source），例如 `INVENTORY_OBSERVABILITY_METRICS_ADDR=0.0.0.0:6060`。

诊断端口全工程只有一个值 **6060**，本地与容器一致：本地 `127.0.0.1:6060`（只给本机），容器 `0.0.0.0:6060`（容器内要能被 Prometheus 按服务名刮到），再由 compose 映射到宿主 `127.0.0.1:6060`。之前本地写 6061、容器写 6060，结果文档、压测默认值、`curl` 示例分成两套，容易被 6061 连不上误导——现在只有一套。

## 2. 指标

只挂在**独立 registry** 上（不污染 `prometheus.DefaultRegisterer`），从 `metrics_addr` 的 `/metrics` 暴露：

| 指标 | 类型 | label |
| --- | --- | --- |
| `inventory_server_handled_total` | counter | `kind`（http/grpc）、`operation`、`code`、`reason` |
| `inventory_server_handling_seconds` | histogram | `kind`、`operation` |
| `inventory_server_inflight_requests` | gauge | `kind` |
| `inventory_build_info` | gauge=1 | `version` |
| `inventory_db_query_seconds` | histogram | `op`（SQL 动词：SELECT/UPDATE/BEGIN/COMMIT…） |
| `inventory_redis_cmd_seconds` | histogram | `cmd`（Redis 命令名：eval/evalsha/hgetall/pipeline…） |
| `inventory_db_pool_acquire_total` | counter | — |
| `inventory_db_pool_acquire_seconds_total` | counter | — |
| `inventory_db_pool_empty_acquire_total` | counter | — |
| `inventory_db_pool_canceled_acquire_total` | counter | — |
| `inventory_db_pool_conns_max` / `_total` / `_idle` | gauge | — |
| `inventory_partition_month_count` | gauge | — |
| `inventory_partition_default_rows` | gauge 0/1 | — |
| `inventory_partition_ddl_total` | counter | `action`（create/detach）、`result`（ok/error） |
| `inventory_settle_rounds_total` | counter | `result`（settled/idle/busy/failed） |
| `inventory_settle_batch_seconds` | histogram | `result`（同上） |
| `inventory_settle_cycle_seconds` | histogram | — |
| `inventory_settle_cycle_inflight_seconds` | gauge | — |
| `inventory_settle_interval_seconds` | gauge | — |

分区那三条来自后台的 janitor（见 [分区运维](partitions.md)）：它们回答的是"数据面结构是否还在自动维护"，
与请求量无关，所以放在第二个 `## 数据面维护` 看板分区里。

结算那五条是**唯一能发现"结算停摆"的信号**，值得单独说清楚：

- 结算循环卡住时，对外完全看不出来 —— 扣减照常 200，只是 `wq`/`consumed_quantity` 不再涨，
  等到某次 `Reclaim` 才变成一个几千行的大事务。所以它必须自己在 `/metrics` 上留痕。
- `cycle_seconds` 是"走完一圈覆盖全部活跃锁单"的耗时，**它就是单条锁单结算延迟的上界**：
  活跃 `L` 个、每轮 `N` 个时，任一锁单最多等 `⌈L/N⌉` 轮。
- 但一圈没走完时 `cycle_seconds` **没有样本**，所以还要 `cycle_inflight_seconds`：
  它持续贴着 2× 期望一圈耗时，就是"永远走不完一圈"的唯一可见证据。
- `interval_seconds` 是"当前生效的轮询间隔"。空闲退避（[ADR-0013](adr/0013-settle-pacing-config.md)）
  会让它从 `settle_interval` 逐轮翻倍到 `settle_backoff_max`，所以它同时是两件事的解释变量：
  **`wq` 为什么滞后**（它等于上限），以及**结算是不是真的没活**（`rounds_total{result="idle"}` 在涨而它到顶）。
  只看 `wq` 落后于成功扣减笔数就报警，没有这条 gauge 会全是误报。
- `result=busy` 在多 pod 下是正常现象（多个实例的游标窗口重叠时抢同一行），
  告警只该盯 `failed`；`idle` 在没有活跃锁单时也正常，别把它做成噪音。

**基数纪律**（写进代码注释，也写在这里）：label 只允许这四个维度，它们都是有界的（路由数=代码量、reason 是枚举）。
`sku_id` / `tenant_id` / `order_no` / `request_no` **一律不进指标** —— 一上就是几百万条时间序列，先把 Prometheus 杀了。
需要按订单排查的，走日志（那里有 `request_no` 与 `trace_id`）。

延迟直方图刻意不带 `code/reason`：在失败路径上会把桶数乘上 14 个原因，收益远小于成本。分桶用指数（0.5ms 起、倍数 2、14 档到 4s），因为热点路径 p50 在 1~10ms，线性分桶会全挤在第一个桶里看不出变化。

## 3. 链路

- `internal/observability/trace.go`：SDK `TracerProvider` + `ParentBased(TraceIDRatioBased(ratio))`。`ParentBased` 是必须的——上游已经决定采样的链路要跟着采，否则一条 trace 只有半截。
- 传播器固定 W3C `traceparent` + `baggage`（`otel.SetTextMapPropagator`）。中间件先从 HTTP header / gRPC metadata 里 **Extract**，再 `Start` span，顺序反了就续不上上游。
- span 名用 kratos 的 `operation`（`/inventory.v1.Inventory/Deduct`），**不拼 URL**：带参数的 path 会让 span 名变成无限集合，后端按名字聚合就废了。
- 状态语义：只有 5xx 才 `SetStatus(Error)` + `RecordError`；4xx（库存不足、参数错）只挂 `error.code` / `error.reason` 属性。把业务拒绝标成错误会让"错误率"面板失去意义。
- `endpoint` 为空时用 `NeverSample`：不导出也不产生采样开销，但 span 对象仍存在，日志里的 `trace_id` 照样可用（本进程内可关联）。

### span 结构（一次扣减长什么样）

```
/inventory.v1.Inventory/Deduct            server span，属性：kratos.kind / kratos.operation / error.code / error.reason
├── db.query                              pgx.QueryTracer，属性：db.system=postgresql / db.operation=SELECT / db.sqlc.query=GetActiveLockOrder / db.statement
├── db.query                              （同上，每执行一条 SQL 一个 span）
└── redis.evalsha                         go-redis Hook，属性：db.system=redis / db.operation / db.redis.key
```

- **span 名只放有界的东西**：`db.query` 用固定名 + `db.operation` 属性；Redis 用 `redis.<命令名>`。把完整 SQL 或 key 拼进 span 名，Tempo 的操作列表会变成无界集合，聚合直接失效。
- **SQL 文本进属性、不进名字**：`db.statement` 压平空白、截到 200 字符。pgx 发的是 `$1/$2` 占位符，参数单独传，所以语句本身不含数据。
- **Redis key 脱敏**：按 `:` 分段，纯数字段与 ≥16 位的纯字母数字段（uuid/hash）替换成 `*`。`inv:bucket:lock:5:97000` 显示成 `inv:bucket:lock:*:*` —— 既看得出是哪类 key，又不把 sku/锁单号写进链路。
- **握手命令不开 span**：`HELLO` / `CLIENT SETINFO` 是建连动作，给它们开 span 只会在每次启动时抖一串孤儿链路。
- **只记错误类型**：`RecordError` 记错误对象，`db.statement` 不追加错误串（避免把参数值带进链路）。

### 一个已知的断点：批量落账的 SQL 不在请求链路里

桶路径的扣减是"同步准入 + 异步落账"：`Deduct` 在 Redis Lua 拿到准入后，把落账交给 `batcher.Submit`，**由后台 goroutine 写库**。因此那几条 `BEGIN/INSERT/COMMIT` 的 ctx 不是请求 ctx，它们自成一条 trace，而不是挂在这条请求下面。

实测（本机，`make load` 同口径）：一次成功扣减 server span ≈ 9.8ms，而它的子 span 只有 `SELECT 0.13ms + SELECT 0.25ms + evalsha 0.12ms ≈ 0.5ms`。剩下 9ms 基本是等 `batcher`（`batch_window` 3ms 攒批 + 落账事务）。这不是 bug，是设计（同步链路不等落账），但看 trace 时要知道"缺的那段"在哪。

要把它接起来，正确做法是 OTel 的 **Link** 而不是父子关系：在 `BatchDeductCmd` 里带上 span context，后台提交时 `trace.WithLinks(trace.LinkFromContext(cmdCtx))`，Tempo 里会显示成"关联链路"而不是"子 span"（父子关系会谎报"这段在请求路径上同步执行"）。这件事**还没做**。

## 4. 日志

只用 `slog`（kratos v3 的日志口径），JSON 输出。**只记失败与慢请求**，成功且不慢的一条都不打——热点服务 QPS 上万，一行一请求等于自杀。

| 场景 | 级别 | 说明 |
| --- | --- | --- |
| 5xx | ERROR | 进告警通道 |
| **499 `CLIENT_CLOSED`** | WARN | 对面先走了（客户端取消、连接断开、压测窗口收尾）。应答没人读，也不是服务端故障 |
| **504 `TIMEOUT`** | WARN | 等的时候预算用尽（调用方 deadline 或本服务 `request_timeout`）。计进指标看比例，但不该进"服务端缺陷"告警 |
| 4xx（库存不足/幂等键缺失/限流） | WARN | 业务正常分支，不该告警 |
| 成功但 > 50ms | WARN `slow request` | 慢请求独立一条，用于定位"慢在哪一段" |
| handler panic | ERROR `handler panicked`，`code=500` `reason=PANIC` | 在 `defer` 里打，随后把 panic 上抛给 recovery（错误转换与栈打印仍归它） |

每条都带 `kind`、`operation`、`code`、`reason`、`latency_ms`、`trace_id`，有幂等键时带 `request_no`——**日志与链路用同一个 trace_id**，可以从一条慢日志直接跳到完整链路。

**日志必须写在 defer 里**：顺序执行（先调 handler 再记日志）的写法在 handler panic 时永远走不到日志 —— 调用方拿到 500、指标里有这次请求，日志却一行没有，只剩"有个 500"这种无从下手的证据。

没有用 kratos 自带的 `middleware/logging.Server`：它对每条请求打一行，且级别一刀切。这是**有意偏离**，成本是少一点"框架一致性"，收益是日志量可控。

## 5. 诊断端口

`observability.DiagServer` 实现 kratos 的 `transport.Server`，因此直接 `kratos.Server(hs, gs, diag)` —— 生命周期、优雅停机全部复用 `kratos.App`，不在 `main` 里手起 goroutine（那样最容易漏停）。

- `/metrics`：`promhttp`，采集错误用 `ContinueOnError`（指标静默缺失比报错更危险）。
- `/livez`：只证明进程能响应，**不查外部依赖**。依赖挂了应该是业务接口返回 503，而不是触发 k8s 重启——重启一个健康进程救不了 PG。
- `/debug/pprof/*`：显式注册到独立 mux，不用 `import _ "net/http/pprof"`（后者会挂到 DefaultServeMux，任何用 DefaultServeMux 的 handler 都会意外暴露 pprof）。

## 6. 中间件顺序（两个协议同一段链）

顺序只有一处定义：`internal/server/chain.go` 的 `MiddlewareSet.Chain()`，HTTP 与 gRPC 各自只把自己的
timeout 预算传进去。以前两个注册点各写一遍、还用三层嵌套 `append` 拼切片，读的人得从最里层往外拆；
现在改名换顺序只改一个函数，双协议也不可能悄悄漂开。

```
recovery → tracing → metrics → requestno → accesslog → timeout → validate → handler
```

- `recovery` 最外层：panic 也要被记成一次失败请求，否则指标"少一笔"。
- `tracing` 在 `metrics` 之前：指标要能对应到那次调用的 trace。
- `requestno` 在 `accesslog` 之前：日志要直接打出幂等键，放在后面中间件读不到。
- `accesslog` 在 `metrics` 之后：日志里的 latency/code 已经算好，且慢请求判断不受采样影响。
- `timeout` 在内层：预算只覆盖"真正干活"那段，不含观测与日志耗时。
- `validate` 最里层（`timeout` 之后、handler 之前）：否则被 `VALIDATOR` 拒掉的请求在 metrics 里等于没发生过，
  而且要在 handler 之前挡住，免得白跑一次业务逻辑。

## 7. 怎么验

```bash
# 1) 指标出来了、label 是四维
curl -s 127.0.0.1:6060/metrics | grep inventory_server_handled_total | head
# inventory_server_handled_total{code="0",kind="http",operation="/inventory.v1.Inventory/Deduct",reason="OK"} 2

# 2) 失败请求留下一条 WARN，带 trace_id 与 request_no
curl -s -X POST 127.0.0.1:8000/v1/inventory/adjust -d '{}'   # 触发参数错
grep 'request rejected' <服务日志>

# 3) 接 collector 后看链路
#    configs: observability.trace.endpoint = "127.0.0.1:4317"，重启，然后在 Jaeger/Tempo 里按 service.name 查
# 4) profile
curl -s -o cpu.prof "127.0.0.1:6060/debug/pprof/profile?seconds=5"
```

单测（不需要真 PG/collector，用内存 exporter 与假 transporter）：

```bash
go test -tags http2legacy -count=1 ./internal/observability/
```

覆盖：span 名用 operation、4xx 不标 Error / 5xx 标 Error、`handled_total` 的 code/reason 落点、在途数归零、日志"成功快请求不打、失败必打、慢请求单独一条"。

## 8. 还没做的（诚实清单）

1. **指标走自家 registry + promhttp，而不是 OTLP metrics**：和链路不是同一个出口，接 OTLP 需要再加 `otlpmetricgrpc` 与周期导出器。当前取舍是"Prometheus 生态更常见、成本更低"。
2. **没有 exemplar**（把 trace_id 挂到直方图上）：需要 prometheus 的 exemplar 支持与 collector 侧配套，收益在"从延迟热图跳链路"，等链路真正接入后再做。
3. **尾部采样 / 按错误加权采样**没有：现在只有固定比例。若要"错误必采"，得换 `tailsamplingprocessor`（在 collector 侧），不在进程内做。
4. **批量落账的 DB span 没链回请求**：后台 goroutine 写库，ctx 与请求无关。要用 OTel Link 接（见上文"一个已知的断点"），还没做。
5. **热改日志级别**没做：`slog.LevelVar` 能实现，但日志级别不该成为线上随手改的旋钮，改要伴随重启。

## 9. 本地全栈：Prometheus + Grafana + Tempo + Loki + Promtail + node-exporter + cAdvisor

`docker compose up -d --build --wait` 会把观测后端一起拉起来（都不需要装东西）。选型理由：

| 组件 | 角色 | 为什么是它 |
| --- | --- | --- |
| Prometheus | 指标库 + 抓取 | 服务已经用 prometheus client 暴露 `/metrics`，拉模式最省事，PromQL 也是告警的通用语言 |
| Tempo | 链路库 | 只吃 OTLP、不需要 Cassandra/ES，单进程 + 本地磁盘就能跑；和 Grafana 关联开箱可用 |
| Loki | 日志库 | 只索引 label、不索引正文，本地磁盘压力小；和 Promtail/Grafana 是同一套 |
| Promtail | 日志采集 | 走 docker socket 服务发现，直接抓容器 stdout；服务只往 stdout 写 JSON，不需要落文件 |
| Grafana | 统一查询面 | 三个数据源 + 互相跳转（日志↔链路↔指标），一个页面看全 |
| node-exporter | 宿主指标 | 读内核（`/proc`、`/sys`、`/proc/diskstats`），是"这台机器是不是要倒了"的唯一来源；应用指标看不到磁盘 IO 等待与宿主内存压力 |
| cAdvisor | 容器指标 | 读 cgroup，知道每个容器吃了多少 CPU、被限流多少秒、working set 离上限多远；只有 node-exporter 时这些全看不见 |

数据流：

```
服务 /metrics 6060  ──scrape──▶ Prometheus ──┐
node-exporter 9100（宿主内核） ─scrape──▶ Prometheus ──┤
cAdvisor 8080（每容器 cgroup） ─scrape──▶ Prometheus ──┼──▶ Grafana (3000)
服务 OTLP/gRPC 4317 ─────────▶ Tempo ───────┤
容器 stdout ──docker.sock──▶ Promtail ──▶ Loki ──┘
```

三条指标来路分工（**都用 Prometheus 存，但回答的问题不同**）：

| 来路 | 回答的问题 | 典型的"只有它能看到" |
| --- | --- | --- |
| 服务 `/metrics`（应用层） | 我的代码怎么了 | `settle_cycle_inflight_seconds` 一直涨（结算走不完一圈）、`reason=RATE_LIMITED` 占比 |
| node-exporter（宿主层） | 这台机器怎么了 | 磁盘 `await` 高（fsync 慢，桶路径吞吐就掉）、宿主内存被别的进程吃掉 |
| cAdvisor（容器层） | 这个容器怎么了 | CPU 被 CFS 限流（CPU 没满但延迟高）、working set 贴着 memory limit（下一步就是 OOM） |

入口（全部只绑 127.0.0.1，端口可用环境变量覆盖）：

| 入口 | 地址 | 说明 |
| --- | --- | --- |
| Grafana | http://127.0.0.1:3000 | 匿名 Admin（**只适合本地**）；看板在 `inventory / inventory-service 总览` |
| Prometheus | http://127.0.0.1:9090 | 查 PromQL、看 targets 是否 UP |
| Tempo | http://127.0.0.1:3200 | 查询 API（Grafana 里用，不用手点） |
| Loki | http://127.0.0.1:3100 | 查询 API |
| OTLP | 127.0.0.1:4317 | 宿主机上的其他服务也能直接推链路进来 |
| node-exporter | http://127.0.0.1:9100/metrics | 宿主原始指标（也可 `curl` 对照看板）；端口用 `NODE_EXPORTER_PORT` 覆盖 |
| cAdvisor | http://127.0.0.1:8081/metrics | 容器原始指标；容器内是 8080，宿主刻意换 8081（8080 常被占），用 `CADVISOR_PORT` 覆盖 |

### 能看什么

- **服务状态**：QPS（按 operation 分 http/grpc）、延迟 p50/p90/p99、错误率、错误按 `reason` 堆叠（一眼区分"业务拒绝"和"服务故障"）、在途请求数。
- **进程状态**：`go_goroutines`、`go_memstats_heap_alloc_bytes`、`process_resident_memory_bytes`、GC 频率——这是判断"延迟涨是不是因为 GC/泄漏"的第一手信号，比 cAdvisor 更贴近进程，也不依赖宿主权限。
- **资源层（v0.0.16）**：看板第二屏"资源层：宿主 / 容器"六个面板——宿主 CPU、宿主内存与 `load1`、宿主磁盘可用率（按挂载点）、
  本服务容器 CPU（核）、容器 working set 对照 memory limit、容器 CPU 被 CFS 限流的秒数。
  排查顺序固定：应用指标 p99 涨但错误率不涨 → 先看容器限流（是不是被压了 CPU）→ 再看宿主磁盘（桶路径的 fsync 抖不抖）→ 最后才怀疑代码。
- **日志**：只有失败与慢请求（5xx→ERROR、4xx→WARN、成功>50ms→WARN），每条带 `trace_id`、`request_no`。
- **链路**：每个请求一个 server span（名字是 `operation`），下面挂 `db.query` 与 `redis.<cmd>` 子 span；4xx 只挂 `error.code/reason`，5xx 才标 Error。
- **存储层**：SQL 按动词、Redis 按命令的 p50/p99，以及连接池的排队时长、占用、池空次数 —— "慢在 SQL / 慢在 Lua / 慢在等连接"三选一，不用猜。

### 四张看板怎么分工（v0.0.22）

总览回答"服务好不好"，专项看板回答"为什么"。四张看板各自独立，uid 固定、互不覆盖：

| 看板 | uid | 回答什么 | 什么时候打开 |
| --- | --- | --- | --- |
| 总览 | `inventory-overview` | 吞吐 / 分位 / 在途 / 错误 / 运行时 / 存储三件套 / 资源层 | 值班第一眼 |
| 扣减链路 | `inventory-deduct` | 拒绝按 `code`×`reason` 分解、过载/取消/超时三路分开、**每请求几次 SQL、几毫秒花在 SQL/Redis/等连接** | "扣减变慢了 / 大量 400" |
| 锁单与结算 | `inventory-lock-settle` | 结算轮次按结果、一圈耗时 vs 本圈进度、**补量按 trigger、关闸排空的 result 分布与 stale** | "wq 滞后 / 补量太勤 / 编辑库存卡住" |
| 存储与依赖 | `inventory-storage` | SQL 按动词的分位与热力图、连接池占用与空池、Redis 命令、分区 janitor | "到底慢在 SQL、Lua 还是等连接" |

三条设计上的取舍：

- **不把总览堆成三十个面板**。诊断路径是"总览发现异常 → 点 link 进对应专项看板"，
  每张专项看板顶部都有另外三张的链接（`links`），时间范围与变量跟着走。
- **单位成本比绝对量值更有用**：扣减看板里的"每请求 SQL 次数"和"每请求耗时归属"是
  容量讨论的共同语言——`SELECT` 从 2.22 爬回 2.0 就说明读缓存失效了，不用等 p99 恶化。
- **单位成本的分母是全服务成功请求速率，无流量时不出数**（v0.0.23 修）。分子
  `inventory_db_query_seconds_count` / `inventory_redis_cmd_seconds_count` 没有
  `kind`/`operation` 维度，天然是全服务的量；分母若跟着 `$kind`/`$op` 收窄，等于把全局 SQL
  摊到某个接口的少量成功请求上（选 `/Get` 这种低频 op 会凭空高一个量级）。所以分母统一写成
  `sum(rate(inventory_server_handled_total{code="0"}[$__rate_interval]))`，
  下限 `clamp_min(..., 1)`（不是 0.001），并加 `and on() (... > 0.5)`：成功请求不足 0.5/s
  时面板显示"无数据"。否则空载时后台活动（结算空转的 2 条 SELECT、`nudge` 每 100ms 一次
  `GETDEL`）会被除以 0.001，变成"每请求几百次 SQL / 几千条 Redis 命令"这种假数——
  实测空载：SQL 0.13 条/s → 显示 133，Redis 9.97 条/s → 显示 9967。
- **补量与排空必须按 `result` 看**。只看总量时，"settled 变多"既可能是扣减变多，也可能是补量在
  自激；`skipped / rebuilt / no_bucket / timeout / stale` 这几个 result 才是判据。

看板由 `scripts/gen_dashboards.py` 生成（总览是手写的、有截图对照，不在生成器里，也不因为
新增看板而改动）。生成器同时是校验器：

```bash
make dashboards                     # 重新生成三张
make dashboards-check               # CI：结构 + 指标名对账 + 与生成器一致
make dashboards-check URL=http://127.0.0.1:6060/metrics   # 再对活体核一遍指标与 label
```

前两项不需要服务在跑，第三项才需要。对活体核对时会跳过"还没被观测到过的计数器"（例如
`inventory_partition_ddl_total`，一个月才动一次），只作为提示打印，不当失败——这是刻意的：
把"尚未出现"当失败会在月初把 CI 弄红。

### 联动怎么用（这是"全方位"的关键）

1. **从慢日志跳到链路**：Grafana → Explore → Loki → 查 `{service="inventory"} | json | latency_ms > 50`，日志行上的 `TraceID` 按钮直接打开 Tempo 那条链路。
2. **从链路跳回日志/指标**：Tempo 的 span 详情里有 `Logs for this span`（按 trace_id 查 Loki）与 `Related metrics`（同一 operation 的 QPS/延迟）。
3. **从指标找原因**：看板里错误按 `reason` 堆叠 → 点 `RATE_LIMITED` 那条 → 去 Loki 查 `{service="inventory", reason="RATE_LIMITED"}`。

### 常用查询

```promql
# 每秒请求数（按协议+方法）
sum by (kind, operation) (rate(inventory_server_handled_total[1m]))
# p99 延迟
histogram_quantile(0.99, sum by (le) (rate(inventory_server_handling_seconds_bucket[1m])))
# 错误率
sum(rate(inventory_server_handled_total{code!="0"}[5m])) / sum(rate(inventory_server_handled_total[5m]))
# 在途（过载前兆）
sum by (kind) (inventory_server_inflight_requests)
# SQL 各动词的 p99
histogram_quantile(0.99, sum by (le, op) (rate(inventory_db_query_seconds_bucket[1m])))
# Redis 各命令的 p99
histogram_quantile(0.99, sum by (le, cmd) (rate(inventory_redis_cmd_seconds_bucket[1m])))
# 结算一圈的耗时（= 单条锁单最长结算延迟）
histogram_quantile(0.5, rate(inventory_settle_cycle_seconds_bucket[10m]))

# 结算圈子的在途时长：持续 > 2×期望一圈耗时 = 结算跟不上新增锁单
inventory_settle_cycle_inflight_seconds

# 当前生效的结算间隔：贴着 settle_backoff_max = 一直没活（正常）；
# 一直停在最小值且 idle 在涨 = 退避被关掉了，检查 settle_backoff_max 是否 <= settle_interval
inventory_settle_interval_seconds

# "wq 滞后"的量化：成功扣减笔数 − wq 增量，稳态应当只在 backoff 窗口内有差
# （没有直接指标，用两个源的 rate 相减；差持续扩大才是真的没在结算）
sum(rate(inventory_server_handled_total{operation="/inventory.v1.Inventory/Deduct",code="0"}[5m]))
- sum(rate(inventory_settle_rounds_total{result="settled"}[5m]))

# 连接池平均排队时长（等连接，不是 SQL 慢）
rate(inventory_db_pool_acquire_seconds_total[1m]) / clamp_min(rate(inventory_db_pool_acquire_total[1m]), 0.001)
# 池空获取速率：>0 说明并发已经顶到 MaxConns
rate(inventory_db_pool_empty_acquire_total[1m])

# ── 资源层（node-exporter / cAdvisor，job 名 node / cadvisor）──
# 宿主 CPU 使用率
100 * (1 - avg(rate(node_cpu_seconds_total{job="node",mode="idle"}[1m])))
# 宿主内存使用率与 1 分钟负载
100 * (1 - node_memory_MemAvailable_bytes{job="node"} / node_memory_MemTotal_bytes{job="node"})
node_load1{job="node"}
# 宿主磁盘可用率（按挂载点；排除 tmpfs/overlay 这些容器自己的假文件系统）
100 * node_filesystem_avail_bytes{job="node",fstype!~"tmpfs|overlay|squashfs"}
    / node_filesystem_size_bytes{job="node",fstype!~"tmpfs|overlay|squashfs"}

# 本服务容器吃了几个核（compose 容器名形如 inventory-kratos-inventory-1）
sum(rate(container_cpu_usage_seconds_total{job="cadvisor",name=~"inventory-kratos-.*"}[1m])) by (name)
# working set 离上限多远：贴住 = 下一步 OOM，而不是"内存泄漏"（泄漏看上面 go_memstats）
container_memory_working_set_bytes{job="cadvisor",name=~"inventory-kratos-.*"}
# CPU 被限流：CPU 没满但延迟高，第一个要看的数
rate(container_cpu_cfs_throttled_seconds_total{job="cadvisor",name=~"inventory-kratos-.*"}[1m])
```

```logql
{service="inventory"} | json | level="ERROR"
{service="inventory", reason="INSUFFICIENT_STOCK"} | json | line_format "{{.operation}} {{.request_no}}"
```

```traceql
{ resource.service.name = "inventory-service" && duration > 50ms }
{ span.error.code >= 500 }
```

### 一个实测过的行为：collector 不可达时不影响业务

把 `trace.endpoint` 指到一个没人监听的地址，服务照常启动、45 项 HTTP 契约断言全过、QPS 无异常——
OTLP 导出失败只丢链路，不影响请求（batch exporter 自己重试，只在退出时被 `Close` 冲刷）。
这是"可观测性不能成为故障源"的具体落地，也是本地先起服务、后起 collector 不会踩坑的原因。

### 这份栈的边界（别当成生产方案）

1. **未在本机验证**：这次改动的环境里没有 docker，compose 与四份后端配置只做了 YAML/JSON 语法校验与交叉引用核对，没有真的 `up` 过。第一次跑若某个后端起不来，先看 `docker compose logs <service>`。
2. **Promtail 已被 Grafana 标记为逐步由 Alloy 接替**：本地仍然最省心；换 Alloy 只影响这份 YAML，不影响服务侧任何约定（服务只往 stdout 写 JSON）。
3. **Grafana 匿名 Admin** 仅为本地看板方便；任何共享环境都要改回登录 + 最小权限。
4. **资源层只在本地全栈里，且本轮没实跑**：`node-exporter` / `cAdvisor` 从 v0.0.16 起进了 compose
   （见 §9），但这次改动的环境里没有 docker —— 只做到"YAML 可解析 + targets 与服务名/端口逐一对齐"，
   没有抓过数、没渲染过看板。另外 **macOS 上用 Docker Desktop 时两者看到的是那台 Linux 虚拟机**，
   不是 Mac 本身（这是 Docker Desktop 的架构限制，换 colima/原生 Linux 才准）。生产上这两个探针
   （尤其 cAdvisor）应该是 DaemonSet，而不是塞进业务 compose。
5. **单副本、本地磁盘、无高可用**：Tempo/Loki 都是单进程 + 文件存储，重启即从盘上恢复，不做多副本。

## 10. 失败日志里的请求参数与 metadata

### 什么时候会打日志

只有两种情况：**失败**（4xx→WARN、5xx→ERROR；499/504 例外，见上表一律 WARN）和**慢请求**（成功但超过 50ms→WARN）。
成功且不慢的请求一行都不打——所以日志量不会随 QPS 线性涨，压测 200 QPS 跑完可能一条都没有。

### 一行日志里有什么

| 字段 | 说明 |
| --- | --- |
| `kind` / `operation` | `http` / `grpc`，以及 kratos 的方法名（如 `/inventory.v1.Inventory/Lock`） |
| `code` / `reason` | kratos 错误码与错误目录里的 reason，和 `docs/errors.md` 一一对应 |
| `latency_ms` | 该请求耗时 |
| `trace_id` | 和 Tempo 里那条链路同一个 ID（未采样为空，不打印） |
| `request_no` | 幂等键（`x-request-no` / gRPC metadata），排重放与冲突时的唯一线索 |
| `req` | **请求参数体**（kratos 解码后的 proto，转成 JSON 对象） |
| `meta` | 白名单内的 header / metadata |
| `err` | kratos 错误的完整字符串（含 message 与 metadata） |

示例（一个真实的 412）：

```json
{"level":"WARN","msg":"request rejected","kind":"grpc",
 "operation":"/inventory.v1.Inventory/Lock","code":412,"reason":"INSUFFICIENT_STOCK",
 "latency_ms":2.691,"trace_id":"543218540b9f8fb8550edbf87f8deb2a",
 "request_no":"d95674ca19919b7937c0612d2c300bf8",
 "req":{"bucket_size":"10000000","inventory_id":"14","lock_quantity":"100000000"},
 "meta":{"content-type":"application/grpc","user-agent":"grpc-go/1.86.0",
         "x-request-no":"d95674ca19919b7937c0612d2c300bf8"},
 "err":"error: code = 412 reason = INSUFFICIENT_STOCK message = 库存不足"}
```

参数体来自中间件拿到的 `req`（kratos 在调用 handler 前已经解码），所以**service/biz 层一行代码都不用改**，
也不存在"某个接口忘了记日志"的漏网。

### 脱敏与截断（这是"敢不敢带参数"的前提）

1. **敏感键打码**：`token` / `accessToken` / `refreshToken` / `secret` / `password` / `authorization` /
   `cookie` / `apiKey` / `idCard` / `phone` / `mobile` / `email` / `bankCard` / `address`，命中即整值换成 `***`。
   键名先做归一化（小写 + 去掉 `_` 与 `-`），所以 proto 的 `access_token` 和 JSON 的 `accessToken` 命中同一条；
   嵌套对象与数组内部同样递归生效。
2. **元数据白名单**：只放 `x-request-id`、`x-request-no`、`x-tenant-id`、`x-user-id`、`user-agent`、
   `content-type`、`accept`。**故意排除** `authorization` / `cookie` / 任意自定义头——
   允许任意头，迟早有人把 token 塞进来；也排除 `x-forwarded-for` 全链路（个人数据，用 trace_id 关联即可）。
3. **体积有界**：单条参数体上限 2KB。
   - 超长字符串先削到 128 字符；
   - 数组字段（批量接口的 `items`）保留前 N 条并记账 `items__kept` / `items__total`，
     避免"日志只写了一句太大"，也避免让人误以为真的只有这么几条；
   - 极端情况整段退化成 `{"__omitted":true,"__size_bytes":N}`，保证日志行始终是合法 JSON。
4. **可以关**：`observability.disable_request_log: true` 关掉整个 req/meta 采集（默认关=不启用该开关，即采集）。

### 在 Grafana / Loki 里怎么用

```logql
# 看某个 sku 的所有失败
{service="inventory"} | json | req_sku_id="1001", level="ERROR"
# 静默期拒绝集中在哪些锁单
{service="inventory"} | json | reason="LOCK_NOT_READY" | line_format "{{.req}}"
# 批量接口被截断的情况
{service="inventory"} | json | req_items__kept != ""
```

`| json` 会把嵌套字段拍平成 `req_<字段名>`（数组长度用 `req_items__total`）。
从任何一条带 `trace_id` 的日志点 `TraceID` 按钮即可跳到 Tempo 的完整链路。

### 一个被这轮顺带修掉的顺序 bug

`request_no` 之前一直是空的：`requestno.RequestNo()` 排在 AccessLog **之后**，日志中间件读不到它。
现在链是 `recovery → tracing → metrics → requestno → accesslog → timeout → validate → handler`（见 `internal/server/chain.go`），
`request_no` 与 `meta["x-request-no"]` 都能稳定落上——这类"字段看着有、其实永远为空"的问题，
比字段缺失更难发现。
