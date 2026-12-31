# 文档地图

这套服务的文档分四层，**权威等级从高到低**。冲突时以上层为准，下层只负责解释"为什么"。

| 层 | 位置 | 谁写的 | 什么时候看 |
| --- | --- | --- | --- |
| 1. 契约 | [`api/inventory/v1/inventory.proto`](../api/inventory/v1/inventory.proto)、[`errors.proto`](../api/inventory/v1/errors.proto) | 人手写 | 字段名、状态码、reason、RPC 是否存在 |
| 2. 生成物 | [`docs/openapi.json`](openapi.json)、[`docs/errors.md`](errors.md) | 脚本生成 | 对接方读接口、错误语义 |
| 3. 手写说明 | 本目录剩余文件（观测 / 分区 / 压测 / ADR） | 人手写 | 想弄明白"为什么这么设计""出事怎么办" |
| 4. 代码注释 | `internal/**` | 人手写 | 具体某一行为什么这么写 |

**第 2 层不要手改**：`openapi.json` 的描述段与 `errors.md` 整个文件都由脚本产出，手改会在下一次
`make errors` 被冲掉（v0.0.3 真丢过一次手写 FAQ，现在那段正文已经挪进生成器模板）。
`openapi.json` 里唯一由人维护的是**接口语义与错误码表以外**的部分（summary/description 的正文、
`Error` schema 的 metadata 说明），它由 `scripts/check_openapi.py` 反向校验，改 proto 忘改文档会让 `make check` 红。

## 文件清单

| 文件 | 内容 | 什么时候读 |
| --- | --- | --- |
| [observability.md](observability.md) | 指标/链路/日志的选型与落地、PromQL / LogQL / TraceQL 示例、失败日志字段与脱敏规则、Grafana 看板 | 排查线上问题、加指标、改日志字段 |
| [partitions.md](partitions.md) | 月分区为什么用声明式 janitor、时区偏移陷阱、`_default` 告警处置、归档流程 | 分区告警、明细表膨胀、改 `app.partition` |
| [loadtest.md](loadtest.md) | 压测口径（load / soak）、参数表、怎么读报告、容器排障、同机两组数字对比 | 改性能、做容量评估、压测结果对不上 |
| [errors.md](errors.md) | 错误码目录 + metadata 约定（**生成物**） | 对接方写重试策略 |
| [openapi.json](openapi.json) | OpenAPI 3 规范（生成 + 人工维护混合，见上） | 导 Postman/Apifox、生成客户端 |
| [swagger.html](swagger.html) | 浏览器里的 Swagger UI，服务端挂在 `/docs/swagger.html`（离线时自动降级成"直接看 JSON"的提示页） | 手动点接口 |
| [adr/](adr/) | 架构决策记录，见下 | 想推翻/延续某个设计时先读 |
| [images/](images/) | README 用的架构图、容量曲线、看板截图（png） | — |

## ADR 索引

| 编号 | 主题 | 一句话结论 |
| --- | --- | --- |
| [0001](adr/0001-layering-and-transaction.md) | 分层与事务归属 | 事务接口由 biz 定义、data 实现；多语句序列在 biz 编排，data 只给单语句原子动作 |
| [0002](adr/0002-sqlc-boundary.md) | sqlc 的覆盖边界 | 读写全走 sqlc，唯一例外是批量落账的 3 条多列 `unnest`（sqlc 解析不了多参数 unnest） |
| [0003](adr/0003-wire-and-toolchain.md) | 装配与工具链 | 不用 Wire（上游归档且 Go 1.27 下 panic），改显式装配 + 编译期接口断言；全链路带 `-tags http2legacy` |
| [0004](adr/0004-errors-as-contract.md) | 错误码即契约 | 码与 HTTP 语义写在 `errors.proto`，运行时可读、文档可生成；机器要读的放 metadata |

## 生成与校验链路

```
errors.proto ──protoc──▶ errors.pb.go ──gen_error_doc.py──▶ errors.md（整篇重写）
       │                                        └──▶ openapi.json（注入 ErrorReason + 每个操作的"可能错误码"）
       └──check_openapi.py 反向校验：路由集合 / requestBody 与响应指向 / 字段集合

inventory.proto ──protoc──▶ *.pb.go（服务、gRPC、HTTP）──▶ 运行时
       └──openapi.json 的路由与 schema 由 check_openapi.py 对着 proto 校验
```

对应命令（都挂在 `make check` 里，CI 只跑一条）：

| 命令 | 作用 |
| --- | --- |
| `make errors` | 重新生成 `docs/errors.md` 并把错误码注入 `docs/openapi.json` |
| `make errors-check` | 重新生成到临时文件再 diff，检查生成物是否已提交 |
| `make openapi-check` | 校验 `docs/openapi.json` 与 proto 的路由/字段是否漂移 |
| `make check` | 上两条 + `gofmt` + `go vet` |

## 常见任务该看哪篇

| 我要做的事 | 先读 |
| --- | --- |
| 加一个接口 / 改字段 | `inventory.proto` → 改完跑 `KRATOS=<kratos 模块目录> make proto`（要它的 `third_party` 注解），再按 `check_openapi.py` 的报错补 `openapi.json` |
| 加一个错误码 | `errors.proto`（含 `(errors.code)` 注解与三列注释）→ `make errors` |
| 排查一次 500 | [observability.md](observability.md) 的"失败日志字段" → 用 `trace_id` 跳 Tempo |
| 加一个后台循环 | [adr/0001](adr/0001-layering-and-transaction.md) + `internal/biz` 现有的 loop（`BeforeStop` 挂载） |
| 明细表太大 / 分区告警 | [partitions.md](partitions.md) |
| 压测数字对不上 | [loadtest.md](loadtest.md) 的"压测前必看的两件事" |
| 加一个 Python 脚本 | [scripts/README.md](../scripts/README.md) |
