# 文档地图

这套服务的文档分四层，**权威等级从高到低**。冲突时以上层为准，下层只负责解释"为什么"。

| 层 | 位置 | 谁写的 | 什么时候看 |
| --- | --- | --- | --- |
| 1. 契约 | [`api/inventory/v1/inventory.proto`](../api/inventory/v1/inventory.proto)、[`errors.proto`](../api/inventory/v1/errors.proto) | 人手写 | 字段名、状态码、reason、RPC 是否存在 |
| 2. 生成物 | [`docs/openapi.json`](openapi.json)、[`docs/errors.md`](errors.md) | `protoc` / 脚本生成 | 对接方读接口、错误语义 |
| 3. 手写说明 | 本目录剩余文件（观测 / 分区 / 容量 / 压测 / ADR） | 人手写 | 想弄明白"为什么这么设计""出事怎么办" |
| 4. 代码注释 | `internal/**` | 人手写 | 具体某一行为什么这么写 |

**第 2 层不要手改**：`openapi.json` 由 `connect-openapi` 从 proto 注解生成（OpenAPI 3.1），`errors.md` 由脚本生成。
手改会在下一次 `make proto && make errors` 被冲掉（v0.0.3 丢过一次手写 FAQ，那段正文现在在生成器模板里）。

要改接口描述就改 `inventory.proto`：**rpc 上方的注释就是 summary + description**（第一行是 summary，
空行之后是 description，GFM 语法可用），错误响应、`x-request-no` 这类 header 契约写在
`(openapi.v3.operation)` 注解里（`components.responses` 在文件级 `(openapi.v3.document)` 里定义一次）。
生成器读不到的东西由 `gen_error_doc.py` 补：每个操作的"### 可能错误码"（来自 `errors.proto` 三列注释）、
`ErrorReason` 的短名归一、`info.version`（取自仓库根 `VERSION`）、生成器硬塞的 `default` 响应改指我们的 `Error`
（`google.rpc.Status` 不是我们的错误体）、buf.validate 约束归一（`int64.gt = 0` → "约束 > 0"）。

## 文件清单

| 文件 | 内容 | 什么时候读 |
| --- | --- | --- |
| [observability.md](observability.md) | 指标/链路/日志的选型与落地、PromQL / LogQL / TraceQL 示例、失败日志字段与脱敏规则、Grafana 看板 | 排查线上问题、加指标、改日志字段 |
| [partitions.md](partitions.md) | 月分区为什么用声明式 janitor、时区偏移陷阱、`_default` 告警处置、归档流程 | 分区告警、明细表膨胀、改 `app.partition` |
| [capacity.md](capacity.md) | **容量实测**：`batch_size × 并发` 矩阵（改前/改后）、每请求成本结构（`SELECT`/`INSERT`/`COMMIT`/Redis 命令次数）、CPU 归属与「0.3 核 / 1k QPS」模型、自适应窗口的行为与判据、下一轮缺口 | 定容量、调 `batch_size`、判断瓶颈在 PG 还是 Redis、解释「为什么 1.4k 封顶是假的」 |
| [loadtest.md](loadtest.md) | 压测口径（load / soak）、参数表、怎么读报告、容器排障、同机两组数字对比 | 改性能、做容量评估、压测结果对不上 |
| [errors.md](errors.md) | 错误码目录 + metadata 约定（**生成物**） | 对接方写重试策略 |
| [openapi.json](openapi.json) | OpenAPI 3.1 规范（**生成物**，源在 proto 注解里；3.1 才有 `components.responses` 复用） | 导 Postman/Apifox、生成客户端 |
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
| [0005](adr/0005-openapi-generated-from-proto.md) | OpenAPI 由 proto 生成 | 描述写在 rpc 注释、header 写在 `(openapi.v3.operation)`；错误响应收进 `components.responses`（v0.0.17 换 connect-openapi，出 **3.1**，`make openapi-check` + `make openapi3-parity` 两道守） |
| [0006](adr/0006-single-external-quantity.md) | 对外只暴露一个数量 `sq` | `wq/oq/lq/db_sellable` 用 `reserved` 永久占位；改数走 `SetInventoryQuantity`（绝对值 + 版本 CAS，`409 STALE_VERSION`，v0.0.11 删掉 `AdjustInventory`）；全量只在运维面 `ReconcileInventory` 可见 |
| [0009](adr/0009-deduct-reply-200-only.md) | 扣减成功只回 200 + request_no | 删掉 `remaining`（易变值 + 诱导错误用法）、`path`（内部选路，焊进契约就是破坏性变更）、`quantity`（请求里已有）；幂等重放同样 200；要看剩余只能 `Get` |
| [0008](adr/0008-collapse-when-buckets-dry.md) | 桶卖空后的收拢回落与售完短路（**主路径已被 0014 取代**） | 仍然有效：精确可售 = Σ桶余 + (sq-lq)、售完 409 `SOLD_OUT` 且不碰 DB、`SOLD_OUT` 与 `INSUFFICIENT_STOCK` 分工、`rebuildOnce` 只接受 Active。收拢这条路径已删除 |
| [0010](adr/0010-validation-in-proto.md) | 请求形状校验进 proto | 规则写在 `(buf.validate.field)`，新增 `400 VALIDATOR` + `metadata.hint`，与 `INVALID_ARGUMENT` 分工；不用 kratos 的 validate 中间件（会吞 metadata），也不用社区 AOT 生成器（构建链耦合） |
| [0011](adr/0011-redis-key-lifecycle.md) | Redis 键族的生命周期：三个 TTL + 终态巡检 | `key_ttl`（桶/快照，滑动续期）/`marker_ttl`（幂等标记，必须 ≥ 调用方 300s 重试窗口）/`gate_ttl`（闸门 60s）分开配；桶键不再永久，终态键族由 `lock_order.status` 驱动的巡检回收（advisory lock 选主、有界 batch）；`Drop` 保标记、`DropFamily` 删干净 |
| [0007](adr/0007-merchant-edit-inventory.md) | 商家改库存：关闸、排空、结清、再写绝对值 | 顺序是关闸 → 等排空 + flush → 抢行锁 → 结算/摘额度/收尾 → CAS 写 `max(0, target-本轮结算量)` → 删桶；**直改判据是 `target >= lq`**（不是"加货"）；CAS 基准必须减去本事务的 `versionBumps`（否则带正确版本号的减库存稳定 409）；收口失败必须开闸，否则锁单永久 503；编辑另立 15s 预算；**调用方必须"先结清、再设值"**（v0.0.16 写进 proto 注释：在途还压着就设值，随后那次结算会把 `sq` 再减一次） |
| [0012](adr/0012-settle-cursor-rotation.md) | 结算扫描用进程内游标轮转 | 候选查询加 `lock_order_id > $1` 游标、到活跃集末尾回绕，把"最长结算延迟"从"不保证"变成 `⌈L/N⌉ × max(interval, 单轮预算)`；单轮 500ms 预算、失败也推进、内存态不持久化；配 `ix_lock_order_settle` partial index 让整圈成本与历史终态行数无关 |
| [0015](adr/0015-inflight-drain-instead-of-quiet-period.md) | 排空判据用 Redis 在途计数，不用静默期 | 桶键族加 `:if`，与 `deduct.lua` 同一个原子脚本 `INCR`、落账后 `ack.lua` `DECRBY`，所以"通过闸门"等价于"已计数"（无盲区；DB 侧做不到，因为已扣未落的那几毫秒库里看不见）；三出口：归零就走 / `drain_timeout` 放行 / 读失败放行；`quiet_period` 改义为"计数漂移的强收上界"，强收时 `released` 以 `Σ桶余` 为上限宁可少卖（v0.0.13 起无条件钳制，见 0017） |
| [0014](adr/0014-bucket-topup-instead-of-collapse.md) | 桶余不足就把 DB 额度就地搬进桶 | 不再收拢：`lq`/`lock_quantity`/`topped_up_quantity` 同事务 `+= plan`，桶 `INCRBY`、db 快照 `SET`，**先 DB 后 Redis**（反了超卖），`lock_quantity` CAS 做单飞；大单三情况（不够 / DB 够走 DB / 全搬再走桶）；旁路补量分母用基准量 `lock_quantity - topped_up_quantity`（用划拨量会自激）；`topped_up_quantity < lock_quantity` 有 check |
| [0013](adr/0013-settle-pacing-config.md) | 结算的三个参数外置 + 空闲轮次退避 | `settle_interval` / `settle_batch`（单位是锁单，≤500）/ `settle_backoff_max` 进配置；只有"纯空转"才翻倍退避（busy/failed 不退避），有活立刻复位；代价是单条锁单延迟上界变成 `max(一圈, backoff_max)`，不影响 `sq-lq`，靠 `inventory_settle_interval_seconds` 暴露 |
| [0016](adr/0016-multi-replica-intent-lock-and-settle-nudge.md) | 多副本：意图锁 + 结算唤醒 + 集群扫描 | 动锁单前先 `pg_try_advisory_xact_lock`（拿不到当场 409，不排队）；落账后打 `settle:nudge`（1s TTL，结算只在退避期每 100ms `GETDEL`）；集群下 `SCAN` 必须遍历 master，否则漏删不报错 |
| [0017](adr/0017-reclaim-clamp-always-by-bucket-remainder.md) | 回收归还量永远以桶余为上限 | 钳制不看 `drained`：在途计数自己有 TTL，过期后"漂移自愈"会变成"额度复活"（超卖）；`RemainingDetail` 区分"桶里是 0"与"键全没了"，后者按账面归还 |
| [0018](adr/0018-slot-migration-and-eval.md) | 搬 slot 期间多键 EVAL 的真实行为 | 窗口从 `SETSLOT MIGRATING` 起算而不是"搬键那几秒"：每笔扣减都要新建 `:r:`/`:if`，源节点对不存在的键一律 `TRYAGAIN`，ASK 跟到目标也一样被挡；重放严格一次（标记与桶同槽一起搬）。据此拆出 `SLOT_MIGRATING`(503+`retry_after`)、`OUTCOME_UNKNOWN` 补 cause、集群模式收紧重试退避、修 `ScanFamilies` 并发写 map（`ForEachMaster` 回调是并发的，原实现会 fatal） |
| [0019](adr/0019-http-resource-shape.md) | HTTP 形状：读用 GET、设用 PUT、动作仍 POST | 批量读改 `GET /inventory?inventory_ids=1&...`（只有重复 key 形态能解析）、设绝对值改 `PUT .../quantity`、排期集合挪到 `/auto-lock-plans`；动作段保持 POST 动词，不用 `:verb` 后缀（`42:merge` 会被 `{inventory_id}` 吃掉变成 400 而非 405）；旧形状直接下线、不留别名（调用方随版本发；留别名则多出不可标记 deprecated 的重复 operation） |
| [0021](adr/0021-hot-path-read-caches.md) | 扣减热路径的两条只读查询各配一个进程内缓存 | `biz_key→id` 不可变（定长 LRU、无 TTL、不缓存负结果）；`库存→生效锁单` 带 TTL + 本进程失效 + **`BUCKET_CLOSED` 即回源、只有换了单才重试一次**。前提是 `rebuildOnce` 校 `lo.Status != StatusActive`，所以陈旧缓存最坏是一次可重试的 503；实测 SELECT 2.22→0.16 次/请求、并发 200 5971→8610 QPS |
| [0020](adr/0020-list-pagination-keyset.md) | 列表 keyset 分页 | 排序键必须用 `plan_id`（`next_run_at` 会被认领立刻前移且不唯一，当游标会跳行）；`limit` 同号改名 `page_size`、加 opaque `page_token`（明文十进制 id，形状归 proto 正则、越界归 biz）；多取一条探测下一页；不新建索引 |

## 生成与校验链路

```
inventory.proto ─┬─protoc──▶ *.pb.go（服务、gRPC、HTTP）──────────▶ 运行时
（同时带上 buf.validate 注解，运行期由 protovalidate 求值）
（语义、错误响应、header 都在注解里）
                 └─protoc-gen-connect-openapi──▶ docs/openapi.json（OpenAPI 3.1：路由 / components / 描述 / 错误响应）

errors.proto ──protoc──▶ errors.pb.go ──gen_error_doc.py──┬─▶ docs/errors.md（整篇重写）
                                                          └─▶ openapi.json 后处理：
                                                              ErrorReason 短名归一 + 每个操作的"可能错误码"
                                                              + info 里的错误语义表 + info.version（取自 VERSION）
                                                              + default 响应改指 Error + 约束行归一
```

一条铁律：**proto 是唯一真源**。`openapi.json` 里出现的每个路由、字段、错误码都能在 proto 里指到出处；
指不到的部分（错误码段落、枚举短名）由脚本按规则补，不靠人手填。

对应命令（都挂在 `make check` 里，CI 只跑一条）：

| 命令 | 作用 |
| --- | --- |
| `make proto` | 生成 `*.pb.go` 与 `docs/openapi.json`（需要 `KRATOS` / `GNOSTIC` 两个 include 根，Makefile 会自动 `go list -m` 取；还要 PATH 里有 `protoc-gen-connect-openapi`） |
| `make errors` | 生成 `docs/errors.md`，并给 `openapi.json` 补 `ErrorReason` 短名与每个操作的错误码段落 |
| `make errors-check` | 重新生成 `errors.md` 到临时文件再 diff，检查是否已提交 |
| `make openapi-check` | **重新生成 openapi.json 再 diff**：生成器保证不漂，漂了就是生成物没提交 |
| `make openapi3-parity` | 对着 proto 给文档打分（9 项：路径集合、snake_case、int64、`Error` 复用、幂等头、4xx/5xx 全部 `$ref`、`components.responses`、`info.version == VERSION`、3.1），`--strict` 下任一项不过即 exit 1 |
| `make check` | 上三条 + `gofmt` + `go vet` |

## 常见任务该看哪篇

| 我要做的事 | 先读 |
| --- | --- |
| 加一个接口 / 改字段 | 只改 `inventory.proto`：字段、注释（=文档）、`(openapi.v3.operation)`（=header 与错误响应）→ `make proto && make errors`，`docs/openapi.json` 自己会变 |
| 加一个错误码 | `errors.proto`（含 `(errors.code)` 注解与三列注释）→ `make errors` |
| 排查一次 500 | [observability.md](observability.md) 的"失败日志字段" → 用 `trace_id` 跳 Tempo |
| 加一个后台循环 | [adr/0001](adr/0001-layering-and-transaction.md) + `internal/biz` 现有的 loop（`BeforeStop` 挂载） |
| 明细表太大 / 分区告警 | [partitions.md](partitions.md) |
| 压测数字对不上 | [loadtest.md](loadtest.md) 的"压测前必看的两件事"；先确认 `batch_size` 不是 2（[capacity.md](capacity.md)） |
| 要定容量 / 调 `batch_size` | [capacity.md](capacity.md)：矩阵、成本结构、拐点判据 |
| 加一个 Python 脚本 | [scripts/README.md](../scripts/README.md) |
