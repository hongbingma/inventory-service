# inventory-service

面向**热点库存**的扣减服务：Redis 分桶承接并发，PostgreSQL 存事实明细，扣减同步、记账异步，
并且任何时刻都能对账证明"没有超卖、没有扣了不记账"。

`Go 1.27` · `kratos v3（仅传输层）` · `sqlc` · `PostgreSQL 16` · `Redis 7` · `HTTP(protojson) + gRPC` · `Prometheus / Tempo / Loki`

---

## 1. 这个服务解决什么问题

秒杀、大促、团购这类场景里，库存扣减有三个绕不开的难点：

| 难点 | 直白地说 | 本服务的做法 |
| --- | --- | --- |
| **热点行争抢** | 一个大促 SKU 的 `UPDATE inventory SET ...` 会被上万请求排队，行锁把 DB 打满 | 把一份库存切成 N 个桶放 Redis，请求按桶分散，Lua 脚本内原子扣减，DB 只做最终记账 |
| **同步链路要快、记账不能丢** | 扣减必须毫秒级返回，但每笔都同步写库又太贵 | **同步扣减 + 异步合并落账**：桶路径先减桶余、明细攒批写入，结账时再动 DB 里的账 |
| **出问题要能自证清白** | 高峰期说不清"到底扣了多少、有没有多扣" | 内部拆 `sq / wq / oq / lq` 四个记账量做对账，**对外只暴露一个 `sq`**，随时可证明"账实一致" |

一句话总结取向：**把"扣减"做成 Redis 里的一次原子操作，把"记账"推进异步批量，把"对不对"做成随时能查的不变量。**

## 2. 架构

![架构](docs/images/architecture.png)

分层的意义是"每层只关心一件事"：

- **传输层（kratos v3）**：只负责协议、中间件、超时、限流。HTTP 与 gRPC 共用同一份中间件实现（v3 里两个协议都是 `func(Handler) Handler`），所以不会出现"HTTP 有链路追踪、gRPC 没有"这种漂移。
- **service 层**：参数校验（返回 `FieldError` → proto 错误码）、协议适配，不含业务规则。
- **biz 层**：用例本身——`Deduct` / `Lock` / `Handoff` / `Recycle` / `Merge` / `Adjust`，以及跨存储的事务脚本。
- **data 层**：repo 与存储细节（Redis 分桶脚本、sqlc 生成的 SQL），"一条语句一个方法"，不写业务判断。

**为什么是 kratos 而不是自己拼 chi + grpc-go**：这个服务最终由内部系统调用，双协议是为了迁移期兼容；kratos 省掉的是"一份 proto 出两套协议 + 一套中间件"的胶水代码，不是性能。压测对照过：单请求 p50 与裸 grpc-go 版打平（6.72ms vs 6.73ms），代价约每请求 +45µs CPU。

## 3. 核心设计

### 3.1 分桶原子扣减

一次划拨（`lock_order`）把额度切成 N 个桶，每桶一份余量落在 Redis。一个锁单的四类键带**同一个
hash tag** `{ld<id>}`，保证跨桶原子扣减能在单条 Lua、单 slot 内完成：

```
inv:{ld<id>}:b<idx>     → 本桶剩余可扣
inv:{ld<id>}:db         → DB 可卖量快照（sq-lq），把"桶余"折成对外全局剩余
inv:{ld<id>}:gate       → 存在即拒新扣减（编辑库存时先关闸）
inv:{ld<id>}:r:<reqNo>  → 幂等标记 "bucketIdx|totalAfter|dbSellable"
```

扣减走一段 Lua：判闸门 → 查幂等标记 → 取 db 快照 → 跨桶求和 → 逐个扣减 → 写标记，全部在脚本内完成，
因此"读到的余额"与"扣掉的余额"之间没有任何窗口。DB 侧行锁竞争被彻底绕开。

代价是**单锁单的 TPS 被单 slot 限住**（约 2–4 万/s）；但热点在 SKU 维度，不同 SKU 的锁单落到不同 slot，
横向仍可扩。

### 3.1.1 键族的生命周期：三个 TTL + 终态巡检

Redis 里唯一会"只增不减"的东西是键，所以每一族都给了明确终点（[ADR-0011](docs/adr/0011-redis-key-lifecycle.md)）：

| 键 | TTL | 死亡方式 |
| --- | --- | --- |
| `b<idx>` / `db` | `key_ttl`（默认 7 天，**每次扣减滑动续期**） | `Drop`（回收/编辑/交接）或过期 |
| `r:<reqNo>` | `marker_ttl`（默认 **300s**） | 过期（`Drop` 故意不删：桶没了，但"谁扣过"必须记得） |
| `gate` | `gate_ttl`（默认 **60s**） | 过期、`OpenGate`、建桶/重建、`Drop` |

两个数字的选择值得单独说：

- **`marker_ttl` = 300s，因为标记的约束是"≥ 调用方最长重试窗口"，不是"越长越安全"。** 它同时是键数的大头：
  10k TPS × 24h = 8.6 亿个键（Redis 直接爆），× 300s = 300 万个。短于窗口的重放会二次扣桶额度 ——
  不超卖，但少卖，最终被回收时的 `lq` 挡掉。
- **`gate_ttl` 必须短。** 闸门的语义寿命是"一次编辑的时长"（15s 预算）；之前它和标记共用 24h，
  一次"忘了开闸"就变成这个锁单 24 小时全部 `BUCKET_CLOSED`。

TTL 是安全网（"最终会消失"），**终态巡检是止损**：进程内每轮按 `lock_order.status` 判定，
`reclaimed(2)` 或查不到的键族直接清掉，`active(1)`/`closed(0)` 原样保留；用事务级 advisory lock 选主，
每轮有界（`batch`），扫不完下一轮继续。`DropFamily` 比 `Drop` 多删幂等标记 —— 终态锁单的键是纯垃圾。

### 3.2 同步扣减 + 异步记账

扣减成功只做两件事：Redis 减 `lq`、把明细推进队列，毫秒级返回。
记账由后台 worker 攒批写 PostgreSQL（`batch_size` / `batch_window` 控制）。

记账发生在两处，语义不同，必须分清：

- **桶路径（同步）**：只减 Redis 里的桶余量 + 把明细推进队列，**完全不碰 DB**。此时 `sq` 还没变，
  所以"对外可售"会**短暂偏大**，偏大的量恰好等于"已扣但还没合并入账"的那部分。
- **结账（异步）**：明细合并时一条语句做 `sq -= x, lq -= x, wq += x`。
  也就是说 **`wq` 是"已经从 `sq` 扣掉、并且已经入账"的量**，不是"待扣的量"。

于是三个量的关系是：

```
sq  ── 剩余可售（唯一对外口径）
wq  ── 已结账的扣减（已从 sq 扣掉，单调增）
oq  ── 已确认（从 wq 转来，不再回滚）
lq  ── 已划拨给锁单、还没结账的额度（lq ⊂ sq）
守恒式：sq + wq + oq = T（建库存时的总量），且 lq 始终不超过 sq
```

对账因此是几次减法而不是全表扫描：`Σ 桶余 + (sq - lq)` 就是精确可售，
`wq` 的增量应当等于这段时间成功扣减的笔数。

**结账的触发与公平性。** 结账由后台循环按 `settle_interval`（默认 200ms）驱动，候选集是
"活跃锁单里游标之后的一批"。这里有个容易忽略的坑：如果候选查询写成 `order by lock_order_id limit 100`
而不带游标，**每一轮取回的都是同一批** —— 活跃锁单超过 100 个时，第 101 个起就永远轮不到心跳结账
（不超卖，但 `wq` 长期滞后，最后全压在回收上变成一个大事务）。所以候选查询带 `lock_order_id > $1`
的进程内游标，只增、到活跃集末尾回绕，于是"单条锁单最长结算延迟"有了上界
`⌈活跃数/批量⌉ × max(interval, 单轮预算)`（[ADR-0012](docs/adr/0012-settle-cursor-rotation.md)）。
配套的 `ix_lock_order_settle` partial index 让"走完一圈"的成本等于活跃行数、与历史累计的终态行无关。

**波谷不再空转（v0.0.8）。** 一圈里若没有任何未结明细，每次尝试仍是一条完整事务（6 条语句 + 一次 commit fsync），
本机约 5ms/锁单。活跃锁单多于每轮批量时，这些事务**绝大多数什么都没搬**。所以三个参数外置
（`settle_interval` / `settle_batch` / `settle_backoff_max`），并且只在"纯空转"时退避：
间隔逐轮翻倍到上限，一旦搬了账（或出现 `busy`/`failed`）立刻回到最小间隔。
实测 200 个活跃锁单、零未结明细、纯空闲 10s：固定 200ms 心跳产生 **3251** 条 PG 事务，退避后 **105** 条。
代价写在明处——新明细最长等 `settle_backoff_max` 才进 `wq`，所以单条锁单延迟上界变成
`max(一圈, settle_backoff_max)`；`sq-lq` 不受影响，`wq` 的滞后由 `inventory_settle_interval_seconds` 暴露
（[ADR-0013](docs/adr/0013-settle-pacing-config.md)）。

### 3.3 锁单：把额度"预约"给一批请求

`Lock` 把总库存的一部分划给某个锁单（`lock_order`）：只做 `lq += qty`（条件 `sq - lq >= qty`），
**`sq` 不动** —— 划拨的语义是"这批额度已被锁单预定，别处不能再卖"，不是"库存被消耗"。之后这批请求只打桶。
`Handoff` / `Recycle` 负责把锁单余量交回总池或回收。

关键细节是**排空判据**：桶关闭后必须先确认"已扣减、未落账"的请求都落了账，才允许回收/交接/编辑，
否则那些请求的额度会被当成"没卖出去"退回总池 —— 那是超卖。

这个判据是 Redis 里的**在途计数**（`inv:{ld<id>}:if`），不是一段静默时间：
`deduct.lua` 在同一个原子脚本里既判闸门又 `INCR`，而 `SET gate` 与 `EVAL` 由 Redis 单线程定序，
所以"通过闸门"等价于"已经被计数"，不存在绕过闸门却没被计数的请求 —— 等它归零就是在等真实排空。
（用时间猜的两个毛病：慢，而且判不准 —— 攒批写完全可能晚于静默期才落库。）
见 [ADR-0015](docs/adr/0015-inflight-drain-instead-of-quiet-period.md)。

### 3.3.1 商家改库存：关闸 → 屏障 → 结清 → 写绝对值

商家把库存改成某个值（最常见是"改成 0，先别卖了"），和运营修账不是一回事，接口也分开：
只有 `SetInventoryQuantity` 一个入口（v0.0.11 删掉了 `AdjustInventory`：两个接口都能改绝对值，
调用方只会去挑那个少做事的，而"少做事"的那条路径恰恰会破坏 `lq <= sq`）。

顺序是硬的，少一步就会留下 `lq > sq` 或者白卖：

1. **关闸** —— Redis `inv:{ld<id>}:gate`，`deduct.lua` 第一条判它，命中直接 `503 BUCKET_CLOSED`。先挡住新流量，否则后面抢不到锁。
2. **排空 + 屏障** —— 先等 `:if` 在途计数归零（已经过了闸门的那批请求落完账），再 `batcher.Flush` 把攒批写落库。
   顺序反了没用：flush 之后再进来的明细会重新把计数加上去。
3. **抢行锁并结清** —— 逐单 `LockLockOrderForUpdate`（本身就是栅栏，会等掉所有 `FOR KEY SHARE`）→ `settleInTx` 入账 → `ReleaseCredit` 摘掉未卖额度 → `FinalizeReclaim(force)` 收尾。
4. **写绝对值** —— `sq = max(0, target - 本轮结算量), lq = 0`，带 `expected_version` CAS，冲突回 `409 STALE_VERSION`；随后 `Drop` 删桶、幂等标记、DB 快照、闸门与在途计数。

**`target_sq >= lq` 时走直改。** 判据不是"加货"（`target > sq`），而是"不动预锁"：
只要目标值不低于已划拨未结算的 `lq`，直接写 `sq` 既不碰锁单、也不碰桶余，`lq <= sq` 依然成立，
一条带版本条件的 `UPDATE` 就是原子且安全的，代价和普通写一样 —— 改小但仍在 `lq` 之上也是直改。
`target == lq` 是合法边界（DB 侧可卖归 0，货继续在桶里卖）。

只有 `target_sq < lq` 才走上面那套收口流程。回包里的 `mode` 会告诉你是
`SET_QUANTITY_MODE_DIRECT`（直改）还是 `SET_QUANTITY_MODE_SETTLE_THEN_SET`（走收口），
因为两者对线上流量的影响完全不同。唯一要补的是桶路径的 db 可卖快照（`sq-lq` 变了），否则桶卖空时会低估可售。

**`target_sq` 的口径是"我总共想要多少件"**，服务端负责把在途折进去：直改写 `target`（在途之后自然扣掉，
所以编辑后可售 = `target - 在途`），收口路径写 `max(0, target - 本轮结算量)`。
不让调用方自己算在途 —— 它算不准（Redis 已扣 DB 未落的窗口、桶余与 `lq` 不同源、聚合那一瞬间还在进新扣减）。

**CAS 的基准是"编辑开始前的版本"**：慢路径在同一个事务里先收口，而 `SettleInventory` / `ReleaseInventoryCredit`
都会 `version + 1`，事务尾必须用 `cur.version - 本轮 bump 次数` 去比 `expected_version`，
否则带正确版本号的减库存会稳定 409（这个 bug 真的发生过，重试也永远失败）。

两个容易被忽略的点：

- **失败必须开闸**。闸门留着不会自愈（请求命中闸门就返回，走不到桶重建），等于这个锁单永久 503，比"编辑失败"严重得多。所以失败路径用 `context.WithoutCancel` + 2s 预算逐个 `OpenGate`。
- **编辑另立预算**。改数是秒级重操作，service 层脱开全局 1s 的 `request_timeout` 用 15s；CAS 失败但库里已经是目标值时判为重放成功，不折腾客户端超时重试。

实测（30 并发在打、`targetSq=0`）：关闸前要 `14804 ms` 才拿到行锁、必然 504；关闸后 `3301 ms` 完成，期间新扣减落成 118 条 `503 BUCKET_CLOSED`（可重试），收尾 `lq=0`、`wq 增量 = 成功笔数`。

### 3.3.2 两个口袋：桶余不足就把 DB 额度搬进桶

桶余和 DB 可卖是两个口袋，单看任何一个都可能不够，加起来却够——「桶剩 1 件、DB 侧 `sq-lq` 也剩 1 件、订单要 2 件」是最常见的临界场景。
所以桶路径拿到"不足"之后不是直接回 412，而是先算 `精确可售 = Σ桶余 + (sq-lq)`（`sq-lq` 就是建桶时缓存的 DB 侧可卖快照）：

| 情况 | 动作 | 给调用方 |
| --- | --- | --- |
| `精确可售 = 0` | 一件都没有：**不碰 DB** | `409 SOLD_OUT`（该把商品置灰，重试无意义） |
| `sq-lq >= 订单量` | DB 侧单独就够，不必搬 | `200`（走 DB 扣减） |
| 其余 | **补量**：把 DB 侧额度全部搬进现有桶（`lq`、`lock_quantity`、每桶 `INCRBY`、db 快照一次改完），再走桶 | `200` |

**这是"搬运"不是"扩容"**：锁单 id 不变、桶的 KEYS 集合不变、`精确可售 = Σ桶余 + (sq-lq)` 前后守恒。
所以既不需要"准备中"的新状态，也不会和并发扣减抢同一个键。顺序只能是**先 DB 后 Redis**（反了就是同一份额度被两个口袋各数一遍 = 超卖）；
反过来最坏是桶余偏低，下一笔再补或由 `rebuild` 自愈 —— 少卖，不超卖。

v0.0.8 及以前这里是"收拢"（关闸 → flush → 结算 → 把桶余还回 `lq` → 锁单终态 → 走 DB）。
那条路的账是对的，但每遇到一次大单就把这条 SKU 永久踢出热路径（`rebuildOnce` 只接受 Active 锁单），
100k TPS 目标下这是吞吐悬崖。见 [ADR-0014](docs/adr/0014-bucket-topup-instead-of-collapse.md)。

**旁路自动补量**：只靠大单触发不够（小单会把桶余一点点磨到 0）。扣减成功后附一次异步水位判定：
桶余跌破 `threshold_ratio × 基准量`（默认 `0.5`）就补 `基准量 × (1-ratio)`，`sq-lq` 已低到 `min_lock_quantity` 时直接全搬。
**基准量 = `lock_quantity - topped_up_quantity`**，不是当前划拨量 —— 用后者会自激（补一次分母变大一次，越补越勤）。

**售完短路**：`SOLD_OUT` 还会被记成进程内标记（1 秒 TTL，建库存/调整/编辑/开锁单/回收立刻清掉）。
售完之后的重试风暴是最难看的流量——客户端按退避重试，每个请求都要打一次 Redis 准入再开一次注定回滚的事务；
带标记后单机售完路径从 **485 QPS 提到 2428 QPS**（同样 50 并发），DB 一次都不碰。

### 3.4 错误契约写在 proto 里

错误码集中在 `api/inventory/v1/errors.proto` 的 enum，HTTP 语义码用 `(errors.code)` 注解声明，Go 侧运行时从描述符读：

`INSUFFICIENT_STOCK` · `SOLD_OUT` · `BUCKET_CLOSED` · `DUPLICATE_CONFLICT` · `OUTCOME_UNKNOWN` · `LOCK_NOT_READY` · `LOCK_BUSY` · `REQUEST_NO_MISSING` · `REQUEST_NO_INVALID` · `RATE_LIMITED` · `STATE_CONFLICT` · `STALE_VERSION` · `NOT_FOUND` · `INVALID_ARGUMENT` · `VALIDATOR` · `SLOT_MIGRATING` · `INTERNAL` · `CLIENT_CLOSED` · `TIMEOUT`

于是三件事同时成立：调用方按 reason 分支处理、文档（`docs/errors.md` + openapi）自动同步、日志与指标共用同一个 reason 维度。

**取消和超时不是服务端错误**：调用方取消（客户端断开、压测窗口收尾）映射成 `499 CLIENT_CLOSED`，预算用尽映射成 `504 TIMEOUT`，都不落 `INTERNAL`。这两条看着像洁癖，实际直接影响两件事——5xx 错误率与告警不被打扫尾的取消刷满；调用方不会被"内部错误"吓到而放弃重试。压测实测：10s × 50 并发收尾时，改前 58 条 `500 INTERNAL`，改后 0 条（同类失败落成 19 条 499 + 46 条 504，全是 WARN）。

**机器要读的东西放 metadata，不塞进 message**（message 只给人看，随时会改）：

| metadata key | 出现在 | 含义 |
| --- | --- | --- |
| `field` | `VALIDATOR`、`INVALID_ARGUMENT`、`REQUEST_NO_MISSING/INVALID` | 出问题的字段名（点号路径，如 `sq`、`inventory_ids[1]`、`items[2].sq`），等价于"调用方该改哪里" |
| `hint` | `VALIDATOR` | 错在哪一类规则的**机器码**（`int64.gt`、`string.max_len`、`repeated.max_items`），由 proto 注解直接产出，不做中英映射 |
| `retry_after` | `LOCK_NOT_READY`、`RATE_LIMITED`、`BUCKET_CLOSED` | 建议退避秒数（整数，至少 1），退避后可安全重试 |

HTTP 下它就是响应体的 `metadata` 字段；gRPC 下是 `google.rpc.ErrorInfo` 的 `metadata`，两个协议取法一致。

`BUCKET_CLOSED` 是 **503** 而不是 409：它的正确动作是"拿同一个 `x-request-no` 稍后重试"（服务端正在重建桶），而 409 读作"当前资源状态不允许这个操作"——语义正好相反。

### 3.4.1 形状校验写在 proto，`VALIDATOR` 独立成一维

请求的形状（`id > 0`、数量上限、文本长度、批量条数）不写在 Go 里，而是写在对字段的注解上：

```proto
int64 quantity = 4 [(buf.validate.field).int64 = {gte: 1, lte: 1000000}];
repeated int64 inventory_ids = 1
    [(buf.validate.field).repeated = {min_items: 1, max_items: 200, items: {int64: {gt: 0}}}];
```

`internal/pkg/validate` 的中间件在 handler 之前按注解校验，把违反项翻成
`400 VALIDATOR` + `metadata{field, hint}`：`field` 是点号路径（嵌套带下标，如 `inventory_ids[1]`），
`hint` 是规则 id（`int64.gt`、`string.max_len`）。

两类错误从此分开：`VALIDATOR` 是**调用方违约**（不读库就能判，正常调用不该出现，可单独计数、不计入我方可用性），
`INVALID_ARGUMENT` 是**读到业务状态/容量后才不允许**（库存不足的邻域、桶数会把 Redis 打死）。
详见 [ADR-0010](docs/adr/0010-validation-in-proto.md)。

### 3.5 观测：指标、链路、日志各司其职

- **指标**（`/metrics`）：`inventory_server_handled_total{kind,operation,code,reason}`、`inventory_server_handling_seconds`（0.5ms 起 14 档到 4s）、`inventory_server_inflight_requests{kind}`、`inventory_build_info`，另含 Go 运行时与进程指标。
- **链路**：OTLP 直推 Tempo，服务名与版本进 resource，采样率可配。
- **日志**：**只记失败与慢请求**（5xx→ERROR、4xx→WARN、成功但 >50ms→WARN），成功请求一行不打。失败日志带请求参数（protojson 渲染、敏感键脱敏、2KB 上限）与白名单元数据，排查时不必再让调用方复现。

## 4. 接口一览

| gRPC | HTTP | 说明 |
| --- | --- | --- |
| `Deduct` | `POST /api/v1/inventory/deduct` | 扣减（主链路，需 `x-request-no` 幂等键）；成功只回 `200 + request_no`，不回任何账目数字 |
| `Confirm` / `Rollback` | `POST /api/v1/inventory/confirm`、`/rollback` | 两阶段确认与回滚 |
| `Get` | `GET /api/v1/inventory/{inventory_id}` | 单条查询 |
| `BatchGetInventory` | `GET /api/v1/inventory?inventory_ids=1&inventory_ids=2` | 批量查询（只读幂等 → GET + 集合根 query；**只有重复 key 形态**能解析，逗号形态会 400；上限 200 个 id，URL 预算见 [ADR-0019](docs/adr/0019-http-resource-shape.md)） |
| `AddInventory` / `BatchAddInventory` | `POST /api/v1/inventory`、`/inventory/batch` | 建库存 |
| `Lock` | `POST /api/v1/inventory/lock` | 划拨额度给锁单 |
| `CloseLockOrder` / `ReclaimLockOrder` / `HandoffLockOrder` | `POST /api/v1/inventory/lock/{lock_order_id}/close`、`/reclaim`、`/handoff` | 锁单生命周期 |
| `RebuildBuckets` | `POST /api/v1/inventory/lock/{lock_order_id}/buckets/rebuild` | 重建桶 |
| `ReconcileInventory` / `ReconcileLockOrder` | `POST /api/v1/inventory/{inventory_id}/reconcile`、`/inventory/lock/{lock_order_id}/reconcile` | 对账 |
| `MergeInventory` / `RecycleInventory` | `POST /api/v1/inventory/{inventory_id}/merge`、`/recycle` | 合并、回收 |
| `SetInventoryQuantity` | `PUT /api/v1/inventory/{inventory_id}/quantity` | 商家改库存：收绝对值 `target_sq` + `expected_version`，设绝对值 = 幂等替换子资源所以是 PUT，先释放预锁与在途再写（见 [ADR-0007](docs/adr/0007-merchant-edit-inventory.md)、[ADR-0019](docs/adr/0019-http-resource-shape.md)） |
| `CreateAutoLockPlan` / `ListAutoLockPlans` | `POST /api/v1/auto-lock-plans`、`GET /api/v1/auto-lock-plans` | 自动锁库存计划；列表是 **keyset 分页**（`page_size` 默认 100/上限 500、`page_token` 传 `next_page_token`，按创建序 `plan_id`），见 [ADR-0020](docs/adr/0020-list-pagination-keyset.md) |

动作段（`deduct`/`confirm`/`rollback`/`close`/`reclaim`/`handoff`/`merge`/`recycle`/`reconcile`/`rebuild`）
**保持 POST + 动词**：它们表达状态迁移而不是资源替换，改 `PATCH` 只会让"这一步到底改了什么"更难看出来
（对比见 [ADR-0019](docs/adr/0019-http-resource-shape.md)）。v0.0.18 把三条"读/设"改对了形状，旧形状
（`POST /inventory/batch-get`、`POST .../quantity`、`POST /inventory/plans`）**直接下线、不留别名**：
调用方都是本方系统、随版本一起发；留别名会让 OpenAPI 多出 3 个无法标 `deprecated` 的重复 operation。

服务起来后自带可点的 Swagger：`http://127.0.0.1:8000/docs/swagger.html`（规范在 `/docs/openapi.json`，
错误码目录在 `/docs/errors.md`）。这份规范是 `connect-openapi` 从 proto 注解生成的 **OpenAPI 3.1**（错误响应收在 `components.responses`
里复用，19 个操作各写一行 `$ref`），接口语义写在 rpc 上方注释里 —— 想改文档就改 proto，
见 [ADR-0005](docs/adr/0005-openapi-generated-from-proto.md)。

## 5. 性能与容量（实测，非估算）

先说一句会推翻旧结论的话：**这套系统的容量主要由 `batch_size` 决定，不由并发数决定。**
这一节原先的「1.3k~1.4k QPS 封顶」是 `batch_size: 2`（等于把批处理关掉）下测出来的，
它量到的是「每请求一条 PG `COMMIT`」的上限，不是这条链路的容量。量对之后的完整矩阵、
每请求成本结构与 CPU 归属在 **[docs/capacity.md](docs/capacity.md)**，下面只摘结论。

测试环境：2 vCPU 云主机，服务、PostgreSQL 16.4、Redis 7.2.5、压测工具**同机**，
PG 开 `fsync=on` / `synchronous_commit=on`——最保守的口径，真实部署三者分开会更好。

### 5.1 拐点：`batch_size` × 并发（v0.0.19）

| `batch_size` | 并发 5 | 并发 20 | 并发 100 | 并发 200 |
| --- | --- | --- | --- | --- |
| 2（≈逐笔） | 1829 | 1921 | 1658 | 1597 |
| 64 | 1902 | 3114 | **5831** | 5971 |
| 256 | 1928 | 2566 | 5005 | **6331** |
| 64 + 两级读缓存（v0.0.20） | — | — | **7992** | **8610** |

同一台机、改自适应窗口之前的对照（并发 5 这一列）：

| `batch_size` | 改前 | 改后 |
| --- | --- | --- |
| 64 | 1031 | **1902** |
| 256 | 1026 | **1928** |

三条读法：

- **瓶颈在 PG 事务，不在 Redis。** 同样并发 100，`batch` 2→64 吞吐从 1.6k 到 5.8k（×3.5），
  而 Redis 命令数只从 2.21 条/请求降到 1.09 条/请求。别去优化 Redis。
- **拐点看「并发 ÷ `batch_size`」**，低于 ~4 倍时吞吐随并发线性上升、之后饱和；
  `batch` 比并发还大时每笔都要白等一个窗口（`b256|c100` 5005 < `b64|c100` 5831）。
- **低并发不该付窗口的代价。** `b64|并发5` 原先只有 1031，比逐笔（1914）还差——批攒不起来，
  那个 3ms `batch_window` 就是纯损失。v0.0.19 的自适应窗口（队列空即落账、攒够 16 行才放大窗口）
  把这档拉回 1902（+85%），高并发一侧不动。

### 5.2 每请求成本与单机上限

| `batch_size` \ 并发 | SQL `SELECT` | `INSERT` | `COMMIT` | Redis 命令 |
| --- | --- | --- | --- | --- |
| 2 \| 100 | 3.70 | 1.12 | 0.67 | 2.24 |
| 64 \| 100 | 2.22 | 0.05 | 0.05 | 1.09 |
| 64 \| 100 + 两级读缓存（v0.0.20） | **0.16** | 0.04 | 0.06 | 1.08 |
| 256 \| 200 | 2.18 | 0.03 | 0.04 | 1.06 |

不可摊的只有 **1 次 `EVAL`**（那次扣减 Lua）+ 摊薄后的 `SELECT`（v0.0.20 起，`biz_key→id`
与"生效的锁单"各进一个进程内缓存，见 [ADR-0021](docs/adr/0021-hot-path-read-caches.md)）；
`INSERT/COMMIT` 在攒批下摊到 0.04 次/请求（每批约 25 行）。`SELECT` 单条 0.795ms、
`COMMIT` 0.485ms，连接池 acquire 等待为 **0**（`max_conns=32` 从未打满）。

CPU 归属（10s 窗口 / 并发 200）：

| 版本 | 服务 | PG | Redis | 合计（2 核=200%） | 折算 |
| --- | --- | --- | --- | --- | --- |
| v0.0.19（无缓存，6.07k QPS） | 93.9% | 81.6% | 22.8% | 198% | 0.3 核/1k |
| v0.0.20（两级读缓存，8.65k QPS） | 84.9% | 64.0% | 28.7% | 178% | **0.205 核/1k** |

单机上限从 6.1–6.5k 抬到 **~9.7k QPS**；此时先到顶的是**服务自身**（84.9% 单核），不是 PG。
按 0.205 核/1k 外推 100k TPS ≈ 21 核（三者分离部署）。

对照：走 DB 路径（`--lock 0`，每笔一个事务）并发 50 只有 **1145 QPS**，约为分桶路径的 1/5。

### 5.3 长跑（并发 100，30s）

![观测总览](docs/images/dashboard-overview.png)

- 完成 **38647 笔扣减，0 失败**，p50 75ms / p99 181ms
- goroutine 17 → 320 后稳定（每并发一个 worker + 少量后台 loop），**没有持续增长**
- RSS 稳定在 29~30MB，heap 在 10~20MB 随 GC 波动，**无单调爬升**
- 服务端 RPS 与客户端完成数基本重合，差值即在途请求——不存在"客户端以为成功、服务端没算"
- 收尾对账：`wq` 与成功扣减笔数**完全相等**

> 图注：这张图不是示意图，是压测时每 1s 抓一次服务端 `/metrics`，叠加压测工具 `--csv` 的逐秒序列，
> 按 Grafana 配色渲染的。要看真看板：`make up` 后打开 `http://127.0.0.1:3000`。
> 看板分四张，`inventory / 总览` 值班第一眼，另外三张是"为什么"：扣减链路、锁单与结算、存储与依赖
> （分工见 [docs/observability.md](docs/observability.md)，面板由 `scripts/gen_dashboards.py` 生成并校验）。

### 5.4 波谷成本：空闲时结算不再空转

压测一直在造活，所以**波谷的成本在压测里根本看不出来**。单独造 200 个活跃锁单、零未结明细，
让它纯空闲 10s，只数 PG 事务（`pg_stat_database.xact_commit + xact_rollback`）：

| 版本 | 空闲 10s 的 PG 事务数 | 折算 |
| --- | --- | --- |
| 固定 200ms 心跳 | 3251 | ≈ 325 tx/s，全部 `delta = 0` |
| 空闲退避到 30s | 105 | ≈ 10.5 tx/s，仅剩巡检类循环 |

同期吞吐没有回归，反而略升（同一台机器、同一库、交替两轮）：
新 **2430 / 2469 QPS** vs 老 **2127 / 2161 QPS**（20 并发 × 8s，0 失败，`wq` 增量与成功扣减一致）。
原因很直接——少掉的是与请求争抢同一份 PG 提交能力的空事务。

### 5.5 复现

```bash
make up            # 容器：PG 15432 / Redis 16379 / 服务 8000+9000 / 诊断 6060
make load CONCURRENCY=100 DURATION=30s        # 吞吐与分位
make load-csv CONCURRENCY=100 DURATION=60s    # 带逐秒时序，便于画图
make soak CONCURRENCY=100 SOAK_DURATION=30m   # 长稳：自动判定 goroutine/RSS 泄漏
scripts/capacity-matrix.sh                    # batch_size × 并发矩阵 + 每请求成本反算
```

波谷成本可以这样自己量（先造活跃锁单、不打请求，只看事务）：

```bash
psql "$DSN" -tAc "select xact_commit+xact_rollback from pg_stat_database where datname='inventory_test'"
sleep 10
psql "$DSN" -tAc "select xact_commit+xact_rollback from pg_stat_database where datname='inventory_test'"
# 两次相减 = 这 10s 的空转事务数；把 settle_backoff_max 配成与 settle_interval 相等即可回到老行为做对照
curl -s 127.0.0.1:6060/metrics | grep '^inventory_settle_interval_seconds'
```

⚠️ 压测务必用压测配置起服务（`make run-bench`，或容器自带的 `config.docker.yaml`，均已是 `rate_limit: 100000` / 超时 1s）。
默认 `configs/config.yaml` 的 `rate_limit: 200` 与 30ms 超时是**保护阈值**，
拿它压测只会得到 95% 的 `RATE_LIMITED`——那不是容量，是限流器在工作。

## 6. 数据模型

| 表 | 作用 |
| --- | --- |
| `inventory` | 库存主表：`sq`（剩余可售，唯一对外口径）、`wq`（已结账）、`oq`（已确认）、`lq`（已划拨未结账）、`version`（CAS 用） |
| `lock_order` | 锁单：划给某个业务批次的额度与状态 |
| `inventory_bucket` | 桶元数据：每桶大小、状态（打开 / 关闭 / 已回收） |
| `inventory_deduction` | 扣减单头（合并批次） |
| `inventory_deduction_detail` | 扣减明细（按月分区，`_default` 只作安全阀；分区由 janitor 自动滚动） |
| `auto_lock_plan` | 自动锁库存计划 |
| `inventory_adjust` | 编辑/调整审计流水（`SetInventoryQuantity` 与运维动作都写，接口不分家但流水同源） |

不变量（任何时刻成立，对账接口就是在验证它们）：

1. `sq + wq + oq = T`（建库存总量），`Settle` / `Confirm` / `Rollback` 都不改变这个和
2. `lq <= sq`：划拨出去的额度永远小于等于剩余可售
3. DB 路径可卖 = `sq - lq`；精确可售 = `Σ 桶余 + (sq - lq)`
4. 同一 `x-request-no` 只能成功一次（重复由 `DUPLICATE_CONFLICT` 兜底）

## 7. 快速开始

### 容器（含完整观测栈）

```bash
make up         # 等全部 healthy 才返回
make test-http  # 176 项契约断言，打 127.0.0.1:8000
make logs       # 只看失败与慢请求
make down       # 停掉，保留数据卷
```

| 用途 | 地址 |
| --- | --- |
| HTTP / gRPC | 127.0.0.1:8000 / 127.0.0.1:9000 |
| 诊断 | 127.0.0.1:6060（`/metrics` `/livez` `/debug/pprof/`） |
| Grafana / Prometheus | 127.0.0.1:3000 / 127.0.0.1:9090 |
| OTLP（Tempo） | 127.0.0.1:4317 |
| PostgreSQL / Redis | 127.0.0.1:15432 / 16379（均只绑环回） |

端口冲突不用改文件：`HTTP_PORT=18000 PG_PORT=25432 make up`。

### 本机

```bash
make build && make run   # 读 configs/config.yaml（本机 PG/Redis）
make test-http
```

`-conf` 必须指到**文件**：kratos 的 file source 遇到目录会把目录下所有配置合并，后加载者覆盖前者（这是踩过的坑）。
启动日志的 `config loaded` 会打印实际路径、库地址、限流与超时口径，一眼确认"连的是谁"。

## 8. 目录结构

```
api/inventory/v1/          proto（服务定义 + 错误码 enum）与生成物
cmd/inventory-service/     服务入口
cmd/loadtest/              压测工具：load / soak 两个 cobra 子命令
internal/app/              唯一装配入口（显式装配，不用 Wire）
internal/conf/             配置 proto 与生成物
internal/server/           HTTP / gRPC server 与中间件装配
internal/service/          service 层：校验 + 错误映射
internal/biz/              用例、事务脚本、后台循环
internal/data/             repo、sqlc 生成代码、Redis 分桶脚本
internal/pkg/              requestno、reqsnap（日志参数快照）、middleware
internal/observability/    tracer/meter provider、诊断端口（metrics/livez/pprof）
deploy/observability/      Prometheus / Tempo / Loki / Promtail / Grafana 配置与看板
sqlc/{schema,queries}      SQL 唯一真源
test/http/smoke.sh         176 项契约冒烟
docs/                      文档地图、观测、压测、分区、错误码、ADR、图片
scripts/                   生成脚本（gen_error_doc.py）与脚本约定
```

职责边界（重写的核心，其它都是配菜）：

| 层 | 有 | 绝不有 |
| --- | --- | --- |
| service | 字段校验、proto ↔ 领域类型映射、错误码 | SQL、事务、Redis |
| biz | 不变量判定、状态机、跨仓储的语句序列（事务边界） | pgx / redis 的 import |
| data | 一条语句一个方法、分桶 Lua、错误收敛 | "先读再写再更新"的业务判断 |

## 9. 测试

| 层 | 命令 | 覆盖 |
| --- | --- | --- |
| 单元 | `make test` | 合批、桶脚本参数、错误映射、日志脱敏、参数校验（注解生效 + 20 个 RPC 零值必拒 + 嵌套路径）、压测工具解析与泄漏判定、分区边界解析与滚动计划、孤儿巡检判断逻辑（只删终态/不存在、batch 截断、SCAN 重复、单条失败不中断）、结算游标轮转（250 个活跃单在 5 轮内全覆盖、回绕边界、失败也推进、0 预算每轮推进一个、空转不记圈）、结算退避（翻倍到上限后停住、有活立刻复位、`backoff_max <= interval` 即关闭退避、注入式 loop 的等待序列、`busy`/`failed` 不算空闲） |
| 集成 | `make test-integration` | 分区 janitor 连真库：边界接续、幂等、default 告警、DETACH、单实例互斥、无空洞路由；事务 savepoint：坏的一条只回滚自己；Redis 连真实例：建桶带 TTL、扣减滑动续期、标记/闸门各用自己的 TTL、`Drop` 保标记而 `DropFamily` 删干净；锁单状态查询 SQL、结算游标索引（存在 + 必须是 `where status = 1` 的 partial index） |
| 静态 | `make check` | 文档与 proto 一致性（错误码目录 + openapi 生成物未漂）、gofmt、`go vet` |
| 契约 | `make test-http` | 176 项 HTTP 断言：主链路、幂等、锁单生命周期、排空判据（关桶即收）、错误码、查询、参数校验（`VALIDATOR` 的 `field`/`hint`） |
| 容量 | `make load` / `make soak` | 吞吐/分位、reason 分布、收尾对账、泄漏判定（退出码 2/3 可进 CI） |

## 10. 设计取舍与已知边界

- **kratos v3 只当传输层**：不深入它的 DI 与分层约定，收益集中在"双协议一致 + 中间件复用"；性能不占优，别为性能选它。
- **不用 Google Wire**：官方已归档，社区 fork 不押注；改用显式装配函数，依赖关系在编译期就看得见。
- **用 protovalidate，规则写进 proto**（v0.0.7 起）：形状校验是"消息的性质"，写在消息旁边最不容易漏；
  配一条反射遍历 20 个 RPC 的测试守"没有 RPC 漏注解"。代价是多两个 BSR 依赖、`hint` 词汇表换成规则 id。
  不选社区 AOT 生成器（`protoc-gen-easyvalidate`）的理由不是性能，而是"生成器进构建链"的耦合风险与 v0.2.x 的成熟度；
  注解是两家共同资产，将来要换只改适配器一个函数。见 [ADR-0010](docs/adr/0010-validation-in-proto.md)。
- **不引入 grpc-gateway**：kratos 自带 protojson HTTP 编解码，少一层转换。
- **桶余不足走"就地补量"，不走"收拢"**（v0.0.9 起）：把 DB 额度 `INCRBY` 进现有桶，锁单 id 与 KEYS 集合都不变，
  不需要新状态、不需要幂等跨代改造、没有静默期断流。代价是接受"Redis 不可用时热点 SKU 短时不可售"（恢复后 `rebuild` 自愈，
  不熔断逃生）。见 [ADR-0014](docs/adr/0014-bucket-topup-instead-of-collapse.md)。
- **Redis 键用"三个 TTL + 终态巡检"两套机制收尾**（v0.0.8 起）：TTL 保证"最终会消失"，巡检保证"收敛得快"。
  之前桶键永久、`Drop` 失败只 WARN 一句，孤儿键只增不减；`marker_ttl` 从 24h 收到 300s 不是省内存的顺手之劳，
  而是"10k TPS × 24h = 8.6 亿个键"这个算术逼出来的。代价是"`marker_ttl` 必须 ≥ 调用方重试窗口"变成一条
  无法由代码强制的运维约束（启动只 WARN）。见 [ADR-0011](docs/adr/0011-redis-key-lifecycle.md)。
- **结算用"进程内游标轮转"，不是全局调度**（v0.0.8 起）：候选查询带 `lock_order_id > $1`，只增、到活跃集末尾回绕，
  于是"单条锁单最长结算延迟"有了上界。代价是游标**每实例独立**，N 个副本的窗口会重叠、仍会抢同一批
  （重复只浪费往返，不重复搬账）；要消除重复得做起点错开或租约认领，这一步留给多副本验证一起做（见 [11.2](#112-一致性多副本与故障)）。
  见 [ADR-0012](docs/adr/0012-settle-cursor-rotation.md)。
- **结算的空闲退避把"延迟上界"换成了"波谷成本"**（v0.0.8 起）：纯空转才翻倍、上限 `settle_backoff_max`（默认 30s），
  于是新明细最长等 30s 才进 `wq`。这个交换是刻意的——`wq` 是内部记账量，对外可售（`sq-lq`）与它无关；
  反过来说，**需要秒级看 `wq` 收敛的场景要把它调小**（睡眠/对账类链路不要依赖 `wq` 的实时性）。
  多副本调试时务必先关退避（配成 `settle_backoff_max = settle_interval`），否则"两个实例互抢"会被退避糊住。
  见 [ADR-0013](docs/adr/0013-settle-pacing-config.md)。
- **单机验证口径**：服务、PG、Redis、压测工具同机，容量数字偏保守；未做多机、跨 AZ 验证。
- **观测栈边界**：未含 cAdvisor / node_exporter，宿主与容器资源指标不在看板内；Promtail 可由 Grafana Alloy 接替。
- **对外只暴露一个数量 `sq`**：`wq / oq / lq` 是内部记账结构，商户接口一个都不吐，改数只收绝对值。
  让调用方拿四个数自己去拼"还剩多少"，等于把记账结构变成对外契约——一旦内部换算法就是全量破坏性变更。
  连"扣减成功还剩多少"也不再随扣减回包返回：`DeductReply` 只回 `request_no`，要剩余请调 `Get`。
  见 [ADR-0006](docs/adr/0006-single-external-quantity.md)、[ADR-0009](docs/adr/0009-deduct-reply-200-only.md)。
- **批量接口用 SAVEPOINT 而不是"整批一事务 + 靠参数校验兜底"**：PG 里任意一条语句报错都会把事务标成 aborted，后面每条都只回 "current transaction is aborted"。不包 savepoint 的"逐条给结论"只在参数校验失败时成立，一个真实的 SQL 错误（唯一约束、锁超时、statement_timeout）会把整批连坐。代价是每条多两次往返（savepoint / release），而建库存是低频运维动作。
- **accesslog 用 defer 记录**：顺序执行版本在 handler panic 时走不到日志 —— 外层 recovery 会给调用方 500、指标也有这次请求，日志却一行没有。panic 时打 `code=500 reason=PANIC` 再把 panic 上抛，错误转换与栈打印仍归 recovery。
- **`docs/openapi.json` 是生成物，不是手写文档**：早期版本手写它、再写一个反向校验脚本守着，结论是"手写就一定会漂"——校验器上线第一次跑就抓出 9 个字段过时、一个 query 参数漏写。现在改由 `protoc-gen-openapiv2` 从 `inventory.proto` 生成，接口语义写在 rpc 上方注释里，错误响应与 `x-request-no` 契约写在 `openapiv2_operation` 注解里，`make openapi-check` 用"重新生成 + diff"守住生成物已提交。迁移代价是格式从 OpenAPI 3.0 回到 Swagger 2.0（生成器只出 2.0，Swagger UI / Postman / Apifox 都吃），换来的是**描述文字也进了契约**：改接口忘了改文档这件事已经不可能发生，因为它就是同一份文件。

## 11. Roadmap

分四组：**容量**（能不能扛住热点）、**一致性**（多副本与故障下的账）、**验证缺口**（写了但没在这一轮证明的）、
**工程**（让下次改动能守住）。每条都写清"卡在哪"，否则清单会退化成愿望。

### 11.1 容量与热点

- [x] **容量口径已"量对"**（v0.0.19）：原先「1.3k QPS 封顶」是 `batch_size: 2` 的产物，
  不是这条链路的容量。现在有 `batch_size × 并发` 的完整矩阵、每请求成本结构（`SELECT`/`INSERT`/
  `COMMIT`/Redis 命令各几次）、CPU 归属与「0.3 核 / 1k QPS」的换算，全部沉到
  [docs/capacity.md](docs/capacity.md)，并且用 `scripts/capacity-matrix.sh` 可复现。
  结论三条：瓶颈在 PG 事务（攒批 2→64 让并发 100 的吞吐 ×3.5，Redis 命令数只从 2.2 降到 1.09）；
  拐点看「并发 ÷ `batch_size`」（低于 ~4 倍线性、之后饱和）；`batch` 大于并发时每笔白等窗口。
- [x] **`batch_size` 的自适应窗口**（v0.0.19）：`target=min(16,size)`、`winMin=max(window/16,200µs)`、
  队列空即落账、按本批行数倍增/减半。判据是「攒批的延迟只该由真的在攒的那些请求承担」——
  `window` 是上限不是每笔的固定成本。实测 `b64|并发5` 1031 → 1902 QPS，高并发不动；
  `TestBatchWriterNoWaitWhenIdle` 钉住这条，回退即掉一半吞吐。
- [x] **每请求那 2 条 `SELECT` 的收敛**（v0.0.20，[ADR-0021](docs/adr/0021-hot-path-read-caches.md)）：
  `biz_key → inventory_id` 不可变（定长 LRU、无 TTL、负结果不缓存）；`生效的锁单` 带 TTL（默认 1s，
  `app.lock_order_cache_ttl`）+ 本进程关单/交接/建单/编辑时失效 + **收到 `BUCKET_CLOSED` 就回源、
  只有换了单才重试一次**。`SELECT` 2.22 → **0.16 次/请求**，并发 100 吞吐 5831 → **7992**、
  并发 200 5971 → **8610**，p99 同步变好（26.8→21.3ms / 51.1→37.1ms）。
  安全前提不是"TTL 短"，而是 `rebuildOnce` 会校 `lo.Status != StatusActive`：陈旧缓存最坏只是
  一次可重试的 503，不可能把已关的锁单复活（两条用例钉住）。
- [x] **插桩里的语句解析：从"每次查询重算"改成"按语句原文查一次表"**（v0.0.21）。
  原来每个 SQL 都在请求路径上剥注释、找第一个空格、`ToUpper`、`Fields` 找 sqlc 名，
  再把整条语句压平截断——一条 INSERT 上千字符就是几趟全串扫描加三次分配。
  语句原文是 sqlc 生成的 51 条常量，派生量一生只算一次就够：按语句原文 `sync.Map` 缓存
  （上限 1024，超了现算），一次查询只剩一次哈希。

  单条语句 **1193ns → 18.6ns、1512B/6 次分配 → 0/0**（`BenchmarkSQLAttrs_*`）。
  但**端到端不要期待收益，只有 0.16 条 SQL/请求**：桶路径上这段插桩本来只占 0.65%，
  改完 8802 vs 8893 QPS（噪声内）；`--lock 0` 的 DB 路径（2.2 条 SQL/请求）里它占
  **9.45%**，改完同负载下服务采样 8.04s → 7.66s（-4.7%），QPS 1160 → 1157 不变——
  那段压在 PG 排队上，省下来的 CPU 换不到吞吐。

  > 顺带修正一个读数：先前记的"`strings.Fields` 2.35%"是 DB 路径里**这一项**的占比，
  > 整笔插桩（剥注释 + 压平 + 截断 + 两趟解析）是 9.45%；桶路径上是 0.65%。别拿单项占比当总账。
- [ ] **下一个瓶颈：每请求的固定开销，不是 SQL 解析**（84.9% 单核 @ 8.65k QPS）。
  中间件链 `RateLimit → Timeout → AccessLog → Metrics → Tracing` 每层各建一次 span/属性/`ctx`，
  加上每条 Redis 命令一个 span（`redisHook.ProcessHook` 累计 32.4%，含 I/O 本身；
  其中 `sdk/trace.(*tracer).Start` 单独 3%）。采样率只有 5%，被丢掉的那 95% 也在建这些对象。
  下一步要量的是"一次 span 到底值多少钱"：给采样率加个 0/全采的档，用同一档负载对比，
  而不是凭 profile 的累计百分比猜。这条同样不动账。
- [x] **桶扩容 / 热点迁移：合并成一条结论，且明确现在不做**（v0.0.20 定案）。
  这两件事被同一个不变量卡着——**桶布局在锁单存续期内冻结**（改 `KEYS` 集合就是在途请求算出
  一组不存在的键）。所以能改布局的时刻只有一个：**换代**。也就是说：

  > 扩容 = `handoff` 到一个 `bucket_count` 更大的新锁单；迁移 = 同一件事（换单）；
  > 在途请求不用迁——旧单关闸排空后终态，新请求直接去新单。
  > `handoff` 已经实现且按桶余钳制（ADR-0017），因此这件事**不需要新机制**，只缺"谁在什么时候触发"。

  触发信号现在**没有可测的载体**，所以不做自动动作：

  | 候选信号 | 现状 | 结论 |
  | --- | --- | --- |
  | `BUCKET_CLOSED` 频率 | 是并发争抢的噪声（QPS 高、桶余足也一样刷） | 已排除 |
  | 单锁单有效吞吐 | 没有这个指标；按 `inventory_id` 加 label 会炸基数 | 需先加低基数派生指标 |
  | Redis 单槽 CPU / EVAL p99 | 只有"整个 Redis"粒度（`inventory_redis_cmd_seconds`） | 需要 per-slot 观测才能用 |

  实测依据：并发 200、8.6k QPS 时 Redis 只吃 **28.7% 单核**，单锁单槽位 2–4 万/s 的边一次都没碰到。
  **判据写死在这里**：只有当「单锁单有效吞吐 > 8k/s 持续 5 分钟」或「Redis 单核 > 60%」
  或「EVAL p99 > 1ms」三条里出现一条，才做自动换代（`handoff` 到更大 `bucket_count` 的新单）；
  **任何情况下都不允许原地改 `KEYS` 集合**。在此之前，桶不够就靠 ADR-0014 的就地搬额度（`topup`）
  把 DB 侧额度灌进来，真见底才关桶转 DB——这条主路径已经实测扛住了 8.6k QPS。

- [ ] 容量口径的第二段：缺多机、跨 AZ 的曲线（现在是三者同机、2 vCPU 的最保守口径），
  也缺 `--max-p99` 门槛直接卡 CI 的那一步（`loadtest` 目前只有 `--max-error-rate`）。

### 11.2 一致性：多副本与故障

- [x] 结算游标的窗口重叠：**不靠错开起点也不靠租约**，改成让重叠无害 —— 动锁单前先拿
  `pg_try_advisory_xact_lock(lock_order_id)`（ADR-0016）；拿不到就当场 409，不排队、不互等。
  重复扫描仍在，但代价退化成"一次多余往返"，不再有排队烧超时预算的问题。
- [x] 结算改"有活即醒 + 扫描兜底"：落账后打一个 1s TTL 的 `settle:nudge`，结算循环**只在退避期间**
  每 100ms 取一次（`GETDEL`），取到立刻跑一轮。没做 `ZADD/ZREM` 认领队列：认领解决的"重复处理"
  在这里是幂等的，真正缺的只有"该醒了"（ADR-0016 有取舍）。
- [x] 关闸与回收的跨副本互斥：编辑的逐单收口、`reclaim`、`handoff` 全部先拿同一把意图锁，
  顺序是"先锁意图、后读行"；编辑是全部收口，任何一张被占就整单放弃。双实例压测已跑（30s / 7657 笔 / 0 失败）。
- [x] PG 主从/切换下的结算与回收：起了一主一从（5435 → 5436，`pg_basebackup -R`），压测中途 `-m fast` 停主库、
  `pg_ctl promote` 提从库、服务改连新主再起。切换窗口里 1.5 万笔请求失败（INTERNAL / TRANSPORT，客户端可重试），
  但**账面零重复记账**：`wq` 增量与成功笔数严格相等，明细行数 == 合计 == `consumed_quantity`，`reconcile` 无 finding。
  这次演练抓到一个真 bug —— 见 11.3 的"回收钳制"（ADR-0017）。

### 11.3 验证缺口（代码已写，但没被这一轮证明）

- [x] Redis Cluster 实测：3 主（无副本）上冒烟 176 项全绿。顺带修掉一个只在集群下才出现的 bug：
  `SCAN` 在 `ClusterClient` 上只落在**一个**节点，`Drop`/`DropFamily`/`ScanFamilies` 会漏删 2/3 的键且不报错，
  现在显式遍历 master（ADR-0016）。slot 迁移期间的行为见下一条。
- [x] 真崩溃造漂移：给服务加了 `-pid-file`（容器里进程名被截到 15 字符、`ss -ltnp` 拿不到 pid，这是唯一可靠的办法），
  压测第 6 秒 `kill -9`：崩溃瞬间在途计数 18、`Σ桶余 + (sq-lq)` 比"应剩"少了**正好 18**（少卖=在途数，精确）；
  重启后在途计数随 TTL 自愈、桶余不变，把剩余额度卖到 412 见底，终态 `consumed = 100000-18`、`sq-lq = 0`、零超卖。
- [x] 回收的归还量必须永远按桶余钳制：PG 切换演练暴露 —— `:if` 计数有 TTL，过期后 `drained=true` 会跳过钳制，
  把"桶已扣、明细未落"的额度退回 `sq`（**超卖已售出的额度**）。改成无条件按桶余钳制 + 全键缺失单独分支（ADR-0017），
  单测（计数过期场景）+ 线上演练双向验证。
- [x] 长时 soak（≥10 分钟）与键族增长曲线：10 分钟 / 20 并发 / 带 2% 混合写，111569 笔 **0 失败**，QPS 187；
  goroutines 58→59、RSS 99.7→100.3MB、heap 在 8~15MB 之间震荡（**无单调上升**）。
  键族：稳态 `:r:` 幂等键 50441 ≈ QPS × `marker_ttl`(300s)，结构键只有 44 把（桶 40 / 快照 4），
  `:if` 与 `:gate` **零残留**，整库 12.2MB。
- [x] 双实例并行：两个实例共用一个 PG 与 Redis，20 并发 30s 打同一 SKU → 7657 笔全成功、
  收尾对账 `wq` 增量 == 成功笔数、两实例 0 ERROR。
- [x] 压测工具内建混合读写配比：`--mix-edit 0.02`（每 50 笔扣减跟 1 次"商家补货"，`--mix-edit-delta` 控幅度），
  写侧走"读 sq + 版本 → `SetQuantity(target=sq+1..N)`"的直改路径，**统计与扣减分开**（编辑的 p99 不污染扣减分位），
  报告里给路径分布，并警告"编辑落到收口路径"。`load` 与 `soak` 都支持。

### 11.4 工程

- [x] 编辑库存的调用方约束写进契约（v0.0.16）：编辑给的是绝对值 `sq = max(0, target - 本轮结算量)`，
  所以调用方必须"先结清、再设值"——若还有扣减压在 `lq` 里没结算，编辑后再结算会把 `sq` 再减一次
  （商家看到"设 10、卖 1、剩 8"）。已写进 `SetInventoryQuantity` 的 RPC 注释与 `target_sq` 字段注释
  （随 `make proto` 进 OpenAPI），并在 [ADR-0007](docs/adr/0007-merchant-edit-inventory.md) 补了
  "补（v0.0.16）：调用方约束"一节，说明为什么这条服务端强制不了。
- [x] 观测补齐容器/宿主资源层（v0.0.16）：compose 加 `node-exporter`（宿主内核）与 `cAdvisor`
  （每容器 cgroup，`--docker_only` + 只留 compose 的 project/service 两个 label），Prometheus 加
  `node` / `cadvisor` 两个 job（带 `layer` 标签），看板加"资源层"分区 6 个面板（宿主 CPU/内存+load/磁盘、
  容器 CPU/内存 working set vs 上限/被限流秒数）。分工与查询见 [可观测性 §9](docs/observability.md)。
- [x] OpenAPI 从 Swagger 2.0 换到 **3.1**（v0.0.17）：生成器换成 `connect-openapi`（pin v0.31.0），
  132 处重复的错误响应收敛成 7 个 `components.responses`；`info.version` 改由仓库根 `VERSION` 注入
  （旧版写死 `0.7.0`，一路漂到 v0.0.16）；`make check` 新增 `openapi3-parity`，直接拿 proto 当基线给文档打分。
  选型实测与代价见 [ADR-0005 修订节](docs/adr/0005-openapi-generated-from-proto.md) 与 [spike 报告](docs/spike-openapi-v3.md)。
- [x] 明细分区的自动滚动（声明式 janitor：提前 3 个月预建、default 告警、超期 DETACH，见 [分区运维](docs/partitions.md)）
- [x] HTTP 形状收口 + 列表分页（v0.0.18）：批量读改 `GET /api/v1/inventory?inventory_ids=…`、设库存改
  `PUT .../quantity`、排期创建挪到 `/api/v1/auto-lock-plans`；`ListAutoLockPlans` 改 keyset（`page_size`/
  `page_token`/`next_page_token`，按 `plan_id`）。旧形状直接下线、不留别名，见
  [ADR-0019](docs/adr/0019-http-resource-shape.md)、[ADR-0020](docs/adr/0020-list-pagination-keyset.md)。
- [ ] **可评估的下一项**：`/inventory/lock` → `/inventory/locks`（6 条路径一起动，本轮刻意没做，
  见 ADR-0019"刻意不改的"）。

### 11.5 集群搬 slot 期间的可用性（已实测，做法写死）

- [x] 逐状态验证 + 固化：**迁移窗口 = 从 `CLUSTER SETSLOT <slot> MIGRATING` 起，到三台 master 都
  `SETSLOT <slot> NODE` 定案为止**。这段时间该 slot 上所有锁单的分桶扣减 100% 失败 ——
  不是"搬键那几秒"，也不只是"键分裂"期间。原因是每笔扣减都要新建 `:r:` 幂等标记与 `:if` 在途计数，
  而 MIGRATING 的源节点不接受自己不存在的键；跟 ASK 到目标节点后，IMPORTING 下"多键 + 有键缺失"
  同样回 `TRYAGAIN`。只读脚本能过（对照实验），所以这不是"整个 slot 不可用"，而是"要建键的脚本不可用"。ADR-0018。
- [x] 这类失败改成独立 reason `SLOT_MIGRATING`（503 + `retry_after: 5`）：它们都在脚本执行**之前**返回，
  一个字节都没写，和"超时/断连"的 `OUTCOME_UNKNOWN` 不是一回事。线上演练：窗口内 20/20 全是它，定案后立刻 200。
- [x] 安全性：失败 → 修好 → **同一个 x-request-no 重放 = 恰好扣一次**（桶余 30 → 仍 30 → 29 → 仍 29）。
  标记与桶同槽，搬 slot 时一起走，所以重放落在哪台机器都认得出自己。
- [x] 爆炸半径：同一次演练里，另一个 slot 上的 SKU 40/40 成功。
- [x] 运维两条硬规则：① 中止搬迁只能用 `CLUSTER SETSLOT <slot> STABLE` —— `SETSLOT <slot> NODE <自己>`
  **不会**清掉 MIGRATING 旗标（只清 IMPORTING），留下旗标的节点会永远对缺失键回 ASK，那个锁单永久不可用
  而调用方只看到"可重试"的 503；② 中止后若桶键落在别处，由 `auto_rebuild` 从 DB 事实重建自愈（实测第一笔就恢复）。
- [x] 顺带修一个进程级 bug：`ScanFamilies` 在集群下用 `ForEachMaster`（回调**并发**）却写同一个 map，
  服务连上集群后第一次孤儿巡检就 `fatal error: concurrent map writes`，进程直接死。加锁 + `-race` 用例。
- [ ] 已知代价，不打算消除：**热门 slot 不要在线上搬**。家族键数量 ≈ 桶数 + `QPS × marker_ttl`，
  实测 `MIGRATE` 约 0.93ms/把，按 `10k TPS × 300s` 估 300 万标记键 → 单槽约 45 分钟全停。
  要搬就先收口（close + 新锁单），让旧族标记随 `marker_ttl` 自然消失。

### 11.6 资源层：为什么两个都要（以及本轮验证上限）

`node-exporter` 与 `cAdvisor` 不是二选一：前者读内核（`/proc`、`/sys`、`/proc/diskstats`），
后者读 cgroup。所以只有 node 时看不到"这个容器被限流了"，只有 cAdvisor 时看不到"磁盘快满了 /
宿主被别人吃满"。分层的完整叙述在 [可观测性 §9](docs/observability.md)。

本地这套 compose 里两者的口径是：`node-exporter` 用 `--path.rootfs=/host` + `pid: host` 读宿主，
`cAdvisor` 用 `--docker_only=true`（不刮宿主 systemd slice）+ `--store_container_labels=false` 加白名单
（只留 `com.docker.compose.project` / `com.docker.compose.service`）守住基数纪律。

诚实清单：**本轮的环境没有 docker**（`docker: command not found`），所以这两路只做到
"配置自洽 + 可解析"，没有实跑抓数、没有渲染看板。可验证的部分已经验了：compose YAML 能解析、
服务/端口/卷与官方文档一致、Prometheus 的 `targets`（`node-exporter:9100`、`cadvisor:8080`）
与 compose 服务名/容器内端口逐一对齐、看板 JSON 可解析且新面板不与既有面板重叠（从 y=47 起）。
另外两点本地限制要写在这里，免得以后当成 bug：macOS 上用 Docker Desktop 时这两个探针看到的是
**那台 Linux 虚拟机**，不是 Mac 本身；`cAdvisor` 需要 `privileged` 才能读宿主 cgroup，只适合本机。

## 12. 版本

- `v0.0.1` — 首个可运行版本：分桶扣减、锁单生命周期、合并落账、双协议、观测栈、压测套件。
- `v0.0.2` — 文档版：README 全量重写，补架构图、容量曲线、观测总览。
- `v0.0.3` — 明细表月分区自动滚动（janitor），带 9 项集成测试与压测期间的 DDL 验证。
- `v0.0.4` — 可运维性补丁：accesslog 在 panic 时也留日志、批量建库存逐条 SAVEPOINT、`make check`（openapi 漂移 + gofmt + vet）、`kratos.StopTimeout(15s)`、版本号改为 ldflags 注入。
- `v0.0.5` — OpenAPI 改由 proto 注解 + `protoc-gen-openapiv2` 生成（ADR-0005），`make openapi-check` 用重生成 + diff 守漂移。
- `v0.0.6` — 契约与语义收敛：对外只暴露 `sq`、`AdjustInventory` 收绝对值 + 版本 CAS、商家编辑库存 `SetInventoryQuantity`（关闸 → 屏障 → 结清 → 写绝对值，加货走直改）、桶卖空后的收拢回落与 `SOLD_OUT` 短路、扣减成功只回 `200 + request_no`、补两个临界用例（1+1 扣 2、10+10 扣 15）。
- `v0.0.7` — 请求形状校验迁进 proto：`(buf.validate.field)` 注解 + protovalidate 适配器，新增 `400 VALIDATOR` 与 `metadata.hint`，删掉 service 层 42 处 `requireX`，补 20 个 RPC 的零值必拒测试与 17 项冒烟断言（ADR-0010）。
- `v0.0.8` — 后台维护三件事一次收口：Redis 键族三个 TTL + 终态孤儿巡检（ADR-0011）；
  结算扫描改进程内游标轮转（ADR-0012）；结算参数外置 + 空闲退避 + `inventory_settle_interval_seconds`（ADR-0013）。
  压测实测新老 `+13%` QPS（2430/2469 vs 2127/2161，20 并发 8s，0 失败），空闲 10s 的 PG 事务数从 3251 降到 105。
- `v0.0.9` — 桶余不足不再收拢，改为把 DB 额度**就地搬进现有桶**（ADR-0014）：新增 `lock_order.topped_up_quantity`
  与 `AddLockQuantity`（`lock_quantity` CAS 单飞）、`topup.lua`（`INCRBY` 增量 + 刷新 db 快照）、旁路人工水位补量
  （`threshold_ratio` / `min_lock_quantity` / `max_quantity` 三个参数可配）、指标 `inventory_lock_topup_total` /
  `inventory_lock_topup_quantity`；删除 `collapse.go`；大单收敛成三种情况（不够 / DB 够走 DB / 全搬再走桶）。
  补 4 个端到端用例（真 PG + 真 Redis）：10+10 扣 15、1+1 扣 2、连扣 5 笔验恒等式、自动补量补满回水位。
  热路径 A/B（20 并发 8s，桶余充足不触发补量）：2170/2103（v0.0.8）对 2080/2049（本版），组内差 2~4% 属数据膨胀漂移。
- `v0.0.10` — 校验收尾：删掉 biz 层 23 处与 proto 注解重复的形状校验（v0.0.7 只清了 service 层那 42 处），
  同一个字段非法不再出现 `VALIDATOR` / `INVALID_ARGUMENT` 两种 reason；顺带删三个零引用导出方法
  （`SettleOnce` / `HasBuckets` / `QuietPeriod`）与一条没人用的 sqlc 查询。判据写进 ADR-0010。
- `v0.0.11` — 编辑库存与排空判据一起收口（ADR-0007 修订 + ADR-0015）：
  ① 直改判据从 `target > sq` 改成 `target >= lq`（改小但不动锁单也走快路），收口路径写
  `sq = max(0, target - 本轮结算量)` 统一"总量"语义，CAS 基准减去本事务的 `versionBumps`
  （修掉"带正确版本号的减库存稳定 409"这个 bug），删掉 `AdjustInventory`（只留 `SetInventoryQuantity`）；
  ② 关闸后的排空判据换成 Redis 在途计数 `:if`（`deduct.lua` 同一个原子脚本 `INCR`、落账后 `ack.lua` `DECRBY`，
  `PEXPIRE` 毫秒级 TTL 自愈），`quiet_period` 降级为计数漂移的强收上界，强收时 `released = min(lock-settled, Σ桶余)`
  宁可少卖；自动回收不再按静默期过滤，关桶即可收。
  新增 `app.drain_timeout` / `drain_poll_interval` / `bucket.inflight_ttl` 与指标 `inventory_gate_drain_seconds{op,result}`；
  补 1 个键族单测文件（5 条）+ 排空单测（7 条）+ 4 个端到端用例（真 PG + Redis：关桶即收、在途要等、漂移钳制、真实扣减后计数回零）；
  冒烟从 160 项增到 176 项。
- `v0.0.12` — 多副本与集群（ADR-0016）：
  ① 动锁单前先拿 `pg_try_advisory_xact_lock(lock_order_id)`（`reclaim` / `handoff` / 编辑逐单收口），
  拿不到当场 409，不再排队等行锁；② 落账后打 `settle:nudge`（1s TTL），结算循环只在退避期间
  每 100ms `GETDEL` 一次、取到即跑，把"新明细最长等 30s"压回百毫秒级；
  ③ `data.redis.addrs` 支持多地址（`UniversalClient`），并修掉集群下 `SCAN` 只扫一个节点导致的
  漏删/漏扫（`Drop`、`DropFamily`、`ScanFamilies` 改为遍历 master）；
  ④ `handoff` 从"留着但没测"变成有 4 条端到端断言（hold 不被自动回收、交接量=划拨-已结算、
  旧单终态/新单可扣、在途未排空必拒）。
  验证：单机与 3 主集群冒烟各 176 项全绿；双实例 30s 压测 7657 笔 0 失败且对账一致；
  同环境 A/B（v0.0.11 对 v0.0.12）253 对 254 QPS，无可测退化。
- `v0.0.13` — 把 11.2 / 11.3 的"没被证明过"逐条补上，并修掉演练里发现的一个超卖级 bug：
  ① **修 bug（ADR-0017）**：回收的归还量原来只在"在途计数还没归零"时才按桶余钳制，而计数自己有 TTL
  （30s），过期后判成"已排空"就把已扣未落的额度退回 `sq` —— 额度复活、超卖。改为无条件按桶余钳制，
  `Remaining` 拆出 `RemainingDetail` 区分"桶里是 0"与"键全没了"（后者按账面归还并留 WARN）。
  ② 服务加 `-pid-file`，真 `kill -9` 演练可跑：崩溃瞬间在途 18 笔 → 少卖正好 18，重启自愈后卖到见底零超卖。
  ③ PG 一主一从 + 中途切换演练：1.5 万笔请求失败但账面零重复记账，`reconcile` 无 finding。
  ④ 压测工具内建混合读写配比（`--mix-edit`，写侧统计与扣减分开）。
  ⑤ 10 分钟 soak：111569 笔 0 失败，goroutines/RSS/heap 无上升，`:if`/`:gate` 零残留，
  稳态 `:r:` 键 ≈ QPS × `marker_ttl`。冒烟单机与集群各 176 项全绿。
- `v0.0.15` — 集群搬 slot 期间的可用性收口（ADR-0018）：
  ① 实测清楚了窗口：从 `SETSLOT MIGRATING` 起该 slot 上的扣减就全挂（每笔都要建 `:r:`/`:if`，
  源节点不接受它没有的键；ASK 跟到 IMPORTING 的目标也一样被挡），定案后立刻恢复。
  ② 新增 reason `SLOT_MIGRATING`（503 + `retry_after: 5`），把"确定未执行"从"结局未知"里拆出来；
  `OUTCOME_UNKNOWN` 补上 cause（之前日志里是 `cause = <nil>`，看不出底层是什么）。
  ③ 集群模式收紧重试退避（2 次、1–5ms）：默认 8/16/32ms 在 30ms 预算里必然先撞 deadline，
  导致同一件事一半报 `SLOT_MIGRATING`、一半报 `OUTCOME_UNKNOWN`。
  ④ 修 `ScanFamilies` 并发写 map（集群下第一次孤儿巡检就 fatal error 打挂进程）。
  验证：窗口内 20/20 `SLOT_MIGRATING`；重放严格一次；另一 slot 40/40 成功；
  `-race` 全绿（含两条新集群用例：`TestClusterSlotMigrationDuringDeduct`、`TestClusterScanFamiliesCoversAllMasters`）；
  冒烟 176 项全绿。
- `v0.0.14` — `handoff` 补上同一把自保，并修"分桶计划算得太早"（ADR-0017 追加）：
  ① 交接量原来也只在"在途计数未归零"时才按桶余钳制，TTL 一过就把漏账的额度**搬到新单继续卖**
  （比回收严重：回收只是少卖，交接会让新单凭空多量）。改成无条件按桶余钳制；
  线上演练 `carried=15`（桶余）而不是 20。
  ② 分桶计划原来用事务外的 `from.OpenCredit()` 算，而交接量要等事务内 settle + 钳制后才定 ——
  `caps` 的和会大于新单 `lock_quantity`，多出的额度卖出去会在结算时撞 `lq` 不足（少卖且难查）。
  现在计划按最终 `carry` 派生，新单 `lock_quantity` 与桶余总量必然相等。
  两条新 e2e 都用旧代码反向验证过会红；冒烟 176 项全绿。
  热路径 A/B（20 并发 8s，桶余充足不触发补量，交替各两轮）：2027/2044（v0.0.10）对 1907/1931（本版），
  差 -5%，p99 14.2ms → 15.0ms —— 代价是脚本内多一次 `INCR`（同一次 EVAL，不加 RTT）与每批落账后一次 `DECRBY`，
  换来"关桶即可收"和"不再靠猜时间防超卖"。

- `v0.0.16` — 11.4 收尾：**调用方约束进契约** + **资源层观测**。
  ① "先结清、再设值"从冒烟注释升级成契约：`SetInventoryQuantity` 的 RPC 注释写清两条路径都落在
  "编辑后可售 = target - 在途"、以及为什么服务端只能折"本轮结算量"（`target_sq` 字段注释同步，
  `make proto` 后进 OpenAPI）；ADR-0007 加"补（v0.0.16）"一节说明为何强制不了（只能靠把关闸拉长，
  变成"等待未知时长"，且兜不住调用方还没发出的扣减）。
  ② 资源层观测：compose 加 `node-exporter`（`--path.rootfs=/host` + `pid: host`，宿主磁盘才看得见）
  与 `cAdvisor`（`--docker_only`、`--store_container_labels=false` + 白名单两个 compose label，
  守住基数纪律）；Prometheus 加 `node` / `cadvisor` 两个 job；看板新增"资源层"分区（宿主 CPU、
  内存与 load1、磁盘可用率、容器 CPU、working set vs 上限、CPU 被限流秒数）。
  验证：`go test -race ./...` 12 包全绿、冒烟 176 项全绿、`make check` 通过、compose/prometheus/看板
  JSON 均可解析且 job 目标与 compose 服务名对齐。**本机无 docker**，资源层未实跑抓数（见 11.6）。

- `v0.0.20` — 扣减热路径的两级只读缓存（[ADR-0021](docs/adr/0021-hot-path-read-caches.md)）。
- `v0.0.21` — SQL 插桩的派生量改成按语句原文查表：动词 / sqlc 名 / 压平截断后的语句一次算好，
- `v0.0.23` — 修看板"单位成本"在空流量时报假数。症状：没流量时看板显示"每请求 SQL 次数 133"、
  "每请求 Redis 命令数 9967"。根因是**分母被 `clamp_min(..., 0.001)` 兜到 0.001**：空载时成功请求
  0/s，而后台 loop 仍在跑（结算空转 2 条 SELECT/次、`nudge` 每 100ms 一次 `GETDEL` = 10 条/s），
  0.13 条/s ÷ 0.001 = 133、9.97 条/s ÷ 0.001 = 9967。另外分子是全服务量、分母吃 `$kind`/`$op`
  变量，选 `/Get` 这种低频 op 时还会把全局 SQL 摊到极少成功请求上、凭空高一个量级。
  改法（`scripts/gen_dashboards.py` 的 6 条表达式：SQL 次数、SQL 按动词 ×2、Redis 命令数、
  耗时归属 ×2）：分母统一成**全服务**成功请求速率、下限 `clamp_min(..., 1)`、再加
  `and on() (...) > 0.5` 让成功请求低于 0.5/s 时直接无数据。用 `promql/promqltest` 起真实引擎
  断言过三档语义（空载无数据 / 0.3 请求/s 无数据 / 1 请求/s 时比值照常）；101 条表达式逐条过
  `promql/parser`（4 条 LogQL 跳过）；`make dashboards-check` 通过。
- `v0.0.22` — 监控看板补齐：总览之外新增三张专项看板（**扣减链路** `inventory-deduct`、**锁单与结算**
  `inventory-lock-settle`、**存储与依赖** `inventory-storage`），把之前"有指标没面板"的
  `lock_topup_*`、`gate_drain_seconds`、`settle_*`（轮次/单轮耗时/一圈耗时/本圈进度/当前间隔）、
  连接池空池与取消、Redis 孤儿键族、分区 janitor 全部挂上；并补两张"单位成本"面板
  （每请求 SQL 次数、每请求耗时归属 SQL/Redis/等连接）——它们是容量讨论的共同语言。
  总览不动（手写 + 截图对照），三张新看板由 `scripts/gen_dashboards.py` 生成，
  `make dashboards-check` 进 `make check`：结构（网格越界/重叠/id 重复/uid 重复）、
  **每个表达式里的指标名与代码里的注册处对账**、`URL=...` 时再对活体核 label 是否存在、
  以及与生成器逐字节一致。写这套校验时踩到两个真实的坑：正则分组写错会导致 `inventory_*`
  一条都匹配不上（"全绿但什么都没查"）、`--check` 只校验生成结果是拿生成器给自己打分
  （手改 JSON 的漂移只报"不一致"，不报具体哪个指标）。
  之后每个 SQL 只做一次哈希（1193ns、1512B、6 次分配 → **18.6ns、0、0**）。
  端到端按"每请求几条 SQL"分开记账：桶路径 0.16 条/请求，插桩占比 0.65% → ≈0，吞吐在噪声内
  （8893 → 8802）；`--lock 0` 的 DB 路径 2.2 条/请求，插桩占比 **9.45% → ≈0**，同负载服务 CPU
  8.04s → 7.66s（-4.7%），QPS 1160 → 1157 不变（那段压在 PG 排队上）。
  顺带修正读数：先前记的「`strings.Fields` 2.35%」只是单项占比，整笔插桩在 DB 路径是 9.45%。
  下一轮的靶子改成"每请求固定开销"（中间件每层一次 span、每条 Redis 命令一个 span，而采样率只有 5%），
  见 §11.1 与 [docs/capacity.md §3.2](docs/capacity.md)。
  ① `biz_key→inventory_id`：不可变映射，定长 8192 的 LRU，无 TTL、无失效、**不缓存负结果**
  （新建库存必须立刻可见）。② `库存→生效的锁单`：TTL 1s（`app.lock_order_cache_ttl`，0=关）+ 建单/关单/
  回收/交接/编辑时主动失效 + **`BUCKET_CLOSED` 即回源、只有换了单才重试一次**。
  安全前提：`rebuildOnce` 校 `lo.Status != StatusActive`，所以陈旧缓存最坏是一次可重试的 503。
  两个桩用例钉住（换单后重试成功 / 同一张单不重试）。
  实测（2 vCPU 同机，`batch_size=64`）：`SELECT` 2.22 → **0.16 次/请求**；并发 100 5831 → **7992**、
  并发 200 5971 → **8610**，p99 26.8→21.3ms / 51.1→37.1ms；每请求 CPU 0.33 → **0.205 核/1k QPS**，
  单机上限 6.1–6.5k → **~9.7k**，瓶颈从 PG 换到服务自身。
  `loadtest` 新增 `--max-p99`（退出码 3）；新增 `scripts/bench-gate.sh`：**判比值不判绝对值**
  （batch 64 对 2 的 QPS 比 ≥ 1.5，实测 4.28），抓"攒批失效"这类机制回归，机器换了也不会假红。
  验证：`go test -race ./...` 全绿（新增 6 条缓存单测 + 真 PG/Redis 的 handoff/reclaim/edit 回归）、
  冒烟 **193/193**、`make check` 通过、`scripts/bench-gate.sh` 实跑通过（退出码 0）。

- `v0.0.19` — 容量「量对」+ 低并发不再白等窗口（[docs/capacity.md](docs/capacity.md)）。
  ① **推翻 §5 的旧结论**：原来那句「1.3k QPS 封顶」是在 `batch_size: 2`（等于关掉批处理）下测的，
  量到的是「每请求一条 PG `COMMIT`」的上限。本轮在 2 vCPU 单机（PG 16.4 / Redis 7.2.5 从源码编译、
  服务与压测同机、`fsync=on`）上跑出 `batch_size × 并发` 的完整矩阵：并发 100 时 `batch` 2→64
  吞吐 1658 → 5831（×3.5），而 Redis 命令数只从 2.24 条/请求降到 1.09 条——**瓶颈在 PG 事务**。
  ② 同一次实测把成本结构钉住：每请求不可摊的只有 2 条 `SELECT` + 1 次 `EVAL`，`INSERT/COMMIT`
  摊到 0.04 次/请求；CPU 归属 93.9%（服务）+ 81.6%（PG）+ 22.8%（Redis）≈ 198%，
  折算 **0.3 核 / 1k QPS**，单机上限 6.1–6.5k，实测 5.8–6.3k 自洽。
  ③ **`batch_size` 自适应窗口**（`internal/biz/batcher.go`）：`target=min(16,size)`、
  `winMin=max(window/16,200µs)`、队列空即落账、按本批行数倍增/减半。原本 `b64|并发5` 只有 1031，
  比逐笔（1914）还差——批攒不起来时那 3ms 窗口就是纯损失；改后同档 **1902（+85%）**，
  并发 100/200 不变（5831/5971）。`TestBatchWriterNoWaitWhenIdle` 钉住这条。
  ④ 冒烟首次真跑（v0.0.18 的 HTTP 改动此前只是"改了没跑"）：193 项，首跑 1 失败并据此修正——
  **kratos v3 的 router 没有 `MethodNotAllowedHandler`，方法不对一律 404 而不是 RFC 7231 的 405**，
  断言与 ADR-0019 的注记同步改。
  ⑤ 新增 `scripts/capacity-matrix.sh`（改 `batch_size` → 重启 → 抓 `/metrics` 前后差 → 反算每请求成本），
  矩阵本身可重跑。验证：`go test -race ./...` 全绿、冒烟 193/193、`make check` 通过。

- `v0.0.18` — HTTP 形状收口 + 列表分页（[ADR-0019](docs/adr/0019-http-resource-shape.md)、[ADR-0020](docs/adr/0020-list-pagination-keyset.md)）。
  ① 批量读从 `POST /inventory/batch-get` 改 `GET /api/v1/inventory?inventory_ids=1&inventory_ids=2`
  （只读幂等是 GET；query 绑定只认重复 key，逗号/`[]` 形态实测 400；集合根与 `{inventory_id}` 段数不同不抢路由）。
  ② 设库存从 `POST .../quantity` 改 `PUT`（设绝对值 = 幂等替换子资源）。
  ③ 排期创建从 `/inventory/plans` 挪到 `/auto-lock-plans`，与列表资源名一致。
  ④ 列表改 **keyset 分页**：`limit` 同号改名 `page_size`（0→默认 100、上限 500）、加 `page_token`/`next_page_token`，
  排序键换成 `plan_id`——`next_run_at` 会被调度器认领立即前移且不唯一，当游标会跳行；token 契约 opaque、
  实现是十进制 id（形状归 proto 正则 → `VALIDATOR(400)`，19 位溢出归 biz → `INVALID_ARGUMENT`）。
  顺带删掉 `data` 层 `limit > 500` 的兜底（与 proto 注解构成第二处真相）与 `gen_error_doc.py` 描述归一的
  递归漏点（query 参数 `items.description` 里的 `int64.gt = 0`）。
  验证：`go test -race ./...` 全绿（新增分页游标与 token 用例）、`make check` 通过（17 path / 19 operation）、
  OpenAPI 3.1 校验通过；**本机无 docker/PG/Redis**，冒烟脚本已改但未实跑。

- `v0.0.17` — OpenAPI 换 **3.1**：生成器从 `protoc-gen-openapiv2` 换成 `connect-openapi`（v0.31.0），
  19 个操作的注解从 `openapiv2_operation` 搬到 gnostic 的 `(openapi.v3.operation)`，132 处
  `responses:` 收敛成 7 个 `components.responses`（+ 一个 `Uncaught` 兜住 499/504 等未列出的码）。
  ① `info.version` 不再写死在 proto：单一真源是仓库根的 `VERSION`，脚本注入；旧版写死 `0.7.0`
  一路漂到 v0.0.16 都没人发现。
  ② `gen_error_doc.py` 的后处理从三件变五件：多了 `default` 响应改指我们的 `Error`（生成器硬塞的
  `google.rpc.Status` 不是我们的错误体，随之删掉无人引用的 schema）与 buf.validate 约束归一
  （`int64.gt = 0` → "约束：> 0"），且全部幂等 + 带前置断言。
  ③ `make check` 新增 `openapi3-parity`：不用任何产物当基线，直接解析 `inventory.proto` 取路径集合与
  幂等头集合来给文档打分（9 项，任一不过 exit 1）。
  验证：`openapi-spec-validator` 按 3.1 规范校验通过（2.0 时代没做过这一步）；`go test -race ./...`
  11 个有测试的包全绿；`make check` 通过（重生成 + diff、parity 9/9、gofmt、vet）；`docs/errors.md`
  逐字节未变（这轮只动生成链，错误语义没碰）。**本机无 docker / PG / Redis**，HTTP 冒烟同样跑不了
  （与 v0.0.16 同一环境限制），真实链路的回归要等下一次有依赖的环境。
  代价与选型依据（三个 v3 生成器的实测矩阵）见 [ADR-0005 修订节](docs/adr/0005-openapi-generated-from-proto.md)
  与 [spike 报告](docs/spike-openapi-v3.md)。

## 文档

**先看 [文档地图](docs/README.md)**：它按"权威等级"排了契约（proto）→ 生成物（openapi / errors.md）→ 手写说明（观测 / 分区 / 压测 / ADR）→ 代码注释，并给出"我要做 X 该读哪篇"的索引。

- [观测与排障](docs/observability.md)：选型、数据流、PromQL / LogQL / TraceQL 示例、失败日志字段
- [分区运维](docs/partitions.md)：为什么声明式、时区陷阱、归档流程、default 告警处置
- [容量实测](docs/capacity.md)：`batch_size × 并发` 矩阵、每请求成本结构、CPU 归属与容量模型
- [压测手册](docs/loadtest.md)：口径、配置对照、读报告、容器排障
- [错误码目录](docs/errors.md)：reason / HTTP 码 / metadata 约定（生成物）
- [ADR](docs/adr/)：分层与事务、sqlc 边界、装配与工具链、错误码即契约
- [脚本说明](scripts/README.md)：两个生成/校验脚本的职责与"别手改生成物"的纪律
