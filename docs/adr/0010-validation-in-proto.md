# ADR-0010 请求形状校验交给 proto 注解（buf.validate + protovalidate）

- 状态：已采纳（推翻 ADR 之前"不用 protovalidate"的取舍）
- 日期：2027-01-01

## 背景

形状校验（`id > 0`、数量上限、文本长度、批量条数）原来写在 service 层的 `requireID / requireText / requireBatch / requireRange`
里，共 42 个调用点，错误走 `biz.Invalid` → `INVALID_ARGUMENT`。这套东西能用，但有三个结构性问题：

1. **规则位置在离消息最远的地方。** 加字段时要记得去 handler 里补一行 `requireX`；忘了没有测试会红，
   只会静默放行。规则与消息分居两个文件，评审时看不全。
2. **`INVALID_ARGUMENT` 装了两种东西。** "调用方参数违约"（形状不对，不读库就能判）和"读到业务状态后才发现不允许"
   （库存不够、版本过期）混在同一个 reason 里。前者的正确处置是"改调用方"，后者是"改业务状态"，
   混在一起就没法分别统计：调用方的错会污染我方的错误率。
3. **文案是手写的，机器不可依赖。** `"必须为正整数"` 这类字符串一旦为了好看改一次，所有按 message 分支的调用方一起坏。

## 决定

### 1. 规则写进 proto，用 `(buf.validate.field)`

```proto
message DeductRequest {
  int64  quantity = 4 [(buf.validate.field).int64 = {gte: 1, lte: 1000000}];
  string order_no = 5 [(buf.validate.field).string = {min_len: 1, max_len: 64}];
}
message BatchGetInventoryRequest {
  repeated int64 inventory_ids = 1
      [(buf.validate.field).repeated = {min_items: 1, max_items: 200, items: {int64: {gt: 0}}}];
}
```

`third_party/buf/validate/validate.proto` 随仓库走（protovalidate v1.3.0），`make proto` 加 `-I third_party`；
运行期由 `buf.build/go/protovalidate` 按 descriptor 求值，`validate.proto` 自带 `go_package` 指向 BSR 生成的 Go 包，
所以 `protoc-gen-go` 不需要额外的 `M` 映射。

### 2. 新增 reason `VALIDATOR(400)`，"调用方违约"独立成一维

- `VALIDATOR` = 形状不对，**不读库**就能判（本 ADR 的这一层）。
- `INVALID_ARGUMENT` = 读到业务状态/容量后才发现不允许（usecase 与 handler 里的 `biz.Invalid`）。

正常微服务调用里 `VALIDATOR` **理想情况不该出现**；出现即说明调用方没按约定传参。
所以它是一个**可以单独计数、且不计入我方可用性 SLI** 的维度（指标里 `reason` 本来就是 label）。

### 3. `field` + `hint` 两个 metadata 键，全部由违反项直接产出

| key | 来源 | 例子 |
| --- | --- | --- |
| `field` | `protovalidate.FieldPathString(violation.Field)`，点号路径，嵌套带下标 | `quantity`、`inventory_ids[1]`、`items[0].sq` |
| `hint` | `violation.RuleId`，proto 规则自带的稳定机器码 | `int64.gt`、`int64.gte_lte`、`string.max_len`、`repeated.max_items` |

`hint` 直接用 `rule_id`，**不建"英文句子 → 中文短码"的映射表**：那张表会成为新的漂移源
（proto 加了规则忘了加映射，就退化成兜底值）。`message` 只保留一句通用话术（`请求参数不合法`），
不进契约，改文案不影响机器。

一条纪律：**只报第一个违反项**（`protovalidate.WithFailFast()`）。调用方修参数本来就是一次改一个，
把 `field` 变成数组会让契约复杂一档；要看全量去读日志。

### 4. 用自己的 12 行中间件，不用 kratos 的 `validate.Validator()`

kratos 那个中间件的实现是 `errors.BadRequest("VALIDATOR", err.Error()).WithCause(err)`：新建错误、把内层降级成 cause，
**metadata 全丢**；而且它只认 `Validate() error` 这个接口（PGV 那类生成器产物），拿不到结构化违反项。
所以只借它的位置（handler 之前），不借它的包装：校验函数返回什么，中间件原样透传。

位置必须是**最里层**（`timeout` 之后、handler 之前），否则 metrics / accesslog 统计不到"被校验拒掉"的请求。

### 5. 留在 Go 里的两类判断（明确不属于本层）

- **容量判断**：`bucket_size > 0 && lock_quantity/bucket_size > 4096`。参数全合法，但会派生百万级桶把 Redis 打死 ——
  这是"我们扛不扛得住"，不是"你传错了"，仍走 `INVALID_ARGUMENT` 并给出处置建议。
- **逐条语义**：`BatchAddInventory` 的条目级判定故意不进 proto —— 这条接口的契约就是"一条脏数据不连坐整批"，
  由 handler 逐条给结论。

## 为什么不用另外两条路

- **kratos `validate.Validator()` + PGV `(validate.rules)`**：PGV 已进维护模式；`ValidateAll()` 的 `field` 是 Go 驼峰
  （`BizSku`），嵌套只报父级 `Items[0]` + `embedded message failed validation`，叶子丢失；`Reason()` 是整句英文。
  与我们"点号路径 + 机器码"的契约对不上，且仍会被 kratos 包装吞掉 metadata。
- **`protoc-gen-easyvalidate`（社区 AOT 生成器）**：确实强（读同一套 `buf.validate` 注解、0 alloc、
  作者自测比 protovalidate-go 快 5×），但建仓 2026-12-18、当前 v0.2.x、单作者。
  **生成器进构建链是构建级耦合**：它输出格式一变，`make proto` 直接红，这比运行时库的风险高一档。
  因为注解是共同资产（两家读同一套），先接官方实现不构成锁定 —— 真要换，改的是
  `internal/pkg/validate` 里那一个函数，proto 一个字都不用动。

## 实测数据

校验是每个请求都要付的成本，所以把它量出来（2 vCPU / AMD EPYC，`-benchtime=300ms`）：

| 场景 | ns/op | 分配 |
| --- | ---: | --- |
| `DeductRequest` 合法 | 187 | 0 B / 0 allocs |
| `DeductRequest` 非法（构造错误） | 1 678 | 1 240 B / 26 allocs |
| `BatchGetInventory` 200 条合法 | 5 753 | 48 B / 1 alloc |

合法路径 0 分配，等于不给 GC 添压力；非法路径的分配只发生在被拒的请求上（本来就要构造错误响应）。
相对一次 Redis Lua + PG 事务（百微秒级）可以忽略。

## 后果

- **规则只有一处真源**：`inventory.proto`。加字段就在旁边写约束；`make openapi-check` 顺手保证生成物不漂。
- **"漏写校验"有了检测手段**：`TestEveryRPCRejectsZeroRequest` 用 proto 反射遍历 20 个方法，
  拿全零请求跑一遍，必须被挡住；只有两条消息的零值合法（`RecycleInventoryRequest` 的 `inventory_id=0` 表示"全部"、
  `ListAutoLockPlansRequest` 的 `limit=0` 表示"默认页"），显式列白名单并写明理由。
  新加 RPC 忘写注解，这条测试立刻红。
- **调用方违约可单独统计**：`reason="VALIDATOR"` 是独立一列，不计入我方可用性指标。
- **`hint` 换了词汇表**：从手写短码（`must_be_positive` / `too_long`）变成 proto 规则 id（`int64.gt` / `string.max_len`）。
  这批参数错误此前没有任何调用方在生产环境依赖，属于安全变更；`INVALID_ARGUMENT` 的 `field` 语义不变。
- **新增依赖**：`buf.build/go/protovalidate`（含 cel-go）+ BSR 生成的 `buf.validate` Go 包；
  `third_party/buf/validate/validate.proto` 进仓库（生成期需要）。二进制体积与启动时间小幅上升，
  校验器用 `sync.Once` 懒初始化，不拖 readiness。
- **service 层的 `requireX` 全部删除**，`internal/service/validate.go` 只剩 `editBudget` 一个常量。
  以后想加"形状校验"，写 proto，不要写回 Go。

## v0.0.10 的收尾：biz 层那批同名的也删了

v0.0.7 只清了 service 层那 42 处。**biz 层还留着 23 处同名的形状校验**，长得像这样：

```go
if cmd.InventoryID <= 0 {
    return AdjustResult{}, Invalid("inventory_id", "库存 id 必须为正")
}
```

它们是死代码，三条理由叠起来：

1. proto 注解是它的超集（`inventory_id` 有 `gt = 0`、`operator` 有 `min_len = 1, max_len = 64`、
   `target_sq` 有 `gte = 0, lte = 1e9`，`interval_seconds` 有 `gte = 60`）；
2. `validate.Middleware` 在 handler 之前（`internal/server/chain.go`），非法请求进不了 handler；
3. 这些 usecase 方法只有 service 那一个调用方（`AdjustInventory`、`SetInventoryQuantity`、`Lock`、
   `Close`、`Reclaim`、`Reconcile*`、`Merge`、`CreatePlan`、`Deduct`、`Confirm`、`Rollback` 都是）。

它们的代价不是"多几行"，而是**两套真相**：同一个字段非法，走中间件报 `VALIDATOR` + `metadata.hint`，
走 biz 报 `INVALID_ARGUMENT` 且没有 `hint`；哪天 proto 的规则改了，biz 这边不会跟着变。
而 `VALIDATOR` 独立成 reason 的全部意义就是"能统计出调用方违约的比例"—— 一旦分裂，统计就不再是单一来源。

### 判据（以后加校验时按这条分）

| 规则类型 | 归谁 | 例子 |
| --- | --- | --- |
| 形状：必填、范围、长度、批量条数 | **proto 注解**，中间件拒绝，reason `VALIDATOR` | `quantity` 在 `1..1000000` |
| 要读库才知道的 | **biz**，`biz.Invalid` → `INVALID_ARGUMENT` | `target_sq` 不能低于已划拨未结算的 `lq` |
| 跨字段 / 跨单据一致性 | **biz** | `order_no` 与扣减单据不一致；Handoff 的 `id` 与 `request-no` 必须成对 |
| 内部 API 的入参（没有对应的 proto 规则） | 留在原处当兜底 | batcher 里 `quantity <= 0`（防的是未来新增内部入口，不与 proto 竞争） |

最后一行要解释清楚：**判据不是"可不可达"，而是"会不会和 proto 形成竞争的第二真相"**。
batcher 是内部攒批入口，它没有 proto 消息对应，那条校验不会顶掉任何 `VALIDATOR`，
留着是为将来有人从队列/内部任务直接塞入参时有个下限。

### 顺带清掉的三处零引用

用引用计数扫了一遍 `internal/` 与 `cmd/` 的导出符号（740 个定义，零引用 15 个，
其中 12 个是生成物或接口实现），真正属于代码残留的是三个：

- `Usecase.SettleOnce`：唯一的"结算一次"对外包装，没人调用（对外入口是 `Merge`，它逐单走 `Settle`）。
- `Usecase.HasBuckets`：它的语义已经被 `Start` 里的 `if u.buckets != nil` 内联，那份"为什么没有 Redis 就不起结算 loop"的解释搬到了调用点。
- `Usecase.QuietPeriod`：注释写"运维视图用"，但没有任何调用点。

外加一条没人用的 sqlc 查询 `AddInventoryDeltas`（`sqlc/queries/inventory.sql`，会连带把生成物里的方法删掉）。

接口实现不算：`redisHook.DialHook` / `ProcessPipelineHook`（`redis.Hook`）、`pgxTracer` 的几个 hook、
`codedError.Unwrap`（`errors` 包按接口取）看着零引用，实际都被接口调用，删了会编译不过或功能失效。
