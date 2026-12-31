# ADR-0004 错误码即契约

状态：已采纳（2026-12 修订：错误码进 proto、metadata 承载机器可读字段、`BUCKET_CLOSED` 改 503）

## 背景

错误码原来散在三处：`service/errors.go` 的字面量、测试里的断言、README 的表格。
三份都会漂移，而调用方只认其中一份 —— 实际上谁也说不清 412 到底该不该重试。

## 决定

1. **目录定义在 `api/inventory/v1/errors.proto`** 的 `enum ErrorReason` 里。
2. **状态码写进 kratos 官方注解**：`option (errors.default_code) = 500;` 作为兜底，
   每个值再挂 `[(errors.code) = 412]` 这样的注解（注解来自
   `$KRATOS/third_party/errors/errors.proto`，这是框架自带、社区长期使用的标准做法）。
   这样"HTTP 码"不是注释文本，而是**机器可读的 protobuf 元数据**：
   Go 侧运行时从枚举描述符里读，文档脚本也从同一处读，不存在第二份真相。
3. **中文文案仍在 Go 侧**（`internal/pkg/errs/messages`）：protobuf 没有
   "给枚举值挂一段变长文案"的标准位置，注释写文案会让文档与运行时各解析一遍。
4. **一致性由测试守**：`internal/pkg/errs/errs_test.go` 遍历枚举，要求除保留值外
   每个码都挂了合法状态码注解，且文案与 `Catalog()` 一一对应。
5. **文档由脚本生成**：`scripts/gen_error_doc.py` 读注解产出 `docs/errors.md`，
   并回填 `docs/openapi.json`：`ErrorReason` 短名归一、每个操作的"可能错误码"段落、info 里的错误语义表。
   `make errors` 重新生成，`make errors-check` 校验漂移。
   （`openapi.json` 本身从 v0.0.5 起由 proto 注解生成，见 [ADR-0005](0005-openapi-generated-from-proto.md)。）
6. **机器要读的字段放 metadata**：`field`（出错字段名）与 `retry_after`（建议退避秒数）
   走 kratos 的 `Error.Metadata`，HTTP 下是响应体的 `metadata`，gRPC 下是
   `google.rpc.ErrorInfo.metadata` —— 两个协议同一份内容。
   message 只写给人看，随时可改；任何"调用方据此做决定"的信息都不许写进 message。
7. **可重试的错误用 503/409 表达语义，不用 409 表达"稍后重试"**：`BUCKET_CLOSED` 从 409 改为 503，
   因为它正确的动作是"拿同一个 `x-request-no` 稍后重试"，而 409 读作"当前资源状态不允许该操作"。

## 为什么不用 `protoc-gen-go-errors`

实测过：kratos 的官方错误生成器（v2 世代稳定、v3 只有 `@main` pseudo-version）
会为每个码生成 `ErrorXxx()` / `IsXxx()` 一对函数，但它有两个代价：

- `reason` 直接取枚举名原样，而我们的枚举值统一带 `ERROR_REASON_` 前缀
  （proto 枚举命名规范里"值名以枚举名开头"这条；本工程没引入 buf，规范靠人工与 review 守住），
  对外契约会变成 `ERROR_REASON_INSUFFICIENT_STOCK`，破坏调用方已有的分支；
- 它只产代码，不产文档、不注入 openapi —— 而"文档上能直接看到码"是这次的核心诉求。

读注解用的是同一份元数据，且可以自由决定对外 reason 的形态，所以选它。

## 为什么"每个接口可能返回哪些码"仍需脚本

kratos 的 openapi 生成器只描述 message/enum，不描述"接口 → 错误码"的关联，
protobuf 标准注解里也没有这个概念。这一段只能靠 `errors.proto` 注释里的
"可能出现在"列 + `inventory.proto` 的 `google.api.http` 注解做 join。

## 对外契约的三条纪律（详见 [docs/errors.md](../errors.md)）

1. 按 `reason` 分支，不看 `message`（后者是给人读的，会改）；需要数值就读 `metadata`；
2. `412` 与 `429` 语义完全不同：前者重试无意义，后者按 `retry_after` 退避后可用同一键重试；
3. `503 OUTCOME_UNKNOWN` 必须用同一 `x-request-no` 重试，换键会造成重复扣减。

## 代价

- 运行时多一次 15 项的描述符遍历（`sync.Once` 缓存，约几十微秒，进程内只发生一次）；
- 有人会想去手写状态表"更快" —— 那就会重新引入双份真相，这是明确不允许的。

## 追加：调用方取消也要有码（499 / 504）

`context.Canceled` / `context.DeadlineExceeded` 一开始没有分支，全都落进
"未归因 → `INTERNAL` 500"。压测收尾时的取消（客户端关窗口）因此成片变成 500：

- 观感上是"内部错误满天飞"，`inventory_server_handled_total{code="500"}` 与告警被污染；
- 更实际的问题是**语义误导**。这批请求的条目已经进批、写盘仍会发生，调用方拿到
  "内部错误"会判断"服务端坏了，别重试"，而正确动作是"用同一 `x-request-no` 重试"。

所以补两条：`CLIENT_CLOSED`(499) 与 `TIMEOUT`(504)，并在 `mapError` 里**最先判 ctx**
（优先级高于任何领域哨兵，因为"谁先走的"比"哪一步失败"更本质）；日志级别同时把
这两类从 ERROR 降到 WARN。kratos 会把 499 映射成 gRPC `Canceled`、504 映射成
`DeadlineExceeded`，两个协议语义一致。

实测（10s × 50 并发，收尾取消）：改前 58 条 `500 INTERNAL`，改后 0 条
（19 条 499 + 46 条 504，全 WARN，错误率不再被取消污染）。
