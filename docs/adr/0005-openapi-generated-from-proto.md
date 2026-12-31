# ADR-0005 OpenAPI 由 proto 注解生成

- 状态：已采纳（2026-12-31，v0.0.5 起）
- 取代：无（推翻 ADR-0004 里"openapi.json 手写 + 反向校验"的那半句，其余保留）

## 背景

到 v0.0.4，`docs/openapi.json` 是**手写**的：接口的 summary / description、错误响应、`x-request-no`
header 契约都靠人写，再配一个 `scripts/check_openapi.py` 反向校验"文档 vs proto"。

理由当时写得很清楚：Gnostic 那类 proto→openapi 生成器只认 proto 结构，会把人工补的错误码表与语义说明冲掉，
而那些恰恰是文档里最值钱的部分。

但反向校验器上线第一次跑就抓出真实漂移：9 个 schema 字段过时、`/api/v1/auto-lock-plans` 的 `limit`
query 参数整个漏写。说明"手写 + 校验"这条路的下限就是校验器能覆盖的那几项：
路由集合、requestBody/响应指向、字段集合。**描述文字、错误响应码、header 说明这三类没人守**，
改了 proto 忘了改文档，`make check` 依旧是绿的。

## 决定

OpenAPI 改为生成物：

1. `inventory.proto` 顶部写 `openapiv2_swagger` 文件级注解：title / version / info.description（三条设计约束、
   int64 序列化、字段命名约定都在这里）。
2. **每个 rpc 上方的注释就是文档**：第一行 → `summary`，空行之后 → `description`（GFM 可用）。
   接口语义因此只写一次，Go doc 与 Swagger 同时受益。
3. 每个 rpc 写 `openapiv2_operation` 注解：`tags`（扣减/划拨/库存/运营/对账/排期）、`x-request-no`
   这个 header 参数、以及非 200 的错误响应（`schema.$ref = .inventory.v1.Error`）。
4. `message Error {code, reason, message, metadata}` 定义在 `errors.proto`，让错误响应体也是契约的一部分，
   `ErrorReason` 枚举的 definition 由生成器顺带产出。
5. `gen_error_doc.py` 只做生成器读不到的三件事：`ErrorReason` 短名归一、每个操作追加"### 可能错误码"、
   info 里追加错误语义表。
6. `make openapi-check` 从"跑校验器"改成"重新生成 + diff"。
   `scripts/check_openapi.py` 删除。

## 后果

**好的**

- proto 是唯一真源，改接口忘了改文档在物理上不可能：文档就是同一份文件生成的。
- 覆盖面变大：描述文本、错误响应码、header 参数现在都被 `make openapi-check` 守住。
- 少一个 300 行的校验脚本，少一处需要同步维护的解析逻辑。

**代价**

- 格式从 OpenAPI 3.0.3 退回 **Swagger 2.0**：`protoc-gen-openapiv2` 只出 2.0。Swagger UI 5.x、
  Postman、Apifox 都能读 2.0，实际影响是少了 3.0 的 `components` 分层与 `oneOf`；本工程 proto 扁平，
  用不到这些。
- 生成器会为带 path 参数的写接口生成 `<Rpc>Body` 这种 schema 名（如 `CloseLockOrderBody`），
  与手写时期的 `CloseLockOrderRequest` 不同名。这是生成器的行为，不改。
- 引入 `grpc-gateway/v2` 作为**生成器**依赖（`go.mod` 的 `tool` 指令）。
  这跟"不用 grpc-gateway 做网关"不冲突：只借它的 `protoc-gen-openapiv2` 与 options proto，运行时不引入任何 gateway 代码。

**必须一起改的**

- `Makefile` 的 `proto` 目标要带 `-I $(GATEWAY)`（options proto 的 include 根），并把
  `openapi.swagger.json` 改名成 `openapi.json`（生成器的文件名后缀是固定的）。
- 生成器读不到 `errors.proto` 的三列注释，所以 `make proto` 之后必须 `make errors`，
  两步都跑完 `docs/openapi.json` 才是最终态；`make openapi-check` 把这两步都做一遍再 diff。

## 备注

`json_names_for_fields=false`：文档里的字段与 path 参数都用 proto 原名。改成 `true` 时
`{inventory_id}` 会被写成 `{inventoryId}`，与真实路由对不上 —— 这条不能动。
