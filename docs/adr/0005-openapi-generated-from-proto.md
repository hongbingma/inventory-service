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

## 修订（v0.0.17，2027-01-02）：换 connect-openapi，出 OpenAPI 3.1

上面那一版的代价里有一条现在不能接受了：**Swagger 2.0 没有 `components`**。19 个操作各写一份
400/404/409/412/429/500/503（`responses:` 在 `inventory.proto` 里出现 132 次），改一句错误文案要改 19 处；
而且 2.0 表达不了 `oneOf` / `nullable`，proto 里一旦出现 `oneof`，2.0 只能退化成"并列属性"（语义是错的）。
**注意：写成 `openapi: 3.0.3` 不是升级，3.0 同样没有 `components.responses`** —— 真正解决问题的是
"生成器 + 3.1"这一对，不是版本号本身。

先用同一张检查单把三个 v3 生成器量了一遍（[spike 报告](../../docs/spike-openapi-v3.md)，
`scripts/openapi3_parity.py` 是那张检查单，现在常驻）：gnostic 丢 `format: int64` 且 `Error` 根本不进
components（`$ref` 悬空）；官方 `protoc-gen-openapiv3` 是 alpha、默认 camelCase、丢了
`SetInventoryQuantityRequest`；`connect-openapi` 9/9 通过。**选 connect-openapi**（pin `v0.31.0`）。

### 落地的形状

1. 注解包换成 gnostic 的 `openapi.v3`（`(openapi.v3.document)` / `(openapi.v3.operation)`）。
   **不 vendor 那两个 .proto**：`go.mod` 已 pin `github.com/google/gnostic v0.7.1`（pb.go 里
   要 import 它的注解 Go 类型，这个依赖跑不掉），生成时 `-I $(GNOSTIC)` 直接用模块目录里的 proto ——
   proto 与 Go 类型同源同版本，不会出现"vendor 的 proto 与 go.mod 里的包版本不一致"。
2. 错误响应收进 `components.responses`：`BadRequest` / `NotFound` / `Conflict` / `PreconditionFailed` /
   `TooManyRequests` / `Internal` / `ServiceUnavailable` 七个，全部指向 `components.schemas['inventory.v1.Error']`；
   每个操作只写 `{ name: "409" value: { reference: { _ref: "#/components/responses/Conflict" } } }` 一行。
   **具体哪个操作为什么返回 409** 不靠这句通用文案，靠脚本按 `errors.proto` 第三列生成的
   "### 可能错误码"（每操作精确列表），所以没有丢信息。
3. `x-request-no` 从 `openapiv2_operation.parameters.headers` 搬到 `(openapi.v3.operation).parameters`
   （`in: header` + `required: true` + `schema.min_length/max_length`）。
4. `info.version` 不再写在 proto 里：**唯一真源是仓库根的 `VERSION` 文件**，脚本注入。
   旧版 proto 里写死的 `0.7.0` 一路漂到 v0.0.16 都没人发现，就是因为没有单一真源。
5. `gen_error_doc.py` 的后处理从"三件事"变成"五件事"，每件都带前置断言（结构变了就当场失败并说明原因）：
   ① `ErrorReason` 短名归一；② 每个操作的"可能错误码"；③ info 里的错误语义表；
   ④ 生成器硬塞的 `default` 响应（`google.rpc.Status`）改指向我们的 `Uncaught` 组件，并删掉随之无引用的 schema；
   ⑤ buf.validate 约束归一：生成器会把 `int64.gt = 0` 原样写进 description，改成"约束：> 0"。
6. `make check` 增加 `make openapi3-parity`（`scripts/openapi3_parity.py --strict`）。它不用任何产物当基线，
   **直接解析 `inventory.proto`** 取路径集合与"哪些 rpc 要求幂等头"，再跟文档对：
   路径集合、snake_case、int64 format、`Error` 可复用、幂等头集合、4xx/5xx 是否全部 `$ref`、
   `info.version == VERSION`、`openapi` 是 3.1.x。任何一条不过就 exit 1。

### 代价

- **多一个模块依赖**（`github.com/google/gnostic`）：只提供注解 Go 类型，运行时没有任何 gnostic 逻辑。
  换来的是"注解包与生成器解耦"——换生成器不用改注解。
  同时 `go.mod` 的 `tool github.com/grpc-ecosystem/grpc-gateway/v2/protoc-gen-openapiv2` 去掉了
  （不再有目标用 v2 生成器），grpc-gateway 降为 indirect，只在 spike 对照目标里当 include 根用。
- 生成器本身**不进 go.mod**：`protoc-gen-connect-openapi` 用 `go install ...@v0.31.0` 装到 PATH，
  Makefile 里写死这个版本号并在缺失时把安装命令打出来。放进 `tool` 会把 grpc / genproto 一起顶上去，
  一次"只改文档"的发布不该顺带升运行时依赖。
- **生成器是社区项目、不是官方**：pin 版本、写进 Makefile 的缺失提示；生成器行为变了由 parity 脚本先报警。
- 生成器会对"带 path 参数、没有 body 的 POST"打 WARN（`does not declare a body`）。这类 POST 合法，
  只是没有 requestBody，不改。
- `x-enum-descriptions` 是自定义扩展，3.1 也没有标准化 enum 描述；保留原键，因为既有消费方在用它。
- 3.1 的 `int64` 依旧是 `type: string, format: int64`（protojson 契约不变），**这点没有升级收益**，
  升 3.1 的收益只有 `components` 复用与后续可表达 `oneOf` / `nullable`。
