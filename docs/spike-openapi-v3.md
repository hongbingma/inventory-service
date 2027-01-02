# Spike：把 OpenAPI 从 v2（Swagger 2.0）换成 v3，到底要付什么代价

结论先说：**能换，而且有一条 9/9 都过的路；但它不是 grpc-gateway 官方的那个 v3 插件。**

这份文档记录的是**实测**，不是读文档得出的判断：三个生成器各自装好、用同一份 `api/inventory/v1/*.proto` 跑出文档、
再用 `scripts/openapi3_parity.py` 的同一张检查单打分。复现：

```bash
go install github.com/google/gnostic/cmd/protoc-gen-openapi@latest
go install connectrpc.com/protoc-gen-connect-openapi@latest
go install github.com/grpc-ecosystem/grpc-gateway/v2/protoc-gen-openapiv3@v2.35.0
make openapi3-spike          # 产物在 /tmp/oas3，随后打印对照表
```

注：`protoc-gen-openapi` 的注解包是 `openapiv3/annotations.proto` + `(openapi.v3.*)`，
而 connect-openapi 文档写的是 `gnostic/openapi/v3/annotations.proto` + `(gnostic.openapi.v3.*)`；
实测 connect-openapi 对我们用 `openapi.v3.*` 写的注解**也能读**，两种前缀它都认。

## 检查单（"我们这份契约要什么"，不是"谁更时髦"）

1. 19 条路径全在（以现有 v2 生成物为基线集）；
2. 字段用 proto 原名 snake_case —— 路由里就是 `{inventory_id}`；
3. `int64` 是 `type: string, format: int64` —— "JSON 里是字符串"是写进 info 的契约，不能丢；
4. `Error` 作为**可复用** schema 存在，且 4xx 指向它（而不是每个操作内联一份）；
5. 写操作的 `x-request-no` 是 required 的 header 参数；
6. 有 `components.responses` —— 决定"6 个定义 + 19 条 `$ref`"能不能成立。

## 实测结果

| 检查项 | v2 现状 | gnostic 裸 | gnostic +v3注解 | connect 裸 | connect +v3注解 | 官方 openapiv3 裸 |
| --- | --- | --- | --- | --- | --- | --- |
| 路径覆盖 = 基线（19） | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ |
| 字段 snake_case | ✓ | ✓ | ✓ | ✓ | ✓ | ✗（默认 camelCase，`bigId`） |
| int64 保留 `format` | ✓ | **✗** | **✗** | ✓ | ✓ | ✓ |
| `Error` 可复用 schema | ✓ | **✗** | **✗** | ✓ | ✓ | **✗** |
| `x-request-no` required header | ✓ | ✗ | ✓ | ✗ | ✓ | ✗ |
| 4xx 复用同一响应组件 | ✗ | ✗ | ✓ | ✗ | ✓ | ✗ |
| 有 `components.responses` | ✗ | ✗ | ✓ | ✗ | ✓ | ✗ |
| info.title/version 来自注解 | ✓ | ✗ | ✓ | ✗ | ✓ | ✗ |
| 规范版本 | 2.0 | 3.0.3 | 3.0.3 | 3.1.0 | 3.1.0 | 3.1.0 |

"裸"= 只喂现有 proto（注解还是 `openapiv2_*`，对 v3 生成器全部不可见）；"+v3注解"= 我在 `/tmp` 的副本上
把 `Deduct` 一个操作改成 v3 注解（`(openapi.v3.operation)` 写 tags/summary/parameters/responses）+
文件级 `(openapi.v3.document)` 写 info/tags/components.responses，其余 18 个操作不动。

## 三个硬发现（只有实跑才能发现）

### 1. gnostic 丢掉 `format: int64`（无法后处理恢复）

它把 `int64` 渲染成 `{"type": "string"}`，`format` 没了。危险之处在于**原始类型信息在生成那一刻就丢了**：
后处理脚本再想补 `format: int64` 也无从判断哪个 `type: string` 原本是 int64。
而"int64 在 JSON 里是字符串"正是我们 info 里专门写了一段的东西，丢了等于文档自相矛盾。

### 2. gnostic / 官方 openapiv3 都不会把 `Error` 拉进组件（悬空 `$ref`）

两个生成器都只收集**从 rpc 输入输出可达**的 message。`errors.proto` 里的 `Error` / `ErrorReason`
只被 `openapiv2_operation` 注解引用（v2 生成器会顺着注解拉进来），v3 生成器不读那套注解，于是
`components.schemas` 里根本没有 `Error` —— 我手写的 `#/components/schemas/inventory.v1.Error` 直接悬空。
connect-openapi 没这个问题：多文件合并成一份时，`errors.proto` 的 `Error` / `ErrorReason` 会作为组件保留（52 个 schema）。

### 3. proto `oneof` 的保真度三家不同（探针：`ProbeUnion{oneof{string name; int64 big_id;}}`）

| 生成器 | 输出 | 语义 |
| --- | --- | --- |
| gnostic | `{type: object, properties: {name, big_id}}` | **错**：看起来两个都能填 |
| connect-openapi | `{type: object, not: {required: [name, bigId]}, ...}` + 描述 "At most one of ... may be set." | 正确（"至多一个"），但不是可判别的联合 |
| 官方 openapiv3 | `oneOf` 三分支（not-both + 各一支 required） | **最忠实** |

我们现在的 proto 里一个 `oneof` 都没有，所以这一项目前不扣分；但一旦给 `Error` 加 union，gnostic 那条路会写出错误文档。

## 除此之外的两个小回归

- 自动 tag：gnostic / 官方会额外塞一个服务名 tag（`Inventory`）；connect 有 `without-default-tags` 可以关掉。
- 请求 schema 命名：官方 openapiv3 **完全没有** `SetInventoryQuantityRequest`（28 个 schema vs 我们现在的 42），
  请求体被内联或丢了；v2 的叫法又是 `SetInventoryQuantityBody`（带 path 参数的写请求会改名，这是老坑）。

## 迁移成本（与生成器无关的那部分）

换哪家都要做同一件事：**把 19 个 operation 的注解从 `openapiv2_operation` 搬到 v3 的注解包**。
每个 operation 4 块（tags / summary / parameters / responses），其中 responses 会从
"7 个错误各写 8 行"变成"一行 `$ref`"，所以 proto 总体是**变短**的：

- 现在：`inventory.proto` 里 `responses: {` 出现 **132 次**（19 个操作 × 平均 7 个错误码）；
- 迁移后：`components.responses` 里 6~7 个定义（400/404/409/412/429/500/503，可合并同义），其余是 `$ref`。

另外要改两处工程件：

1. `scripts/gen_error_doc.py` 的 `patch_openapi`：`definitions` → `components.schemas`（`ErrorReason` 枚举短名归一化、
   `Error.example`、每个操作的"### 可能错误码"段落，约 20–30 行）；
2. `make openapi-check` 的基线要重建一份（生成物换了形状，diff 必然一次性全变）。

## 建议

- **要 v3 就选 connect-openapi**：3.1.0、9/9 全过，选项组合固定为
  `path=openapi.json,format=json,with-proto-names,without-default-tags,disable-default-response`（多文件合并成一份，
  `Error`/`ErrorReason` 才在）。
  风险点也要写清：它是 Connect 生态的社区插件（`connectrpc.com/...`），默认会同时生成 Connect 协议路径
  （我们的 proto 没有 Connect 服务，实测 19 条全是我们的 REST 路由）；它是第三方，升级要跟着 `make openapi-check` 走。
- **gnostic 不建议**：`int64` 丢 format 是硬伤，`Error` 悬空要额外机制（在 v3 `document` 注解里手写一份 Error schema，
  等于把"文档是生成物"破一个口子）。
- **官方 openapiv3 暂时不选**：alpha（官方明说 JSON 形状会变）、默认 camelCase、请求 schema 丢、不吃我们的注解，
  换过去要重写注解还得接受输出不稳。
- **维持 v2**：唯一该顺手修的是 `info.version` 写死成 `"0.7.0"`（工程已经 v0.0.16 了），让它跟 `git describe` 走。

ADR-0005 里"只出 Swagger 2.0、等于降版"那句，等真切换时再补一节"修订：v3 的实测与选型"；在那之前这份 spike 就是证据。

## 结论已执行（v0.0.17，2027-01-02）

用户拍板"切 connect-openapi"，本 spike 的三列实测换成了施工：注解包换成 gnostic 的 `openapi.v3`，
生成链换成 `connect-openapi`（pin v0.31.0），产物是 OpenAPI 3.1，错误响应收进 `components.responses`
（19 个操作各一行 `$ref`，取代原来的 132 处内联）。落地的形状、五处后处理与代价写在
[ADR-0005 修订节](../adr/0005-openapi-generated-from-proto.md)。

这张检查单没跟着退役：`scripts/openapi3_parity.py` 现在是 `make check` 的一环（`make openapi3-parity`），
但**基线从"v2 生成物"换成了 `inventory.proto` 本身** —— 路径集合、幂等头集合都现读 proto，
不然就成了"产物跟产物比"，永远绿。`--matrix` 模式保留给下一次换生成器时复用。
