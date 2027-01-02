# ADR-0019：HTTP 形状只改"读"和"设"，动作仍是 POST 动词

- 状态：已采纳（v0.0.18）
- 日期：2027-01-02
- 相关：[ADR-0009](0009-error-contract.md)（错误契约）、[ADR-0010](0010-validation-ownership.md)（校验归属）、[ADR-0020](0020-list-pagination-keyset.md)（分页）

## 背景

v0.0.17 的 19 条路由里有 17 条是 POST，其中两条明显名不正：

| 接口 | 旧形状 | 问题 |
| --- | --- | --- |
| `BatchGetInventory` | `POST /inventory/batch-get` + body | 只读、幂等、无副作用，是读却用 POST；`batch-get` 是 RPC 名，不是资源 |
| `SetInventoryQuantity` | `POST /inventory/{id}/quantity` | "设成绝对值"是幂等替换子资源；POST 语义是创建/追加 |
| `CreateAutoLockPlan` | `POST /inventory/plans` | 排期有独立生命周期（`enabled`/`interval_seconds`），不挂在某条 inventory 下；且与 `GET /auto-lock-plans` 资源名不一致 |

## 决定

### 改的三条

```
POST /inventory/batch-get        →  GET  /api/v1/inventory?inventory_ids=1&inventory_ids=2
POST /inventory/{id}/quantity    →  PUT  /api/v1/inventory/{id}/quantity
POST /inventory/plans            →  POST /api/v1/auto-lock-plans
```

三条旧形状**直接下线，不留 `additional_bindings` 别名**。原因有两个：

- 调用方都是本方系统，随服务一起发版，没有"外部调用方还在用旧路径"这种情况；
- 留别名会让 OpenAPI 多出 3 个重复 operation，而 OpenAPI 3.x 没有 path 级 `deprecated`，
  弃用期在文档里不可观测 —— 等于留下三块"没人知道什么时候能删"的路由。

代价是旧形状现在直接 404，这条在冒烟里也是断言：`POST /inventory/plans` → 404，
`POST /inventory/{id}/quantity` → **404**。

> 实测（v0.0.18 真跑冒烟时抓到）：**kratos v3 的 router（gorilla/mux）没有配
> `MethodNotAllowedHandler`，路径存在但方法不对时也返回 404，不是 RFC 7231 的 405**。
> 先按 405 写的断言在真实服务上直接红。这条不影响本 ADR 的选择（旧形状都下线了，两种码都是
> "不可用"），但它决定了两件事：① 冒烟只能断言 404；② 靠"方法不对能给 405"来区分语义这条路
> 在本栈上根本走不通，`PATCH`/`:verb` 那类"同路径多方法"的设计在这里只会得到一团 404。

### 刻意不改的

- **动作段仍是 POST + 动词**：`deduct`/`confirm`/`rollback`/`close`/`reclaim`/`handoff`/`merge`/`recycle`/`reconcile`/`rebuild`。它们表达的是状态迁移而不是资源替换，POST 是对的；改成 `PATCH` 只会让"这一步到底改了什么"更难看出来。
- **不采用 AIP-136 的 `:verb` 后缀**：`gorilla/mux` 上实测 `GET /inventory/42:merge` 会落进 `GET /inventory/{inventory_id}`，把 `42:merge` 当 id 解析 → 400，错误语义变糊（错误契约是我们的对外承诺，不接受"方法不对报成参数不对"）。何况这个 router 本来就不发 405，指望它区分"方法与路径"是不成立的。
- **`inventory` 不做复数化**：全站一致的单数，改名的收益抵不过契约变更成本。
- **创建不返 201 + Location**：ADR-0009 已定"200 + `request_no` 回显"，幂等重放要能拿到同一个回执，`Location` 表达不了这一点。
- **`expected_version` 不做 `If-Match`**：`GetReply` 已经回 `version`，CAS 校验值留在 body 是单源；换成 header 会多一套解析与错误映射，收益为零。
- **不加 DELETE / PATCH**：没有硬删语义；"减库存"是 `PUT quantity` 的一种取值，不是删资源。

## 一条容易踩的：GET 绑定的编码形态只有一种

`GET /inventory?inventory_ids=...` 的 query 绑定走 kratos 的 `ctx.BindQuery` → go-playground/form，实测：

| 形态 | 结果 |
| --- | --- |
| `?inventory_ids=1&inventory_ids=2&inventory_ids=3` | ✅ `[1 2 3]` |
| `?inventory_ids=1,2,3` | ❌ `Invalid Integer Value`（400） |
| `?inventory_ids[]=1` | ❌ `invalid slice index ''`（400） |

所以**只能**是重复 key，这条写进了 RPC 注释（注释就是文档）。同时确认集合根 `GET /api/v1/inventory` 与 `GET /api/v1/inventory/{inventory_id}` 段数不同，不会互抢路由——对比 `GET /inventory/plans` 就会掉进 `{inventory_id}`（这也是 `CreateAutoLockPlan` 一并挪走的原因：排期不该在 inventory 的子孙路径上）。

## URL 预算

`max_items` 保持 200。最坏情况（19 位 int64）请求行约 6.8KB，常见 12 位约 5.4KB。经网关时确认 `large_client_header_buffers` / URL 上限 ≥ 8KB；若某层更小，把 `max_items` 降到 100（约 3.4KB）即可——只改 proto 注解一行，文档与校验一起跟着走。

## 代价

- 路径数从 19 变 17、operation 从 19 变 19（两条路径挂了两种方法：`/inventory` 的 GET+POST、
  `/auto-lock-plans` 的 GET+POST）。不留别名意味着**没有任何过渡期**：调用方的切换必须与服务
  发版同一批完成，兼容性由 `x-request-no` 那个"契约变更走版本 + 文档"的纪律兜，不靠 URL 冗余。
- `openapi3_parity.py` 的基线取自 proto（不是产物），所以"不带别名"反而更严格：文档里只要多出
  一条 proto 里没有的路径就会失败。
