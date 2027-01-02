# 错误码目录

> 本文件由 `scripts/gen_error_doc.py` 从 `api/inventory/v1/errors.proto` 生成，**不要手改**。
> 响应体统一为 `{code, reason, message, metadata}`；调用方应以 `reason` 做分支，`message` 仅供人读。

| reason | HTTP | 含义 | 调用方动作 | 可能出现在 |
|---|---|---|---|---|
| `INSUFFICIENT_STOCK` | 412 | 可售库存不足 | 直接失败，不要重试 | Deduct、Lock |
| `BUCKET_CLOSED` | 503 | 分桶已关闭（锁单进入结算） | 用同一 x-request-no 重试，由服务端改走 DB 路径 | Deduct |
| `DUPLICATE_CONFLICT` | 400 | 幂等键重复但请求体不一致 | 换新的 x-request-no，或复用原请求参数 | Deduct、Confirm、Rollback、Lock、AddInventory、BatchAddInventory、SetInventoryQuantity |
| `OUTCOME_UNKNOWN` | 503 | 结局未知（事务提交结果无法判定） | 必须用同一 x-request-no 重试，不要换键 | Deduct、Confirm、Rollback、Lock、SetInventoryQuantity、BatchAddInventory |
| `NOT_FOUND` | 404 | 库存/锁单不存在 | 不要重试，检查 id | Get、ReconcileLockOrder、ReconcileInventory、MergeInventory、RecycleInventory |
| `STATE_CONFLICT` | 409 | 单据状态不允许该操作（如已确认的单不能回滚） | 读当前状态后再决定 | Confirm、Rollback、CloseLockOrder、ReclaimLockOrder、HandoffLockOrder |
| `INVALID_ARGUMENT` | 400 | 请求参数不合法（metadata.field 给出字段名） | 修正参数后重试 | 全部接口 |
| `LOCK_NOT_READY` | 409 | 在途还没排空（有已从桶里扣掉、还没落账的请求），此刻收口会把它们的额度误退回可售区 | 按 metadata.retry_after 秒退避后重试 —— 落账完成后同一个请求就会通过 | ReclaimLockOrder、HandoffLockOrder |
| `LOCK_BUSY` | 409 | 库存行正忙（锁等待超时或死锁被回滚） | 用同一 x-request-no 重试 | Deduct、Lock、MergeInventory、RecycleInventory |
| `REQUEST_NO_MISSING` | 400 | 缺少幂等键 x-request-no | 补上请求头后重试 | 所有写接口（带 x-request-no 的接口） |
| `REQUEST_NO_INVALID` | 400 | 幂等键格式非法（仅字母数字与 -_，长度 8..64） | 修正请求头 | 所有写接口（带 x-request-no 的接口） |
| `RATE_LIMITED` | 429 | 触发限流 | 按 metadata.retry_after 秒退避后用同一 x-request-no 重试 | 全部接口 |
| `INTERNAL` | 500 | 内部错误（不可归因） | 上报，附 trace id | 全部接口 |
| `CLIENT_CLOSED` | 499 | 调用方已关闭请求（客户端取消、连接断开、压测窗口收尾） | 不要重试；这不是服务端故障 | 全部接口 |
| `TIMEOUT` | 504 | 请求超出预算（调用方 deadline 或服务端处理超时） | 用同一 x-request-no 重试，落账按幂等键判定 | 全部接口 |
| `STALE_VERSION` | 409 | 版本号已过期（expected_version 与当前 version 不一致） | 重新读一次库存再决定改什么，不要盲目重试 | SetInventoryQuantity |
| `SOLD_OUT` | 409 | 全局售完（桶余与 DB 可卖都为 0） | 重试无意义，别再拿同一个键来 | Deduct |
| `VALIDATOR` | 400 | 请求形状违反契约（必填缺失、越界、超长、批量过大） | 按 metadata.field 改参数后重发 | 所有 RPC |
| `SLOT_MIGRATING` | 503 | 集群正在搬迁这个 slot（多键脚本被 Redis 在**执行之前**挡回） | 按 metadata.retry_after 退避后用同一 x-request-no 重试 | 分桶路径上的写接口 |

> 状态码来自 `[(errors.code) = N]` 注解，不是注释文本；本表的 HTTP 列与运行时读的是同一份数据。

## metadata：机器要读的那一半

错误响应体是 `{code, reason, message, metadata}`。**凡是调用方要据此做决定的字段都在 `metadata` 里**，
不要从 `message` 里正则抠 —— message 给人读，随时会改。gRPC 下同一份内容在 `google.rpc.ErrorInfo.metadata`。

| key | 出现在 | 含义 |
|---|---|---|
| `field` | `INVALID_ARGUMENT`、`REQUEST_NO_MISSING`、`REQUEST_NO_INVALID` | 出问题的字段名（如 `sq`、`items[2].sq`、`x-request-no`） |
| `retry_after` | `LOCK_NOT_READY`、`RATE_LIMITED`、`BUCKET_CLOSED` | 建议退避秒数（整数，至少 1）；退避后可用同一 `x-request-no` 重试 |

```json
{"code":409,"reason":"LOCK_NOT_READY","message":"静默期未过，稍后重试","metadata":{"retry_after":"7"}}
{"code":400,"reason":"INVALID_ARGUMENT","message":"sq: 不能为负数","metadata":{"field":"sq"}}
```

`retry_after` 缺省（例如锁单还没关桶、退避多久无法预知）时宁可不给，也不编一个 0 ——
那等于让调用方立刻重试，重试风暴就是这么来的。

## 三条使用纪律

1. **按 `reason` 分支，不要按 `message` 或 `code` 分支**：`message` 是给人读的，会改；`code` 是 HTTP 语义码，粒度太粗。
2. **412 与 429 语义完全不同**：412 是业务失败（没货），重试无意义；429 是限流，退避后可用同一键重试。
3. **503 `OUTCOME_UNKNOWN` 必须用同一 `x-request-no` 重试**：换键会造成重复扣减，这是本服务唯一的强一致要求。

## 常见疑问：为什么测试脚本里会看到很多 `LOCK_NOT_READY`

`reclaim` 与 `handoff` 的前置条件都是"**已关桶 + 静默期已过**"（`quiet_period`，默认 10s）。
`test/http/smoke.sh` 每轮都在 close 之后立刻调这两个接口来验证护栏，所以每轮必然产出 2 条 409：
这是预期行为，不是缺陷。判断方式很简单——看 `reason`：

- `LOCK_NOT_READY`：静默期没过，重试即可（这是"稍后重试"，不是失败）；
- 其它 409（如 `INVALID_STATE`）：状态真的不对，需要人看。

想看到交接成功的那条路径：把 `quiet_period` 调成 1s，再以 `QUIET_WAIT=1.5` 跑脚本，
脚本会额外断言 `handoff=200` 并检查新锁单 id。
