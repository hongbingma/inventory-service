# ADR-0006 对外只暴露一个数量：`sq`

- 状态：已采纳（2026-12-31，v0.0.5 之后）
- 取代：无（推翻 v0.0.1 起"商户接口吐 `sq/wq/oq/lq/db_sellable` 四个量"的做法）

## 背景

从 v0.0.1 开始，`Get` / `AddInventory` / `AdjustInventory` 的响应里都平铺着四个记账量：

```
sq          剩余可售基准
wq          已扣（结账后的）
oq          已确认
lq          已划拨给锁单、未结账
db_sellable 派生量：sq - lq
```

当时想的是"让调用方看到全貌"。实际后果有三条，都在真实排查里踩到：

1. **口径歧义**：`DeductReply.remaining` 一度在桶路径上报"桶余"、在 DB 路径上报 `sq - lq`，
   同一个字段两种含义。调用方拿它做准入判定，于是同一个 SKU 在两个路径上"剩余"不一样。
2. **对外契约被内部记账绑架**：`wq / oq / lq` 是记账手段，不是业务语义。业务想问的永远只有一句
   "还能卖多少"。把这四个数暴露出去，等于承诺"内部永远用这四个量记账"——换算法（比如明细改成聚合计数）
   就是一次全量破坏性变更。
3. **算错更容易**：`sq - wq` 是最常见的误用。`wq` 是"已从 `sq` 扣掉并已入账"的量，
   再减一次就是重复扣减，能得出"库存 0 却还能下单"这种结论。

## 决定

**对外只保留一个数量：`sq`。**

1. `GetReply` 只留 `{inventory_id, sq, version}`；`wq / oq / lq / db_sellable` 用
   `reserved 3,4,5,6;` + `reserved "wq","oq","lq","db_sellable";` 永久占位，**不复用编号**。
   `AddInventoryReply` / `AdjustInventoryReply` 同样收敛。
2. `sq` 的语义写进 proto 注释与 Swagger：**剩余可售**。`DB 路径可卖 = sq - lq`，精确可售
   `= Σ 桶余 + (sq - lq)`；桶路径的"已扣未入账"量会让 `sq` 短暂偏大，且差额恰为这部分。
3. `AdjustInventory` 从"收四个 delta"改成"**收绝对值 `target_sq` + `expected_version` 做 CAS**"：
   编辑库存只有一个目标值，delta 由服务端算（`sq_delta = after - before` 只出现在回执里）。
   版本不一致回 `409 STALE_VERSION`，不是 `400` —— 请求合法，只是基于过期视图做决定。
4. 运维面另设入口 `ReconcileInventory`，**只有这里**能看到 `wq / oq / db_sellable` 与 `lq`
   （对账要判断账实一致，必须看全量）。压测工具的对账读的就是它。

## 后果

**好的**

- 商户接一个字段就能干活；内部换记账方式不再动契约。
- "可售怎么算"只剩一个答案，不用再解释 `wq` 到底该不该再减一次。
- `reserved` 让老客户端显式失败：字段被拒绝比"读到 0 悄悄算错"好。
- 编辑库存有了 CAS：并发改库不再互相覆盖（之前 delta 语义下，两个运营同时 `+10` 会变成 `+20`，
  而他们的本意可能都是"把库存对齐到 110"）。

**代价**

- 破坏性变更，老客户端必须改（本服务仍在内部灰度，成本可接受；10 个字段的 `reserved` 保证不会静默错算）。
- 运维排查多一次 RPC：看全量要走 `ReconcileInventory`，`Get` 只给一个数。
- `remaining` 这个字段保留在 `DeductReply` 里并被标注"全球口径、不要用于准入判定"——
  它是扣减回执里的即时读数，不是可查询的权威值；权威值只能来自 `Get`。

## 不变量（对账接口在验证的）

```
sq + wq + oq = T              T = 建库存总量；Settle/Confirm/Rollback 都不改变这个和
lq <= sq
DB 路径可卖 = sq - lq
精确可售   = Σ 桶余 + (sq - lq)
Settle: sq -= x, lq -= x, wq += x, consumed += x     ← wq 是"已扣且已入账"，不是"待扣"
```
