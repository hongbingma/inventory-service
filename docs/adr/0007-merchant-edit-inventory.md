# ADR-0007 商家改库存：关闸、屏障、结清、再写绝对值

- 状态：已采纳
- 日期：2026-12-31

## 背景

商家把库存改成某个值（典型是「改成 0，先别卖了」）和运营修账是两件事，混用一个接口会出事：

- 运营修账（`AdjustInventory`）改的是**总账**，不该替商家决定「已锁给某批请求的额度还算不算数」。
- 商家改数必须处理**预锁额度**：Redis 桶里可能还有 1 万件，`lq` 上可能挂着 9 万件的锁单。直接 `sq = 0`
  会留下 `lq > sq` 的自相矛盾状态，之后所有走 DB 的扣减全被 `sq - lq >= qty` 挡死，而桶路径还在卖。

实测还暴露出一个更硬的问题：**没有闸门时，30 并发下编辑要 14.8 秒才拿到行锁**（`LockLockOrderForUpdate`
排在一串 `FOR KEY SHARE` 后面），请求预算 1s 早就耗光，直接 504 + 事务回滚。也就是说这不是"慢"，是根本做不成。

## 决定

新增 `SetInventoryQuantity`（`POST /api/v1/inventory/{inventory_id}/quantity`），刻意不复用 `AdjustInventory`。
顺序固定为：

0. **关闸** `SetGate`：Redis 写 `inv:{ld<id>}:gate`，`deduct.lua` 第一条就判它，命中直接回 `503 BUCKET_CLOSED`。
   先把新流量挡住，才可能在锁上排到队。
1. **屏障** `batcher.Flush`：等已经在飞的那批明细落库（放在事务外，batcher 自己开事务，塞进外层会自锁）。
2. **抢行锁** 逐单 `LockLockOrderForUpdate`——它本身就是栅栏，会等掉所有正在持有的 `FOR KEY SHARE`。
3. **结清** `settleInTx`：把每个锁单的在途明细入账（`sq -= d, lq -= d, wq += d`）。
4. **摘额度** `ReleaseCredit`：锁单没卖完的余量还给总池（`lq -= q`）。
5. **收尾** `FinalizeReclaim(force=true)`：`status=2`。闸门之后不可能再有新明细，这是调度器之外唯一的入场券。
6. **写绝对值** `SetSqClearLq`：`sq = target, lq = 0`，带 `expected_version` CAS；失败回 `409 STALE_VERSION`。
7. **删桶** `buckets.Drop`：桶、幂等标记、DB 快照、闸门一起删。

三条配套约束：

- **失败必须开闸**。收口任何一步失败都用 `context.WithoutCancel` + 2s 预算逐个 `OpenGate`。
  闸门留着不会自愈——`Admit` 命中闸门就返回，根本走不到 `healBuckets` 重建，等于这个锁单永久 503。
  这个故障比"编辑失败"严重得多，所以宁可多一次无效的 del。
- **编辑不受 1s 请求预算约束**。service 层用 `context.WithTimeout(context.WithoutCancel(ctx), 15s)`
  另立预算：改数是重操作，抢锁 + 结清 + 删桶天然要秒级，卡在 1s 上只会每次都失败。
- **超时重试要幂等**。CAS 失败时若 `before.sq == target && before.lq == 0`，判为重放成功（`Replayed`），
  不返回 409 —— 客户端超时重试最常见的结果就是"上一次其实成功了"。

## 后果

- 商家改数和运营修账彻底分开：前者动预锁与桶，后者只动总账。
- 编辑期间该库存的新扣减返回 `503 BUCKET_CLOSED`（带 `metadata.retry_after`），不返回 `INTERNAL`，调用方可重试。
- 编辑是**秒级重操作**，实测 30 并发在打时 `3301 ms` 完成（关闸前 `14804 ms` 且必然 504），必须与在线扣减分池/错峰。
- 闸门是每锁单一个键，编辑失败路径依赖代码执行 `OpenGate`；"进程在编辑中途被杀"会留下闸门，
  目前靠 `RebuildBuckets`（重建时清闸门）或再次编辑兜底，没有自动过期。
- `Lock` 建桶时会 `DEL` 闸门，所以"删锁单重开一个"也能天然复位。
