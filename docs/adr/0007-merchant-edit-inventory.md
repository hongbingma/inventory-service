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
1. **排空 + 屏障** `drainBuckets` → `batcher.Flush`：先等"已通过闸门的请求"落完账（Redis 在途计数归零，
   见 [ADR-0015](0015-inflight-drain-instead-of-quiet-period.md)），再 flush 已经在飞的那批明细（放在事务外，
   batcher 自己开事务，塞进外层会自锁）。**顺序不能反**：计数归零只说明明细写完了，
   而 flush 之后再进来的明细会重新把计数加上去。
2. **抢行锁** 逐单 `LockLockOrderForUpdate`——它本身就是栅栏，会等掉所有正在持有的 `FOR KEY SHARE`。
3. **结清** `settleInTx`：把每个锁单的在途明细入账（`sq -= d, lq -= d, wq += d`）。
4. **摘额度** `ReleaseCredit`：锁单没卖完的余量还给总池（`lq -= q`）。
5. **收尾** `FinalizeReclaim(force=true)`：`status=2`。闸门之后不可能再有新明细，这是调度器之外唯一的入场券。
6. **写绝对值** `SetSqClearLq`：`sq = max(0, target - 本轮结算量), lq = 0`，带版本 CAS；失败回 `409 STALE_VERSION`。
   写成 `target` 而不是 `target - 结算量` 会把刚结进 `wq` 的在途再"退回仓库"：
   同一份货在两条路径下算出的可售量就不一致（直改给 `target - 在途`，收口给 `target`）。
7. **删桶** `buckets.Drop`：桶、幂等标记、DB 快照、闸门一起删。

三条配套约束：

- **失败必须开闸**。收口任何一步失败都用 `context.WithoutCancel` + 2s 预算逐个 `OpenGate`。
  闸门留着不会自愈——`Admit` 命中闸门就返回，根本走不到 `healBuckets` 重建，等于这个锁单永久 503。
  这个故障比"编辑失败"严重得多，所以宁可多一次无效的 del。
- **编辑不受 1s 请求预算约束**。service 层用 `context.WithTimeout(context.WithoutCancel(ctx), 15s)`
  另立预算：改数是重操作，抢锁 + 结清 + 删桶天然要秒级，卡在 1s 上只会每次都失败。
- **超时重试要幂等**。CAS 失败时若 `before.sq == target && before.lq == 0`，判为重放成功（`Replayed`），
  不返回 409 —— 客户端超时重试最常见的结果就是"上一次其实成功了"。

## 补：加货走直改（不关闸、不抢锁）

商家最常见的动作是**补货**：`target_sq` 比当前 `sq` 大、带着自己读到的 `expected_version`。这种情况
上面七步一步都不用做，理由都是硬的：

- 只增大 `sq`，`lq <= sq` 依然成立，谁正在卖的额度都没被影响；
- 在途明细不用动，所以不需要 flush、不需要结算；
- 版本没变就说明没人在同时改这一行，一条带版本条件的 `UPDATE`（`sq = target, version = version + 1
  where inventory_id = ? and version = ?`）就是原子且安全的——它就是 CAS，不需要行锁。

→ **判据在 v0.0.11 被修正为 `target >= lq`（见下面"修订"）；下面是当年的原始理由，保留作为背景。**
于是加货的代价和普通写一样。判定条件曾经写成 `target > sq` 且 `version == expected_version`；
不满足就落到完整流程。

两个细节：

- **版本必须给。** 没有 `expected_version` 就没法证明"没人同时改"，两个并发补货会互相覆盖，
  商家的 N 件凭空消失。所以 `expected_version = 0` 不走这条快路（那是人工应急通道，慢路径处理）。
- **db 可卖快照要刷新。** 桶路径算的是"桶余 + 快照"，`sq` 涨了快照不涨，桶卖空时会低估可售、
  把本可补量后成交的订单判成不足。

回包里用 `mode` 区分两条路（`SET_QUANTITY_MODE_DIRECT` / `SET_QUANTITY_MODE_SETTLE_THEN_SET`），
因为"补货"和"收口"对线上流量的影响完全不同，日志与看板都需要能分辨。

## 修订（v0.0.11）：直改的判据是 `target >= lq`，不是"加货"

上线后发现三个问题，逐个修在这里：

**① 判据错了。** `target > sq` 把"改小但不动锁单"也赶进了重流程。
真正会出事的是"`sq` 被改到低于 `lq`"——那会破坏 `lq <= sq`；而只要 `target >= lq`，
直接写 `sq` 既不碰锁单、也不碰桶余，`lq <= sq` 依然成立。`target == lq` 是合法边界
（DB 侧可卖归 0，货继续在桶里卖）。SQL 里再加一道 `and lq <= target_sq` 作安全网，0 行即 `409 STALE_VERSION`。

**② CAS 的基准用错了版本号。** 慢路径在同一个事务里先收口，`SettleInventory` / `ReleaseInventoryCredit`
都会 `version = version + 1`，事务尾再用 `LockInventoryForUpdate` 读到的**已经涨过的**版本去和
`expected_version` 比 —— 带正确版本号的减库存稳定 409，而且事务回滚让重试永远失败
（实测 sq=100/lq=20/version=2：`expected_version=2` → 409 且回滚干净，重试同样 409，
`expected_version=3` 反而 200，这就是反证）。
修法：本事务里每执行一条改 `inventory` 的语句就 `versionBumps++`，比较时用
`cur.Version - versionBumps == expected_version`。新增任何在本事务内改 `inventory` 的语句都必须在这里 +1；
漏记只会让 CAS 更严格（少卖），不会放行。

**③ `target_sq` 的口径要写死成"含已卖出的总量"。** 收口路径里"已卖"有两种：已经结进 `wq` 的、
以及还在明细里没结的。两者都会被本事务结算，所以写库的值必须是 `target - 本轮结算量`（钳 0），
才能和直改路径（写 `target`，在途之后自然扣掉）在"编辑后可售 = target - 在途"上对齐。
`target` 由调用方按"我总共想要多少件"给，服务端负责把在途折进去；不让调用方算 `在途`，
因为它算不准（Redis 已扣 DB 未落的窗口、桶余与 `lq` 不同源、聚合那一瞬间还有新扣减）。

配套的还有三条小事：预检前移（一次 `GetInventory` 就能判"版本过期 / 目标已达成"）、
持平短路（`target == before.sq` 直接回 `Replayed`，不为它 +1 版本）、
以及"锁单数超过上限直接 `ErrInvalidState`"（收口是逐单数着做的，只做一半会把剩下的额度凭空抹掉）。

## 补（v0.0.16）：调用方约束写进契约——"先结清、再设值"

上面 ③ 说的是"服务端怎么折在途"，但有一件事服务端**在接口形状上做不到**：
`target_sq` 是一个绝对值，而"编辑这一刻还没结算的在途"与"编辑之后才结算的在途"
在服务端看来是同一笔。于是出现一个只能由调用方负责的时序：

> 若编辑时还有扣减压在 `lq` 里没结算，随后那次结算会把 `sq` 再减一次 ——
> 商家看到"设 10、卖 1、剩 8"，而不是 9。

这不是实现 bug：两条路径（直改写 `target`、收口写 `target - 本轮结算量`）都落在
"编辑后可售 = target - 在途"，只要在途在编辑前结清，两边一致。错误做法只有一个 ——
把"当前 sq + 期望增量"当 target，那等于把在途算了两遍（这也是 `AdjustInventory` 被删的原因）。

为什么不在服务端强制？能动的手段只有"编辑前把关闸时间拉长、等所有在途落账"，
但那等于把编辑从秒级重操作变成"等待未知时长"，而且**兜不住调用方自己排队还没发出的扣减**。
所以它只能是契约里的调用方约束，写在 protobuf 注释里，让生成的文档与 SDK 一起带上：

- `SetInventoryQuantity` 的 RPC 注释：改动作顺序说明 + 明确"先结清、再设值"；
- `SetInventoryQuantityRequest.target_sq` 的字段注释：口径是"含已卖出的总量"，
  并指向这条约束。

冒烟脚本 8d 那一段是它的可执行版本：`settle_now` 之后再设 10，卖 1 得 9。

## 后果

- 商家改数只走 `SetInventoryQuantity` 一个入口（v0.0.11 删掉了 `AdjustInventory`：两个接口都能改绝对值，
  调用方只会去挑那个少做事的，而"少做事"的那条路径恰恰会破坏 `lq <= sq`）。
- 编辑期间该库存的新扣减返回 `503 BUCKET_CLOSED`（带 `metadata.retry_after`），不返回 `INTERNAL`，调用方可重试。
- 编辑是**秒级重操作**，实测 30 并发在打时 `3301 ms` 完成（关闸前 `14804 ms` 且必然 504），必须与在线扣减分池/错峰。
- 闸门是每锁单一个键，编辑失败路径依赖代码执行 `OpenGate`；"进程在编辑中途被杀"会留下闸门，
  目前靠 `RebuildBuckets`（重建时清闸门）或再次编辑兜底，没有自动过期。
- `Lock` 建桶时会 `DEL` 闸门，所以"删锁单重开一个"也能天然复位。
