# ADR-0012 结算扫描用进程内游标轮转，给出"最长结算延迟"的上界

- 状态：已采纳
- 日期：2027-01-01

## 背景

后台结算循环每 200ms 跑一轮，候选锁单来自一条语句：

```sql
select lock_order_id from lock_order
 where status = 1 order by lock_order_id limit 100;
```

`order by` 和 `limit` 都没变过，所以**每一轮取回的都是同一批**。后果分两层：

1. **第 101 个起永远轮不到心跳结算。** 不超卖（`sq-lq` 不变，账务口径不受影响），
   但 `wq`/`consumed_quantity`/`settled_detail_id` 长期滞后，误差只在某一刻被 `Reclaim`
   吸收 —— 那一下就变成一个几千行的大事务，把回收的延迟预算打穿。
2. **多 pod 下 N 个实例一起饿死同一批。** 所有实例跑同一条 SQL、同 limit、无游标，
   取到的候选集完全相同，于是 N-1 次注定失败的往返（`FOR UPDATE` + `lock_timeout=200ms` → `55P03` → `ErrBusy`）。

还叠着一条**成本随历史增长**的问题：回收过的锁单永不删除，`where status=1` 只能沿主键
边走边丢掉终态行。线上跑一年后前 90% 都是终态行，每轮为了凑够 100 个活跃行要白扫几十万条索引项。

## 决定

### 1. 游标只增、到活跃集末尾回绕

`Usecase` 持有 `settleSweep{next int64}`（`internal/biz/lock.go`），候选查询变成
`lock_order_id > $1`。设活跃锁单 `L` 个、每轮 `N` 个、单轮耗时 ≤ `T`，则任一锁单两次被处理的
间隔 ≤ `⌈L/N⌉ × max(interval, T)` —— **这是与数据分布无关的结构性保证**。

### 2. 为什么不用"按积压排序取前 N"

积压排序（`order by 未结明细数 desc limit N`）在长尾上会一直选中同一批，给不出界；
它只能当"加速手段"，不能当"公平保证"。游标是保证，积压排序将来若有需要可以叠在窗口内。

### 3. 单轮必须有时间预算

每单 3s 超时 × 100 个候选 = 理论上 300s 一轮，那样"最多等一圈"就是空话。`settleRoundBudget = 500ms`，
到点收工、游标停在已处理的位置。`i == 0` 不受预算限制，保证一轮至少推进一个，不会原地卡死。

### 4. 回绕只在"吃完活跃集尾部"时发生

判定是 `processed == len(ids) && len(ids) < batch`。**满批不算到末尾**（后面可能还有），
取空才算 —— 多回绕一次无害（游标归零后重扫一遍空集），少回绕一次就永久停在表尾。
因预算提前收工时即使这批没取满也不回绕，否则剩下的候选要白等一整圈。

### 5. 游标在内存里，不持久化

重启从表头重扫一圈，代价是几次 `delta = 0` 的空事务；换来的是"游标永远不会和真实状态不同步"。
持久化游标反而引入新的不一致面，不值。

### 6. 失败也要推进游标

否则一个"必然失败"的锁单会把整圈卡在原地 —— 那正是这次要消灭的问题。代价是它要等一圈，而等待有界。

### 7. 配套一条 partial index

```sql
create index ix_lock_order_settle on lock_order (lock_order_id) where status = 1;
```

游标让绝大多数轮次只走一小段，但**回绕那一轮仍从表头走一遍**，所以光靠游标不够。
partial index 让整圈成本等于活跃行数量、与历史累计的终态行数无关。
与 0001 的 `ix_lock_order_active (inventory_id) where status = 1` 分工不同：那条服务"按库存找活跃锁单"（`/merge`）。

### 8. 观测：四条指标，缺一条就看不出停摆

| 指标 | 为什么必须有 |
| --- | --- |
| `inventory_settle_rounds_total{result}` | 一轮一条；`busy` 是正常争用，`failed` 才是告警口径 |
| `inventory_settle_batch_seconds{result}` | 超过 200ms 说明这一轮吃掉了整个心跳 |
| `inventory_settle_cycle_seconds` | 走完一圈的耗时 = 单条锁单延迟的上界 |
| `inventory_settle_cycle_inflight_seconds` | 一圈没走完时 `cycle_seconds` **没有样本**，这是"永远走不完一圈"的唯一可见证据 |

## 后果

- 结算延迟从"不保证"变成"可写进告警阈值"：`cycle_inflight > 2 × 期望一圈耗时` 即人手介入。
- 代价是多了一个进程内状态，且是**每实例独立**的：N 个实例的游标窗口会重叠（起点相同的实例
  仍会抢同一批），需要起点错开或配租约认领才能把重复降到 N 分之一。这一步没做，留给"多副本验证"。
- 后续 [ADR-0013](0013-settle-pacing-config.md) 把"间隔"和"每轮批量"外置成配置，并让纯空转的轮次指数退避：
  游标给出了"一圈"的上界，但一圈里绝大多数事务可能什么都没搬，波谷时这部分是纯浪费。
- `ListActiveLockOrdersByInventory`（`/merge` 用，按库存维度）**没有**同样的问题：
  单个库存下的活跃锁单量远小于 100，且 `/merge` 是运维手工触发、不是心跳。
