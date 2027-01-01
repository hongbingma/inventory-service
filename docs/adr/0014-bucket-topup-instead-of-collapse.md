# ADR-0014 桶余不足时把 DB 额度**就地搬进桶**，而不是收拢

- 状态：已采纳（取代 [ADR-0008](0008-collapse-when-buckets-dry.md) 的主路径）
- 日期：2027-01-01

## 背景

ADR-0008 的做法是"收拢"：桶余不足以付一笔订单时，关闸 → flush → 结算在途 → 把桶余还回 `lq` → 锁单进终态 → 删桶，
然后这笔和之后所有订单都走 DB。

它算得对，但代价写在这几处：

1. **一次收拢 = 一次状态迁移**：需要 `FOR UPDATE`、需要 flush 在途明细、需要 `Drop` 键族。
2. **收拢之后这个 SKU 就退出热路径了**。`GetActiveLockOrder` 只返回 Active 锁单，桶不再重建（`rebuildOnce` 只接受 Active），
   于是所有请求都变成"Redis 准入 + DB 事务"——正好是这套架构要避开的那条路。
3. **大单在热点 SKU 上不是罕见事**。桶余按消耗单调下降，清醒期里"桶余 < 单个大单"的时段占了大半；
   每遇到一次就永久丢掉一条热 SKU，随着时间推进，热路径会被一点点搬到 DB 上。
4. **要换新锁单就得处理"未就绪就接流量"**：我们评估过滚动换代（新锁单先 `preparing`、Redis 初始化完再 `status=1`），
   它可行但牵连很广——新状态要进所有"未终态"集合、幂等标记得从"按锁单隔离"提到"按库存隔离"、旧单还要在静默期后回收，
   每滚一次都有一个断流窗口。

100k TPS 的目标下，第 2 条是致命的：吞吐悬崖不是"变慢一点"，而是"这条 SKU 从此不走 Redis"。

## 决定

**桶余不足时，把 DB 侧额度搬进现有锁单的每个桶。不换锁单、不关桶、不进静默期。**

这是"搬运"而不是"扩容"：

- 锁单 id 不变 → `GetActiveLockOrder` 一直命中，选路不变，不需要 `preparing` 状态、不需要幂等标记跨代改造、不产生表膨胀。
- `精确可售 = Σ桶余 + (sq - lq)` 在搬运动作前后**守恒**（额度从 `sq-lq` 这个口袋挪到"桶"这个口袋）。
- 桶的 KEYS 集合不变 → 在途请求算出的键一定存在，不会和并发扣减抢同一个格。

### 账务：四个地方必须同一次搬完

| 位置 | 动作 | 为什么 |
| --- | --- | --- |
| `inventory.lq` | `+= plan` | 桶里的额度来自 `sq`，`lq` 是"已划拨未结算"的记账口径，必须同步 |
| `lock_order.lock_quantity` | `+= plan` | `Σ桶余 == lock_quantity - settled` 这条不变量靠它继续成立 |
| `lock_order.topped_up_quantity` | `+= plan` | 见下文"为什么这个字段必须有" |
| 每个桶 | `INCRBY += plan/n` | 用增量而不是 `SET`：并发扣减正在改同一批键，读改写会覆盖掉它们的扣减 |
| `inv:{ld<id>}:db` 快照 | `SET = 新 sq-lq` | 快照是"DB 侧还剩多少"的缓存，搬完必须同步；不刷的话下次判定会高估 DB 侧可卖 |

**顺序只能是"先 DB 后 Redis"。** 反过来的话，Redis 上桶余已经变大而 `lq` 还没加 → 同一份额度被两个口袋各数一遍 → 超卖。
按这个顺序，最坏情况是"DB 记账成功、Redis 没写进去"：桶余偏低，下一笔扣减会再判不足、再补一次，
或者由 `healBuckets` 按 `lock_quantity - settled` 重建。**少卖，不超卖。**

### 并发：用 `lock_quantity` 做单飞

补量是一个"读-算-写"的多步动作，多笔大单同时触发时不能各算各的。做法是在事务里先 `FOR UPDATE` 拿锁单行，
再校验两件事：

```sql
-- AddLockQuantity
set lock_quantity = lock_quantity + $delta, topped_up_quantity = topped_up_quantity + $delta
where lock_order_id = $1 and status = 1 and lock_quantity = $expect
```

- `status = 1`：锁单已经进终态（被回收/收拢/编辑）时不能再往里搬。
- `lock_quantity = $expect`：**乐观单飞**。两个事务都读到 `lock_quantity=10`，一个先提交把 20 写进去，
  另一个的 `expect=10` 就不再命中 → 返回 `ok=false` → 放弃这次补量，让下一笔请求重新判定。
  这比"进事务排队等锁"便宜得多，也不会出现"两份 plan 叠着搬"。

### 大单只有三种情况

`deductViaBucket` 拿到 Lua 的"总量不足"之后：

| 条件 | 动作 | 结果 |
| --- | --- | --- |
| ① `Σ桶余 + (sq-lq) < qty` | 真不够 | `412 INSUFFICIENT_STOCK` |
| ② `sq-lq >= qty` | DB 侧单独就够，不必搬 | 走 `deductDBOnce`，回包后刷新快照 |
| ③ 其余 | 把 DB 侧额度**全部**搬进桶（`plan = sq-lq`），再走桶 | `200` |

三条取代了 ADR-0008 的"收拢 + 走 DB"，并且顺手删掉了一个特例：ADR-0008 里"桶 1 + DB 1、下单 2"要走一段专门的收拢逻辑，
现在它自然落进情况 ③（plan=1，补完桶里 2 件，扣 2）。

**情况 ③ 的 `plan` 绝不能被 `max_quantity` 截断。** 那个上限是给旁路自动补量用的（防一次把 DB 额度全占住）；
大单这一支的前提就是 `sq-lq < qty`，如果只搬一部分，"搬完必够"就不成立，这笔会从"能卖"退化成"报不足"。
所以代码里这一支直接传 `plan = sellable`，配置值不参与。

### 旁路自动补量：在水位被击穿之前就补

只靠大单触发是不够的：小单会把桶余一点点磨到 0，而每一笔小单都不足以触发补量。
所以扣减成功之后附加一次**异步**水位判定（不占请求预算、`context.WithoutCancel` + 3s 超时、进程内单飞）：

- **分母是基准量，不是当前划拨量。** `base = lock_quantity - topped_up_quantity`（建桶那一刻的量）。
  用 `lock_quantity` 当分母会自激：每补一次分母变大一次，同样的比例就会越补越勤，最后变成"一直在搬额度"。
- 水位线 = `threshold_ratio × base`（默认 0.5）。
- `sq-lq <= min_lock_quantity` → 把 `sq-lq` **全部**搬进桶（尾部收口：留一小截在 DB 侧没有价值，
  每次都要多走一次事务，还容易让桶停在一个卖不动的余量上）。
- 否则 `plan = base × (1 - threshold_ratio)`，再被 `max_quantity` 与真实可卖 `sq-lq` 双重截断。

### 为什么 `topped_up_quantity` 这个字段必须有

它是 `base` 的定义来源。没有它，`base` 只能取 `lock_quantity`（自激），或者干脆记在进程内存里（重启就丢、多副本各算各的）。

它在运维面还有第二个用途：`lock_quantity` 一直在长，只有把累计补量和它分开记，才能回答"这张锁单是被搬了多少额度撑着"。
DDL 上加了 `check (topped_up_quantity >= 0 and topped_up_quantity < lock_quantity)` —— 补量只增不减，
所以它永远严格小于划拨量。

## 被评估但否决的方案

| 方案 | 否决理由 |
| --- | --- |
| 桶数扩容 | 所有桶键带同一个 hash tag `{ld<id>}`，落在同一个 slot，加桶不提吞吐只加 O(n) 延迟；而且改桶数等于换 KEYS 集合，在途请求会算出不存在的 key，`rebuild.lua` 是 `SET` 覆盖、会和并发扣减抢同一格 → 真超卖 |
| 滚动换代锁单（新单 `preparing` → 初始化完 `status=1`） | 方向对但要动状态机、幂等标记的作用域、旧单回收时机，每滚一次断流；就地加量达到同样效果且不碰状态机 |
| 新锁单额度 = `min(sq-lq, 默认锁单量)` 且以旧单剩余参与计划 | 旧单还在承接订单，它的剩余是"移动靶"；算出来的计划量没有意义。就地加量根本不需要算"新单多少" |
| 按锁单消耗比例触发"扩桶" | 语义误读（真正要的是搬额度），且同上：扩桶在这个键布局下无收益 |

## 不变式（改完之后仍然成立，`ReconcileLockOrder` 每轮都在验）

```
Σ桶余              == lock_quantity - settled                      # 加量时两边同增
settled + released + carried == lock_quantity                      # 只在终态时成立
inventory.lq       == Σ 未终态锁单 (lock_quantity - settled - released - carried)
sq + wq + oq       == 初始总量 T
精确可售            == Σ桶余 + (sq - lq)
```

`ReleaseInventoryCredit` 带 `where lq >= quantity` 条件：多退写不进去。
所以所有失败方向都收敛到"`lq` 占多了没退"（少卖），**永远不会"退多了"（超卖）**。

## 后果

- **好处**：热 SKU 不再因为一笔大单被搬到 DB；没有静默期断流；不需要新状态、不需要幂等跨代改造、不产生表膨胀。
- **代价 1**：桶余的分配是按 `splitEvenly(plan, bucketCount, 0)` **平均**摊的，不是按消耗比例。
  热点程度上桶之间不均匀时，平均摊会让某些桶先见底 —— 但见底只是"这一笔不够"，会再触发一次补量，不会卖错。
- **代价 2**：接受「Redis 不可用时热点 SKU 短时不可售」。不做熔断逃生（那会把一致性风险带进退化路径），
  恢复后由 `rebuild` 自愈。
- **代价 3**：`topped_up_quantity` 会随补量次数单调增长，锁单寿命靠 reclaim/编辑收口，不担心溢出。
- **可观测**：`inventory_lock_topup_total{trigger,result}`（`auto` / `big_order` × `ok` / `skipped` / `rebuilt` /
  `no_bucket` / `unknown`）与 `inventory_lock_topup_quantity{trigger}`。
  `result != ok` 的比例上升说明补量在空转；`quantity` 分位数长期贴着 1 说明阈值算出来的量已经跟不上消耗速度。

## 实测

同机（PG + Redis + 服务同机，20 并发、8s、0 失败、桶余充足不触发补量），v0.0.8 与本次改动交替各跑两次：

| 版本 | QPS |
| --- | --- |
| v0.0.8（收拢版） | 2170 / 2103 |
| 本版（补量版） | 2080 / 2049 |

四组数字随时间单调下降（明细表在膨胀），组内相邻对比差 2~4%，方向与补量无关 —— 热路径上没有新增逻辑
（补量只在"桶不足"时进事务；扣减成功后只是一次内存水位判定 + 一次原子读）。
所以结论是**热路径没有可测退化**，而不是"更快"。真正的收益在"大单不再永久踢掉一条热 SKU"这件事上，
它体现在成功率与 `503 BUCKET_CLOSED` 的数量上，不体现在这条压测曲线上。

大单路径（触发补量）的正确性由端到端用例钉住（`internal/biz/topup_e2e_test.go`，真 PG + 真 Redis）：

- DB 侧 20/划拨 10，下单 15 → 补量把 10 件搬进桶，桶里 20 扣 15 剩 5，结算后 `sq=5 lq=5 wq=15`，对账平；
- 桶 1 + DB 1、下单 2 → 补量后桶 2 扣 2，桶余 0、锁单仍 Active、`topped_up_quantity=1`；
- 连扣 5 笔（含跨桶）每轮验 `Σ桶余 + (sq-lq)` 与 `sq+wq+oq` 两条恒等式；
- 自动补量：桶从 40 打到 20（跌破 `0.5×40`）后补满回 40，`sq-lq` 从 60 降到 40，精确可售仍是 80。
