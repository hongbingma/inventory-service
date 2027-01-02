# ADR-0018：集群搬 slot 期间，多键 EVAL 到底会发生什么

- 状态：已采纳（v0.0.15）
- 相关：ADR-0011（键族生命周期与 hash tag）、ADR-0013（集群下 SCAN 覆盖全部 master）

## 背景

键布局把**一个锁单的全部键**放进同一个 hash tag（`inv:{ld<id>}:*`），所以"跨桶 all-or-nothing"
能在单个 Lua 脚本里原子完成。代价写进了 ADR-0011：单锁单被单 slot 限速。但一直没有验证的是
更实际的一面 —— **当运维真的去搬这个 slot 时，这个锁单会怎样**。

问题只有一句：`EVAL` 带多个键，而 slot 正在 MIGRATING/IMPORTING，Redis 会怎么办？
go-redis 会自动重试/跟 ASK 吗？重试会不会把我们的一笔扣减执行两次？

## 实测（Redis 6.0.16，3 主集群，无副本）

### 1. 逐状态的原始行为

探针直接用 go-redis v9 打同一段多键脚本（3 个桶键，同 tag）：

| 状态 | 结果 |
| --- | --- |
| 健康 | `OK`，0ms |
| 已声明 `MIGRATING`/`IMPORTING`，键一把没动 | `OK`，0ms（源节点服务自己有的键） |
| 搬走一把桶键（键分裂在两台机器上） | `TRYAGAIN Multiple keys request during rehashing of slot`，26ms |
| 键全部搬完，槽**未定案**（源对缺失键回 ASK） | `OK`，0ms（客户端 ASKING 跟到目标节点，键全在，服务） |
| 定案（`SETSLOT NODE`） | `OK`，0ms |

go-redis 自己的行为：`shouldRetry` 把 `TRYAGAIN` 列为可重试，默认最多 3 次、退避 8/16/32ms；
`ASK` 会带 `ASKING` 转发一次；`MOVED` 刷新拓扑后重发。

### 2. 但我们的扣减脚本不是"只读"

上面的探针只 **读** 三个已存在的键。而 `deduct.lua` 每次都要**新建两个键**：
`:r:<reqNo>` 幂等标记（每笔请求一个新键）和 `:if` 在途计数。差别是决定性的：

| 状态 | 探针（只读现有键） | 我们的扣减（要建新键） |
| --- | --- | --- |
| 已声明 MIGRATING，键未动 | OK | **100% `TRYAGAIN`** |
| 键分裂 | TRYAGAIN | 100% `TRYAGAIN` |
| 键搬完未定案（ASK 路径） | OK | **仍然 `TRYAGAIN`** |

原因：MIGRATING 状态的源节点不接受"自己不存在的键"的写入；ASK 跟到目标节点后，
目标在 IMPORTING 下拿到 `ASKING` 也只能服务"键全在"的多键请求，我们这笔要建新键，
属于 `multiple_keys && missing_keys`，一样被 `TRYAGAIN` 挡回。

**结论：迁移窗口 = 从 `SETSLOT MIGRATING` 那一刻起到 `SETSLOT NODE` 定案（三台 master 都改完），
这段时间里该 slot 上所有锁单的分桶扣减 100% 失败。** 不是"搬键的那几秒"，也不是只影响分裂期。

线上演练（服务 + HTTP，槽 13452，10 并发）：

| 阶段 | 结果 |
| --- | --- |
| 健康基线 | 10/10 `200` |
| 声明搬迁（键未动） | 20/20 `503 SLOT_MIGRATING` + `retry_after: 5` |
| 键搬完全部 | 10/10 `503 SLOT_MIGRATING` |
| 定案后 | 10/10 `200` |

### 3. 安全性：迁移窗口里重试会不会多扣

不会。实测走了一遍完整的"失败 → 修好 → 用同一个 x-request-no 重放"：
桶余 30 → 分裂态扣减 503（桶余仍 30、无标记键）→ 迁移完成 → 同键重放 200（桶余 29）→
再放一次 → 仍是 29（标记命中，`REPLAYED`）。

两个原因叠在一起，缺一不可：
- `TRYAGAIN`/`MOVED`/`ASK` 都发生在**脚本跑起来之前**，一个字节都没写；
- 幂等标记与桶键同槽，搬 slot 时一起搬走，所以重放无论落在哪台机器都能认出自己。

### 4. 爆炸半径

同一次演练里，另一个 slot 上的 SKU 在整段窗口内 40/40 `200`。
所以故障面是"这个 slot 上的锁单"，不是"整个服务"。这符合 ADR-0011 的取舍。

### 5. 代价有多大：迁移时长被幂等标记支配

一个 100 桶的锁单，家族键 1463 把 —— 其中 **1362 把是 `:r:` 幂等标记**（桶只占 100 把）。
因为标记是"每笔请求一个键"，数量 ≈ QPS × `marker_ttl`。这就是 `marker_ttl` 那个取舍的另一面：
它按秒数线性地决定"搬一次 slot 要多久"。

实测吞吐（`MIGRATE ... KEYS` 一次 10 把）：约 **0.93ms/把**。按 `10k TPS × 300s` 估算单锁单
300 万个标记键 → 单槽搬迁约 **45 分钟**，期间该锁单全停。单机 `redis-cli` 一把一调更慢
（约 9ms/把，进程启动开销占大头）。

## 决策

1. **把"确定未执行"从"结局未知"里拆出来**（新 reason `SLOT_MIGRATING`，503 + `retry_after`）。
   `TRYAGAIN`/`MOVED`/`ASK`/`CLUSTERDOWN`/`READONLY`/`CROSSSLOT` 全部归到这一类。
   之前它们和"超时、断连"共用一个 sentinel，对外报 `OUTCOME_UNKNOWN`：
   调用方据此去按幂等键收敛一个**没发生**的写，运维也看不出这是有人在 reshard。
2. **`OUTCOME_UNKNOWN` 必须带 cause**。它曾经是 `cause = <nil>`（`NewMeta`/`New` 不挂链），
   日志里看不出底层是超时还是被集群打回；这轮就是靠这一点才发现问题的。
3. **集群模式下收紧重试退避**（`MaxRetries=2`、退避 1/5ms 上限）。默认 8/16/32ms 在 30ms
   请求预算里必然先撞 deadline，于是同一件事在日志里一半是 `SLOT_MIGRATING`、一半是
   `OUTCOME_UNKNOWN`。收紧后窗口内 20/20 都是 `SLOT_MIGRATING`。
4. **修一个进程级 bug**：`ScanFamilies` 在集群下用 `ForEachMaster`（回调**并发**执行）
   却往同一个 map 里写，服务连上集群后第一次孤儿巡检就 `fatal error: concurrent map writes`
   —— 这不是可 recover 的 panic，整个进程直接死。加锁，并补一条 `-race` 下的集群用例。
5. **运维口径**（写进 README 的 11.5）：
   - 搬迁窗口从 `SETSLOT MIGRATING` 起算，不是从搬键起算；
   - 中止搬迁必须用 `CLUSTER SETSLOT <slot> STABLE`。`SETSLOT <slot> NODE <自己>` **不会**清掉
     MIGRATING 旗标（Redis 只清 IMPORTING），留下旗标的节点会永远对缺失键回 ASK，
     那个锁单就永久不可用，而调用方看到的是"可重试"的 503 —— 实测踩过；
   - 真要中止并且键已经搬走一部分，就先把归属定到"键实际在哪"，再 `STABLE`；丢掉的桶键
     由 `auto_rebuild` 从 DB 事实重建自愈（实测：清旗标后第一笔扣减就触发重建并成功）；
   - 热门 slot 不要在线上搬。要么挑波谷，要么先把锁单收口（close + 新锁单），
     让旧族的标记随 `marker_ttl` 自然消失。

## 后果

- 迁移窗口的失败语义从"结局未知"变成"确定未执行 + 退避 5s"，调用方动作明确（重发即可），
  并且因为窗口是分钟级而不是毫秒级，服务端不会用内部重试去硬扛（那只会把预算烧光）。
- `marker_ttl` 现在有两个理由不能调大：键数量（内存/巡检）和 slot 搬迁时长。
- 没有变的：跨桶原子性仍然靠"一个锁单一个 slot"，这个取舍没被推翻 —— 搬 slot 的代价被接受，
  因为它是运维动作、可以挑时间，而不是常态。
