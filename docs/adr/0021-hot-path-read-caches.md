# ADR-0021：扣减热路径的两条只读查询各配一个进程内缓存

- 状态：已采纳（v0.0.20）
- 日期：2027-01-02
- 相关：ADR-0011（键族生命周期）、ADR-0014（就地搬额度）、ADR-0015（排空判据）、
  [docs/capacity.md](../capacity.md)

## 问题

扣减热路径每请求要和 PG 打两次照面，都是只读：

| 查询 | 语句 | 可变性 |
| --- | --- | --- |
| `GetIDByBizKey` | `select inventory_id from inventory where tenant_id=$1 and sku_id=$2 and warehouse_id=$3` | **不可变**：`id` 是主键，本服务没有删除/重建 SKU 的接口 |
| `GetActiveLockOrder` | `select ... from lock_order where inventory_id=$1 and status=1 order by lock_order_id desc limit 1` | 换代（`lock`/`handoff`）、关单（`close`）、回收都会变 |

实测（2 vCPU 同机，`docs/capacity.md` §3）：`batch_size=64` 下 `SELECT` 是 **2.18~2.22 次/请求**、
DB 时间 2.1~2.3ms/请求 —— 这是攒批摊不掉的硬成本，`INSERT`/`COMMIT` 都已经摊到 0.04 了。

## 决定

**两条查询分开处理，因为风险差一个量级。**

### 1. `biz_key → inventory_id`：带容量上限的 LRU，不带 TTL、不做失效

值不可变，所以唯一要防的是内存增长：定长 8192、最久未用淘汰。淘汰只是多一次 SELECT，不丢正确性。

**只缓存正向结果**：`ErrNotFound` 不进缓存。否则新建完库存后，调用方还会被旧结论按住一会儿——
"刚建好的东西立刻可见"是接口契约，不值得为省一次 SELECT 去破坏它。

### 2. `inventory_id → 生效的锁单`：带 TTL + 同实例主动失效 + **出错回源**

- 默认 TTL 1s（`app.lock_order_cache_ttl`，配 `<=0` 关闭）。只缓存正向结果：不缓存"没有活跃锁单"，
  否则刚建好的锁单会被旧的"没有单"结论带着走一小会儿 DB 路径（能卖，但让新桶饿着）。
- 本进程改状态后主动失效：`lock`（建单）、`close`（关单）、`reclaim`、`handoff`、编辑（`edit` 收口）。
- **跨副本的陈旧窗口由"出错回源"兜住**，不做广播/订阅：
  `Deduct` 里只要拿到 `ErrBucketClosed`，就失效缓存、回源一次，**只有换了单才用新单重试一次**；
  同一张单还是原样返回 503，交给调用方用同一个 `x-request-no` 重试。

## 为什么"陈旧缓存"不会把已关的锁单卖出去

这是这条路能走的**前提**，不是靠 TTL 短来赌的：

缓存里的旧锁单，在 Redis 侧要么撞上 `gate`（`deduct.lua` 最先判 `EXISTS gate` → `code=4` → 503），
要么桶键已被 `DropFamily` 删掉（`code=-1` → `ErrBucketLost` → `healBuckets`）。
而 `rebuildOnce` 在重建前先 `GetLockOrder` 并校 **`lo.Status != StatusActive → ErrInvalidState`**
（`closure.go:380-384`）。也就是说：**已关的锁单不可能被陈旧缓存"复活"**，最坏链路是

```
旧单(已关) → 桶键没了 → heal 被 status 挡住 → ErrBucketClosed(503，可重试)
```

即"多一次可重试的 503"，不是超卖、不是漏账。这条结论由 `TestDeductReloadsLockOrderWhenCachedOneRotated`
与 `TestDeductDoesNotRetryWhenSameLockOrder` 两条用例钉住（前者断言换单后重试成功，
后者断言同一张单不重试、原样 503）。

## 结果（2 vCPU 同机，`batch_size=64`）

| 配置 | 并发 100 | 并发 200 | 每请求 SELECT |
| --- | --- | --- | --- |
| v0.0.19（无缓存） | 5831 QPS · p99 26.8ms | 5971 QPS · p99 51.1ms | 2.22 / 2.20 |
| 仅①（`ttl=0`） | 6191 · 25.0ms | 6686 · 46.8ms | 1.24 / 1.18 |
| ①+②（默认 1s） | **7992** · 21.3ms | **8610** · 37.1ms | **0.16 / 0.14** |

- 吞吐 +37%（并发 100）、+44%（并发 200），p99 同时变好——省掉的是串在请求路径上的两次往返。
- 每请求 CPU 成本从 0.33 核/1k QPS 降到 **0.205 核/1k QPS**（服务 84.9% + PG 64.0% + Redis 28.7%
  ≈ 178% 单核 @ 8.65k QPS），单机上限从 6.1–6.5k 抬到 **~9.7k**。
- 冒烟 193/193、`go test -race ./...` 全绿（含真 PG+Redis 的 handoff/reclaim/edit 端到端）。

## 代价与边界

- **多了一层"可能旧"的真相**：TTL 窗口内，换代/关单在别的副本上发生时，那台副本会先给一批 503。
  代价可量化（最多 TTL 那么久、每笔多一次 SELECT 换个成功），但**必须留着 `--max-error-rate 0`
  的压测门槛**（`scripts/bench-gate.sh`），否则这类"看似可重试"的错误会悄悄堆起来。
- **缓存不再有意义的那一天**：等 `SELECT` 降到 0.14 次/请求之后，下一个瓶颈已经换成服务自身
  （84.9% 单核）与 `internal/data/trace.go` 每查询 `strings.Fields` 解析语句名，不属于本 ADR 的范畴。
- 不做 singleflight：冷启动一瞬间同一个 key 多查几次库是一次性成本；这条路径在扣减热路径上，
  能一眼看穿比省那几次查询重要。
- 不缓存负结果（见上），代价是"不存在的 SKU"仍然每笔查一次库——那是最该被挡在前面的请求，
  而且它本来就走不到 Redis。
