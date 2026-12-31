# 明细表月分区自动滚动（Partition Janitor）

`inventory_deduction_detail` 按 `created_at` 做 range 分区。分区表的好处是归档与清理便宜，
但它把一个"运维动作"塞进了数据路径：**没人建下个月的分区，那一刻的写入就会掉进 `_default`**。
`_default` 是安全阀，不是归宿——它一旦有数据，之后所有"落在已覆盖区间"的 `CREATE ... PARTITION OF`
都会因为"default 里已有该区间的行"而失败，问题从"少一个月分区"升级成"分区再也建不出来"。

所以这件事不能靠人记住。本文记录 `internal/maintenance` 的 janitor 怎么自动做，以及它刻意不做什么。

## 1. 为什么是"声明式"

写一个"每月 1 号建下个月分区"的脚本，看起来更直观，但它的正确性依赖三件不可靠的东西：
进程那时候活着、cron 没漏、建之前没有人已经在写。

janitor 换一种写法：**每一轮都重新算一遍"应该有哪些分区"，和"实际有哪些"对比，只补差额**。

- 跑 1 次和跑 100 次的结果一样（幂等），因此不需要"上次执行到哪"的状态；
- 停机一周再启动，第一轮就把缺的全补上，不需要补跑历史任务；
- 逻辑可以用一句话测：`应建集合 − 实际集合`。

代价是每轮都要读一次 catalog。开销是毫秒级（实测 4~60ms），可以忽略。

## 2. 配置

```yaml
app:
  partition:
    enabled: true
    ahead_months: 3     # 当前月起，保证未来 3 个月的分区已就绪
    retain_months: 13   # 上界早于 now-13 个月的分区进入归档（0 = 关闭归档）
    interval: "3600s"   # 巡检间隔（protojson 的 Duration 只认秒，写 "1h" 会启动失败）
```

`table` / `schema` 也有对应字段，默认 `public.inventory_deduction_detail`。

三个数字的取法：

| 参数 | 取值 | 理由 |
| --- | --- | --- |
| `ahead_months` | 3 | 只要大于"最长停机时间"就够。取 3 是为了容忍一个长假，且不至于建出一堆空表 |
| `retain_months` | 13 | 与对账/结算的安全期口径一致：过去 12 个月的数据留在热表里，第 13 个月起归档 |
| `interval` | 1h | 巡检本身很便宜，间隔只需要小于 `ahead_months` 一个数量级 |

## 3. 一轮巡检做了什么

```
BEGIN
  SET LOCAL lock_timeout = 3s         -- DDL 排队超过 3s 就让位，别堵写入
  SET LOCAL statement_timeout = 45s
  pg_try_advisory_xact_lock(...)      -- 拿不到 → 本轮跳过（多副本只活一个）
  读出实际分区（pg_inherits + pg_get_expr(relpartbound)）
  算出应有分区（接在已有最大上界之后，逐月顺延）
  逐个 CREATE，每个包一层 SAVEPOINT
  逐个 DETACH 超期分区，每个包一层 SAVEPOINT
  检查 _default 是否为空
COMMIT
```

四个关键决定：

**① 事务级 advisory lock，不排队。** 两个副本同时 `CREATE PARTITION` 会互相等 DDL 锁，
在多副本部署下这是必然发生的。用 `pg_try_advisory_xact_lock`：拿不到就这一轮什么都不做，
下一轮再来。锁随事务结束自动释放，进程被 kill -9 也不会留下死锁。

**② `lock_timeout` 短，失败即让位。** `CREATE TABLE ... PARTITION OF` 需要父表的
**ACCESS EXCLUSIVE** 锁——它在等锁期间会挡住所有分区上的写入。所以宁可这轮不建：
提前 3 个月建的意义正在于此，错过一轮还有几千轮机会。实测在 1400 QPS 写入下重建分区，
DDL 45ms 完成，压测 **0 失败、p99 57ms**（见第 6 节）。

**③ 每张表一个 SAVEPOINT。** 一张建失败不能让整批回滚——2027-02 因为 default 有数据建不出来时，
2027-01 和 2027-03 必须照常建好。PostgreSQL 里任何语句报错都会 abort 整个事务，
`SAVEPOINT` + `ROLLBACK TO` 是唯一能把"单条失败"隔离住的办法。

**④ 边界接在历史锚点之后，不重新起算。** 这是最容易写错的一条，见下节。

## 4. 时区：分区边界必须"接上"，不能"重算"

`sqlc/schema/0001_schema.sql` 里最初的分区是这样建的：

```sql
create table inventory_deduction_detail_2026_12
  partition of inventory_deduction_detail
  for values from ('2026-12-01') to ('2027-01-01');
```

裸日期字面量的落点取决于**建表会话的 `TimeZone`**。容器里是 `Asia/Shanghai`，
所以实际边界是 `2026-12-01 00:00:00+08`。如果 janitor 用 UTC 重新算"下个月月初"，
它得到的 `2027-01-01 00:00:00Z` 比前一个分区的上界晚 8 小时——**这 8 小时没有分区归属，
数据全部掉进 `_default`**。而 `_default` 一旦脏，后续所有分区都建不出来了。

janitor 的做法：

1. 用 `pg_get_expr(relpartbound, oid)` 读出每个分区的真实边界，解析成时间点；
2. 取**最大的上界**作为锚点，之后逐月顺延（保留锚点的时区偏移）；
3. 新建时把边界写成**带偏移的字面量**（`'2027-02-01 00:00:00+08:00'`），与会话 `TimeZone` 无关；
4. "月份"的加减在锚点自己的时区里做，不跨时区混算。

`TestJanitorRoutingHasNoGap` 就是钉这条的：在跨年夜插入 `2026-12-31 23:59:59+08`、
`2027-01-01 00:00:00+08`、`2027-01-01 07:59:59+08` 三个点，断言它们分别落进
`_2026_12`、`_2027_01`、`_2027_01`——如果实现按 UTC 重算，第三个点会落进 `_default`。

## 5. 归档：只 DETACH，不 DROP

上界早于 `now - retain_months` 的分区会被 `ALTER TABLE ... DETACH PARTITION`。

- `DETACH` 只改 catalog，秒级完成，可回滚，且**表和数据都还在**；
- `DROP` 不可回滚，删错就是数据没了。所以 janitor 不做，留给运维在确认"导出到冷存储"之后再执行。

```bash
# 归档流程（人工执行）
psql -c "alter table inventory_deduction_detail detach partition inventory_deduction_detail_2025_11;"
pg_dump -t inventory_deduction_detail_2025_11 ... > 2025_11.sql.gz   # 导出冷存储
psql -c "drop table inventory_deduction_detail_2025_11;"             # 确认后删除
```

## 6. `_default` 的约定：永远 0 行

```yaml
inventory_partition_default_rows   0   # 0 = 干净；1 = 有人写过它
```

这条约定让 `_default` 从"兜底"退化成"报警器"：它**只在 janitor 失效时才会有数据**。
一旦出现 1，日志同时打 ERROR：

```
{"level":"ERROR","msg":"partition default holds rows: janitor was disabled too long, manual migration required", ...}
```

处理方式（人工，因为要搬数据）：

```sql
-- 1. 先补建缺失的月分区（janitor 每轮会自己试，也可以手工建）
-- 2. 把 default 里的行搬到归属分区
WITH moved AS (
  DELETE FROM inventory_deduction_detail_default RETURNING *
)
INSERT INTO inventory_deduction_detail SELECT * FROM moved;
-- 3. 判定：应该影响 0 行
SELECT count(*) FROM inventory_deduction_detail_default;
```

> 注意第 2 步的方向：`DELETE ... RETURNING` 到父表，路由由 `created_at` 决定，
> 这样不用手工区分每一行该去哪个分区。

## 7. 观测

| 指标 | 含义 |
| --- | --- |
| `inventory_partition_month_count` | 当前月分区数量（不含 default） |
| `inventory_partition_default_rows` | 0/1，default 是否干净 |
| `inventory_partition_ddl_total{action,result}` | DDL 次数：`create`/`detach` × `ok`/`error` |

日志每轮一条 `partition janitor done`，带 `existing / created / detached / default_hit / elapsed_ms`；
有 `created` 时附 `created_names`。`create` 失败不当成致命错误，逐条打
`partition ddl issue` 并等下一轮——失败原因通常是 `lock_timeout`（写入太忙）或
default 占位（需要人工搬数据），都不该让进程退出。

## 8. 实测

2026-12-31 在本机（服务 + PG + Redis 同机，`rate_limit: 100000`，传输层与业务超时均 1s）验证：

| 场景 | 结果 |
| --- | --- |
| 首次启动（已有 `_2026_12`、`_2027_01`） | 补出 `_2027_02`、`_2027_03`，142ms，边界连续且保持 `+08` |
| 重复启动 | `created: 0`，幂等 |
| **压测中重建分区**（50 并发，先手工 detach+drop `_2027_08`，让 janitor 在 1400 QPS 下重建成） | DDL 45ms 完成，35376 请求 **0 失败**，p50 34ms / p99 57ms，与无 DDL 基线一致 |
| 集成测试 | 9 项：边界解析、接续、幂等、default 告警、DETACH、单实例互斥、边界路由无空洞 |
| HTTP 契约冒烟 | 52 passed / 0 failed |

## 9. 测试怎么跑

单元测试（无需外部依赖）：

```bash
go test -tags http2legacy ./internal/maintenance/
```

集成测试跑真库（每个用例独占一个 schema，结束即 drop）：

```bash
# 库里有 inventory_deduction_detail 的父表结构即可，不需要业务数据
INVENTORY_TEST_DSN="postgresql://postgres@/inventory_test?host=/tmp/invpg" \
  go test -tags http2legacy ./internal/maintenance/ -v
```

未设置 `INVENTORY_TEST_DSN` 时集成用例自动 skip，`make test` 因此可以在无库环境（CI 单元层）跑。

## 10. 不做什么

- **不建 `_default`**：它是 schema 的一部分，janitor 只检查不创建——静默建一个空 default
  会掩盖"有人手工删了安全阀"这件事。
- **不自动 DROP 分区**：不可回滚的删除不适合放进后台 loop。
- **不做"补齐历史空洞"**：如果 `_default` 有数据，janitor 会一直报警但不会自动搬行；
  搬行涉及事务大小与锁，必须人工控制。
- **不做桶扩容**：那是另一件事（见 README Roadmap），触发条件是业务负载而非时间，不应混进同一个 loop。
