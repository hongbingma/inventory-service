# ADR-0002 sqlc 的覆盖边界

状态：已采纳

## 决定

- 所有读查询、所有**单语句**写操作，一律由 sqlc 生成（`internal/data/db/`）。
- 唯一例外：批量落账的 3 条多列 `unnest` 语句，手写在 `internal/data/batch.go`。

## 为什么批量语句要例外

sqlc 的 postgres 解析器只支持单参数 `unnest`。写成

```sql
insert into inventory_deduction_detail (...)
select ... from unnest($1::bigint[], $2::bigint[], $3::bigint[]) as t(a, b, c)
```

会报 `function unnest(unknown, ...) does not exist`，生成失败。

替代方案是把批量拆成 N 条单行 insert —— 但那正是 v1 已经验证过的坑：
"攒批"后仍要 N 次往返，批量窗口只是把延迟叠起来，吞吐没涨。
所以保留 3 条手写语句，代价是这 3 条需要人工维护参数顺序。

## 边界约定

| 类型 | 归属 | 允许改 |
|---|---|---|
| 单行读/写 | sqlc 生成 | 只改 `sqlc/queries/*.sql` 后 `make sqlc` |
| 批量多列落账 | 手写 `batch.go` | 直接改，需同步跑 `make test-http` |
| 分桶 Lua | `internal/data/bucket/*.lua` | 直接改，需同步跑集成冒烟 |

## 已知副作用

sqlc 会给**复用同一参数**的语句按首个匹配列命名参数。例如
`sq = sq - $2 ... where sq - lq >= $2` 生成的字段叫 `Sq` 而不是 `Quantity`，
调用点会莫名其妙。统一改为 `sqlc.arg(quantity)` 显式命名后稳定。
