# ADR-0020：列表分页用 keyset（按 plan_id），不用 offset、不用 next_run_at

- 状态：已采纳（v0.0.18）
- 日期：2027-01-02
- 相关：[ADR-0019](0019-http-resource-shape.md)（HTTP 形状）、[ADR-0011](0011-settle-loop-tuning.md)（调度器认领）

## 症状

`GET /api/v1/auto-lock-plans` 原来只有 `limit`，第 2 页没法取。要加分页时第一反应是 `offset` + `order by next_run_at`，两个都错：

1. **`next_run_at` 不是稳定排序键**：调度器认领一条计划时，同一条语句里就把 `next_run_at` 直接前移到下一次（`ClaimDuePlans`）。翻页期间这一列一直在变 → 行会在页之间跳来跳去，出现"翻了两页漏了一条"或"同一条看两次"。
2. **`next_run_at` 不唯一**：同一秒到点的多条计划在 `order by next_run_at` 下顺序不确定，PGC 的 `limit/offset` 本身也不保证跨查询稳定。

`offset` 还额外贵：`offset 10000` 要扫过前 10000 行。

## 决定

- 排序键 = `plan_id` 升序（= 创建序，identity 单调）。`plan_id` 唯一且一旦写入不变，是天然的游标。
- 协议：`page_size`（0 → 默认 100，上限 500）、`page_token`（空 = 首页）、`next_page_token`（空 = 到底）。
- **`limit` 同号改名 `page_size`**（都是字段 1）：老的二进制客户端发 10 会被当成 `page_size=10`，wire 兼容。HTTP 参数名直接换成 `page_size`，`?limit=` 不报错但被忽略、回落默认 100——有意不保留两个页大小字段（两个字段 = 第二处真相）。
- SQL 变成 `where plan_id > $1 order by plan_id limit $2`。`after=0` 天然表示首页（identity 从 1 起），不需要 `($1 = 0 or plan_id > $1)` 这种写法。
- 不新建索引：`plan_id` 是主键，`where plan_id > $1 order by plan_id` 就是主键区间扫描。原有的 `ix_plan_due (next_run_at) where enabled` 只服务调度器认领，与本分页无关。
- 探测"还有没有下一页"用**多取一条**（要 `page_size+1`，吐 `page_size`），比多跑一次 `count(*)` 便宜，也不会因并发插入给出空页。

## token：契约 opaque，实现是十进制 plan_id

不做 base64（不像某些 API 那样 `base64("{id}")`）：

- 它只是个 id，不是凭据，明文让日志/工单里能直接看懂"从 42 之后继续"；
- 明文才能用 proto 正则表达形状：`^[1-9][0-9]{0,18}$`，非法 token 直接落 **VALIDATOR(400)**（ADR-0010 的"形状归 proto"），不值当为它读库、也不会污染 `INVALID_ARGUMENT` 的统计口径。

边界：19 位仍可能超 `int64`，这一种形状合法、语义越界，落在 biz 兜底 → `INVALID_ARGUMENT` + `metadata.hint=page_token`。也就是**同一个 token 字段有两种拒绝原因，判据仍然是"形状 vs 要算才知道"**。

`page_token` 的注解写法（本版 `validate.proto`）：

```proto
string page_token = 2 [(buf.validate.field) = {
  ignore: IGNORE_IF_ZERO_VALUE
  string: {pattern: "^[1-9][0-9]{0,18}$"}
}];
```

`ignore` 必须显式写：proto3 的 `string` 不 track presence，默认的 `IGNORE_UNSPECIFIED` 只对"track presence 且未设置"生效——不写这行，空串也要去匹配 pattern，"不传 token 反而 400"。生成物里表现为 `anyOf: [{pattern}, {const: ""}]`。

## 分层

```
service  parse/format token（opaque 串是对外表示）
biz      ListPlans(ctx, after int64, pageSize int32) ([]LockPlan, nextPlanID int64, error)
data     ListPlans(ctx, after int64, limit int32) → where plan_id > $1 order by plan_id limit $2
```

biz 返回的是"从哪条之后继续"（id），不是 token 字符串——业务层不该知道对外怎么编码。同时删掉 `data` 里 `if limit <= 0 || limit > 500 { limit = 100 }` 的上界兜底：上界已经在 proto 注解里，两处写同一个上界就是两处真相，改一处忘一处时两边会打架。

## 代价

"看即将执行的计划"不再由服务端排序。计划表本来是一个 inventory 一条（量级几十~几百），返回一页让调用方自己排完全够用；真需要"按下次执行时间"的视图，应该另开一个专用端点（按 `next_run_at` 排序、快照语义），而不是让主列表在两种排序间切换。
