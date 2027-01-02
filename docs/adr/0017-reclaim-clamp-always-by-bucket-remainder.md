# ADR-0017：回收的归还量永远以桶余为上限，不看在途计数

- 状态：已采纳（v0.0.13）
- 日期：2027-01-02
- 相关：[ADR-0014](0014-topup-inplace-credit.md)（就地补量）、[ADR-0015](0015-inflight-drain-instead-of-quiet-period.md)（在途计数取代静默期）、[ADR-0016](0016-multi-replica-intent-lock-and-settle-nudge.md)

## 症状

做"PG 主从切换"演练（v0.0.13）时抓到的：主库 `-m fast` 停机，7 笔"桶已扣、明细未落"的请求随连接一起消失；等服务恢复、桶卖空之后回收锁单，返回

```
{"settled_quantity":"55291","released_quantity":"7","remaining_lq":"0"}
```

而当时桶余是 **0**。归还的这 7 件从来没有卖出去过吗？不，它们是已经被扣掉的——只是明细没落账。归还等于把它们写回可售区：**超卖 7 件，且客户已经拿到成功回执**。

## 原因

钳制写在 `if !drained` 里：

```go
if !drained && u.buckets != nil {
    remaining, _ := u.buckets.Remaining(...)
    if remaining < released { released = remaining }
}
```

`drained` 来自 Redis 的在途计数 `:if`（ADR-0015）。**这个计数是有 TTL 的**（`inflight_ttl`，默认 30s）：进程死在"桶已扣、明细未落"之间之后，只要过了 TTL，键自己就没了，`drainBuckets` 读到 0 就判"已经排空"——于是钳制被跳过，`lock - settled` 原样退回。

换句话说：**用来兜底的证据自己有寿命**。TTL 一过，"漂移自愈"就变成了"额度复活"。

## 决定

1. **归还量永远以桶余为上限**，与 `drained` 无关。桶余是"还没卖出去"的唯一事实来源；排空判据只回答"现在能不能收"，不回答"能还多少"。
2. `Remaining` 拆出 `RemainingDetail`，多报一个"缺了几把键"：
   - 读失败 → 一件不还（`released = 0`），宁可少卖；
   - **全部**键缺失 → 视为 `key_ttl`（默认 7 天）到期、这段时间没有任何人卖过它们 → 按账面 `lock - settled` 归还，并打一条 WARN（这条分支与"桶里确实是 0"读数一模一样、结论相反，必须单独留痕）；
   - 部分缺失 → 缺失按 0 计，偏保守。
3. `bucket_count = 0`（纯 DB 路径）不做钳制。

## 为什么不选另外两条路

- **把 `inflight_ttl` 调长**：再长的 TTL 也会过，判据依然依赖一个会消失的证据。真正的修复是"不要把它当唯一依据"。
- **崩溃后不回收、人工介入**：回收是自动 loop 在跑的，指望人工等于让自动路径永久失效。而且"少卖"本来就是这套设计接受的代价，不需要升级成事故。

## 代价

- 桶余读不出来时一件都不还：锁单会永远挂着一笔 `lq`，只能人工处理。这是有意选择的最坏情况。
- "全键缺失"分支依赖 `key_ttl`（7 天）远大于 `quiet_period`（10s）：只有在锁单确实长期无人触碰时才会走到它。

## 验证

| 场景 | 结果 |
| --- | --- |
| e2e：造 5 件"桶已扣未落"、删掉 `:if`（模拟 TTL 过期）、close、reclaim | `released=15`（桶余）、`lq=5`、可卖 15 —— 修复前是 `released=20`（超卖 5） |
| e2e：同一场景但 `:if` 仍在（ADR-0015 的老用例） | 仍然 `released=15`，行为不变 |
| 真 PG 主从切换 + 卖空后回收（HA 实例） | `released=806`（桶余 806 / 账面 811）、`lq=5`、可卖 806 |
| 冒烟（单机 / 3 主集群） | 各 176 项全绿 |

## 追加（v0.0.14）：同一把刀也砍到 `handoff` 上

`handoff` 是"把没卖出去的额度搬到一张**新单**"的动作，它抄了 reclaim 的自保，连缺陷一起抄了：

```go
if !drained && u.buckets != nil {   // ← 同一个洞：计数 TTL 过期后 drained=true
    remaining, _ := u.buckets.Remaining(...)
    if remaining < carry { carry = remaining }
}
```

后果比回收更重：回收最多把漏账的额度退回可售区，东西还在原位；交接是把漏账搬到新单上继续卖 ——
旧单被清、新单凭空多量，事后连"哪张单多了"都查不出来。实测（线上演练）：桶里只剩 15，
旧实现 `carried_quantity = 20`。

修法与 reclaim 完全一致（无条件按桶余钳制 + 三条分支 + `RemainingDetail`），另加一条只在 handoff 成立的约束：

**分桶计划必须按最终交接量派生**。旧实现用事务外的 `from.OpenCredit()` 算 `bucketPlan`，
而交接量要到事务里 settle 完、钳制完才定 —— 只要事务内又结算进来几笔，`caps` 的和就会大于
新单的 `lock_quantity`。多出来的额度卖出去，结算时撞 `lq` 不足（`ErrInvariant`），表现为
"卖成功了但记账失败"：少卖，且极难查。现在 `bucketPlan` 在事务内按最终 `carry` 派生，
所以新单的 `lock_quantity` 与桶余总量必然相等。

两条新 e2e（`TestHandoffClampsCarryAfterInflightCounterExpired`、`TestHandoffBucketsMatchLockQuantity`）
都已用旧代码反向验证过会红：

| 用例 | 旧代码 | 修复后 |
| --- | --- | --- |
| 计数过期后交接 | `carried=20`（搬走 5 件漏账） | `carried=15` |
| 桶余 == 新单 `lock_quantity` | 不等（caps 按 20 建） | 相等（15/15） |
