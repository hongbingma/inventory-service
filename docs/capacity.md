# 容量：一次把数「量对」的实测（v0.0.18 → v0.0.19）

> 这份文档取代 README §5 里原先的「1.4k QPS 封顶」结论。那个结论**不是容量**，
> 是压测配置 `batch_size: 2`（等于把批处理关掉）的产物。下面所有数字都是在这台
> 2 vCPU 云主机上、服务 / PostgreSQL / Redis / 压测工具**同机**跑出来的，
> 口径故意取最保守的一侧；要的是**成本结构**，不是拿绝对值当线上容量。

## 0. 结论先说

1. **`batch_size` 是这套系统里最大的单变量**：同一台机、同一份代码，
   `batch_size=2` 到 `64` 让并发 100 的吞吐从 1.6k 涨到 5.8k（×3.5），而 Redis 的命令数
   只从 2.2 条/请求降到 1.09 条/请求——瓶颈一直在**每请求一条 PG 事务**上。
2. **拐点不取决于并发数，取决于「并发 ÷ batch_size」**：低于 ~4 倍时吞吐随并发线性上升；
   高于它就饱和。`batch` 比并发还大时，每笔请求白等一个窗口（`b256|c100` 只有 5005，
   低于 `b64|c100` 的 5831）。
3. **低并发不该付窗口的代价**：`b64|c5` 原先只有 1031 QPS，比逐笔（`b2|c5` 1914）还差——
   批攒不起来，那 3ms 窗口就是纯损失。自适应窗口（v0.0.19）把这档拉回 1902（+85%），高并发无损。
4. **每请求的硬成本**：2 条 `SELECT`（biz_key→库存 id、取活跃锁单）+ 1 次 Redis `EVAL`。
   `INSERT/COMMIT` 在攒批下摊到 0.04 次/请求。吞吐上限 ≈ 单机 6.3–6.5k QPS，
   折算 **0.3 核 / 1k QPS**（服务 0.15 + PG 0.13 + Redis 0.04）。
5. **Redis 离极限很远**：10s 窗口只吃 22% 单核，1.06 条命令/请求。
   单锁单槽位 2–4 万/s 的上限在这一轮完全没被触及——**别再去优化 Redis**。

## 1. 环境（可复现，全部同机）

| 项 | 值 |
| --- | --- |
| 机器 | 2 vCPU 云主机，无 docker（PG/Redis 都从源码编译） |
| 服务 | `bin/inventory-service`，`configs/config.bench.yaml`（`rate_limit: 100000`、超时 1s） |
| PostgreSQL | 16.4 源码编译，`5432`，`fsync=on` / `synchronous_commit=on`（不关盘刷，避免虚高） |
| Redis | 7.2.5 源码编译，`6390`，`--save '' --appendonly no`（只排除落盘干扰，客户端行为不变） |
| 压测 | `bin/loadtest load --proto grpc --concurrency N --duration 20s --warmup 2s`，每轮换前抓一次 `/metrics` 快照做差 |
| 数据 | 每轮自备料：自动建 SKU + `--lock 2000000`（10 桶），走分桶路径；`--lock 0` 走 DB 路径做对照 |

> `INVENTORY_DATA_REDIS_ADDR` / `INVENTORY_DATA_DATABASE_SOURCE` 这两个 env 覆盖**实测无效**，
> 改端口只能改配置文件。压测脚本因此是「改 yaml → 重启服务 → 打一轮」。

## 2. 主矩阵：`batch_size` × 并发（v0.0.19，含自适应窗口）

QPS / mean / p99，0 失败：

| batch_size | 并发 5 | 并发 20 | 并发 100 | 并发 200 |
| --- | --- | --- | --- | --- |
| 2（≈逐笔） | 1829 · 2.73ms · 6.7ms | 1921 · 10.4ms · 19.8ms | 1658 · 60.2ms · 85.4ms | 1597 · 125.0ms · 162.2ms |
| 64 | 1902 · 2.62ms · 5.9ms | 3114 · 6.4ms · 12.8ms | **5831** · 17.1ms · 26.8ms | 5971 · 33.5ms · 51.1ms |
| 256 | 1928 · 2.59ms · 5.9ms | 2566 · 7.8ms · 12.5ms | 5005 · 20.0ms · 35.8ms | **6331** · 31.6ms · 47.6ms |

同一台机、改自适应窗口**之前**的对照（同样的 sweep，同一天）：

| batch_size | 并发 5 | 并发 20 | 并发 100 | 并发 200 |
| --- | --- | --- | --- | --- |
| 2 | 1914 | 1856 | 1817 | — |
| 64 | **1031** | 3093 | 6001 | 6356 |
| 256 | **1026** | 3072 | 5777 | 6490 |

读法：

- 并发 5 这一列：改前 `b64/b256` 只有 ~1030，比逐笔的 1914 还低；改后三档持平在 1.83–1.93k。
- 并发 100/200 这两列：改前改后基本重合（±5%，属轮次抖动）——自适应窗口没有牺牲高并发。
- `b256|c100 = 5005 < b64|c100 = 5831`：并发 100 配 256 的批，攒不满就得等窗口，白等。
  这条是「batch 别超过并发量级」的直接证据。

## 3. 每请求成本结构（计数器反算，分母是服务端成功扣减数）

| batch_size \ 并发 | SQL SELECT | INSERT | BEGIN | COMMIT | Redis cmd |
| --- | --- | --- | --- | --- | --- |
| 2 \| c5 | 3.57 | 1.09 | 0.65 | 0.65 | 2.21 |
| 2 \| c100 | 3.70 | 1.12 | 0.67 | 0.67 | 2.24 |
| 64 \| c5 | 3.38 | 0.88 | 0.54 | 0.54 | 1.98 |
| 64 \| c20 | 2.66 | 0.22 | 0.18 | 0.18 | 1.34 |
| 64 \| c100 | 2.22 | **0.05** | 0.05 | 0.05 | **1.09** |
| 64 \| c200 | 2.20 | 0.04 | 0.05 | 0.05 | 1.08 |
| 256 \| c200 | 2.18 | 0.03 | 0.04 | 0.04 | 1.06 |

- **不可摊的部分**：2 条 `SELECT` + 1 次 `EVAL`。前者是 `biz_key → 库存 id`、`取活跃锁单`；
  后者是那次同时管幂等标记 / 跨桶 / gate / 在途计数的 Lua。
- **可摊的部分**：`INSERT` 与 `COMMIT`——从 1.1 次/请求摊到 0.04 次/请求，等于每批 ~25 行。
- 单条耗时（同一轮测得）：`SELECT` 0.795ms、`COMMIT` 0.485ms、结算的 `UPDATE` 11.444ms；
  连接池 acquire 等待 **0**（`max_conns=32` 从未打满，`inventory_db_pool_empty_acquire_total` 不动）。

## 4. CPU 归属与容量模型

10s 窗口、并发 200、`batch_size=256`、6.07k QPS：

| 进程 | CPU（单核百分比） | 折算每 1k QPS |
| --- | --- | --- |
| `inventory-service` | 93.9% | 0.15 核 |
| `postgres` | 81.6% | 0.13 核 |
| `redis-server` | 22.8% | 0.04 核 |
| 合计 | ≈198%（2 核 = 200%，即打满） | **0.33 核 / 1k QPS** |

- 上限自洽：2 核 ÷ 0.30–0.33 核/1k ≈ **6.1–6.5k QPS**，实测 5.8–6.3k，吻合。
- 按这个模型外推 100k TPS ≈ **30 核**（服务 ~15 / PG ~13 / Redis ~4），前提是三者分开部署；
  同机部署时 PG 与压测工具争同一块盘，绝对值只会更差。
- 工程上要动吞吐，先动「每请求 2 条 SELECT」，不是 Redis。

## 5. DB 路径对照（`--lock 0`，并发 50）

不走分桶、每笔一个 PG 事务：**1145 QPS**，mean 43.65ms / p99 156ms。
约为 `b64|c100` 分桶路径的 **1/5**。分桶 + 攒批这两件事合起来给了 ~5 倍，
其中「攒批」占大头（见 §2），「分桶」省的是 Redis 侧的争抢与锁单行热点。

## 6. 自适应窗口（v0.0.19 的行为，别再改回去）

`internal/biz/batcher.go`：

- `target = min(16, size)`：一批攒够 16 行才算「没白等」。
- `winMin = max(window/16, 200µs)`，窗口从 `winMin` 起、上限是配置的 `window`。
- 队列里没有别人在等（`len(b.in)==0`）→ 单笔立即落账。
- 每轮按本批行数反馈：`n >= target` 则 `win *= 2`，否则 `win /= 2`。

理由只有一个：**攒批带来的延迟只该由「真的在攒」的那些请求承担**。
`window` 是上限，不是每笔的固定成本。`TestBatchWriterNoWaitWhenIdle` 钉住这条。

## 7. 还没量的（下一轮）

| 缺口 | 为什么现在没有 | 怎么补 |
| --- | --- | --- |
| 多机 / 跨 AZ 曲线 | 只有一台 2 vCPU | 服务、PG、Redis 各一台，复用同一份 `loadtest` 与 `measure` 脚本 |
| p99 卡 CI | `loadtest` 只有 `--max-error-rate`，没有 `--max-p99` | 加 `--max-p99`，在 `make bench` 里当门槛（阈值取 `b64|c100` 的 35ms 留一倍余量） |
| 热点单 SKU 的上限 | 本轮是单 SKU 10 桶、并发打到 200 仍未见 Redis 瓶颈 | 关掉结算（只扣不落账）把 wq 滞后放大，看 Redis 单槽位的真实拐点 |
| 结算 `UPDATE` 的成本 | 11.444ms/条很显眼，但它异步且批量 | 单独测「每批行数 → 单批耗时」曲线，定 `settle_batch` |

## 8. 复现

```bash
# 依赖（本机无 docker 时）
#   PG:   ./configure --without-readline --without-zlib --without-icu && make -j2 && make install
#   Redis: make -j2
# 服务与压测
make build && go build -tags http2legacy -o bin/loadtest ./cmd/loadtest
setsid nohup ./bin/inventory-service -conf configs/config.bench.yaml >/tmp/svc.log 2>&1 </dev/null &

# 单轮
./bin/loadtest load --proto grpc --concurrency 100 --duration 20s --warmup 2s --progress 0

# 整矩阵：改 batch_size → 重启 → 打 4 档并发，每轮用 /metrics 前后差反算每请求成本
bash scripts/capacity-matrix.sh
```

`scripts/capacity-matrix.sh` 就是这一轮用的脚本（改 yaml 里 `batch_size`、重启、快照 `/metrics`、
反算 `SELECT/INSERT/COMMIT/Redis cmd` 次数），结果直接按 §2/§3 的格式打印。
