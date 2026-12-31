# 压测套件（cmd/loadtest）

一个命令、两个子命令，共用一套备料与统计口径：

| 子命令 | 关心什么 | 典型用法 |
| --- | --- | --- |
| `load` | **能打多快**：QPS、延迟分位、失败 reason 分布 | `loadtest load --concurrency 200 --duration 30s` |
| `soak` | **打久了还稳不稳**：内存/goroutine/在途漂移、错误率随时间 | `loadtest soak --concurrency 100 --duration 30m` |

为什么拆成两个子命令：它们要填的参数、要看的指标根本不是一回事。`load` 是并发/时长/分位；
`soak` 是采样间隔、服务端 `/metrics`、泄漏判定。混在一个 flag 列表里，用户永远不知道自己该填哪个。

```bash
make load CONCURRENCY=200 DURATION=30s        # 短时高并发
make load-http CONCURRENCY=64 QPS=3000        # HTTP + 全局限速
make load-csv CONCURRENCY=100 DURATION=60s    # 额外导出每秒时序到 bin/load.csv
make soak CONCURRENCY=100 DURATION=30m        # 长稳

go build -tags http2legacy -o bin/loadtest ./cmd/loadtest
bin/loadtest load --concurrency 200 --duration 30s
bin/loadtest soak --concurrency 100 --duration 30m --interval 30s --fail-on-leak
```

## 共享参数（root PersistentFlags）

| 参数 | 默认 | 说明 |
| --- | --- | --- |
| `--proto` | grpc | `grpc` 或 `http` |
| `--addr` | 按协议 | grpc `127.0.0.1:9000` / http `127.0.0.1:8000` |
| `--tenant` `--warehouse` `--sku` | 77 / 1 / 0 | sku=0 时自动生成，**每次压测换一个**（复用旧 sku 会被历史 `lq` 拖住） |
| `--qty` | 1 | 每笔扣减数量 |
| `--sq` | 10000000 | 备料写入的总可售 |
| `--lock` / `--no-lock` | 2000000 / false | 是否先划拨额度打分桶路径；`--no-lock` 对比纯 DB 路径 |
| `--buckets` | 10 | 划拨时切几个桶 |
| `--timeout` | 3s | 客户端单请求超时（**服务端另有自己的超时**，见下文） |
| `--progress` | 5s | 进度打印间隔；0 = 不打 |
| `--csv` | 空 | 时序导出路径 |
| `--settle-wait` | 2s | 收尾等异步明细落账的时间（取基线前、收尾对账前各等一次） |

## load 专属参数

| 参数 | 默认 | 说明 |
| --- | --- | --- |
| `--concurrency` | 50 | **并发量**（同时在途请求数），压测的核心旋钮 |
| `--duration` | 10s | 按时长跑 |
| `--total` | 0 | 按总请求数跑（>0 时忽略 `--duration`） |
| `--qps` | 0 | 全局限速；0 = 尽最大努力打 |
| `--warmup` | 2s | 预热，不计入统计 |
| `--max-error-rate` | 1.0 | 超过则以退出码 2 结束（放进 CI 当门禁） |

输出：

```
并发 200  请求 11144  耗时 8.001s  QPS 1393  成功 11144  失败 0 (0.00%)
延迟  mean 142.16ms  p50 141.66ms  p90 152.71ms  p99 159.75ms  p999 166.85ms  max 173.34ms
```

- **QPS ≈ 并发 / 延迟**（Little 定律）。并发从 50 加到 200，QPS 不动、延迟按比例涨 → 服务已饱和，
  瓶颈不在并发度。上例 200/0.142 ≈ 1409，与实测 1393 吻合。
- **p50 贴 p99**：延迟分布很集中，通常是"被同一条队列/同一把锁串起来"的特征。
- **看 reason 分布，不看错误率**：30% 的 `INSUFFICIENT_STOCK` 是正常业务结果，30% 的 `INTERNAL` 才是事故。

## soak 专属参数

| 参数 | 默认 | 说明 |
| --- | --- | --- |
| `--concurrency` | 100 | 并发量 |
| `--duration` | 30m | 长稳时长（**至少 5×`--interval`**，否则采不到趋势） |
| `--interval` | 30s | 采样与打印间隔 |
| `--metrics` | `http://127.0.0.1:6060/metrics` | 服务端诊断端口；空 = 不采服务端指标 |
| `--fail-on-leak` | false | 判定疑似泄漏时以退出码 3 结束 |
| `--max-error-rate` | 0.01 | 错误率阈值，超过退出码 2 |

> 诊断端口全工程只有 **6060** 一个值：本地 `configs/config.yaml` 绑 `127.0.0.1:6060`，
> 容器 `configs/config.docker.yaml` 绑 `0.0.0.0:6060` 再由 compose 映射到宿主 `127.0.0.1:6060`。
> 采不到不影响压测，只会打印一次警告，表里显示 `-`。

输出（每 `--interval` 一行）：

```
elapsed        qps    err%  inflight  goroutines    rss_mb   heap_mb
10s           1400    0.00        28         104      49.2      13.6
20s           1359    0.00        30         106      49.8      14.8
1m00s         1393    0.00        30         111      49.8      18.3

== soak 摘要 ==
并发 30  时长 1m10s  请求 97520  QPS 1393  成功 97520  失败 0 (0.000%)
延迟  mean 21.53ms  p50 20.59ms（每秒中位）  p99 26.83ms（每秒中位）  最差秒 p99 233.69ms
泄漏判定: 未发现（goroutines 104 → 108, RSS 49.8MB → 49.8MB）
```

**泄漏判定**用"前 5 个样本 vs 后 5 个样本的中位数"，不是首尾单点：

- 首尾单点相减对 GC 抖动与流量尖峰太敏感，几乎每次都误报；
- 中位数对偶发尖峰不敏感，又能抓住"单调爬升"这种真正的泄漏特征；
- 判据：goroutine 涨 30% 以上且绝对涨超 10 个，或 RSS 涨 30% 以上且涨超 16MB。

`inflight` 是判断"有没有堆积"的关键列：并发不变而 inflight 从 30 慢慢爬到 90，说明处理侧在退化
（连接池耗尽、锁等待变长），比延迟数字更早报警。

## 它自动做的几件事（少踩坑）

1. **每次换新 sku**：`AddInventory` 按业务键幂等，复用旧行会被历史 `lq` 干扰。
2. **先备料**：建库存 → 按 `--buckets` 划拨额度，打出 `lock_order_id` 与桶容量。
3. **预热**：让连接池、Redis 脚本缓存、PG 执行计划进稳态，否则第一批请求会把 p99 拉成"建连时间"。
4. **唯一幂等键**：`order_no` 与 `x-request-no` 都按 `runID+seq` 派生，既唯一又不会复跑时撞历史键。
5. **按 reason 分类**：直接读 kratos 错误目录里的 reason（HTTP 侧从错误体解析），
   所以 `INSUFFICIENT_STOCK` / `RATE_LIMITED` / `BUCKET_CLOSED` 分得清。
6. **关窗口的尾巴不算账**：窗口结束时在途请求会拿到 `canceled` / `504`，这些既不记成功也不记失败，
   否则 soak 的错误率会凭空多出 0.1%。
7. **收尾对账**：`--settle-wait`（默认 2s）等异步明细落账后，走**运维面** `ReconcileInventory`
   读全量四个量，把"本轮 `wq` 增量"与"成功扣减笔数"摆在一起。用增量而不是绝对值，因为备料会复用同一个库存行，
   绝对值里含历史轮次；不一致时会打出差额——差额通常意味着"服务端写成功但客户端超时"（`504`/`499`）。
   注意 `Deduct` 请求的 deadline **不继承压测窗口**（`context.WithoutCancel` + 自己的超时），
   否则窗口收尾最后一刻发出的请求会带着"即将到期的 deadline"到达服务端，服务端立刻回 `504`，
   客户端又当真实失败统计，凭空多出几百条 504。

## 压测前必看的两件事

1. **用压测专用配置起服务**，不要用默认 `configs/config.yaml`。默认值全部是"保护阈值"，不是容量：

   | 配置项 | 默认值 | 压测用 | 不改会怎样 |
   | --- | --- | --- | --- |
   | `app.rate_limit` | 200 | 100000 | 你测的是限流器，不是服务：`RATE_LIMITED` 占 95%+ |
   | `server.http.timeout` | 0.03s | 1s | 漏过限流的请求撞 30ms 预算 → `INTERNAL`（cause `context deadline exceeded`） |
   | `server.grpc.timeout` | 0.03s | 1s | 同上 |
   | `app.request_timeout` | 0.03s | 1s | 同上（中间件预算） |

   压测配置已经备好：`configs/config.bench.yaml`。

   ```bash
   make run-bench    # 起服务，等价的完整命令见下
   make load         # 另开一个终端压测
   ```

   **注意 `-conf` 要指到文件，不要指目录**。kratos 的 `file.NewSource` 遇到目录会把这个目录下
   所有非隐藏文件都读进来按文件名顺序合并（`config.bench.yaml` → `config.docker.yaml` → `config.yaml`），
   于是后加载的 `config.yaml` 会把压测值盖回去。正确写法：

   ```bash
   go run -tags http2legacy ./cmd/inventory-service -conf configs/config.bench.yaml
   ```

2. **PG/Redis 与压测机不要抢同一块盘**。同机压测时 PG 的 checkpoint 抖动会直接反映成 QPS 台阶；
   看 `--csv` 时序，如果周期性掉坑，先看 `pg_stat_bgwriter.checkpoint_write_time`。

### 打容器里的服务（`make up` 之后 `make load`）

容器编排用的 `configs/config.docker.yaml` 已经是压测口径（`rate_limit: 100000`、三处超时 1s），
所以 `make up` 起来之后可以直接压，不需要额外配置。

压测工具会先做一次**就绪探活**：容器刚起时端口通了不代表 handler 能处理请求（`grpc.NewClient` 是懒连接，
第一次调用会吃满 5s 超时）。默认最多等 60s，用 `--ready-timeout` 调整：

```bash
bin/loadtest load --concurrency 50 --duration 15s --ready-timeout 120s
```

探活失败时会直接把原因打出来（不再只是 `exit status 1`），例如：

```
等待服务就绪（最多 1m0s）...
错误: 等待服务就绪超时（1m0s）：rpc error: code = Unavailable ... connection refused
提示: 容器刚起时端口通了不代表 handler 已就绪；也可用 curl -s 127.0.0.1:6060/livez 自查
```

看到这个就读 `make logs | grep "config loaded"`：容器连错库（例如日志里 DSN 是宿主的 `/tmp/invpg`）
会在启动时 panic 然后被 `restart: unless-stopped` 反复拉起，从外面看就是"端口一直连不上"。

## 读报告：数字背后的原因会自己打印出来

报告末尾的 `提示:` 行不是装饰，它把最常见的两类误读直接点出来：

- `RATE_LIMITED` ≥ 1% → 服务端限流在保护，提示改用 bench 配置
- `INTERNAL` ≥ 0.5% → 提示去看失败样本的 `err cause`，区分"超时预算太紧"和"提交结果未知"

### 同一台机器、同一份代码、只换配置的两组数字

| 起服务的配置 | 并发/时长 | QPS | 失败率 | reason 分布 | p50 / p99 |
| --- | --- | --- | --- | --- | --- |
| `config.yaml`（rate_limit 200、30ms） | 50 / 15s | 3252 | 95.76% | RATE_LIMITED 45797、INTERNAL 912、OK 2067 | 4.83ms / 211.97ms |
| `config.bench.yaml`（100000、1s） | 50 / 15s | 1370 | **0.00%** | OK 20556 | 35.06ms / 78.14ms |

两行的 QPS 差 2.4 倍，方向是反的，这恰好说明**限流器拒绝一个请求比服务处理一个请求便宜得多**：
高错误率那一行里 3252 QPS 绝大部分是"被拒绝"的吞吐，成功只有 2067 笔/15s ≈ 138 笔/秒。
真实容量看第二行——1370 QPS、零失败，且 `wq` 与成功扣减笔数对账相等。

## 一个实测例子：`--no-lock` 打 DB 路径会撞上服务端超时

```bash
bin/loadtest load --concurrency 100 --total 500 --no-lock   # server timeout 0.2s
# → 成功 282，失败 218，reason 全是 INTERNAL，err cause = "timeout: context deadline exceeded"

bin/loadtest load --concurrency 100 --total 500 --no-lock   # server timeout 改成 1s 后
# → 成功 500，失败 0，p50 114ms / p99 260ms
```

原因不是账务问题（两种情况下 `wq` 都等于成功扣减笔数，对账都平），而是 **server 侧超时只有 0.2s**：
分桶路径 p50 只有几毫秒，0.2s 绰绰有余；DB 路径 100 并发时 p50 已经 100~190ms，直接被判超时。

所以：打分桶路径用 0.2s 没问题；打 DB 路径对比时，把服务端超时调到 1s 以上，否则你测到的是
"超时策略"而不是"容量"。客户端 `--timeout` 只影响压测工具自己的等待，改它不会让服务端不超时。

## 与 /metrics 对账

`--csv` 的 `count` 是客户端视角的完成数，Prometheus 的

```promql
sum(rate(inventory_server_handled_total{kind="grpc",operation="/inventory.v1.Inventory/Deduct"}[1m]))
```

是服务端视角。两者相差一个"在途数量"（几十到几百）属正常；差出一个数量级说明有请求没被统计到。
