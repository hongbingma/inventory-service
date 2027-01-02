# 脚本

这里只放**生成/校验类**脚本：它们要么产出提交进仓库的文件，要么在 CI 里守着"文档没漂"。
一次性运维动作（发布、覆盖历史、删分支）不做成脚本留在仓库里 —— 凭据容易随脚本一起被 copy-paste，
而这类操作本来也不该让任何人照着一份过期脚本重跑（v0.0.1 那次 `push-v0.0.1.sh` 已删除）。

## 清单一览

| 脚本 | 方向 | 被谁调用 | 守什么 |
| --- | --- | --- | --- |
| [gen_error_doc.py](gen_error_doc.py) | proto → 文档 | `make errors`、`make check` | `docs/errors.md` 整篇；`openapi.json` 的 `ErrorReason` 短名、每个操作的"可能错误码"、info 里的错误语义表与 `info.version`、`default` 响应改指 `Error`、buf.validate 约束行归一 |
| [openapi3_parity.py](openapi3_parity.py) | 文档 × proto → 结论 | `make openapi3-parity`（在 `make check` 里）、选型对照 | 文档是否真是 3.1、路径集合与幂等头集合是否等于 proto、`Error` 是否可复用、4xx/5xx 是否全部 `$ref`、`int64` 是否保留 `format` |

还有一个**测量类**脚本，它不产出提交物、也不进 CI，但结论要能自己重跑出来：

| 脚本 | 干什么 | 被谁用 | 产出什么 |
| --- | --- | --- | --- |
| [capacity-matrix.sh](capacity-matrix.sh) | 改 `batch_size` → 重启服务 → 抓 `/metrics` 前后差 → 压一轮 | 手动（`BATCHES` / `CONCS` 可覆盖） | 每格的 `QPS / mean / p50 / p99` 与**每请求**的 `SELECT`、`INSERT`、`COMMIT`、Redis 命令次数、等连接时间；口径与读数见 [docs/capacity.md](../docs/capacity.md) |
| [bench-gate.sh](bench-gate.sh) | 跑 `batch=64` 与 `batch=2` 两轮，**判 QPS 比值**（默认 ≥ 1.5）+ 高档位错误率 0 与 `--max-p99` | `make bench-gate`（不挂在 `make check`：需要先起服务） | 一个通过/不通过的结论与退出码（1 环境问题 / 2 比值不达标 / 3 错误率或 p99 超阈）；抓的是"攒批失效"这类**机制**回归，机器换了不会假红 |
| [gen_dashboards.py](gen_dashboards.py) | 生成三张专项看板（扣减链路 / 锁单与结算 / 存储与依赖） | `make dashboards`；校验走 `make dashboards-check`（CI），加 `URL=http://127.0.0.1:6060/metrics` 可对活体核指标与 label | 三份 JSON 与一条"结构 + 指标名 + label + 与生成器一致"的结论。总览 `inventory.json` 是手写的，只做结构校验、不参与生成 |
| [_bench.sh](_bench.sh) | 上面两个脚本共用的动作（重启服务、等就绪、从报告里取 QPS/p99） | 被 source，不单独执行 | — |

它依赖一个**已经在跑的服务**（脚本只负责改配置重启）和 `bin/loadtest`，因此不进 `make check`：
先在压测配置下起服务（`make run-bench`）与 `make` 一起准备二进制，再跑它。

两个脚本都**只用标准库**（`json` / `re` / `pathlib`），跑起来不需要 pip：CI 与本地环境一致，
不会出现"CI 里少装一个包"的偶发失败。（`openapi3_parity.py` 只在**读 yaml 产物**——即跑选型对照
`--matrix` 读 gnostic 的 `openapi.yaml` 时——才需要 `pyyaml`；`make openapi3-parity` 读的是 json，用不到。）

> `check_openapi.py` 已在"openapi 迁到 proto 注解 + 生成器"那次改造里删除：
> 它做的是"手写文档 vs proto"的反向校验，而现在 `openapi.json` 本身就是生成物，
> 同一件事改由 `make openapi-check` 的"重新生成 + diff"承担，覆盖面反而更全
> （连描述文本、错误响应都一起守住了）。

## gen_error_doc.py

真源是 `api/inventory/v1/errors.proto`：状态码来自注解 `[(errors.code) = N]`，不是注释文本；
接口归属由注释第三列 + `inventory.proto` 的 `google.api.http` 做 join。

**它整篇重写 `docs/errors.md`**。所以：

- 不要手改 `docs/errors.md`，改了会在下一次 `make errors` 丢失；
- 需要在文档里加的"人话正文"（FAQ、metadata 约定、三条纪律）**必须改这个脚本里的模板列表**，
  这是 v0.0.3 掉过一坑后的固定做法。

## gen_error_doc.py 在生成链里的位置

```
inventory.proto + errors.proto ──protoc-gen-connect-openapi──▶ docs/openapi.json（3.1：路由/components/描述/错误响应）
errors.proto ──gen_error_doc.py──▶ docs/errors.md（整篇）
             └──▶ 回填 openapi.json：ErrorReason 短名归一、每个操作追加"### 可能错误码"、info 追加错误语义表
```

脚本只做生成器**做不到**的五件事（每件都有前置断言，生成器换行为就当场失败）：

1. `ErrorReason` 的枚举值在 proto 里必须带 `ERROR_REASON_` 前缀（protobuf 枚举同 package 共享作用域），
   而线上发出的 `reason` 是短名 —— 归一，否则文档里的枚举值对不上真实 JSON；
2. 每个操作的"### 可能错误码"来自 `errors.proto` 三列注释的第三列，生成器不认这种约定；
3. `info.description` 里的错误语义表，同样按 `(errors.code)` 注解现算；
4. `info.version` 取自仓库根的 `VERSION`（生成器只会写死 `1.0.0`；旧版写死在 proto 里，一路漂到 v0.0.16）；
5. 生成器给每个操作塞的 `default` 响应指向 `google.rpc.Status` —— 那不是我们的错误体，改成
   指向 `Uncaught` 组件（同样 `$ref: inventory.v1.Error`），并删掉随之无引用的 `google.rpc.Status` schema；
   顺带把 buf.validate 的约束行（`int64.gt = 0`）归一成"约束：> 0"。

其余一切都由 proto 注解决定。改描述就去改 proto 里 rpc 上方的注释，不要改 JSON。

## openapi3_parity.py

不是"谁更时髦"的对比表，而是**拿 proto 当基线**给文档打分：路径集合、幂等头集合都从
`inventory.proto` 的 `google.api.http` / `x-request-no` 现读，不拿任何产物当基线（否则"产物跟产物比"永远绿）。

两种用法：
- `python3 scripts/openapi3_parity.py docs/openapi.json --strict` —— 常驻守卫，挂在 `make check`；
- `python3 scripts/openapi3_parity.py --matrix gnostic=… connect=… official=…` —— 选型对照，留档用
  （见 [spike 报告](../docs/spike-openapi-v3.md)）。

## 加新脚本的约定

- 能进 `make check` 就进：CI 只跑一条命令，漏挂等于没写。
- 只读校验的脚本要能在**没网、没起服务、没连库**的情况下跑完（当前脚本满足）。
- 脚本失败要打印**具体哪一条**不一致，不要只 `exit 1`：报错信息就是它唯一的产出。
- 不要往仓库里放带凭据的一次性脚本；发布流程写在 README/Release 里，凭据走环境变量。
