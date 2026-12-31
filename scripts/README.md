# 脚本

这里只放**生成/校验类**脚本：它们要么产出提交进仓库的文件，要么在 CI 里守着"文档没漂"。
一次性运维动作（发布、覆盖历史、删分支）不做成脚本留在仓库里 —— 凭据容易随脚本一起被 copy-paste，
而这类操作本来也不该让任何人照着一份过期脚本重跑（v0.0.1 那次 `push-v0.0.1.sh` 已删除）。

## 清单一览

| 脚本 | 方向 | 被谁调用 | 守什么 |
| --- | --- | --- | --- |
| [gen_error_doc.py](gen_error_doc.py) | proto → 文档 | `make errors`、`make check` | `docs/errors.md` 整篇、`openapi.json` 的 `ErrorReason` 与每个操作的"可能错误码" |
| [check_openapi.py](check_openapi.py) | 文档 ↔ proto 反向校验 | `make openapi-check`、`make check` | 路由集合、`requestBody`/响应指向的 schema、字段集合是否与 proto 一致 |

两个脚本都是**只用标准库**（`json` / `re` / `pathlib`），跑起来不需要 pip：
CI 与本地环境一致，不会出现"CI 里少装一个包"的偶发失败。

## gen_error_doc.py

真源是 `api/inventory/v1/errors.proto`：状态码来自注解 `[(errors.code) = N]`，不是注释文本；
接口归属由注释第三列 + `inventory.proto` 的 `google.api.http` 做 join。

**它整篇重写 `docs/errors.md`**。所以：

- 不要手改 `docs/errors.md`，改了会在下一次 `make errors` 丢失；
- 需要在文档里加的"人话正文"（FAQ、metadata 约定、三条纪律）**必须改这个脚本里的模板列表**，
  这是 v0.0.3 掉过一坑后的固定做法。

## check_openapi.py

`docs/openapi.json` 是**手写文档**（刻意不接 Gnostic 那类生成器：它们会把人工补的错误码表和语义说明冲掉，
而那些恰恰是这份文档最值钱的部分）。手写就一定会漂，所以用反向校验代替生成：

1. RPC ↔ path/verb 一一对应；
2. 每个 path 的 `requestBody` / 200 响应指向的 schema 就是该 RPC 的 `Request` / `Reply`；
3. schema 属性集合 == proto 消息字段集合（改名、增删字段都会被抓到）。

GET 的 RPC 没有 body，脚本改为校验"每个请求字段都出现在 path/query 参数里"。

它复用 `gen_error_doc.py` 的解析逻辑的思路（正则按平衡括号切 message/rpc 块），
但不共享代码 —— 两个脚本加起来 400 行，耦合起来反而更难读。

## 加新脚本的约定

- 能进 `make check` 就进：CI 只跑一条命令，漏挂等于没写。
- 只读校验的脚本要能在**没网、没起服务、没连库**的情况下跑完（当前两个都满足）。
- 脚本失败要打印**具体哪一条**不一致，不要只 `exit 1`：报错信息就是它唯一的产出。
- 不要往仓库里放带凭据的一次性脚本；发布流程写在 README/Release 里，凭据走环境变量。
