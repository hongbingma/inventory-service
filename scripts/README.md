# 脚本

这里只放**生成/校验类**脚本：它们要么产出提交进仓库的文件，要么在 CI 里守着"文档没漂"。
一次性运维动作（发布、覆盖历史、删分支）不做成脚本留在仓库里 —— 凭据容易随脚本一起被 copy-paste，
而这类操作本来也不该让任何人照着一份过期脚本重跑（v0.0.1 那次 `push-v0.0.1.sh` 已删除）。

## 清单一览

| 脚本 | 方向 | 被谁调用 | 守什么 |
| --- | --- | --- | --- |
| [gen_error_doc.py](gen_error_doc.py) | proto → 文档 | `make errors`、`make check` | `docs/errors.md` 整篇；`openapi.json` 的 `ErrorReason` 短名、每个操作的"可能错误码"、info 里的错误语义表 |

只剩一个脚本，**只用标准库**（`json` / `re` / `pathlib`），跑起来不需要 pip：
CI 与本地环境一致，不会出现"CI 里少装一个包"的偶发失败。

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
inventory.proto + errors.proto ──protoc-gen-openapiv2──▶ docs/openapi.json（路由/schema/描述/错误响应）
errors.proto ──gen_error_doc.py──▶ docs/errors.md（整篇）
             └──▶ 回填 openapi.json：ErrorReason 短名归一、每个操作追加"### 可能错误码"、info 追加错误语义表
```

脚本只做生成器**读不到**的三件事：

1. `ErrorReason` 的枚举值在 proto 里必须带 `ERROR_REASON_` 前缀（protobuf 枚举同 package 共享作用域），
   而线上发出的 `reason` 是短名 —— 归一，否则文档里的枚举值对不上真实 JSON；
2. 每个操作的"### 可能错误码"来自 `errors.proto` 三列注释的第三列，生成器不认这种约定；
3. `info.description` 里的错误语义表，同样按 `(errors.code)` 注解现算。

其余一切都由 proto 注解决定。改描述就去改 proto 里 rpc 上方的注释，不要改 JSON。

## 加新脚本的约定

- 能进 `make check` 就进：CI 只跑一条命令，漏挂等于没写。
- 只读校验的脚本要能在**没网、没起服务、没连库**的情况下跑完（当前脚本满足）。
- 脚本失败要打印**具体哪一条**不一致，不要只 `exit 1`：报错信息就是它唯一的产出。
- 不要往仓库里放带凭据的一次性脚本；发布流程写在 README/Release 里，凭据走环境变量。
