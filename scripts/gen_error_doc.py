#!/usr/bin/env python3
"""从 api/inventory/v1/errors.proto 生成错误文档，并把它注入 openapi.json。

为什么需要一个脚本而不是手写文档：
错误码是契约的一部分，散落在 proto、Go 表、文档三处就会漂移。
这里把 proto 当唯一真源，Go 侧由 internal/pkg/errs 的测试守着，
文档由本脚本产出 —— 三者对不上时，先失败的是测试。

用法：python3 scripts/gen_error_doc.py
产物：docs/errors.md（新写）、docs/openapi.json（就地注入 ErrorReason 与操作描述）
"""
import json
import re
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
PROTO = ROOT / "api/inventory/v1/errors.proto"
DOC = ROOT / "docs/errors.md"
OPENAPI = ROOT / "docs/openapi.json"

# 正文格式：// <含义> | <动作> | <接口>
# 状态码不写在注释里：它来自 kratos 官方注解 [(errors.code) = N]，脚本直接读注解，
# 避免"注释说 412、注解写 409"这种双份真相。
LINE = re.compile(r"//\s*(.+?)\s*\|\s*(.+?)\s*\|\s*(.*)$")
ENUM = re.compile(r"ERROR_REASON_[A-Z0-9_]+\s*=\s*(\d+)(?:\s*\[\s*\(errors\.code\)\s*=\s*(\d+)\s*\])?")

REASON_PREFIX = "ERROR_REASON_"

# 从 inventory.proto 的 google.api.http 注解里读 path → RPC 名，
# 这样"哪些接口会返回哪个码"的映射不用在脚本里再抄一遍。
HTTP_OPT = re.compile(r'post:\s*"([^"]+)"|get:\s*"([^"]+)"')
RPC_HEAD = re.compile(r"rpc\s+(\w+)\s*\(")


def parse_proto():
    """解析出 [(reason, http, meaning, action, apis)]，reason 已去掉前缀。"""
    items = []
    pending = None
    for raw in PROTO.read_text(encoding="utf-8").splitlines():
        line = raw.strip()
        m = LINE.search(line)
        if m:
            pending = m.groups()
            continue
        m2 = ENUM.search(line)
        if pending and m2:
            name = m2.group(0).split("=")[0].strip()
            reason = name[len(REASON_PREFIX):] if name.startswith(REASON_PREFIX) else name
            code = m2.group(2)
            if reason == "UNSPECIFIED":
                pending = None
                continue
            if not code:
                # 没注解就是契约缺项，直接失败，别生成一半的文档
                sys.exit(f"{name} 缺少 [(errors.code) = N] 注解")
            meaning, action, apis = pending
            items.append(
                {
                    "reason": reason,
                    "http": int(code),
                    "meaning": meaning,
                    "action": action,
                    "apis": [a.strip() for a in apis.split(",") if a.strip()],
                }
            )
            pending = None
    # 保留值不对外暴露
    items = [it for it in items if it["reason"] != "UNSPECIFIED"]
    if not items:
        sys.exit("解析失败：errors.proto 里没有可识别的 '// 码 | 含义 | 动作 | 接口' 注释")
    return items


def parse_routes():
    """返回 {rpc 名: http path}，供 openapi 操作匹配。"""
    routes = {}
    cur = None
    for raw in (ROOT / "api/inventory/v1/inventory.proto").read_text(encoding="utf-8").splitlines():
        m = RPC_HEAD.search(raw)
        if m:
            cur = m.group(1)
            continue
        m = HTTP_OPT.search(raw)
        if m and cur:
            routes[cur] = m.group(1) or m.group(2)
            cur = None
    return routes


def write_markdown(items):
    lines = [
        "# 错误码目录",
        "",
        "> 本文件由 `scripts/gen_error_doc.py` 从 `api/inventory/v1/errors.proto` 生成，**不要手改**。",
        "> 响应体统一为 `{code, reason, message, metadata}`；调用方应以 `reason` 做分支，`message` 仅供人读。",
        "",
        "| reason | HTTP | 含义 | 调用方动作 | 可能出现在 |",
        "|---|---|---|---|---|",
    ]
    for it in items:
        if "*" in it["apis"]:
            apis = "全部接口"
        elif "写接口" in it["apis"]:
            apis = "所有写接口（带 x-request-no 的接口）"
        else:
            apis = "、".join(it["apis"])
        lines.append(
            f"| `{it['reason']}` | {it['http']} | {it['meaning']} | {it['action']} | {apis} |"
        )
    lines += [
        "",
        "> 状态码来自 `[(errors.code) = N]` 注解，不是注释文本；本表的 HTTP 列与运行时读的是同一份数据。",
        "",
        "## metadata：机器要读的那一半",
        "",
        "错误响应体是 `{code, reason, message, metadata}`。**凡是调用方要据此做决定的字段都在 `metadata` 里**，",
        "不要从 `message` 里正则抠 —— message 给人读，随时会改。gRPC 下同一份内容在 `google.rpc.ErrorInfo.metadata`。",
        "",
        "| key | 出现在 | 含义 |",
        "|---|---|---|",
        "| `field` | `INVALID_ARGUMENT`、`REQUEST_NO_MISSING`、`REQUEST_NO_INVALID` | 出问题的字段名（如 `sq`、`items[2].sq`、`x-request-no`） |",
        "| `retry_after` | `LOCK_NOT_READY`、`RATE_LIMITED`、`BUCKET_CLOSED` | 建议退避秒数（整数，至少 1）；退避后可用同一 `x-request-no` 重试 |",
        "",
        "```json",
        '{"code":409,"reason":"LOCK_NOT_READY","message":"静默期未过，稍后重试","metadata":{"retry_after":"7"}}',
        '{"code":400,"reason":"INVALID_ARGUMENT","message":"sq: 不能为负数","metadata":{"field":"sq"}}',
        "```",
        "",
        "`retry_after` 缺省（例如锁单还没关桶、退避多久无法预知）时宁可不给，也不编一个 0 ——",
        "那等于让调用方立刻重试，重试风暴就是这么来的。",
        "",
        "## 三条使用纪律",
        "",
        "1. **按 `reason` 分支，不要按 `message` 或 `code` 分支**：`message` 是给人读的，会改；`code` 是 HTTP 语义码，粒度太粗。",
        "2. **412 与 429 语义完全不同**：412 是业务失败（没货），重试无意义；429 是限流，退避后可用同一键重试。",
        "3. **503 `OUTCOME_UNKNOWN` 必须用同一 `x-request-no` 重试**：换键会造成重复扣减，这是本服务唯一的强一致要求。",
        "",
        # 下面这段是"人写的正文"，必须留在模板里：docs/errors.md 是整文件新写的，
        # 手写补充直接改 md 会被下一次生成冲掉（v0.0.3 就丢过一次）。
        "## 常见疑问：为什么测试脚本里会看到很多 `LOCK_NOT_READY`",
        "",
        "`reclaim` 与 `handoff` 的前置条件都是\"**已关桶 + 静默期已过**\"（`quiet_period`，默认 10s）。",
        "`test/http/smoke.sh` 每轮都在 close 之后立刻调这两个接口来验证护栏，所以每轮必然产出 2 条 409：",
        "这是预期行为，不是缺陷。判断方式很简单——看 `reason`：",
        "",
        "- `LOCK_NOT_READY`：静默期没过，重试即可（这是\"稍后重试\"，不是失败）；",
        "- 其它 409（如 `INVALID_STATE`）：状态真的不对，需要人看。",
        "",
        "想看到交接成功的那条路径：把 `quiet_period` 调成 1s，再以 `QUIET_WAIT=1.5` 跑脚本，",
        "脚本会额外断言 `handoff=200` 并检查新锁单 id。",
        "",
    ]
    DOC.write_text("\n".join(lines), encoding="utf-8")
    return len(items)


def patch_openapi(items):
    """在 protoc-gen-openapiv2 的生成物上做两处"只有脚本能知道的"后处理。

    docs/openapi.json 是生成物（Swagger 2.0），脚本不再手写 schema：
    1. ErrorReason 的枚举值在 proto 里必须带 ERROR_REASON_ 前缀（protobuf 枚举
       在同一 package 内共享作用域），而运行时发出的 reason 是短名 —— 归一化，
       否则文档里写的枚举值与线上 JSON 对不上；
    2. 每个操作的"### 可能错误码"来自 errors.proto 的第三列注释，生成器读不到。
    """
    spec = json.loads(OPENAPI.read_text(encoding="utf-8"))
    defs = spec.setdefault("definitions", {})

    er = defs.get("ErrorReason")
    if er is None:
        sys.exit("生成物里没有 ErrorReason：先跑 make proto（openapi 要把 errors.proto 一起喂给生成器）")
    er["enum"] = [it["reason"] for it in items]
    # 生成器会把零值（ERROR_REASON_UNSPECIFIED）塞成 default；运行时永远不会发出它
    er.pop("default", None)
    er["description"] = "错误码目录。调用方按 reason 分支；完整语义见 /docs/errors.md。"
    er["x-enum-descriptions"] = [f"{it['http']} · {it['meaning']}" for it in items]

    err = defs.get("Error")
    if err is not None:
        err["example"] = {
            "code": 409,
            "reason": "LOCK_NOT_READY",
            "message": "静默期未过，稍后重试",
            "metadata": {"retry_after": "7"},
        }

    # 每个操作追加"可能错误码"段落；先剥掉旧段落，保证脚本可重复执行
    marker = "\n\n### 可能错误码\n"
    by_api = {}
    for it in items:
        for api in it["apis"]:
            by_api.setdefault(api, []).append(it)

    routes = parse_routes()
    path_to_rpc = {v: k for k, v in routes.items()}

    touched = 0
    for path, ops in spec.get("paths", {}).items():
        rpc = path_to_rpc.get(path)
        for _, op in ops.items():
            desc = op.get("description", "")
            if marker in desc:
                desc = desc.split(marker)[0]
            # 写接口专属的码（幂等键）只挂到声明了 x-request-no 的操作上：
            # 读接口不要求该头，列上去会误导调用方。
            has_req_no = any(
                p.get("name") == "x-request-no" and p.get("in") == "header"
                for p in op.get("parameters", [])
            )
            hits = list(by_api.get(rpc, [])) + by_api.get("*", [])
            if has_req_no:
                hits += by_api.get("写接口", [])
            if not hits:
                op["description"] = desc
                continue
            hits.sort(key=lambda it: (it["http"], it["reason"]))
            uniq, seen = [], set()
            for it in hits:
                if it["reason"] not in seen:
                    seen.add(it["reason"])
                    uniq.append(it)
            lines = [marker]
            for it in uniq:
                lines.append(f"- `{it['reason']}`（{it['http']}）：{it['meaning']}")
            op["description"] = desc + "".join(l + "\n" for l in lines)
            touched += 1

    info = spec.setdefault("info", {})
    # 错误语义表也由 proto 生成：旧版是 info.description 里手写的一张表，
    # 加一个错误码就要手改两处，正是这次迁移要消灭的那类重复。
    desc = info.get("description", "")
    marker = "\n\n## 错误语义\n"
    if marker in desc:
        desc = desc.split(marker)[0]
    table = [marker, "| HTTP | reason | 含义 |", "|---|---|---|"]
    for it in sorted(items, key=lambda i: (i["http"], i["reason"])):
        table.append(f"| {it['http']} | `{it['reason']}` | {it['meaning']} |")
    table += ["", "完整目录（含 metadata 约定与使用纪律）见 [错误码目录](/docs/errors.md)。", ""]
    info["description"] = desc + "\n".join(table)

    OPENAPI.write_text(json.dumps(spec, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    return touched


def main():
    items = parse_proto()
    n = write_markdown(items)
    touched = patch_openapi(items)
    print(f"✓ 解析 {n} 个错误码；写入 {DOC.relative_to(ROOT)}；更新 {touched} 个操作的描述")


if __name__ == "__main__":
    main()
