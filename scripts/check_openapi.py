#!/usr/bin/env python3
"""docs/openapi.json 与 api/inventory/v1/inventory.proto 的漂移检查。

为什么要这个脚本：openapi.json 是**手写**的（Gnostic 那套 proto->openapi 生成器会把
人工补的错误码表、语义说明全冲掉，而那些恰恰是这份文档最有价值的部分）。手写的东西
只要没人校验就一定会漂移 —— v0.0.1 之后它就停在 19 个 path 上没再动过，proto 里加字段
也不会有人记得改文档，最后读文档的人拿到的是错的契约。

检查三件事（都是"proto 变了但文档没跟上"的典型形态）：
  1. RPC <-> path/verb 一一对应：proto 的 google.api.http 注解集合 == openapi 的 (method,path) 集合。
  2. 每个 path 的 requestBody / 200 响应指向的 schema 就是该 RPC 的 Request/Reply。
  3. schema 的属性集合 == proto 消息的字段集合（改名、增删字段都会被抓到）。

退出码 1 表示有漂移；`make openapi-check` 在 CI 里跑它。
"""

import json
import re
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
PROTO = ROOT / "api/inventory/v1/inventory.proto"
SPEC = ROOT / "docs/openapi.json"

VERBS = ("get", "post", "put", "patch", "delete")


def strip_comments(src: str) -> str:
    """去掉 // 行注释（proto 里没有需要保留的字符串字面量含 //，这里足够）。"""
    return "\n".join(line.split("//")[0] for line in src.splitlines())


def balanced(src: str, start: int) -> int:
    """从 src[start] == '{' 起找到配对的 '}'，返回其后一位的下标。"""
    depth = 0
    for i in range(start, len(src)):
        if src[i] == "{":
            depth += 1
        elif src[i] == "}":
            depth -= 1
            if depth == 0:
                return i + 1
    raise ValueError("proto 括号不配对")


def parse_messages(src: str) -> dict[str, list[str]]:
    """message 名 -> 顶层字段名列表（oneof 里的字段也算，repeated/map 只取字段名）。"""
    out: dict[str, list[str]] = {}
    for m in re.finditer(r"\bmessage\s+(\w+)\s*\{", src):
        name = m.group(1)
        body = src[m.end() - 1 : balanced(src, m.end() - 1)]
        fields = []
        # 字段形如 [repeated|optional] Type name = N;
        for f in re.finditer(r"(?:repeated\s+|optional\s+)?[\w.]+\s+(\w+)\s*=\s*\d+\s*[;\[]", body):
            fields.append(f.group(1))
        out[name] = fields
    return out


def parse_rpcs(src: str) -> dict[str, dict]:
    """RPC 名 -> {request, reply, method, path}。没有 http 注解的 RPC 记 path=None。"""
    out: dict[str, dict] = {}
    for m in re.finditer(r"\brpc\s+(\w+)\s*\(\s*(\w+)\s*\)\s*returns\s*\(\s*(\w+)\s*\)\s*\{", src):
        name, req, rep = m.group(1), m.group(2), m.group(3)
        body = src[m.end() - 1 : balanced(src, m.end() - 1)]
        method = path = None
        for v in VERBS:
            mm = re.search(rf"\b{v}:\s*\"([^\"]+)\"", body)
            if mm:
                method, path = v, mm.group(1)
                break
        out[name] = {"request": req, "reply": rep, "method": method, "path": path}
    return out


def schema_ref_name(node) -> str | None:
    """从 {"$ref": "#/components/schemas/X"} 或 {"allOf":[{"$ref": ...}]} 里取 X。"""
    if not isinstance(node, dict):
        return None
    ref = node.get("$ref")
    if isinstance(ref, str):
        return ref.rsplit("/", 1)[-1]
    for sub in node.get("allOf") or []:
        got = schema_ref_name(sub)
        if got:
            return got
    return None


def main() -> int:
    proto = strip_comments(PROTO.read_text())
    spec = json.loads(SPEC.read_text())
    msgs = parse_messages(proto)
    rpcs = parse_rpcs(proto)
    paths = spec.get("paths") or {}
    schemas = (spec.get("components") or {}).get("schemas") or {}

    problems: list[str] = []

    # 1. 路由集合
    want = {(r["method"], r["path"]) for r in rpcs.values() if r["path"]}
    have = {(verb, p) for p, ops in paths.items() for verb in ops if verb in VERBS}
    for method, path in sorted(want - have, key=str):
        problems.append(f"proto 有 {method.upper()} {path}，openapi.json 里没有这个 path/verb")
    for method, path in sorted(have - want, key=str):
        problems.append(f"openapi.json 有 {method.upper()} {path}，proto 的 google.api.http 里没有")

    # 2. 每个 RPC 的 Request/Reply 指向
    referenced: set[str] = set()
    for ops in paths.values():
        for op in ops.values():
            txt = json.dumps(op)
            referenced |= set(re.findall(r"#/components/schemas/(\w+)", txt))

    for name, r in rpcs.items():
        if not r["path"]:
            continue
        op = paths.get(r["path"], {}).get(r["method"])
        if not op:
            continue
        body = (op.get("requestBody") or {}).get("content", {}).get("application/json", {}).get("schema")
        got = schema_ref_name(body)
        if body is not None:
            if got != r["request"]:
                problems.append(f"{name}: requestBody 指向 {got!r}，proto 是 {r['request']!r}")
        elif r["method"] != "get":
            problems.append(f"{name}: {r['method'].upper()} 没有 requestBody，proto 请求体是 {r['request']!r}")
        else:
            # GET 的请求字段应该变成 path/query 参数（没有 body 可放）
            names = {x.get("name") for x in op.get("parameters") or []}
            for f in msgs.get(r["request"], []):
                if f not in names:
                    problems.append(f"{name}: GET 参数里缺 {f!r}（proto {r['request']} 的字段）")
        ok = (op.get("responses") or {}).get("200") or (op.get("responses") or {}).get("2XX")
        got = schema_ref_name(((ok or {}).get("content") or {}).get("application/json", {}).get("schema"))
        if got != r["reply"]:
            problems.append(f"{name}: 200 响应指向 {got!r}，proto 是 {r['reply']!r}")

    # 3. 字段集合
    for name, fields in msgs.items():
        sch = schemas.get(name)
        if sch is None:
            # GET 的 Request 不落 schema（字段是 path/query 参数），其余被引用到的必须有
            if name in referenced:
                problems.append(f"message {name} 被 path 引用，openapi.json 里却没有这个 schema")
            continue
        have_fields = list((sch.get("properties") or {}).keys())
        missing = [f for f in fields if f not in have_fields]
        extra = [f for f in have_fields if f not in fields]
        if missing:
            problems.append(f"{name}: proto 有字段 {missing}，openapi schema 里缺失")
        if extra:
            problems.append(f"{name}: openapi schema 有 {extra}，proto 里已不存在")

    if problems:
        print("✗ docs/openapi.json 与 proto 漂移：", file=sys.stderr)
        for p in problems:
            print("  -", p, file=sys.stderr)
        print("\n改 proto 之后请同步更新 docs/openapi.json（手写文档，没有生成器）。", file=sys.stderr)
        return 1
    print(f"✓ openapi.json 与 proto 一致（{len(want)} 条路由 / {len(schemas)} 个 schema）")
    return 0


if __name__ == "__main__":
    sys.exit(main())
