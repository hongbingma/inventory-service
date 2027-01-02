#!/usr/bin/env python3
"""OpenAPI 契约打分：把生成物放回 proto 上量，看它有没有照注解长。

用法：
    python3 scripts/openapi3_parity.py docs/openapi.json --strict   # 常驻守卫（make check 的一环）
    python3 scripts/openapi3_parity.py --matrix gnostic=… connect=… official=…   # 选型对照，留档用

设计口径（这是"我们这份契约要什么"，不是"谁更时髦"）：
1. 路径集合 == proto 里 google.api.http 的集合（单条真源是 proto，不再拿别的产��当基线）；
2. 字段用 proto 原名（snake_case）——protojson 的 path 参数就是 `{inventory_id}`；
3. int64 是 `type: string, format: int64`（"JSON 里是字符串"是写进 info 的契约）；
4. 错误体 `Error` 必须作为可复用组件存在，且操作的 4xx/5xx 全部 `$ref` 到 `components.responses`；
5. 声明了 `x-request-no` 的 rpc，其路径上必须是 required header；没声明的 rpc 不许有；
6. `components.responses` 必须存在（"7 个定义 + 19×N 条 $ref"能不能成立就看它）；
7. `info.version` 必须等于仓库根的 VERSION（防止"文档写死 0.7.0、工程已经 0.0.16"重演）；
8. `--strict` 下还要求 `openapi` 是 3.1.x。
"""

from __future__ import annotations

import argparse
import json
import re
import sys
from pathlib import Path

try:
    import yaml
except ImportError:  # 没装 pyyaml 时只支持下 json
    yaml = None


def load(path: str) -> dict:
    p = Path(path)
    text = p.read_text(encoding="utf-8")
    if p.suffix in (".yaml", ".yml"):
        if yaml is None:
            sys.exit("需要 pyyaml 才能读 yaml：pip install pyyaml")
        return yaml.safe_load(text)
    return json.loads(text)


PROTO = Path(__file__).resolve().parent.parent / "api/inventory/v1/inventory.proto"
VERSION = Path(__file__).resolve().parent.parent / "VERSION"
HTTP = re.compile(r'(?:post|get|put|patch|delete):\s*"([^"]+)"')


def proto_contract() -> tuple[set[str], set[str]]:
    """从 proto 读两份清单：所有 HTTP 路径、以及哪些路径要求 x-request-no。"""
    text = PROTO.read_text(encoding="utf-8")
    paths = set(HTTP.findall(text))
    with_header = set()
    for block in re.split(r"\n  rpc ", text)[1:]:
        if "x-request-no" in block:
            body = block.split("option (google.api.http)")[1] if "option (google.api.http)" in block else ""
            with_header |= set(HTTP.findall(body))
    return paths, with_header


def paths_of(doc: dict) -> set[str]:
    return set(doc.get("paths", {}))


def schemas_of(doc: dict) -> dict:
    # v2: definitions；v3: components.schemas
    if "definitions" in doc:
        return doc["definitions"]
    return doc.get("components", {}).get("schemas", {})


def op_of(doc: dict, path: str, method: str) -> dict | None:
    return doc.get("paths", {}).get(path, {}).get(method)


def schema_key(doc: dict, want: str) -> str | None:
    """各生成器对同一个 message 的键名不一样，按经验依次试：
    - v2（naming_strategy=simple）：短名，但带 path 参数的写请求会被叫成 `XxxBody`；
    - gnostic：短名；
    - connect / 官方 openapiv3：全限定名 `inventory.v1.Xxx`。
    """
    keys = schemas_of(doc)
    body = want[: -len("Request")] + "Body" if want.endswith("Request") else want + "Body"
    for cand in (want, f"inventory.v1.{want}", body, f"inventory.v1.{body}"):
        if cand in keys:
            return cand
    return None


def prop(schema: dict, name: str) -> dict | None:
    return ((schema or {}).get("properties") or {}).get(name)


def check(doc: dict, baseline_paths: set[str], header_paths: set[str],
          expect_version: str, strict: bool) -> list[tuple[str, str, str]]:
    rows: list[tuple[str, str, str]] = []

    def add(name: str, ok: bool, detail: str) -> None:
        rows.append((name, "PASS" if ok else "FAIL", detail))

    got = paths_of(doc)
    add("路径集合 = proto 的 google.api.http", got == baseline_paths,
        f"{len(got)} 条" + ("" if got == baseline_paths else f"，多 {sorted(got - baseline_paths)[:2]} 缺 {sorted(baseline_paths - got)[:2]}"))

    defs = schemas_of(doc)

    key = schema_key(doc, "SetInventoryQuantityRequest")
    fields = list(((defs.get(key) or {}).get("properties") or {}).keys()) if key else []
    add("字段用 proto 原名（snake_case）", "target_sq" in fields, f"{key}: {fields[:3]}" if key else "没有这个请求 schema")

    key = schema_key(doc, "ConfirmReply")
    q = prop(defs.get(key or ""), "quantity") or {}
    add("int64 保留 format", q.get("type") == "string" and q.get("format") == "int64", f"quantity = {q}")

    err_key = schema_key(doc, "Error")
    add("Error 作为可复用 schema", err_key is not None, err_key or "缺失")

    # 幂等头：声明了的必须有且 required，没声明的不许有
    actual = set()
    missing = []
    for path, ops in doc.get("paths", {}).items():
        for method, op in ops.items():
            hs = {p.get("name"): p for p in op.get("parameters", []) if p.get("in") == "header"}
            if "x-request-no" in hs:
                actual.add(path)
                if hs["x-request-no"].get("required") is not True:
                    missing.append(path)
    add("x-request-no 与 proto 注解一致（required header）",
        actual == header_paths and not missing,
        f"{len(actual)} 条" + (f"，多 {sorted(actual - header_paths)[:2]} 缺 {sorted(header_paths - actual)[:2]}" if actual != header_paths else "")
        + (f"，未标 required: {missing[:2]}" if missing else ""))

    # 4xx/5xx 全部指向复用组件
    inline, refs = [], set()
    for path, ops in doc.get("paths", {}).items():
        for op in ops.values():
            for code, r in (op.get("responses") or {}).items():
                if not code[:1].isdigit() or not code.startswith(("4", "5")):
                    continue
                if isinstance(r, dict) and r.get("$ref"):
                    refs.add(r["$ref"])
                else:
                    inline.append(f"{path} {code}")
    add("4xx/5xx 全部 $ref components.responses",
        bool(refs) and not inline and all(r.startswith("#/components/responses/") for r in refs),
        f"{len(refs)} 个组件" + (f"，内联 {inline[:2]}" if inline else ""))

    comp_resp = list(doc.get("components", {}).get("responses", {}))
    add("有 components.responses", bool(comp_resp), str(comp_resp[:7]))

    info = doc.get("info", {})
    add("info.version = VERSION 文件", info.get("version") == expect_version, f"{info.get('version')!r} vs VERSION={expect_version!r}")
    add("规范版本是 3.1", str(doc.get("openapi", "")).startswith("3.1") or (not strict and str(doc.get("openapi", "")).startswith("3")),
        doc.get("openapi") or doc.get("swagger"))
    return rows


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("doc", nargs="?")
    ap.add_argument("--matrix", nargs="+", metavar="LABEL=PATH")
    ap.add_argument("--baseline", help="按别的文档的路径集合当基线（spike 对照用；默认取 proto）")
    ap.add_argument("--strict", action="store_true", help="任何 FAIL 即退出 1（CI 用）")
    args = ap.parse_args()

    if args.baseline:
        baseline_paths = paths_of(load(args.baseline))
        header_paths: set[str] = set()
        for path, ops in load(args.baseline).get("paths", {}).items():
            for op in ops.values():
                if any(p.get("name") == "x-request-no" for p in op.get("parameters", [])):
                    header_paths.add(path)
    else:
        baseline_paths, header_paths = proto_contract()

    expect_version = VERSION.read_text(encoding="utf-8").strip() if VERSION.exists() else ""

    items = dict(x.split("=", 1) for x in (args.matrix or []))
    if args.doc:
        items["doc"] = args.doc
    if not items:
        ap.error("给一个 doc，或用 --matrix LABEL=PATH ...")

    results = {label: check(load(p), baseline_paths, header_paths, expect_version, args.strict) for label, p in items.items()}
    names = [n for n, _, _ in next(iter(results.values()))]
    w = max(len(n) for n in names) + 2
    print("检查项".ljust(w) + "".join(label.ljust(12) for label in results))
    print("-" * (w + 12 * len(results)))
    for i, name in enumerate(names):
        line = name.ljust(w)
        for label in results:
            line += results[label][i][1].ljust(12)
        print(line)
    print()
    failed = 0
    for label in results:
        print(f"[{label}]")
        for name, verdict, detail in results[label]:
            if verdict != "PASS":
                failed += 1
            print(f"  {'✓' if verdict == 'PASS' else '✗'} {name}: {detail}")
    if args.strict and failed:
        print(f"\n✗ {failed} 项未通过")
        sys.exit(1)
    if args.strict:
        print("\n✓ 全部通过")


if __name__ == "__main__":
    main()
