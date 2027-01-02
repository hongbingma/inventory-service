#!/usr/bin/env python3
"""生成专项看板 JSON：扣减链路 / 锁单与结算 / 存储与依赖。

为什么要生成器而不是手改 JSON：

  - 看板最大的腐烂方式不是"不好看"，是**引用了一个已经不存在的指标**（改名、删 label、
    删整个 family），手改没人守得住。这里把每个表达式里的指标名抽出来，和
    `internal/observability/metrics.go` 等处的注册名对账；`--url` 还能直接对着活的
    `/metrics` 核一遍。
  - 三张看板的网格布局、阈值配色、单位这些重复结构，手写必然不一致。

总览（inventory-overview）是手写的、有截图对照的，不在这里生成，也不因为这里加了看板而改动。

用法：
  scripts/gen_dashboards.py                      # 重新生成三张看板
  scripts/gen_dashboards.py --check             # 只校验：结构 + 指标名 + 与磁盘一致（CI 用）
  scripts/gen_dashboards.py --check --url URL   # 再对着活的 /metrics 核一遍指标是否存在
"""

from __future__ import annotations

import argparse
import json
import pathlib
import re
import sys
import urllib.request

ROOT = pathlib.Path(__file__).resolve().parent.parent
OUT = ROOT / "deploy" / "observability" / "grafana" / "dashboards"

DS_PROM = {"type": "prometheus", "uid": "prometheus"}
DS_LOKI = {"type": "loki", "uid": "loki"}
DS_TEMPO = {"type": "tempo", "uid": "tempo"}

# 只有这四类前缀允许出现在表达式里。inventory_* 必须能在代码里找到注册处（见 known_metrics），
# 其余三类是运行时 / 进程 / 宿主的，来自 go client 与 node_exporter、cAdvisor。
ALLOWED_PREFIXES = ("inventory_", "go_", "process_", "node_", "container_")
# 注意这个括号：`(?:A|B|C)[a-z0-9_]+` 里的 `+` 必须作用在整个前缀集合上。
# 写成 `(A|B|C[a-z0-9_]+)` 时，只有最后一个分支吃得下名字的剩余部分——
# 那样 `inventory_xxx` 一条都匹配不上，校验会「全绿但什么都没查」。
METRIC_RE = re.compile(r"\b((?:" + "|".join(ALLOWED_PREFIXES) + r")[a-z0-9_]+)\b")
SUFFIXES = ("_bucket", "_count", "_sum", "_total", "_max", "_idle", "_seconds")


def known_metrics() -> set[str]:
    """从代码里抽出所有注册过的指标名。

    两条来源：`Namespace + Subsystem + Name` 三段式（obs 的 Metrics 与 partition），
    以及直接写全名的（`inventory_redis_orphan_families`）。宁可宽一点也不要漏：
    这条校验是防"看板引用了不存在的指标"，不是防拼写。
    """
    text = ""
    for rel in ("internal/observability/metrics.go", "internal/maintenance/partition.go",
                "internal/maintenance/orphan.go"):
        text += (ROOT / rel).read_text(encoding="utf-8")
    names: set[str] = set()
    for ns, sub, name in re.findall(
        r'Namespace:\s*"(\w+)",\s*Subsystem:\s*"(\w+)",\s*Name:\s*"(\w+)"', text, re.S
    ):
        names.add(f"{ns}_{sub}_{name}")
    for ns, name in re.findall(r'Namespace:\s*"(\w+)",\s*\n\s*Name:\s*"(\w+)"', text):
        names.add(f"{ns}_{name}")
    for name in re.findall(r'Name:\s*"(inventory_\w+)"', text):
        names.add(name)
    return names


SELECTOR_RE = re.compile(r"([a-zA-Z_:][a-zA-Z0-9_:]*)\{([^}]*)\}")
LABEL_RE = re.compile(r"([a-zA-Z_][a-zA-Z0-9_]*)\s*=~?")


def live_labels(text: str) -> dict[str, set[str]]:
    """从 /metrics 的原文里抽出「每个指标有哪些 label」。

    PromQL 语法解析只管形状，`op=~"SELECT"` 里就算把 op 写成 verb 也照样解析通过，
    看板只是静默地空着。这里拿活体的 label 集合对一遍，堵住这类沉默的错。
    """
    out: dict[str, set[str]] = {}
    for line in text.splitlines():
        if not line or line[0] == "#":
            continue
        head, _, rest = line.partition("{")
        name = head.split(" ")[0]
        if not rest:
            out.setdefault(name, set())
            continue
        labels = {lab for lab in LABEL_RE.findall(rest.split("}")[0])}
        out.setdefault(name, set()).update(labels)
    return out


def strip_suffix(name: str, names: set[str]) -> str:
    """把直方图/计数器的后缀还原成注册名：`..._seconds_bucket` → `..._seconds`。

    顺序有讲究：先试长后缀（`_seconds` 是注册名的一部分，不能被当成后缀剥掉）。
    """
    if name in names:
        return name
    for suf in ("_bucket", "_count", "_sum"):
        if name.endswith(suf) and name[: -len(suf)] in names:
            return name[: -len(suf)]
    return name


class Board:
    """一张看板：负责网格排布、面板 id、以及最终 JSON 的骨架。"""

    def __init__(self, uid: str, title: str, desc: str, tags: list[str], vars_: list[dict]):
        self.uid, self.title, self.desc, self.tags = uid, title, desc, tags
        self.vars = vars_
        self.panels: list[dict] = []
        self._id = 0
        self._x = 0
        self._y = 0
        self._rowh = 0

    # -- 布局 ---------------------------------------------------------------
    def _place(self, w: int, h: int) -> dict:
        if w > 24:
            raise ValueError(f"{self.uid}: 面板宽 {w} 超过 24 列")
        if self._x + w > 24:
            self._x, self._y, self._rowh = 0, self._y + self._rowh, 0
        pos = {"h": h, "w": w, "x": self._x, "y": self._y}
        self._x += w
        self._rowh = max(self._rowh, h)
        return pos

    def _id_next(self) -> int:
        self._id += 1
        return self._id

    def row(self, title: str) -> None:
        """分区标题。占满 24 列、1 行高，后面的面板从下一行开始。"""
        self._x, self._y, self._rowh = 0, self._y + self._rowh, 0
        self.panels.append({
            "id": self._id_next(), "type": "row", "title": title, "collapsed": False,
            "gridPos": {"h": 1, "w": 24, "x": 0, "y": self._y}, "panels": [],
        })
        self._y += 1

    # -- 面板工厂 -----------------------------------------------------------
    def _base(self, ptype: str, title: str, w: int, h: int, desc: str, ds: dict) -> dict:
        p = {
            "id": self._id_next(), "type": ptype, "title": title,
            "gridPos": self._place(w, h), "datasource": ds,
            "targets": [], "options": {},
        }
        if desc:
            p["description"] = desc
        self.panels.append(p)
        return p

    def ts(self, title: str, targets: list[tuple], unit: str = "short", w: int = 12, h: int = 8,
           desc: str = "", stack: bool = False) -> None:
        p = self._base("timeseries", title, w, h, desc, DS_PROM)
        p["fieldConfig"] = {"defaults": {"unit": unit, "custom": {
            "lineWidth": 1, "fillOpacity": 10 if stack else 0, "showPoints": "never"}},
            "overrides": []}
        if stack:
            p["fieldConfig"]["defaults"]["custom"]["stacking"] = {"mode": "normal", "group": "A"}
        p["options"] = {"legend": {"displayMode": "table", "placement": "bottom", "calcs": ["mean", "max"]},
                        "tooltip": {"mode": "multi", "sort": "desc"}}
        p["targets"] = [
            {"refId": chr(ord("A") + i), "expr": e, "legendFormat": lf}
            for i, (e, lf) in enumerate(targets)
        ]

    def stat(self, title: str, expr: str, unit: str = "short", w: int = 6, h: int = 5,
             desc: str = "", thresholds: list[tuple] | None = None, decimals: int | None = None,
             legend: str = "") -> None:
        p = self._base("stat", title, w, h, desc, DS_PROM)
        defaults: dict = {"unit": unit}
        if decimals is not None:
            defaults["decimals"] = decimals
        if thresholds:
            # Grafana 要求第一档的 value 是 null（"基准档"），写成 0 会渲染但 schema 不认。
            defaults["thresholds"] = {"mode": "absolute", "steps": [
                {"color": c, "value": (None if v == 0 else v)} for c, v in thresholds]}
        p["fieldConfig"] = {"defaults": defaults, "overrides": []}
        p["options"] = {"reduceOptions": {"calcs": ["lastNotNull"], "fields": "", "values": False},
                        "colorMode": "value", "graphMode": "area", "textMode": "auto"}
        p["targets"] = [{"refId": "A", "expr": expr, "instant": True, "legendFormat": legend}]

    def bargauge(self, title: str, expr: str, w: int = 8, h: int = 8, desc: str = "",
                 legend: str = "", unit: str = "short") -> None:
        p = self._base("bargauge", title, w, h, desc, DS_PROM)
        p["fieldConfig"] = {"defaults": {"unit": unit, "custom": {"lineWidth": 1, "fillOpacity": 60}},
                            "overrides": []}
        p["options"] = {"reduceOptions": {"calcs": ["lastNotNull"], "fields": "", "values": False},
                        "orientation": "horizontal", "displayMode": "gradient",
                        "showUnfilled": True, "valueMode": "color", "namePlacement": "left"}
        p["targets"] = [{"refId": "A", "expr": expr, "instant": True, "legendFormat": legend}]

    def heatmap(self, title: str, expr: str, w: int = 24, h: int = 8, desc: str = "",
                unit: str = "s") -> None:
        p = self._base("heatmap", title, w, h, desc, DS_PROM)
        p["fieldConfig"] = {"defaults": {"unit": unit}, "overrides": []}
        p["options"] = {"calculate": False, "calculation": {}, "cellGap": 1, "cellRadius": 1,
                        "color": {"mode": "scheme", "scheme": "RdYlBu", "steps": 64, "reverse": True,
                                  "exponent": 0.5},
                        "yAxis": {"unit": unit, "axisPlacement": "left", "reverse": False},
                        "xAxis": {"axisPlacement": "bottom"}, "legend": {"show": True}}
        p["targets"] = [{"refId": "A", "expr": expr, "format": "heatmap", "legendFormat": "{{le}}"}]

    def logs(self, title: str, expr: str, w: int = 12, h: int = 8, desc: str = "") -> None:
        p = self._base("logs", title, w, h, desc, DS_LOKI)
        p["options"] = {"showTime": True, "wrapLogMessage": True, "sortOrder": "Descending"}
        p["targets"] = [{"refId": "A", "expr": expr}]

    def traces(self, title: str, query: str, w: int = 12, h: int = 8, desc: str = "") -> None:
        p = self._base("traces", title, w, h, desc, DS_TEMPO)
        p["targets"] = [{"refId": "A", "queryType": "traceql", "query": query,
                         "limit": 40, "tableType": "traces"}]

    # -- 输出 ---------------------------------------------------------------
    def build(self) -> dict:
        return {
            "annotations": {"list": []},
            "editable": True,
            "graphTooltip": 1,
            "schemaVersion": 39,
            "tags": self.tags,
            "timezone": "browser",
            "title": self.title,
            "description": self.desc,
            "uid": self.uid,
            "version": 1,
            "time": {"from": "now-15m", "to": "now"},
            "refresh": "5s",
            "templating": {"list": self.vars},
            "links": [
                {"title": "总览", "url": "/d/inventory-overview", "type": "link",
                 "keepTime": True, "includeVars": True},
                {"title": "扣减链路", "url": "/d/inventory-deduct", "type": "link",
                 "keepTime": True, "includeVars": True},
                {"title": "锁单与结算", "url": "/d/inventory-lock-settle", "type": "link",
                 "keepTime": True, "includeVars": True},
                {"title": "存储与依赖", "url": "/d/inventory-storage", "type": "link",
                 "keepTime": True, "includeVars": True},
            ],
            "panels": self.panels,
        }


def var(name: str, label: str, metric: str, lbl: str, multi: bool = True) -> dict:
    return {
        "name": name, "label": label, "type": "query", "datasource": DS_PROM,
        "query": {"query": f"label_values({metric}, {lbl})", "refId": f"{name}-var"},
        "multi": multi, "includeAll": True, "allValue": ".*",
        "current": {"selected": True, "text": ["All"], "value": ["$__all"]},
        "refresh": 2, "sort": 1,
    }


VARS_KIND_OP = [
    var("kind", "协议", "inventory_server_handled_total", "kind"),
    var("op", "接口", "inventory_server_handled_total", "operation"),
]
VARS_DBOP = [var("dbop", "SQL 动词", "inventory_db_query_seconds_count", "op")]

SEL = '{kind=~"$kind",operation=~"$op"}'
SEL_OK = '{kind=~"$kind",operation=~"$op",code="0"}'
SEL_ERR = '{kind=~"$kind",operation=~"$op",code!="0"}'

# 每请求的分子/分母口径（v0.0.23 修）：
#
#   分子全是"全服务"的量：inventory_db_query_seconds_count / inventory_redis_cmd_seconds_count
#   都没有 kind/operation 维度。分母如果跟着 $kind/$op 收窄，就等于把全局 SQL 摊到
#   某一个接口的成功请求上 —— 选 /Get 这种低频 op 时比值会凭空高一个量级。
#   所以分母统一用**全服务成功请求速率**，不吃变量。
#
# 下限取 1（不是 0.001）：空载时后台 loop 仍在跑（结算空转 2 条 SELECT、nudge 每 100ms
# 一次 GETDEL = 10 条/s），除以 0.001 会把 0.13 条/s 显示成 133"次/请求"、
# 9.97 条/s 显示成 9967"次/请求"。这正是看板在没流量时冒几百/几 k 的原因。
DEN_ALL = 'sum(rate(inventory_server_handled_total{code="0"}[$__rate_interval]))'
PER_REQ = f'clamp_min({DEN_ALL}, 1)'
# 没有流量时这个比值压根没有意义：成功请求不足 0.5/s 直接让面板无数据，
# 比给一个假数诚实（`and` 的优先级低于 `/`，左式照常算完再被右边筛）。
NO_TRAFFIC = f'and on() ({DEN_ALL} > 0.5)'


def deduct_board() -> dict:
    b = Board(
        "inventory-deduct", "inventory-service / 扣减链路",
        "扣减这条路径自己的看板：吞吐、延迟、拒绝原因、以及「每请求几次 SQL / 几毫秒」这笔单位成本。"
        "总览只回答「服务好不好」，这里回答「扣减为什么慢」。",
        ["inventory", "kratos", "deduct"], VARS_KIND_OP,
    )
    b.row("吞吐与延迟（按 $op / $kind 过滤）")
    b.stat("成功 QPS", f"sum(rate(inventory_server_handled_total{SEL_OK}[$__rate_interval]))", "reqps",
           desc="只算 code=0。和「失败 QPS」分开看：混在一起时，一大堆 400 会把真实吞吐掩盖掉。",
           thresholds=[("text", 0.0)], legend="成功")
    b.stat("失败 QPS", f"sum(rate(inventory_server_handled_total{SEL_ERR}[$__rate_interval]))", "reqps",
           desc="code != 0 的全部请求。它涨而延迟不涨，通常是调用方违约或业务拒绝；它涨且延迟一起涨，才轮到查容量。",
           thresholds=[("green", 0.0), ("yellow", 0.5), ("red", 20)], legend="失败")
    b.stat("p99（当前窗口）",
           'histogram_quantile(0.99, sum by (le) (rate(inventory_server_handling_seconds_bucket'
           f'{SEL}[$__rate_interval])))', "s",
           desc="热点路径的 p99 目标在 20~40ms（并发 200、8.6k QPS 实测 37ms）。贴到 80ms 就是 CI 门槛该拦的位置。",
           thresholds=[("green", 0.0), ("yellow", 0.05), ("red", 0.08)])
    b.stat("在途请求", 'sum(inventory_server_inflight_requests{kind=~"$kind"})', "short",
           desc="过载的第一手信号：它持续贴着并发闸（app.max_inflight）就是 OVERLOADED / 429 的来源，"
                "而不是「下游慢」。")
    b.ts("QPS 按接口",
         [(f"sum by (operation) (rate(inventory_server_handled_total{SEL_OK}[$__rate_interval]))",
           "{{operation}}")], "reqps",
         desc="17 个接口的绝对占比。扣减之外谁在占资源，一眼能看出来。")
    b.ts("延迟分位（p50 / p90 / p99）",
         [('histogram_quantile(0.50, sum by (le) (rate(inventory_server_handling_seconds_bucket'
           f'{SEL}[$__rate_interval])))', "p50"),
          ('histogram_quantile(0.90, sum by (le) (rate(inventory_server_handling_seconds_bucket'
           f'{SEL}[$__rate_interval])))', "p90"),
          ('histogram_quantile(0.99, sum by (le) (rate(inventory_server_handling_seconds_bucket'
           f'{SEL}[$__rate_interval])))', "p99")], "s",
         desc="拉平了协议看总量。要比 http 与 grpc 的差，把 $kind 拆开选单个协议。")

    b.row("拒绝与过载：区分「谁违约」与「谁在忙」")
    b.ts("错误按 code", [(f"sum by (code) (rate(inventory_server_handled_total{SEL_ERR}[$__rate_interval]))",
                      "{{code}}")], "reqps",
         desc="400 调用方违约 / 404 不存在 / 409·412 状态冲突 / 429 过载或限流 / 499 调用方取消 / "
              "504 预算超时 / 500 服务故障。这一段是分诊台。")
    b.ts("错误按 reason", [(f"sum by (reason) (rate(inventory_server_handled_total{SEL_ERR}[$__rate_interval]))",
                        "{{reason}}")], "reqps",
         desc="reason 是比 code 细一层的语义：VALIDATOR 与 INVALID_ARGUMENT 必须分得开（v0.0.10 就是为了这条），"
              "SOLD_OUT / BUCKET_CLOSED 是业务拒绝，不该算进「服务故障」。")
    b.bargauge("窗口内错误次数（按 reason）",
               f"sum by (reason) (increase(inventory_server_handled_total{SEL_ERR}[$__range]))", w=6,
               desc="整个时间范围（$__range）的累计，比 rate 更适合回答「这段时间到底哪类错误最多」。")
    b.ts("过载 / 取消 / 超时",
         [('sum(rate(inventory_server_handled_total{kind=~"$kind",operation=~"$op",'
           'reason="OVERLOADED"}[$__rate_interval]))', "OVERLOADED（本服务主动拒）"),
          ('sum(rate(inventory_server_handled_total{kind=~"$kind",operation=~"$op",'
           'code="499"}[$__rate_interval]))', "499（调用方取消）"),
          ('sum(rate(inventory_server_handled_total{kind=~"$kind",operation=~"$op",'
           'code="504"}[$__rate_interval]))', "504（预算超时）")], "reqps",
         desc="三种「没做成但不是 bug」分开看：OVERLOADED 是本服务自己拒的（该扩容或该限流），"
              "499 是调用方走了（别去优化服务端），504 是预算打满（查下游或超时配置）。")
    b.stat("过载拒绝占比",
           'sum(rate(inventory_server_handled_total{kind=~"$kind",operation=~"$op",'
           'reason="OVERLOADED"}[$__rate_interval])) / '
           f'clamp_min(sum(rate(inventory_server_handled_total{SEL}[$__rate_interval])), 0.0001)',
           "percentunit",
           desc="持续 >1% 说明并发闸在常态性拒绝，容量或闸值该动了；偶发尖峰是压测的特征。",
           thresholds=[("green", 0.0), ("yellow", 0.01), ("red", 0.05)])
    b.row("单位成本：每请求花在哪儿")
    b.stat("每请求 SQL 次数",
           f'sum(rate(inventory_db_query_seconds_count{{op=~"SELECT|INSERT|UPDATE"}}[$__rate_interval])) / '
           f'{PER_REQ} {NO_TRAFFIC}',
           "short", decimals=2,
           desc="缓存是否还在生效的直接代理：v0.0.19 是 2.2 次/请求，v0.0.20 起 0.16（两级读缓存）。"
                "它悄悄爬回 2 就是缓存失效了（TTL 被关、LRU 太小、或者开始 BUCKET_CLOSED 回源）。"
                "分母是全服务成功请求速率（不吃 $kind/$op），成功请求不足 0.5/s 时直接无数据——"
                "空载时后台 loop 仍在跑，给点流量少的时段算这个比值只会得到假数。",
           thresholds=[("green", 0.0), ("yellow", 0.5), ("red", 1.5)])

    b.ts("每请求 SQL 次数（按动词）",
         [(f'sum by (op) (rate(inventory_db_query_seconds_count{{op=~"SELECT|INSERT|UPDATE|COMMIT"}}'
           f'[$__rate_interval])) / {PER_REQ} {NO_TRAFFIC}', "{{op}}")], "short",
         desc="分母是全服务成功请求数。INSERT/COMMIT 每次落账一笔，摊到每个请求上应该远小于 1（攒批）。")
    b.stat("每请求 Redis 命令数",
           f'sum(rate(inventory_redis_cmd_seconds_count[$__rate_interval])) / {PER_REQ} {NO_TRAFFIC}', "short",
           decimals=2,
           desc="热路径只有一次 EVALSHA（扣减 + 在途计数同一个脚本）。它从 1 涨到 3~5，说明每次扣减多了"
                "几次 Redis 往返——常见于回源、补量、幂等标记各自的额外命令。"
                "分母同上（全服务成功请求），无流量时面板无数据。",
           thresholds=[("green", 0.0), ("yellow", 2), ("red", 4)])
    b.ts("每请求耗时归属（SQL / Redis / 等连接）",
         [(f"1000 * sum(rate(inventory_db_query_seconds_sum[$__rate_interval])) / {PER_REQ} {NO_TRAFFIC}",
           "SQL 执行"),
          (f"1000 * sum(rate(inventory_redis_cmd_seconds_sum[$__rate_interval])) / {PER_REQ} {NO_TRAFFIC}",
           "Redis 命令"),
          ("1000 * rate(inventory_db_pool_acquire_seconds_total[$__rate_interval]) / "
           "clamp_min(rate(inventory_db_pool_acquire_total[$__rate_interval]), 0.001)", "等连接（均值）")],
         "ms",
         desc="这张图回答「这一版的时间花在哪一层」。等连接那条涨而 SQL 不涨 = 池子不够；两条一起涨 = 下游整体变慢。"
              "前两条与上面两个比值同分母；第三条是连接池自己的均值，不受流量口径影响。")
    b.ts("Redis 命令分位（p99）",
         [('histogram_quantile(0.99, sum by (le, cmd) (rate(inventory_redis_cmd_seconds_bucket'
           '[$__rate_interval])))', "{{cmd}} p99")], "s",
         desc="扣减路径上只有一次 EVAL/EVALSHA（扣减 + 在途计数在同一个脚本里），它变慢就是 Redis 侧到顶了。")
    b.logs("扣减的失败与慢请求（点 trace_id 跳链路）",
           '{service="inventory"} | json | line_format "{{.level}} {{.msg}} op={{.operation}} '
           'code={{.code}} reason={{.reason}} {{.latency_ms}}ms trace={{.trace_id}}"',
           desc="accesslog 只记失败与慢请求，所以这张日志面板在稳态下是空的——**空就是好的**。")
    b.traces("链路（Tempo，按 trace_id 从日志跳过来）",
             '{ resource.service.name = "inventory-service" }',
             desc="从上面的 trace_id 直接跳。要看单笔扣减的内部顺序（EVAL → 攒批 → INSERT），点开那条 trace。")
    return b.build()


def lock_settle_board() -> dict:
    b = Board(
        "inventory-lock-settle", "inventory-service / 锁单与结算",
        "异步那一半：结算循环的节奏、桶额度的就地补充、关闸排空的判据。"
        "这些信号在总览里没有位置——它们不是「请求」，但直接决定 wq 滞后与能不能安全改库存。",
        ["inventory", "kratos", "settle"], VARS_KIND_OP,
    )
    b.row("结算节奏（一圈 = 单条锁单结算延迟的上界）")
    b.stat("当前轮询间隔", "inventory_settle_interval_seconds", "s",
           desc="空闲退避会把它逐轮翻倍到 settle_backoff_max（默认 30s）。它是 wq 滞后的解释变量，不是目标值："
                "有活的时候它会立刻回到 settle_interval（默认 200ms）。")
    b.stat("本圈已耗时", "inventory_settle_cycle_inflight_seconds", "s",
           desc="持续接近或超过「期望一圈耗时」就是结算跟不上新增锁单——看 candidates 数量与单轮预算。",
           thresholds=[("green", 0.0), ("yellow", 30), ("red", 60)])
    b.stat("一圈耗时 p99",
           'histogram_quantile(0.99, sum by (le) (rate(inventory_settle_cycle_seconds_bucket'
           '[$__rate_interval])))', "s",
           desc="走完一圈要多久 = 某条明细最长等多久才被合并进 wq。它才是「锁单结算延迟」的真上界，"
                "不是 settle_interval。")
    b.stat("结算吞吐（轮/秒）",
           'sum(rate(inventory_settle_rounds_total{result="settled"}[$__rate_interval]))', "short",
           desc="有搬账的轮次速率。和扣减 QPS 的比值告诉你平均几笔扣减攒成一次落账。", decimals=2)
    b.ts("轮次按结果",
         [('sum by (result) (rate(inventory_settle_rounds_total[$__rate_interval]))', "{{result}}")],
         "ops", stack=True,
         desc="settled 有搬账 / idle 纯空转 / busy 全被别人抢锁 / failed 有错。"
              "idle 占满说明退避在工作；busy 持续高说明多 Pod 之间的锁竞争过重。")
    b.ts("单轮耗时（p50 / p99，按结果）",
         [('histogram_quantile(0.50, sum by (le, result) (rate(inventory_settle_batch_seconds_bucket'
           '[$__rate_interval])))', "p50 {{result}}"),
          ('histogram_quantile(0.99, sum by (le, result) (rate(inventory_settle_batch_seconds_bucket'
           '[$__rate_interval])))', "p99 {{result}}")], "s",
         desc="单轮预算 settleRoundBudget=500ms。p99 贴着 200ms（心跳间隔）说明这一轮吃掉了整个心跳。")
    b.ts("一圈耗时 vs 本圈进度",
         [('histogram_quantile(0.50, sum by (le) (rate(inventory_settle_cycle_seconds_bucket'
           '[$__rate_interval])))', "一圈 p50"),
          ('histogram_quantile(0.99, sum by (le) (rate(inventory_settle_cycle_seconds_bucket'
           '[$__rate_interval])))', "一圈 p99"),
          ("inventory_settle_cycle_inflight_seconds", "本圈已耗时")], "s", w=24,
         desc="「本圈已耗时」跑在 p99 之上且不回落，就是结算停在了某个锁单上（通常是等 FOR UPDATE）。")

    b.row("锁单额度就地补充（top-up，ADR-0014）")
    b.ts("补量次数（按触发）",
         [('sum by (trigger) (rate(inventory_lock_topup_total{result="ok"}[$__rate_interval]))',
           "{{trigger}}")], "ops", stack=True,
         desc="auto = 桶余跌破基准量的 threshold_ratio；big_order = 单笔大单把桶搬空前的兜底。"
              "auto 频繁说明阈值算出来的量跟不上消耗速度（看下面那张分位图）。")
    b.ts("补量结果分布",
         [('sum by (trigger, result) (rate(inventory_lock_topup_total[$__rate_interval]))',
           "{{trigger}}/{{result}}")], "ops",
         desc="skipped 是「算出来该补 0」，正常；no_bucket / rebuilt / unknown / error 任一持续出现都要查，"
              "它们意味着桶和锁单已经不同步。")
    b.ts("单次补量额度（p50 / p99）",
         [('histogram_quantile(0.50, sum by (le, trigger) (rate(inventory_lock_topup_quantity_bucket'
           '[$__rate_interval])))', "p50 {{trigger}}"),
          ('histogram_quantile(0.99, sum by (le, trigger) (rate(inventory_lock_topup_quantity_bucket'
           '[$__rate_interval])))', "p99 {{trigger}}")], "short",
         desc="分位长期贴着 1 说明一次只补一点点（阈值太保守，补量变成锯齿高频）；贴着上限说明桶一直在见底。")
    b.ts("补量速率（额度/秒）",
         [('sum by (trigger) (rate(inventory_lock_topup_quantity_sum[$__rate_interval]))', "{{trigger}}")],
         "short",
         desc="每秒搬进桶里的额度。它长期等于扣减速率，说明 DB 额度在持续往缓存里搬——那是有意的，"
              "但要确认 lock_quantity 没被补到超过 max_quantity。")

    b.row("关闸排空（gate drain，ADR-0015）")
    b.ts("排空耗时 p99（按结果）",
         [('histogram_quantile(0.99, sum by (le, result) (rate(inventory_gate_drain_seconds_bucket'
           '[$__rate_interval])))', "{{result}}")], "s",
         desc="ok 时应当是毫秒级（一个 drain_poll + 一次 Redis RTT）。秒级 ok 意味着关闸瞬间正好有大批在途。")
    b.ts("排空次数（按操作与结果）",
         [('sum by (op, result) (rate(inventory_gate_drain_seconds_count[$__rate_interval]))',
           "{{op}}/{{result}}")], "ops",
         desc="op = edit / reclaim / close / handoff。哪条收口路径在频繁关闸，一眼能看出来。")
    b.stat("排空超时占比",
           'sum(rate(inventory_gate_drain_seconds_count{result="timeout"}[$__rate_interval])) / '
           'clamp_min(sum(rate(inventory_gate_drain_seconds_count[$__rate_interval])), 0.0001)',
           "percentunit",
           desc="timeout = 等不到在途计数归零，只能按 drain_timeout 强收（强收时宁可少卖）。"
                "非 0 就说明有请求卡在扣减与落账之间，或者 drain_timeout 配得太紧。", w=12,
           thresholds=[("green", 0.0), ("yellow", 0.001), ("red", 0.01)])
    b.stat("计数漂移（stale）",
           'sum(rate(inventory_gate_drain_seconds_count{result="stale"}[$__rate_interval]))', "ops",
           desc="stale = 在途计数与事实对不上，典型成因是进程崩在「扣减成功」与「落账」之间。"
                "非 0 必须人工核一次，别当成噪声。", decimals=3, w=12,
           thresholds=[("green", 0.0), ("red", 0.0001)])

    b.row("锁单相关的拒绝（从 reason 里捞出来）")
    b.ts("BUCKET_CLOSED / SOLD_OUT / GATE / LOCK",
         [('sum by (reason) (rate(inventory_server_handled_total{code!="0",'
           'reason=~"BUCKET_CLOSED|SOLD_OUT|GATE_.*|LOCK_.*|RECLAIM_.*"}[$__rate_interval]))',
           "{{reason}}")], "reqps",
         desc="BUCKET_CLOSED 是并发争抢的噪声（QPS 高就刷），SOLD_OUT 是真卖完了，GATE_* 是编辑/回收正在进行。"
              "这三者的处置完全不同：第一个重试、第二个别重试、第三个等一会儿。")
    b.logs("收口与补量日志",
           '{service="inventory"} | json | line_format "{{.level}} {{.msg}} {{.operation}} '
           'reason={{.reason}} trace={{.trace_id}}"',
           desc="关闸、排空超时、补量失败都会在这里留下一条 warn；稳态下也是空的。")
    b.traces("链路（Tempo）", '{ resource.service.name = "inventory-service" }', w=24,
             desc="看结算/关闸的内部顺序：gate → drain → settle → SET 快照。")
    return b.build()


def storage_board() -> dict:
    b = Board(
        "inventory-storage", "inventory-service / 存储与依赖",
        "PG 与 Redis 的细分视图：SQL 按动词、连接池、Redis 命令、分区维护，以及「每请求的存储时间预算」。"
        "总览给的是三个 p99，这里回答「慢在哪条动词、是不是在等连接」。",
        ["inventory", "kratos", "storage"], VARS_KIND_OP + VARS_DBOP,
    )
    b.row("SQL")
    b.ts("SQL 速率（按动词）",
         [('sum by (op) (rate(inventory_db_query_seconds_count[$__rate_interval]))', "{{op}}")], "ops",
         desc="COMMIT 的数量就是事务数量。INSERT 远小于 COMMIT = 攒批在起作用；两者接近 = 每笔一个事务。")
    b.ts("SQL 分位（$dbop）",
         [('histogram_quantile(0.50, sum by (le) (rate(inventory_db_query_seconds_bucket'
           '{op=~"$dbop"}[$__rate_interval])))', "p50"),
          ('histogram_quantile(0.90, sum by (le) (rate(inventory_db_query_seconds_bucket'
           '{op=~"$dbop"}[$__rate_interval])))', "p90"),
          ('histogram_quantile(0.99, sum by (le) (rate(inventory_db_query_seconds_bucket'
           '{op=~"$dbop"}[$__rate_interval])))', "p99")], "s",
         desc="按动词分开看。UPDATE 慢通常是 settle 的批量合并拿了 FOR UPDATE；SELECT 慢才轮到索引。")
    b.heatmap("SQL 耗时分布（$dbop）",
              'sum by (le) (rate(inventory_db_query_seconds_bucket{op=~"$dbop"}[$__rate_interval]))',
              desc="分位只给三条线，热力图给的是「主体在哪个量级」。出现第二条亮带通常是慢查询混进来了。")
    b.ts("每请求 SQL 次数（按动词）",
         [(f'sum by (op) (rate(inventory_db_query_seconds_count{{op=~"SELECT|INSERT|UPDATE"}}'
           f'[$__rate_interval])) / {PER_REQ} {NO_TRAFFIC}', "{{op}}")], "short", w=24,
         desc="和扣减链路那张同源，但这里按动词拆开：SELECT 那条是读缓存的体检指标。"
              "分母是全服务成功请求速率，无流量时无数据。")

    b.row("连接池")
    b.ts("池占用率",
         [("inventory_db_pool_conns_total / clamp_min(inventory_db_pool_conns_max, 1)", "占用率"),
          ("inventory_db_pool_conns_idle / clamp_min(inventory_db_pool_conns_max, 1)", "空闲率")],
         "percentunit",
         desc="占用率长期贴着 1 且「等连接」在涨 = MaxConns 不够（先确认 PG 侧 max_connections 还有余量）。")
    b.ts("连接数（total / idle / max）",
         [("inventory_db_pool_conns_total", "total"), ("inventory_db_pool_conns_idle", "idle"),
          ("inventory_db_pool_conns_max", "max")], "short",
         desc="idle 常年 0 是最直接的「池子打满」证据。")
    b.ts("等连接（均值）与获取速率",
         [("1000 * rate(inventory_db_pool_acquire_seconds_total[$__rate_interval]) / "
           "clamp_min(rate(inventory_db_pool_acquire_total[$__rate_interval]), 0.001)", "等连接均值"),
          ("rate(inventory_db_pool_acquire_total[$__rate_interval])", "获取速率")], "ms",
         desc="注意单位不同轴：这条曲线主看形状。均值几十微秒是正常；上到毫秒级才是排队。")
    b.ts("空池 / 被取消的获取",
         [("rate(inventory_db_pool_empty_acquire_total[$__rate_interval])", "空池次数/秒"),
          ("rate(inventory_db_pool_canceled_acquire_total[$__rate_interval])", "被取消次数/秒")],
         "ops",
         desc="空池 = 获取时一条空闲连接都没有（最早期信号，早于「等连接」变慢）。"
              "被取消 = 请求预算耗尽时还在排队，属于调用方 499/504 的来源之一。")

    b.row("Redis")
    b.ts("命令速率（top 8）",
         [('topk(8, sum by (cmd) (rate(inventory_redis_cmd_seconds_count[$__rate_interval])))', "{{cmd}}")],
         "ops",
         desc="热路径是 EVALSHA（扣减 + 在途计数同一个脚本）。GETDEL/EXISTS 类是幂等标记与售完标记。")
    b.ts("命令分位 p99（按命令）",
         [('histogram_quantile(0.99, sum by (le, cmd) (rate(inventory_redis_cmd_seconds_bucket'
           '[$__rate_interval])))', "{{cmd}} p99")], "s",
         desc="EVAL p99 超过 1ms 是扩容判据之一（README §11.1）：桶再多也是同一个槽位，脚本变慢直接压穿 p99。")
    b.stat("孤儿键族（终态未清）",
           "inventory_redis_orphan_families", "short",
           desc="终态锁单/计划残留的键族数。大于 0 说明回收没跑完，等一轮巡检；持续不为 0 要查 reclaim。",
           thresholds=[("green", 0.0), ("yellow", 1), ("red", 50)])
    b.ts("孤儿键族趋势", [("inventory_redis_orphan_families", "孤儿键族"),
                     ('sum(rate(inventory_redis_cmd_seconds_count{cmd=~"del|unlink"}[$__rate_interval]))',
                      "删除速率")], "short",
         desc="巡检在清，删除速率就该 > 0 且孤儿数回落。只涨不清 = 巡检没生效（TTL 是最后的兜底）。", w=18)

    b.row("分区与归档（janitor）")
    b.stat("月分区数（不含 default）", "inventory_partition_month_count", "short", decimals=0,
           desc="应覆盖 当前月 + ahead_months。掉到很小的数是 janitor 停摆的信号。",
           thresholds=[("red", 0.0), ("yellow", 2), ("green", 3)])
    b.stat("default 分区行数", "inventory_partition_default_rows", "short", decimals=0,
           desc="0 = 干净。非 0 说明分区曾漏建、有行写进了兜底分区，需要人工搬回月分区（docs/partitions.md）。",
           thresholds=[("green", 0.0), ("red", 1)])
    b.ts("分区 DDL（创建 / 摘除 / 失败）",
         [('sum by (action, result) (rate(inventory_partition_ddl_total[$__rate_interval]))',
           "{{action}}/{{result}}")], "ops",
         desc="每月各一次是正常的。result=failed 出现就意味着下个月的分区没建上——default 分区会开始接客。")
    b.logs("存储层错误日志",
           '{service="inventory"} | json | line_format "{{.level}} {{.msg}} code={{.code}} '
           'reason={{.reason}} trace={{.trace_id}}"', w=24,
           desc="连接池、Redis、分区这几条路径的失败都会落到这里（accesslog 已过滤掉成功请求）。")
    return b.build()


BOARDS = [
    ("deduct.json", deduct_board()),
    ("lock-settle.json", lock_settle_board()),
    ("storage.json", storage_board()),
]


def validate(name: str, d: dict, known: set[str], live: set[str] | None,
             warn: list[str] | None = None,
             labels: dict[str, set[str]] | None = None) -> list[str]:
    errs: list[str] = []
    ids = [p["id"] for p in d["panels"]]
    if len(ids) != len(set(ids)):
        errs.append(f"{name}: 面板 id 有重复")
    rects: list[tuple] = []
    for p in d["panels"]:
        g = p["gridPos"]
        if g["w"] <= 0 or g["h"] <= 0 or g["x"] < 0 or g["y"] < 0 or g["x"] + g["w"] > 24:
            errs.append(f"{name}: 面板 {p['id']}（{p['title']}）网格越界 {g}")
        if p["type"] == "row":
            continue
        for (x1, y1, x2, y2, tid) in rects:
            if not (g["x"] + g["w"] <= x1 or g["x"] >= x2 or g["y"] + g["h"] <= y1 or g["y"] >= y2):
                errs.append(f"{name}: 面板 {p['id']}（{p['title']}）与 {tid} 重叠")
        rects.append((g["x"], g["y"], g["x"] + g["w"], g["y"] + g["h"], p["id"]))
        for t in p.get("targets", []):
            for m in METRIC_RE.findall(t.get("expr", "") or t.get("query", "")):
                base = strip_suffix(m, known)
                # 只有 inventory_* 是我们自己注册的、能对账；node_/container_/go_/process_ 来自
                # node_exporter、cAdvisor 与 go client，代码里没有它们的定义，跳过。
                if not base.startswith("inventory_"):
                    continue
                if base not in known:
                    errs.append(f"{name}: 面板 {p['id']}（{p['title']}）引用了未知指标 {base}")
                    continue
                if live is not None and base not in live and warn is not None:
                    # 只是提示，不是错：计数器在第一次 WithLabelValues 之前根本不会出现在
                    # /metrics 上（分区 DDL 就是典型——一个月才动一次）。
                    warn.append(f"{name}: {base} 还没出现在活体 /metrics（可能只是还没被观察到）")
                if labels is not None:
                    for metric, sel in SELECTOR_RE.findall(t.get("expr", "")):
                        have = labels.get(metric) or labels.get(strip_suffix(metric, known))
                        if not have:
                            continue
                        for lab in LABEL_RE.findall(sel):
                            if lab == "le" or lab in have:
                                continue
                            errs.append(f"{name}: 面板 {p['id']}（{p['title']}）在 {metric} 上用了 "
                                        f"不存在的 label「{lab}」，可用：{sorted(have)}")
    return errs


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--check", action="store_true", help="只校验，不写文件（CI 用）")
    ap.add_argument("--url", default="", help="对着活的 /metrics 再核一遍（如 http://127.0.0.1:6060/metrics）")
    args = ap.parse_args()

    known = known_metrics()
    if not known:
        print("✗ 没能从代码里解析出指标名——校验器自己坏了，比看板漂移更危险", file=sys.stderr)
        return 1

    live, labels = None, None
    if args.url:
        text = urllib.request.urlopen(args.url, timeout=5).read().decode()
        labels = live_labels(text)
        live = {ln.split("{")[0].split(" ")[0] for ln in text.splitlines()
                if ln.startswith("inventory_")}
        live |= {strip_suffix(n, known) for n in live}

    errs: list[str] = []
    warns: list[str] = []
    for fname, doc in BOARDS:
        path = OUT / fname
        body = json.dumps(doc, ensure_ascii=False, indent=2) + "\n"
        if args.check:
            # --check 校验的是**磁盘上的那份**：有人手改 JSON 引用了错指标时，
            # 报「未知指标 xxx」比只报「与生成器不一致」更有用。
            if not path.exists():
                errs.append(f"{fname}: 文件不存在（跑 make dashboards）")
                errs += validate(fname, doc, known, live, warns, labels)
            else:
                disk = json.loads(path.read_text(encoding="utf-8"))
                errs += validate(fname, disk, known, live, warns, labels)
                if path.read_text(encoding="utf-8") != body:
                    errs.append(f"{fname}: 与生成器不一致（跑 make dashboards）")
        else:
            errs += validate(fname, doc, known, live)
            path.write_text(body, encoding="utf-8")
            print(f"✓ {fname}（{len(doc['panels'])} 个面板）")

    # 总览是手写的，不参与生成，但一起做结构校验：它最容易在改面板时被手滑改坏。
    ov = OUT / "inventory.json"
    if ov.exists():
        errs += validate("inventory.json", json.loads(ov.read_text(encoding="utf-8")), known, live,
                         warns, labels)

    uids = {}
    for f in OUT.glob("*.json"):
        u = json.loads(f.read_text(encoding="utf-8")).get("uid", "")
        if u in uids:
            errs.append(f"uid 重复：{f.name} 与 {uids[u]}")
        uids[u] = f.name

    for w in sorted(set(warns)):
        print("… " + w)
    if errs:
        print("✗ 看板校验失败：", file=sys.stderr)
        for e in errs:
            print("  - " + e, file=sys.stderr)
        return 1
    print(f"✓ 看板结构 / 指标名 / uid 全部通过（{len(BOARDS) + (1 if ov.exists() else 0)} 张）")
    return 0


if __name__ == "__main__":
    sys.exit(main())
