#!/usr/bin/env bash
# 容量矩阵：同一台机上只变 batch_size 与并发，量"吞吐"与"每请求成本结构"。
#
#   scripts/capacity-matrix.sh                 # 默认 batch 2/64/256 × 并发 5/20/100/200
#   BATCHES="64 256" CONCS="100 200" scripts/capacity-matrix.sh
#
# 每轮：改 yaml 的 batch_size → 重启服务 → 抓一次 /metrics 快照 → 压一轮 → 再抓快照，
# 两次快照相减再除以服务端成功扣减数 = "每请求"的 SQL / Redis / 提交次数。
# 结果与读数口径见 docs/capacity.md。
set -uo pipefail
cd "$(dirname "$0")/.."

CONF=${CONF:-configs/config.bench.yaml}
BATCHES=${BATCHES:-"2 64 256"}
CONCS=${CONCS:-"5 20 100 200"}
DURATION=${DURATION:-20s}
WARMUP=${WARMUP:-2s}
METRICS=${METRICS:-http://127.0.0.1:6060/metrics}
HEALTH=${HEALTH:-http://127.0.0.1:8000/healthz}
WORK=${WORK:-/tmp/inventory-capacity}
RES=${RES:-$WORK/results.txt}

mkdir -p "$WORK"
: > "$RES"

snap() { curl -s "$METRICS" > "$1"; }

restart() {  # restart <batch_size>
  local bs=$1 pid
  pid=$(pgrep -f "bin/inventory-service -conf" | head -1)
  [ -n "${pid:-}" ] && kill "$pid" 2>/dev/null && sleep 1
  sed "s/^  batch_size: .*/  batch_size: $bs/" "$CONF" > "$WORK/bench-$bs.yaml"
  setsid nohup ./bin/inventory-service -conf "$WORK/bench-$bs.yaml" >"$WORK/svc-$bs.log" 2>&1 </dev/null &
  for _ in $(seq 1 40); do
    [ "$(curl -s -o /dev/null -w '%{http_code}' "$HEALTH")" = "200" ] && return 0
    sleep 0.5
  done
  echo "服务没起来（batch_size=$bs）"; tail -5 "$WORK/svc-$bs.log"; return 1
}

for bs in $BATCHES; do
  restart "$bs" || exit 1
  for conc in $CONCS; do
    snap "$WORK/m_before.txt"
    ./bin/loadtest load --proto grpc --concurrency "$conc" --duration "$DURATION" --warmup "$WARMUP" \
      --progress 0 > "$WORK/out-$bs-$conc.txt" 2>&1
    snap "$WORK/m_after.txt"

    python3 - "$bs" "$conc" "$WORK" >> "$RES" <<'PY'
import re, sys
bs, conc, work = sys.argv[1], sys.argv[2], sys.argv[3]

def grab(path):
    d = {}
    for line in open(path):
        if line.startswith('#'):
            continue
        m = re.match(r'([a-zA-Z_:]+)(\{[^}]*\})? (\S+)$', line.strip())
        if m:
            d[(m.group(1), m.group(2) or '')] = float(m.group(3))
    return d

a, b = grab(f'{work}/m_before.txt'), grab(f'{work}/m_after.txt')

def delta(name, label_filter=''):
    return sum(v - a.get((n, l), 0.0) for (n, l), v in b.items()
               if n == name and (not label_filter or label_filter in l))

sel    = delta('inventory_db_query_seconds_count', 'op="SELECT"')
ins    = delta('inventory_db_query_seconds_count', 'op="INSERT"')
com    = delta('inventory_db_query_seconds_count', 'op="COMMIT"')
bgn    = delta('inventory_db_query_seconds_count', 'op="BEGIN"')
dbsum  = delta('inventory_db_query_seconds_sum')
rdcmd  = delta('inventory_redis_cmd_seconds_count')
rdsum  = delta('inventory_redis_cmd_seconds_sum')
acqsum = delta('inventory_db_pool_acquire_seconds_sum')
acc    = delta('inventory_db_pool_empty_acquire_total')

out = open(f'{work}/out-{bs}-{conc}.txt').read()
pick = lambda p: (re.search(p, out).group(1) if re.search(p, out) else '?')
qps, mean, p50, p99, req = pick(r'QPS (\d+)'), pick(r'mean (\S+)'), pick(r'p50 (\S+)'), pick(r'p99 (\S+)'), pick(r'成功 (\d+)')
q, r = float(qps) if qps != '?' else 0.0, float(req) if req != '?' else 0.0
per = lambda x: (x / r if r else 0)
print(f"batch={bs:>3} conc={conc:>3} | QPS {q:7.0f} | mean {mean:>7} p50 {p50:>7} p99 {p99:>8} | "
      f"每请求 SQL-SELECT {per(sel):5.2f} INSERT {per(ins):5.2f} BEGIN {per(bgn):5.2f} COMMIT {per(com):5.2f} | "
      f"Redis cmd {per(rdcmd):4.2f} | DB 时间/请求 {per(dbsum)*1000:6.2f}ms | Redis 时间/请求 {per(rdsum)*1000:5.2f}ms | "
      f"等连接/请求 {per(acqsum)*1000:5.2f}ms (取满 {int(acc)})")
PY
    tail -1 "$RES"
  done
done

echo "== 全部结果 =="
cat "$RES"
