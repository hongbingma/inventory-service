#!/usr/bin/env bash
# 容量回归门槛：**判比值，不判绝对值**。
#
#   scripts/bench-gate.sh                       # 默认 b64 对 b2、并发 100、比值 >= 1.5
#   MIN_RATIO=2.0 scripts/bench-gate.sh         # 收紧
#   P99_MAX=0 scripts/bench-gate.sh             # 关掉 p99 门槛（只判比值与错误率）
#
# 为什么是比值：绝对 QPS/p99 随宿主机浮动（本机 2 vCPU 上 b64|c100 是 5831 QPS，
# 换台机器就变），拿它当门槛必然假红。但「攒批有没有生效」是机制问题，与机器无关：
# 实测 5831 / 1658 ≈ 3.5，取 1.5 留足余量；一旦批量失效、自适应窗口被打回固定窗口、
# 或者每请求多打两条 SQL，这个比值立刻掉下来。
#
# 退出码：0 通过 / 1 环境问题（服务起不来）/ 2 比值不达标 / 3 错误率或 p99 超阈。
set -uo pipefail
cd "$(dirname "$0")/.."
. scripts/_bench.sh

CONF=${CONF:-configs/config.bench.yaml}
HEALTH=${HEALTH:-http://127.0.0.1:8000/healthz}
WORK=${WORK:-/tmp/inventory-gate}
CONC=${CONC:-100}
DURATION=${DURATION:-20s}
WARMUP=${WARMUP:-2s}
BATCH_HI=${BATCH_HI:-64}
BATCH_LO=${BATCH_LO:-2}
MIN_RATIO=${MIN_RATIO:-1.5}
P99_MAX=${P99_MAX:-80ms}

mkdir -p "$WORK"
[ -x bin/inventory-service ] && [ -x bin/loadtest ] || { echo "先 make build && go build -o bin/loadtest ./cmd/loadtest"; exit 1; }

run_one() { # run_one <batch_size> <报告文件> [额外的 loadtest 参数...]
  local bs=$1 out=$2; shift 2
  echo "== batch_size=$bs, 并发 $CONC, $DURATION =="
  ./bin/loadtest load --proto grpc --concurrency "$CONC" --duration "$DURATION" --warmup "$WARMUP" \
    --progress 0 "$@" >"$out" 2>&1
  local rc=$?
  grep -E '^(并发|延迟)' "$out" || true
  return $rc
}

svc_restart "$BATCH_HI" || exit 1
# 高档位：错误率必须为 0，p99 作为数量级回归门槛（默认 80ms，远高于实测的 27ms）。
run_one "$BATCH_HI" "$WORK/hi.txt" --max-error-rate 0 ${P99_MAX:+--max-p99 "$P99_MAX"}
rc=$?
[ $rc -eq 0 ] || { echo "✗ 高档位未通过（退出码 $rc）：见 $WORK/hi.txt"; exit 3; }

svc_restart "$BATCH_LO" || exit 1
run_one "$BATCH_LO" "$WORK/lo.txt" --max-error-rate 0
rc=$?
[ $rc -eq 0 ] || { echo "✗ 低档位未通过（退出码 $rc）：见 $WORK/lo.txt"; exit 3; }

HI_QPS=$(qps_of "$WORK/hi.txt")
LO_QPS=$(qps_of "$WORK/lo.txt")
if [ -z "${HI_QPS:-}" ] || [ -z "${LO_QPS:-}" ] || [ "${LO_QPS:-0}" -le 0 ]; then
  echo "✗ 没解析到 QPS（hi=$HI_QPS lo=$LO_QPS），看 $WORK/hi.txt 与 $WORK/lo.txt"; exit 1
fi

RATIO=$(awk -v a="$HI_QPS" -v b="$LO_QPS" 'BEGIN{printf "%.2f", a/b}')
echo
echo "batch=$BATCH_HI: $HI_QPS QPS"
echo "batch=$BATCH_LO: $LO_QPS QPS"
echo "比值: $RATIO（门槛 >= $MIN_RATIO）"

if awk -v r="$RATIO" -v m="$MIN_RATIO" 'BEGIN{exit !(r+0 >= m+0)}'; then
  echo "✓ 通过：攒批仍然有效"
  exit 0
fi
echo "✗ 比值 $RATIO < $MIN_RATIO：攒批没生效 —— 先查 batch_size 是否真被读到、"
echo "  自适应窗口是否被打回固定窗口、每请求 SELECT 条数是否退化（docs/capacity.md §3）"
exit 2
