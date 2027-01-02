#!/usr/bin/env bash
# 压测脚本共用的几个动作：重启服务 / 等就绪 / 从报告里取 QPS。
# 被 capacity-matrix.sh 与 bench-gate.sh source，不单独执行。
#
# 约定：调用方已经 cd 到仓库根，且 WORK / CONF / HEALTH 三个变量有值。

svc_restart() { # svc_restart <batch_size>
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

svc_running() {
  [ "$(curl -s -o /dev/null -w '%{http_code}' "$HEALTH" 2>/dev/null)" = "200" ]
}

qps_of() { # qps_of <报告文件>
  grep -o 'QPS [0-9]*' "$1" | head -1 | awk '{print $2}'
}

p99_of() { # p99_of <报告文件>
  grep -o 'p99 [0-9.]*ms' "$1" | head -1 | sed 's/[^0-9.]//g'
}
