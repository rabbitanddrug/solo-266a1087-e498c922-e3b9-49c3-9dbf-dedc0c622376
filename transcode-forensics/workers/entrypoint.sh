#!/bin/sh
# 启动并看护两个样例转码工作进程；进程退出后自动重新拉起（模拟生产侧守护）。
# 重新拉起时新的 PID 会写入 pid 文件，取证服务据此判定“进程已退出（PID 已变更）”。
set -u

DATA_DIR="${FORENSICS_DATA_DIR:-/data}"
mkdir -p "$DATA_DIR"

WORKERS="${WORKER_NAMES:-worker1 worker2}"
INTERVAL="${WORKER_INTERVAL:-0.2}"

WORKER_SCRIPT="${WORKER_SCRIPT:-/opt/workers/sample_worker.py}"

start_worker() {
  name="$1"
  WORKER_NAME="$name" FORENSICS_DATA_DIR="$DATA_DIR" WORKER_INTERVAL="$INTERVAL" \
    python3 -u "$WORKER_SCRIPT" &
  echo "started $name pid=$!"
}

for name in $WORKERS; do
  start_worker "$name"
done

# 等待两个 pid 文件就绪，避免看护循环在进程启动窗口内误判“已退出”
for name in $WORKERS; do
  i=0
  while [ "$i" -lt 100 ] && [ ! -s "$DATA_DIR/$name.pid" ]; do
    i=$((i + 1))
    sleep 0.05
  done
done

shutdown() {
  for name in $WORKERS; do
    pid=$(cat "$DATA_DIR/$name.pid" 2>/dev/null || echo "")
    [ -n "$pid" ] && kill -CONT "$pid" 2>/dev/null
    [ -n "$pid" ] && kill "$pid" 2>/dev/null
  done
  exit 0
}
trap shutdown TERM INT

# 看护循环：任一子进程退出则按原名称重新启动（新 pid 文件由新进程自行写入）
while true; do
  for name in $WORKERS; do
    pid=$(cat "$DATA_DIR/$name.pid" 2>/dev/null || echo "")
    if [ -z "$pid" ] || ! kill -0 "$pid" 2>/dev/null; then
      echo "worker $name pid=${pid:-unknown} exited, respawning at $(date -u +%FT%TZ)"
      start_worker "$name"
    fi
  done
  sleep 0.25
done