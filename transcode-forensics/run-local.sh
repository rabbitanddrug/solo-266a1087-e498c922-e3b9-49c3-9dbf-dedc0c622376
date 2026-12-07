#!/usr/bin/env bash
# 无 Docker 环境下的本机联调入口（生产交付仍以 docker-compose.yml 为准）。
# 用法：./run-local.sh [数据目录]
set -eu

ROOT_DIR="$(cd "$(dirname "$0")" && pwd)"
DATA_DIR="${1:-$ROOT_DIR/data}"
mkdir -p "$DATA_DIR"
export FORENSICS_DATA_DIR="$DATA_DIR"
export WORKER_NAMES="worker1 worker2"
export WORKER_INTERVAL="0.2"
# 慢盘写盘模拟延时（秒），可用环境变量覆盖，例如：WORKER_WRITE_DELAY=2 ./run-local.sh
export WORKER_WRITE_DELAY="${WORKER_WRITE_DELAY:-0.5}"

cleanup() {
  for n in $WORKER_NAMES; do
    for pidfile in "$DATA_DIR/$n.pid" "$DATA_DIR/$n.writer.pid"; do
      [ -f "$pidfile" ] && kill -CONT "$(cat "$pidfile")" 2>/dev/null || true
      [ -f "$pidfile" ] && kill "$(cat "$pidfile")" 2>/dev/null || true
    done
  done
  [ -n "${SUP_PID:-}" ] && kill "$SUP_PID" 2>/dev/null || true
}
trap cleanup EXIT

WORKER_NAMES="$WORKER_NAMES" FORENSICS_DATA_DIR="$DATA_DIR" \
  WORKER_INTERVAL="$WORKER_INTERVAL" WORKER_WRITE_DELAY="$WORKER_WRITE_DELAY" \
  WORKER_SCRIPT="$ROOT_DIR/workers/sample_worker.py" \
  sh "$ROOT_DIR/workers/entrypoint.sh" &
SUP_PID=$!

# 等全部 pid 文件就绪
for i in $(seq 1 50); do
  [ -f "$DATA_DIR/worker1.pid" ] && [ -f "$DATA_DIR/worker2.pid" ] \
    && [ -f "$DATA_DIR/worker1.writer.pid" ] && [ -f "$DATA_DIR/worker2.writer.pid" ] && break
  sleep 0.1
done

PORT="${PORT:-8000}" python3 "$ROOT_DIR/web/app.py"
