#!/bin/sh
# 启动并看护每一路样例转码链路：
#   <name>            -> sample_worker.py WORKER_ROLE=transcode（转码主实例，
#                        PID 写入 <name>.pid，取证服务对它发 SIGSTOP/SIGCONT）
#   <name>-writer     -> sample_worker.py WORKER_ROLE=writer（慢盘写盘进程，
#                        PID 写入 <name>.writer.pid，独立于转码进程，暂停期间
#                        仍可把最新待写进度追写到现场 JSON）
# 任一进程退出则按原名称/角色自动重新拉起（新 PID 写入对应 pid 文件；
# 取证服务据此判定“进程已退出（PID 已变更）”，writer 还会按新转码实例
# 把成功写盘计数归零重计）。
set -u

DATA_DIR="${FORENSICS_DATA_DIR:-/data}"
mkdir -p "$DATA_DIR"

WORKERS="${WORKER_NAMES:-worker1 worker2}"
INTERVAL="${WORKER_INTERVAL:-0.2}"
WRITE_DELAY="${WORKER_WRITE_DELAY:-${WRITE_DELAY:-0}}"

WORKER_SCRIPT="${WORKER_SCRIPT:-/opt/workers/sample_worker.py}"

start_role() {
  name="$1"
  role="$2"
  WORKER_NAME="$name" \
  WORKER_ROLE="$role" \
  FORENSICS_DATA_DIR="$DATA_DIR" \
  WORKER_INTERVAL="$INTERVAL" \
  WORKER_WRITE_DELAY="$WRITE_DELAY" \
    python3 -u "$WORKER_SCRIPT" &
  echo "started $name ($role) pid=$!"
}

for name in $WORKERS; do
  start_role "$name" transcode
  start_role "$name" writer
done

# 等待全部 pid 文件就绪，避免看护循环在进程启动窗口内误判“已退出”
for name in $WORKERS; do
  for pidfile in "$DATA_DIR/$name.pid" "$DATA_DIR/$name.writer.pid"; do
    i=0
    while [ "$i" -lt 100 ] && [ ! -s "$pidfile" ]; do
      i=$((i + 1))
      sleep 0.05
    done
  done
done

shutdown() {
  for name in $WORKERS; do
    for pidfile in "$DATA_DIR/$name.pid" "$DATA_DIR/$name.writer.pid"; do
      pid=$(cat "$pidfile" 2>/dev/null || echo "")
      [ -n "$pid" ] && kill -CONT "$pid" 2>/dev/null
      [ -n "$pid" ] && kill "$pid" 2>/dev/null
    done
  done
  exit 0
}
trap shutdown TERM INT

# 看护循环：任一角色进程退出则按原角色重新启动
while true; do
  for name in $WORKERS; do
    for spec in "transcode:$DATA_DIR/$name.pid" "writer:$DATA_DIR/$name.writer.pid"; do
      role="${spec%%:*}"
      pidfile="${spec#*:}"
      pid=$(cat "$pidfile" 2>/dev/null || echo "")
      if [ -z "$pid" ] || ! kill -0 "$pid" 2>/dev/null; then
        echo "worker $name $role pid=${pid:-unknown} exited, respawning at $(date -u +%FT%TZ)"
        start_role "$name" "$role"
      fi
    done
  done
  sleep 0.25
done
