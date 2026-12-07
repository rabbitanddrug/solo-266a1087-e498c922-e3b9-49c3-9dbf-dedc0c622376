#!/usr/bin/env python3
"""Linux 样例转码工作进程。

进程持续推进“任务号 / 已转帧数”，并以原子替换方式把现场写入 JSON 状态文件。
被 SIGSTOP 暂停时，本进程完全停止，状态文件也随之冻结；收到 SIGCONT 后继续。
状态文件即取证页面采集的现场。
"""
import json
import os
import signal
import sys
import tempfile
import time

DATA_DIR = os.environ.get("FORENSICS_DATA_DIR", "/data")
NAME = os.environ.get("WORKER_NAME", "worker1")
INTERVAL = float(os.environ.get("WORKER_INTERVAL", "0.2"))
FRAMES_PER_TASK = int(os.environ.get("WORKER_FRAMES_PER_TASK", "12"))
FRAMES_PER_TICK = int(os.environ.get("WORKER_FRAMES_PER_TICK", "1"))

STATE_PATH = os.path.join(DATA_DIR, f"{NAME}.json")
PID_PATH = os.path.join(DATA_DIR, f"{NAME}.pid")


def write_state(task_id: int, frames: int) -> None:
    payload = {
        "worker": NAME,
        "pid": os.getpid(),
        "task_id": task_id,
        "frames_done": frames,
        "updated_at": time.time(),
    }
    # 同目录临时文件 + os.replace，保证读取方只会看到完整 JSON
    fd, tmp = tempfile.mkstemp(prefix=f".{NAME}.", suffix=".tmp", dir=DATA_DIR)
    try:
        with os.fdopen(fd, "w") as fh:
            json.dump(payload, fh)
            fh.flush()
            os.fsync(fh.fileno())
        os.replace(tmp, STATE_PATH)
    except BaseException:
        try:
            os.unlink(tmp)
        except OSError:
            pass
        raise


def main() -> int:
    os.makedirs(DATA_DIR, exist_ok=True)
    with open(PID_PATH, "w") as fh:
        fh.write(str(os.getpid()))

    # 样例进程不需要特殊信号处理：SIGSTOP/SIGCONT 不可捕获，由内核默认处理，
    # 这正是“暂停现场冻结”所依赖的语义。
    _ = signal.SIGSTOP

    task_id = 1
    frames = 0
    write_state(task_id, frames)
    while True:
        time.sleep(INTERVAL)
        frames += FRAMES_PER_TICK
        if frames >= FRAMES_PER_TASK:
            task_id += 1
            frames = 0
        write_state(task_id, frames)


if __name__ == "__main__":
    try:
        sys.exit(main())
    except KeyboardInterrupt:
        sys.exit(130)
