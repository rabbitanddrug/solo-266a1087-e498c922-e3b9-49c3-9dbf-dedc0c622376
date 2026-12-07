#!/usr/bin/env python3
"""Linux 样例转码工作进程（转码与慢盘写盘解耦）。

每一路（worker1 / worker2）由两个同脚本、不同角色的 OS 进程协作：

* ``transcode`` 角色（默认）：转码主实例。PID 写入 ``<NAME>.pid``，
  是取证服务 SIGSTOP/SIGCONT 的对象（与旧版语义一致）。转码循环每拍推进
  任务号 / 已转帧数 / 当前实例累计拍数，然后把“最新待写进度”以原子替换
  写入 ``<NAME>.pending.json``。这一步只是同目录临时文件 + rename，
  不模拟慢盘，因此转码循环永不被写盘拖慢。

* ``writer`` 角色：慢盘写盘进程。PID 写入 ``<NAME>.writer.pid``。
  它循环查看 ``<NAME>.pending.json`` 这个“每路只留最新一份”的待写槽：
  发现新拍数后，先按可配置延时 ``WORKER_WRITE_DELAY`` 模拟慢盘服务时间，
  延时结束后再重读一次最新 pending（把慢盘期间新产生的进度合并进本次
  写盘），最后原子替换正式现场文件 ``<NAME>.json``，并维护“当前转码
  实例的成功写盘次数”。

为什么写盘必须是独立进程而不是同进程线程：取证轮次（以及页面上的预先
暂停）向 ``<NAME>.pid`` 发 SIGSTOP，内核会冻结整个转码进程（含其写盘
线程）。若写盘只是线程，被暂停一路的最后一份待写进度永远无法落盘，
报告也就拿不到“停稳时的实际任务号/帧数”。独立 writer 不接收 SIGSTOP，
转码停稳后它仍能把最后一份最新 pending 追写到现场文件。

取证准确性协议：采集方在停稳后并发轮询，只有当 ``<NAME>.json`` 中的
``ticks_total`` / ``pid`` 与 ``<NAME>.pending.json`` 完全一致（慢盘已
追上最新待写进度）且读取瞬间转码进程处于 T 态时，读数才采信；停顿上限
内仍追不平则本轮作废，由 web 端按原规则恢复进程。

所有写盘均为同目录临时文件 + os.replace，读取方永远只会看到完整 JSON。
"""
from __future__ import annotations

import json
import os
import sys
import tempfile
import time
from typing import Any, Optional

DATA_DIR = os.environ.get("FORENSICS_DATA_DIR", "/data")
NAME = os.environ.get("WORKER_NAME", "worker1")
ROLE = os.environ.get("WORKER_ROLE", "transcode").strip().lower()
INTERVAL = float(os.environ.get("WORKER_INTERVAL", "0.2"))
FRAMES_PER_TASK = int(os.environ.get("WORKER_FRAMES_PER_TASK", "12"))
FRAMES_PER_TICK = int(os.environ.get("WORKER_FRAMES_PER_TICK", "1"))
# writer 轮询待写槽的间隔（秒）
POLL_INTERVAL = float(os.environ.get("WORKER_WRITER_POLL", "0.02"))
# 慢盘模拟延时的代码内兜底默认；Docker Compose / run-local 会显式传入。
DEFAULT_WRITE_DELAY = float(
    os.environ.get("WORKER_WRITE_DELAY", os.environ.get("WRITE_DELAY", "0"))
)

PENDING_PATH = os.path.join(DATA_DIR, f"{NAME}.pending.json")
STATE_PATH = os.path.join(DATA_DIR, f"{NAME}.json")
PID_PATH = os.path.join(DATA_DIR, f"{NAME}.pid")
WRITER_PID_PATH = os.path.join(DATA_DIR, f"{NAME}.writer.pid")
DISK_CONFIG_PATH = os.path.join(DATA_DIR, "disk_config.json")


# --------------------------------------------------------------------------- #
# 基础文件工具
# --------------------------------------------------------------------------- #
def atomic_write_json(path: str, payload: dict[str, Any]) -> None:
    """同目录临时文件 + fsync + os.replace，保证读者只看到完整 JSON。"""
    os.makedirs(os.path.dirname(path) or ".", exist_ok=True)
    fd, tmp = tempfile.mkstemp(prefix=f".{NAME}.", suffix=".tmp", dir=os.path.dirname(path))
    try:
        with os.fdopen(fd, "w") as fh:
            json.dump(payload, fh)
            fh.flush()
            os.fsync(fh.fileno())
        os.replace(tmp, path)
    except BaseException:
        try:
            os.unlink(tmp)
        except OSError:
            pass
        raise


def read_json(path: str) -> Optional[dict[str, Any]]:
    try:
        with open(path, "r", encoding="utf-8") as fh:
            data = json.load(fh)
        return data if isinstance(data, dict) else None
    except (OSError, ValueError):
        return None


def write_pid_file(path: str) -> None:
    os.makedirs(DATA_DIR, exist_ok=True)
    with open(path, "w", encoding="utf-8") as fh:
        fh.write(str(os.getpid()))


def current_write_delay() -> float:
    """当前模拟写盘延时（秒）。

    优先级：网页/接口写入的 ``disk_config.json`` 运行时配置 >
    按路环境变量 ``WORKER_<NAME>_WRITE_DELAY`` > 全局
    ``WORKER_WRITE_DELAY`` / ``WRITE_DELAY`` > 代码默认 0。
    writer 每次写盘前都重新读取，因此页面改延时可即时生效。
    """
    cfg = read_json(DISK_CONFIG_PATH)
    if cfg is not None:
        value = cfg.get("write_delay")
        if isinstance(value, (int, float)) and not isinstance(value, bool):
            return max(0.0, float(value))
    lane_env = f"WORKER_{NAME.upper().replace('-', '_')}_WRITE_DELAY"
    for raw in (os.environ.get(lane_env),
                os.environ.get("WORKER_WRITE_DELAY"),
                os.environ.get("WRITE_DELAY")):
        if raw is None or raw == "":
            continue
        try:
            return max(0.0, float(raw))
        except ValueError:
            continue
    return max(0.0, DEFAULT_WRITE_DELAY)


# --------------------------------------------------------------------------- #
# transcode 角色：转码主实例，永不阻塞在写盘上
# --------------------------------------------------------------------------- #
def run_transcode() -> int:
    write_pid_file(PID_PATH)
    # 样例进程不需要特殊信号处理：SIGSTOP/SIGCONT 不可捕获，由内核默认处理，
    # 这正是“暂停瞬间转码计数冻结”所依赖的语义。
    task_id = 1
    frames = 0
    ticks_total = 0

    def publish() -> None:
        # 最新待写槽：每次都是整份覆盖，天然“每路只保留最新待写进度”。
        snapshot = {
            "worker": NAME,
            "role": "transcode",
            "pid": os.getpid(),
            "task_id": task_id,
            "frames_done": frames,
            "ticks_total": ticks_total,
            "updated_at": time.time(),
        }
        atomic_write_json(PENDING_PATH, snapshot)

    publish()  # 启动即发布首份待写进度
    while True:
        time.sleep(INTERVAL)
        frames += FRAMES_PER_TICK
        ticks_total += 1
        if frames >= FRAMES_PER_TASK:
            task_id += 1
            frames = 0
        publish()


# --------------------------------------------------------------------------- #
# writer 角色：慢盘写盘 + 最新进度合并
# --------------------------------------------------------------------------- #
def run_writer() -> int:
    write_pid_file(WRITER_PID_PATH)

    writes_ok = 0          # 当前转码实例的成功写盘次数
    instance_pid: Optional[int] = None
    last_ticks: Optional[int] = None
    bootstrapped = False   # 首份现场立即落盘，避免 Compose 启动后页面长时间无现场

    while True:
        pending = read_json(PENDING_PATH)
        if pending is None:
            time.sleep(POLL_INTERVAL)
            continue

        pend_pid = pending.get("pid")
        pend_ticks = pending.get("ticks_total")
        # 同一份待写进度（同实例、同拍数）不重复写盘
        if pend_pid == instance_pid and pend_ticks == last_ticks:
            time.sleep(POLL_INTERVAL)
            continue

        # 模拟慢盘：写盘服务时间。期间转码仍在推进并覆盖 pending 槽，
        # 所以延时结束后必须重读“最新”一份，把积压的多拍合并成一次写盘。
        # 首份现场不等延时，保证服务/页面启动后很快能读到正式文件。
        delay = 0.0 if not bootstrapped else current_write_delay()
        if delay > 0:
            time.sleep(delay)

        newest = read_json(PENDING_PATH) or pending
        new_pid = newest.get("pid", pend_pid)
        new_ticks = newest.get("ticks_total", pend_ticks)

        # 转码实例可能已被看护脚本重新拉起（PID 变化、拍数归零）：
        # 成功写盘计数按“当前实例”重新累计。
        if new_pid != instance_pid:
            instance_pid = new_pid
            writes_ok = 0

        writes_ok += 1
        payload = {
            "worker": NAME,
            # pid 始终指向转码主实例（取证信号与读数归属的实例）
            "pid": new_pid,
            "writer_pid": os.getpid(),
            "task_id": newest.get("task_id"),
            "frames_done": newest.get("frames_done"),
            "ticks_total": new_ticks,
            "writes_ok": writes_ok,
            "write_delay": delay,
            "updated_at": time.time(),
        }
        try:
            atomic_write_json(STATE_PATH, payload)
        except OSError as exc:
            # 写盘失败不计成功次数；下一轮重试同一份最新进度。
            writes_ok -= 1
            print(f"[writer:{NAME}] write failed: {exc!r}", file=sys.stderr,
                  flush=True)
            time.sleep(POLL_INTERVAL)
            continue

        last_ticks = new_ticks
        bootstrapped = True


def main() -> int:
    os.makedirs(DATA_DIR, exist_ok=True)
    if ROLE == "writer":
        return run_writer()
    if ROLE == "transcode":
        return run_transcode()
    print(f"未知 WORKER_ROLE={ROLE!r}，应为 transcode 或 writer", file=sys.stderr)
    return 2


if __name__ == "__main__":
    try:
        sys.exit(main())
    except KeyboardInterrupt:
        sys.exit(130)
