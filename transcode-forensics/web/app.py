"""转码队列卡住取证服务（慢盘解耦版）。

场景：两个样例转码工作进程持续推进各自的“任务号 / 已转帧数”。每个路的
转码主进程不再同步等待现场文件写盘：转码每拍只把最新进度放入
``<name>.pending.json`` 待写槽（每路仅保留最新一份），独立的 writer 进程
按可配置延时模拟慢盘并把合并后的最新进度原子写入 ``<name>.json``。

值班员在网页上预先暂停/恢复任意转码主进程，设置停顿上限和两路采集延时，
然后发起一轮取证采集。

采集规则（与需求逐条对应）：
1. 一次只采一轮：全局轮次锁，进行中的轮次未结束前拒绝新轮次（409）。
2. 从本轮开始（第一条暂停指令前后的 t0）起计时，停顿上限覆盖整个轮次；
   本轮开始前就已暂停的进程不重复发 SIGSTOP，其停顿区间从 t0 起算。
3. 只采信准确且停稳的读数：采集线程并发轮询，读取瞬间转码主进程必须处于
   stopped（T 态），且正式现场 ``<name>.json`` 的拍数/实例 PID 必须与最新
   待写槽 ``<name>.pending.json`` 一致（慢盘已追上）。任一条件不满足，该路
   继续等待；到停顿上限仍拿不到准确读数则该轮判失败、报告作废。
4. 超时即失败：到达停顿上限立刻判失败并进入恢复流程，**不等待仍在 sleep
   的慢采集线程返回**，迟到结果直接丢弃。
5. 进程退出即失败：预检、停稳确认、采集验收三个环节均检查存活与 PID 一致；
   样例由看护脚本自动重新拉起，PID 变更同样判退出，本轮报告作废。
6. 轮末恢复：无论成败，立即对“本轮亲手暂停且仍存活（PID 未变）”的转码
   主进程发 SIGCONT；本轮前就暂停的进程保持暂停。writer 进程从不被暂停，
   不在恢复范围内。
7. 实际停顿时长：按转码主进程在本轮时间窗内处于 stopped 的区间求和，
   页面逐进程展示。
8. 页面分路展示当前转码实例的累计转码拍数（pending 槽实时值）与成功写盘
   次数（正式现场中的 writes_ok），并可通过 /api/disk-config 调整模拟
   写盘延时（Compose 也可用 WORKER_WRITE_DELAY 配置）。
"""
from __future__ import annotations

import errno
import json
import os
import signal
import tempfile
import threading
import time
from dataclasses import dataclass, field
from typing import Any, Optional

from flask import Flask, jsonify, render_template, request

DATA_DIR = os.environ.get("FORENSICS_DATA_DIR", "/data")
WORKER_NAMES = os.environ.get("WORKER_NAMES", "worker1 worker2").split()
# 停顿上限与采集延时的页面可填范围（秒），防止误填超长等待
MIN_PAUSE_LIMIT = 0.5
MAX_PAUSE_LIMIT = 120.0
MAX_COLLECT_DELAY = 60.0
# 页面可调的慢盘写盘模拟延时范围（秒）
MAX_DISK_WRITE_DELAY = 30.0
# 采集线程轮询“停稳 + 已追平”的间隔（秒）
ACCURACY_POLL_INTERVAL = 0.05

os.makedirs(DATA_DIR, exist_ok=True)

app = Flask(__name__)


# --------------------------------------------------------------------------- #
# 进程与状态文件操作
# --------------------------------------------------------------------------- #
def _pid_file(name: str) -> str:
    return os.path.join(DATA_DIR, f"{name}.pid")


def _writer_pid_file(name: str) -> str:
    return os.path.join(DATA_DIR, f"{name}.writer.pid")


def _state_file(name: str) -> str:
    return os.path.join(DATA_DIR, f"{name}.json")


def _pending_file(name: str) -> str:
    """转码主进程每拍发布的“最新待写进度”槽（每路只有一份）。"""
    return os.path.join(DATA_DIR, f"{name}.pending.json")


DISK_CONFIG_FILE = os.path.join(DATA_DIR, "disk_config.json")


def read_pid(name: str) -> Optional[int]:
    try:
        with open(_pid_file(name), "r") as fh:
            return int(fh.read().strip())
    except (OSError, ValueError):
        return None


def read_writer_pid(name: str) -> Optional[int]:
    try:
        with open(_writer_pid_file(name), "r") as fh:
            return int(fh.read().strip())
    except (OSError, ValueError):
        return None


def process_state(pid: Optional[int]) -> str:
    """返回 running / stopped / exited。

    stopped 以 /proc/<pid>/stat 的第三个字段 T（停止/tracing 暂停）为准；
    僵尸进程（Z）对取证而言等同于已退出。
    """
    if pid is None:
        return "exited"
    try:
        with open(f"/proc/{pid}/stat", "r") as fh:
            stat = fh.read()
    except FileNotFoundError:
        return "exited"
    except OSError:
        return "exited"
    # comm 字段含括号且可能含空格，取最后一个 ')' 之后的部分
    rest = stat[stat.rfind(")") + 2:].split()
    flag = rest[0]
    if flag == "T":
        return "stopped"
    if flag == "Z":
        return "exited"
    return "running"


def send_signal(name: str, sig: int) -> None:
    pid = read_pid(name)
    if pid is None:
        raise ProcessLookupError(f"{name} 的 pid 文件缺失")
    try:
        os.kill(pid, sig)
    except ProcessLookupError:
        raise
    except PermissionError as exc:
        raise PermissionError(f"无权向 {name}(pid={pid}) 发信号: {exc}") from exc
    except OSError as exc:
        if exc.errno == errno.ESRCH:
            raise ProcessLookupError(str(exc)) from exc
        raise


def read_state_json(name: str) -> Optional[dict[str, Any]]:
    """读取正式现场文件 <name>.json（慢盘 writer 的产物）。"""
    try:
        with open(_state_file(name), "r", encoding="utf-8") as fh:
            data = json.load(fh)
        return data if isinstance(data, dict) else None
    except (OSError, ValueError):
        return None


def read_pending(name: str) -> Optional[dict[str, Any]]:
    """读取最新待写槽 <name>.pending.json（转码主进程实时发布）。"""
    try:
        with open(_pending_file(name), "r", encoding="utf-8") as fh:
            data = json.load(fh)
        return data if isinstance(data, dict) else None
    except (OSError, ValueError):
        return None


def read_worker_state(name: str) -> Optional[dict[str, Any]]:
    data = read_state_json(name)
    if data is None:
        return None
    pid = read_pid(name)
    data["pid_now"] = pid
    data["proc_state"] = process_state(pid)
    return data


def read_disk_config_file() -> Optional[dict[str, Any]]:
    try:
        with open(DISK_CONFIG_FILE, "r", encoding="utf-8") as fh:
            cfg = json.load(fh)
        return cfg if isinstance(cfg, dict) else None
    except (OSError, ValueError):
        return None


def effective_disk_config() -> dict[str, Any]:
    """返回当前生效的模拟写盘延时与来源（页面配置文件优先于环境变量）。"""
    cfg = read_disk_config_file()
    if cfg is not None:
        value = cfg.get("write_delay")
        if isinstance(value, (int, float)) and not isinstance(value, bool):
            return {"write_delay": max(0.0, float(value)), "source": "config-file"}
    raw = os.environ.get("WORKER_WRITE_DELAY", os.environ.get("WRITE_DELAY", "0"))
    try:
        delay = max(0.0, float(raw))
    except (TypeError, ValueError):
        delay = 0.0
    return {"write_delay": delay, "source": "env"}


def atomic_write_json(path: str, payload: dict[str, Any]) -> None:
    """同目录临时文件 + os.replace，避免写配置时读者看到半截 JSON。"""
    directory = os.path.dirname(path) or "."
    os.makedirs(directory, exist_ok=True)
    fd, tmp = tempfile.mkstemp(prefix=".cfg.", suffix=".tmp", dir=directory)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as fh:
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


# --------------------------------------------------------------------------- #
# 全局状态
# --------------------------------------------------------------------------- #
@dataclass
class RoundRecord:
    id: int
    status: str = "running"            # running / success / failed
    reason: str = ""
    pause_limit: float = 0.0
    delays: dict[str, float] = field(default_factory=dict)
    started_at: float = 0.0
    finished_at: float = 0.0
    preflight: dict[str, str] = field(default_factory=dict)
    events: list[dict[str, Any]] = field(default_factory=list)
    readings: Optional[dict[str, dict[str, Any]]] = None
    # 本轮实际停顿时长（秒）：进程在本轮时间窗内处于 stopped 的时长
    pause_durations: dict[str, Optional[float]] = field(default_factory=dict)
    resumed: dict[str, bool] = field(default_factory=dict)
    error: str = ""


class ForensicsState:
    def __init__(self) -> None:
        self.lock = threading.RLock()
        self.manual_paused: set[str] = set()   # 页面预先暂停的进程
        self.round_lock = threading.Lock()     # 一轮采集的互斥锁
        self.round: Optional[RoundRecord] = None
        self.round_counter = 0


STATE = ForensicsState()


def worker_snapshot(name: str) -> dict[str, Any]:
    pid = read_pid(name)
    pstate = process_state(pid)
    state = read_worker_state(name)
    pending = read_pending(name)
    writer_pid = read_writer_pid(name)
    writer_state = process_state(writer_pid)
    with STATE.lock:
        manual = name in STATE.manual_paused
        round_active = STATE.round is not None and STATE.round.status == "running"
    return {
        "name": name,
        "pid": pid,
        "proc_state": pstate,
        "writer_pid": writer_pid,
        "writer_state": writer_state,
        "manual_paused": manual,
        # state：正式现场文件 <name>.json（慢盘 writer 最近一次成功落盘）
        "state": state,
        # pending：转码主进程最新待写进度 <name>.pending.json（实时拍数）
        "pending": pending,
        "round_active": round_active,
    }


# --------------------------------------------------------------------------- #
# 采集轮次
# --------------------------------------------------------------------------- #
def _event(rec: RoundRecord, t0: float, message: str) -> None:
    rec.events.append({"t": round(time.monotonic() - t0, 3), "message": message})


def _lane_diag(name: str) -> dict[str, Any]:
    """采集线程最近一次轮询的诊断信息（超时事件里展示慢盘追平情况）。"""
    pid = read_pid(name)
    state = read_state_json(name)
    pending = read_pending(name)
    return {
        "pid": pid,
        "proc_state": process_state(pid),
        "state_ticks": (state or {}).get("ticks_total"),
        "pending_ticks": (pending or {}).get("ticks_total"),
        "writes_ok": (state or {}).get("writes_ok"),
        "state_task": (state or {}).get("task_id"),
        "pending_task": (pending or {}).get("task_id"),
    }


def _round_timeout_diag() -> str:
    parts = []
    for name in WORKER_NAMES:
        d = _lane_diag(name)
        parts.append(
            f"{name}(进程={d['proc_state']}, 已落盘拍数={d['state_ticks']}, "
            f"最新待写拍数={d['pending_ticks']}, 成功写盘={d['writes_ok']})"
        )
    return "；".join(parts)


def _collect_one(name: str, delay: float, deadline: float,
                 out: dict[str, Any]) -> None:
    """单路采集：先按配置的采集延时等待，再在停顿上限内轮询“准确读数”。

    准确读数的两个必要条件（同一轮询时刻内判定）：
    1. 读取瞬间转码主进程在内核中处于 stopped（T 态）——原取证规则；
    2. 正式现场 <name>.json 已追上最新待写槽 <name>.pending.json
       （ticks_total 与实例 pid 均一致）——慢盘写盘完成后的真实停稳进度。
    到 deadline 仍不满足则写回 ok=False，由轮次主流程判失败并恢复。
    """
    diag: dict[str, Any] = {"attempts": 0}
    try:
        if delay > 0:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                out[name] = {
                    "ok": False,
                    "error": f"{name} 的采集延时 {delay}s 已耗尽停顿上限",
                    "diag": diag,
                    "read_at": time.monotonic(),
                }
                return
            # 切片睡眠，保证 deadline 到点能及时退出（主线程也不会久等）
            time.sleep(min(delay, remaining))

        while True:
            now = time.monotonic()
            if now >= deadline:
                out[name] = {
                    "ok": False,
                    "error": (f"{name} 在停顿上限内未取得准确读数"
                              f"（最新待写拍数={diag.get('pending_ticks')}，"
                              f"已落盘拍数={diag.get('state_ticks')}，"
                              f"进程状态={diag.get('proc_state')}）"),
                    "diag": dict(diag),
                    "read_at": now,
                }
                return

            diag["attempts"] += 1
            pid = read_pid(name)
            pstate = process_state(pid)
            state = read_state_json(name)
            pending = read_pending(name)
            diag.update({
                "pid": pid,
                "proc_state": pstate,
                "state_ticks": (state or {}).get("ticks_total"),
                "pending_ticks": (pending or {}).get("ticks_total"),
                "writes_ok": (state or {}).get("writes_ok"),
            })

            converged = False
            if state is not None and pending is not None:
                # 新链路：正式现场必须与最新待写槽同实例、同拍数
                converged = (state.get("ticks_total") == pending.get("ticks_total")
                             and state.get("pid") == pending.get("pid"))
            elif state is not None:
                # 兼容没有 pending 槽的旧版 worker：读到完整现场即采信
                converged = True

            if converged and pstate == "stopped" and state is not None:
                out[name] = {
                    "ok": True,
                    "pid": pid,
                    "proc_state": pstate,
                    "state": state,
                    "pending": pending,
                    "attempts": diag["attempts"],
                    "read_at": time.monotonic(),
                }
                return

            time.sleep(ACCURACY_POLL_INTERVAL)
    except Exception as exc:  # 采集本身异常不应击穿整个服务
        out[name] = {"ok": False, "error": repr(exc),
                     "diag": dict(diag), "read_at": time.monotonic()}


def run_round(rec: RoundRecord, pause_limit: float,
              delays: dict[str, float]) -> None:
    t0 = time.monotonic()
    rec.started_at = time.time()
    # 本轮由我们亲手暂停的进程（恢复阶段只处理这些）
    paused_by_round: dict[str, int] = {}
    # 进程在本轮中处于 stopped 的时间区间 [(start_monotonic, end_monotonic|None)]
    stop_intervals: dict[str, list[list[Optional[float]]]] = {
        n: [] for n in WORKER_NAMES
    }
    pre_states: dict[str, str] = {}

    def deadline_left() -> float:
        return pause_limit - (time.monotonic() - t0)

    def mark_stop(name: str) -> None:
        stop_intervals[name].append([time.monotonic(), None])

    def mark_running(name: str) -> None:
        for seg in reversed(stop_intervals[name]):
            if seg[1] is None:
                seg[1] = time.monotonic()
                return

    def fail(reason: str) -> None:
        rec.status = "failed"
        rec.reason = reason
        _event(rec, t0, f"本轮失败：{reason}，报告作废")

    try:
        # ---- 预检：轮次开始时两进程都必须存活 -----------------------------
        for name in WORKER_NAMES:
            pid = read_pid(name)
            pstate = process_state(pid)
            pre_states[name] = pstate
            rec.preflight[name] = pstate
            if pstate == "exited":
                fail(f"进程 {name} 已退出（pid 文件缺失或进程不存在）")
                return
        _event(rec, t0,
               "预检：" + "，".join(f"{n}={pre_states[n]}" for n in WORKER_NAMES))

        # ---- 第一条暂停指令（t0 已在进入本函数前确定语义）------------------
        for name in WORKER_NAMES:
            if pre_states[name] == "stopped":
                # 原本就暂停的进程：不重复发指令，但停顿计时从本轮 t0 起算
                stop_intervals[name].append([t0, None])
                _event(rec, t0, f"{name} 本轮开始前已暂停，保持暂停，不发 SIGSTOP")
                continue
            if deadline_left() <= 0:
                fail(f"停顿上限 {pause_limit}s 已用尽（在暂停 {name} 前）")
                return
            try:
                send_signal(name, signal.SIGSTOP)
            except ProcessLookupError:
                fail(f"暂停 {name} 时发现进程已退出")
                return
            paused_by_round[name] = read_pid(name) or -1
            mark_stop(name)
            _event(rec, t0, f"向 {name}(pid={paused_by_round[name]}) 发送 SIGSTOP")

        # ---- 确认两进程都已停稳（SIGSTOP 后内核置 T 态有极短窗口）---------
        settle_deadline = time.monotonic() + min(1.0, max(0.0, deadline_left()))
        for name in WORKER_NAMES:
            while True:
                pid = read_pid(name)
                if process_state(pid) == "exited":
                    fail(f"停稳确认前 {name} 已退出（PID 缺失或进程不存在）")
                    return
                if name in paused_by_round and pid != paused_by_round[name]:
                    fail(f"停稳确认前 {name} PID 已变更（进程退出后被重新拉起）")
                    return
                if process_state(pid) == "stopped":
                    break
                if time.monotonic() >= settle_deadline:
                    # 正常情况下 SIGSTOP 后内核很快置 T 态；超时未停稳视为异常
                    fail(f"{name} 未能在 1s 内进入停稳状态")
                    return
                time.sleep(0.01)
        _event(rec, t0, "两个进程均已停稳")

        # ---- 两路并发采集，各自带初始延时；轮询等待停稳且慢盘追平 ----------
        collected: dict[str, Any] = {}
        wait_deadline = t0 + pause_limit
        threads = []
        for name in WORKER_NAMES:
            th = threading.Thread(
                target=_collect_one,
                args=(name, delays[name], wait_deadline, collected),
                name=f"collect-{name}",
                daemon=True,
            )
            threads.append(th)
            th.start()
        _event(rec, t0,
               "两路采集已并发启动（采集前延时 "
               + "，".join(f"{n}={delays[n]}s" for n in WORKER_NAMES)
               + "；随后轮询等待进程停稳且现场文件追上最新待写进度）")

        for th in threads:
            remaining = wait_deadline - time.monotonic()
            if remaining > 0:
                th.join(remaining)
        timed_out = time.monotonic() >= wait_deadline - 1e-9
        got_all = all(collected.get(n) and collected[n].get("ok")
                      for n in WORKER_NAMES)
        if timed_out and not got_all:
            # 关键语义：不等仍在轮询/sleep 的慢采集线程，到点直接失败并恢复。
            fail(f"停顿上限 {pause_limit}s 到点仍未取得两路准确读数"
                 f"（要求 T 态且现场拍数追上待写槽）。最后观测："
                 f"{_round_timeout_diag()}。本轮作废，按原规则恢复进程")
            return
        if not got_all:
            # 未到 deadline 但某路采集线程已带回失败结果（异常/提前退出等）
            for name in WORKER_NAMES:
                item = collected.get(name)
                if item is None or not item.get("ok"):
                    fail(f"{name} 未能取得准确读数: "
                         f"{item.get('error') if item else '采集线程无返回'}")
                    return

        # ---- 验收采集结果 --------------------------------------------------
        for name in WORKER_NAMES:
            # 首要验收：进程退出（含被看护脚本重新拉起、PID 变更）直接判失败
            pid_now = read_pid(name)
            if process_state(pid_now) == "exited" or (
                name in paused_by_round and pid_now != paused_by_round[name]
            ):
                fail(f"采集期间 {name} 已退出（PID 变更或进程不存在），报告作废")
                return
        for name in WORKER_NAMES:
            item = collected.get(name)
            if item is None or not item.get("ok"):
                fail(f"{name} 采集线程异常: "
                     f"{item.get('error') if item else '无返回'}")
                return
            if item["proc_state"] != "stopped":
                # 读取瞬间进程不在停稳状态 → 该读数不得采用
                fail(f"{name} 读取瞬间进程状态为 {item['proc_state']}，读数作废")
                return
            state = item.get("state")
            if not state:
                fail(f"{name} 状态文件无法读取")
                return
            pending = item.get("pending")
            if pending is not None and (
                state.get("ticks_total") != pending.get("ticks_total")
                or state.get("pid") != pending.get("pid")
            ):
                # 验收兜底：采信瞬间现场又落后于待写槽（理论上停稳后不会发生）
                fail(f"{name} 验收时现场拍数 "
                     f"{state.get('ticks_total')} 与最新待写拍数 "
                     f"{pending.get('ticks_total')} 不一致，读数作废")
                return

        readings = {}
        for name in WORKER_NAMES:
            item = collected[name]
            state = item["state"]
            readings[name] = {
                "pid": item["pid"],
                "task_id": state["task_id"],
                "frames_done": state["frames_done"],
                "ticks_total": state.get("ticks_total"),
                "writes_ok": state.get("writes_ok"),
                "write_delay": state.get("write_delay"),
                "updated_at": state.get("updated_at"),
                "read_elapsed": round(item["read_at"] - t0, 3),
                "poll_attempts": item.get("attempts"),
            }
        rec.readings = readings
        rec.status = "success"
        rec.reason = ("两路均在转码主进程停稳（T 态）且正式现场已追上最新"
                      "待写进度时取得准确读数")
        for name in WORKER_NAMES:
            rd = readings[name]
            _event(rec, t0,
                   f"{name} 采信停稳准确读数：实际任务号={rd['task_id']}，"
                   f"已转帧数={rd['frames_done']}，当前实例累计拍数="
                   f"{rd['ticks_total']}，成功写盘={rd['writes_ok']} 次"
                   f"（第 {rd['poll_attempts']} 次轮询，读取于 +"
                   f"{rd['read_elapsed']}s）")
        _event(rec, t0, "采集成功，两路读数均准确有效")

    except Exception as exc:  # 兜底：任何意外都要保证恢复流程被执行
        rec.status = "failed"
        rec.reason = f"服务内部异常: {exc!r}"
        rec.error = repr(exc)
    finally:
        # ---- 无论成败：立即恢复本轮暂停的存活进程；原暂停进程保持暂停 ------
        for name in WORKER_NAMES:
            pid_now = read_pid(name)
            if name in paused_by_round:
                expected_pid = paused_by_round[name]
                if pid_now is not None and pid_now == expected_pid \
                        and process_state(pid_now) == "stopped":
                    try:
                        os.kill(pid_now, signal.SIGCONT)
                        mark_running(name)
                        rec.resumed[name] = True
                        _event(rec, t0,
                               f"向 {name}(pid={pid_now}) 发送 SIGCONT，恢复运行")
                    except ProcessLookupError:
                        rec.resumed[name] = False
                        _event(rec, t0, f"{name} 恢复前已退出，跳过")
                else:
                    rec.resumed[name] = False
                    _event(rec, t0,
                           f"{name} 已退出/PID 已变更"
                           f"（期望 {expected_pid}，当前 {pid_now}），不再发信号")
            else:
                # 本轮前就暂停的进程：保持暂停，但其 stopped 区间在本轮结束时封口
                mark_running(name)
                rec.resumed[name] = False
                _event(rec, t0, f"{name} 为本轮前已暂停进程，保持暂停")

        # ---- 计算本轮实际停顿时长（本轮时间窗内 stopped 区间之和）----------
        end = time.monotonic()
        for name in WORKER_NAMES:
            total = 0.0
            for start, stop in stop_intervals[name]:
                total += (stop if stop is not None else end) - start
            rec.pause_durations[name] = round(max(total, 0.0), 3)

        rec.finished_at = time.time()
        _event(rec, t0,
               f"轮次结束，各进程本轮实际停顿时长："
               + "，".join(f"{n}={rec.pause_durations[n]}s"
                           for n in WORKER_NAMES))

        with STATE.lock:
            STATE.round = rec
        STATE.round_lock.release()


# --------------------------------------------------------------------------- #
# HTTP 接口
# --------------------------------------------------------------------------- #
@app.get("/")
def index():
    return render_template("index.html", worker_names=WORKER_NAMES)


@app.get("/api/status")
def api_status():
    workers = [worker_snapshot(n) for n in WORKER_NAMES]
    with STATE.lock:
        round_active = STATE.round is not None \
            and STATE.round.status == "running"
        latest = _round_to_dict(STATE.round) if STATE.round else None
    return jsonify({"workers": workers,
                    "round_active": round_active,
                    "latest_round": latest,
                    "disk_config": effective_disk_config()})


@app.get("/api/disk-config")
def api_get_disk_config():
    """当前模拟写盘延时（页面慢盘面板的初始值）。"""
    return jsonify({"ok": True, "config": effective_disk_config(),
                    "min": 0.0, "max": MAX_DISK_WRITE_DELAY})


@app.post("/api/disk-config")
def api_set_disk_config():
    """运行时调整两路 writer 的模拟写盘延时（写入共享卷 disk_config.json）。"""
    body = request.get_json(silent=True) or {}
    try:
        delay = float(body.get("write_delay"))
    except (TypeError, ValueError):
        return jsonify({"ok": False,
                        "error": "写盘延时必须是数字（秒）"}), 400
    if not (0.0 <= delay <= MAX_DISK_WRITE_DELAY):
        return jsonify({"ok": False,
                        "error": f"写盘延时需在 0~{MAX_DISK_WRITE_DELAY} 秒之间"}), 400
    try:
        atomic_write_json(DISK_CONFIG_FILE, {
            "write_delay": delay,
            "updated_at": time.time(),
            "updated_by": "web",
        })
    except OSError as exc:
        return jsonify({"ok": False, "error": f"写入磁盘配置失败: {exc!r}"}), 500
    return jsonify({"ok": True, "config": effective_disk_config()})


@app.post("/api/workers/<name>/pause")
def api_pause(name: str):
    if name not in WORKER_NAMES:
        return jsonify({"ok": False, "error": "未知进程"}), 404
    with STATE.lock:
        if STATE.round and STATE.round.status == "running":
            return jsonify({"ok": False,
                            "error": "采集轮次进行中，禁止手动暂停/恢复"}), 409
        pid = read_pid(name)
        pstate = process_state(pid)
        if pstate == "exited":
            return jsonify({"ok": False, "error": f"{name} 已退出"}), 409
        if pstate == "stopped":
            STATE.manual_paused.add(name)
            return jsonify({"ok": True, "note": "进程已处于暂停状态"})
        try:
            send_signal(name, signal.SIGSTOP)
        except ProcessLookupError:
            return jsonify({"ok": False, "error": f"{name} 已退出"}), 409
        except PermissionError as exc:
            return jsonify({"ok": False, "error": str(exc)}), 403
        STATE.manual_paused.add(name)
    return jsonify({"ok": True})


@app.post("/api/workers/<name>/resume")
def api_resume(name: str):
    if name not in WORKER_NAMES:
        return jsonify({"ok": False, "error": "未知进程"}), 404
    with STATE.lock:
        if STATE.round and STATE.round.status == "running":
            return jsonify({"ok": False,
                            "error": "采集轮次进行中，禁止手动暂停/恢复"}), 409
        pid = read_pid(name)
        pstate = process_state(pid)
        if pstate == "exited":
            STATE.manual_paused.discard(name)
            return jsonify({"ok": False, "error": f"{name} 已退出"}), 409
        if pstate == "stopped":
            try:
                send_signal(name, signal.SIGCONT)
            except ProcessLookupError:
                return jsonify({"ok": False, "error": f"{name} 已退出"}), 409
        STATE.manual_paused.discard(name)
    return jsonify({"ok": True})


@app.post("/api/workers/<name>/kill")
def api_kill(name: str):
    """模拟进程崩溃退出（SIGKILL），用于失败路径自测；看护脚本会自动拉起。"""
    if name not in WORKER_NAMES:
        return jsonify({"ok": False, "error": "未知进程"}), 404
    with STATE.lock:
        STATE.manual_paused.discard(name)
    pid = read_pid(name)
    if process_state(pid) == "exited":
        return jsonify({"ok": True, "note": "进程本已退出，等待看护脚本拉起"})
    try:
        send_signal(name, signal.SIGKILL)
    except ProcessLookupError:
        return jsonify({"ok": True, "note": "进程已不存在"})
    except PermissionError as exc:
        return jsonify({"ok": False, "error": str(exc)}), 403
    return jsonify({"ok": True})


def _parse_round_params() -> tuple[Optional[dict[str, Any]], Optional[tuple]]:
    body = request.get_json(silent=True) or {}
    try:
        pause_limit = float(body.get("pause_limit", 5))
    except (TypeError, ValueError):
        return None, ({"ok": False, "error": "停顿上限必须是数字（秒）"}, 400)
    if not (MIN_PAUSE_LIMIT <= pause_limit <= MAX_PAUSE_LIMIT):
        return None, ({"ok": False,
                       "error": f"停顿上限需在 {MIN_PAUSE_LIMIT}~"
                                f"{MAX_PAUSE_LIMIT} 秒之间"}, 400)
    delays: dict[str, float] = {}
    raw_delays = body.get("delays", {})
    for name in WORKER_NAMES:
        try:
            d = float(raw_delays.get(name, 0))
        except (TypeError, ValueError):
            return None, ({"ok": False,
                           "error": f"{name} 的采集延时必须是数字（秒）"}, 400)
        if not (0 <= d <= MAX_COLLECT_DELAY):
            return None, ({"ok": False,
                           "error": f"采集延时需在 0~{MAX_COLLECT_DELAY} 秒之间"},
                          400)
        delays[name] = d
    return {"pause_limit": pause_limit, "delays": delays}, None


@app.post("/api/rounds")
def api_start_round():
    params, err = _parse_round_params()
    if err is not None:
        return jsonify(err[0]), err[1]
    if not STATE.round_lock.acquire(blocking=False):
        return jsonify({"ok": False,
                        "error": "已有一轮采集中，一次只允许一轮"}), 409

    with STATE.lock:
        STATE.round_counter += 1
        rec = RoundRecord(
            id=STATE.round_counter,
            pause_limit=params["pause_limit"],
            delays=params["delays"],
        )
        STATE.round = rec

    th = threading.Thread(target=run_round,
                          args=(rec, params["pause_limit"], params["delays"]),
                          name=f"round-{rec.id}",
                          daemon=True)
    th.start()
    return jsonify({"ok": True, "round_id": rec.id,
                    "status_endpoint": f"/api/rounds/{rec.id}"})


@app.get("/api/rounds/<int:round_id>")
def api_get_round(round_id: int):
    with STATE.lock:
        if not STATE.round or STATE.round.id != round_id:
            return jsonify({"ok": False, "error": "轮次不存在"}), 404
        return jsonify({"ok": True, "round": _round_to_dict(STATE.round)})


def _round_to_dict(rec: RoundRecord) -> dict[str, Any]:
    return {
        "id": rec.id,
        "status": rec.status,
        "reason": rec.reason,
        "pause_limit": rec.pause_limit,
        "delays": rec.delays,
        "preflight": rec.preflight,
        "events": rec.events,
        "readings": rec.readings,
        "pause_durations": rec.pause_durations,
        "resumed": rec.resumed,
        "started_at": rec.started_at,
        "finished_at": rec.finished_at,
        "error": rec.error,
    }


if __name__ == "__main__":
    app.run(host="0.0.0.0", port=int(os.environ.get("PORT", "8000")))
