# 转码工作进程取证台（Flask + Docker Compose）

转码队列卡住时，值班员用本页面核对两个工作进程的现场（任务号 / 已转帧数）。
两个样例转码链路随 Docker Compose 启动，持续推进各自的 JSON 状态文件；
页面通过 SIGSTOP/SIGCONT 暂停/恢复转码主进程，完成一轮“停稳后取证”。

本版针对**慢盘**改造：转码每拍不再同步等待现场文件写盘；慢盘期间转码拍数
照常增长，写盘跟不上时每路只保留最新一份待写进度，由独立 writer 进程合并落盘。
取证报告仍给出两路停稳时的**实际任务号和已转帧数**（包括本轮之前就被页面
预暂停的一路）；到停顿上限仍拿不到准确读数时，本轮作废并按原规则恢复进程。

## 慢盘解耦架构（每路两个 OS 进程）

```
worker1 路（worker2 同构）
├── sample_worker.py  WORKER_ROLE=transcode   转码主实例（<name>.pid）
│     每 WORKER_INTERVAL 秒一拍：task_id / frames_done / ticks_total++
│     每拍把最新进度【原子覆盖】到 <name>.pending.json（待写槽，每路仅一份）
│     ※ 不做慢盘等待，转码循环永不被写盘阻塞；是取证 SIGSTOP/SIGCONT 的对象
└── sample_worker.py  WORKER_ROLE=writer     慢盘写盘进程（<name>.writer.pid）
      轮询 pending 槽；发现新拍数后按 WORKER_WRITE_DELAY 模拟慢盘服务时间，
      延时结束后重读最新 pending（合并慢盘期间的多拍），原子替换
      <name>.json 正式现场，并维护“当前转码实例成功写盘次数” writes_ok
```

共享数据卷（Compose 中为 `forensics-data`，本机联调为数据目录）内每路有：

| 文件 | 写入者 | 含义 |
| --- | --- | --- |
| `<name>.pid` | transcode | 转码主实例 PID（页面信号、健康检查、PID 一致性判定都用它） |
| `<name>.writer.pid` | writer | 慢盘写盘进程 PID（看护与页面展示） |
| `<name>.pending.json` | transcode，每拍原子覆盖 | **最新待写进度**（实时累计拍数的事实来源） |
| `<name>.json` | writer，原子替换 | **正式现场文件**：任务号/帧数/`ticks_total`/`writes_ok` |
| `disk_config.json` | web（页面/API） | 运行时模拟写盘延时 `{"write_delay": ...}`，优先级高于环境变量 |

为什么 writer 必须是独立进程而不是同进程线程：SIGSTOP 会冻结整个转码进程
（含其写盘线程）。若写盘只是线程，被暂停一路（尤其轮次开始前就预暂停、
轮末还保持暂停的一路）的最后一份待写进度永远无法落盘，报告就拿不到停稳时的
真实读数。独立 writer 不接收 SIGSTOP，转码停稳后它仍会把最后一份最新
pending 追写到正式现场。

## 取证采集规则（实现语义）

1. **一次只采一轮**：服务端全局轮次锁，进行中的轮次未结束前再次发起返回 409。
2. **计时起点**：轮次线程启动时刻 `t0`，停顿上限覆盖整个轮次。本轮开始前
   就已暂停的进程不重复发 SIGSTOP，其停顿区间从 `t0` 起算。
3. **准确读数闸门（本版新增）**：两路采集线程并发，先按各自“采集前延时”等待，
   随后在停顿上限内每 50ms 轮询。某路读数被采信必须**同时**满足：
   - 读取瞬间转码主进程在内核中处于 stopped（`/proc/<pid>/stat` 第三字段 T）；
   - 正式现场 `<name>.json` 已追上最新待写槽 `<name>.pending.json`
     （`ticks_total` 与实例 `pid` 均相等）——即慢盘已把停稳前最后进度落盘。
   报告中的任务号/帧数取自收敛后的正式现场，因此就是两路停稳时的实际值；
   预暂停的一路同样经过该闸门（其 writer 在暂停后继续追平）。
4. **超时即失败**：到达停顿上限仍有任一路未取得准确读数，立刻判失败并进入
   恢复流程，**不等待仍在轮询/sleep 的慢采集线程返回**，迟到结果丢弃；失败
   事件附带每路最后观测（进程状态、已落盘拍数、最新待写拍数、成功写盘次数）。
5. **进程退出即失败**：预检、停稳确认、采集验收三个环节均检查存活与 PID
   一致性；样例由看护脚本自动重新拉起，PID 变更同样判退出，本轮报告作废。
   转码实例重启后拍数从 0 重新累计，writer 检测到 pending 中实例 PID 变化后
   把 `writes_ok` 归零重计——页面“当前实例”两个计数随之切换。
6. **轮末恢复**：无论成败，立即对“本轮亲手暂停且仍存活（PID 未变）且处于
   T 态”的转码主进程发 SIGCONT；本轮前就暂停的进程保持暂停。writer 从不被
   暂停，不在恢复范围内。
7. **实际停顿时长**：按转码主进程在本轮时间窗内处于 stopped 的区间求和，
   页面逐进程展示。

## 目录结构

```
transcode-forensics/
├── docker-compose.yml        # workers（2 转码 + 2 writer）+ web，共享 PID 命名空间与数据卷
├── Dockerfile                # 两服务共用镜像（仅依赖 flask；worker 只用标准库）
├── .env.example              # Compose 可调变量示例（复制为 .env 或直接设环境变量）
├── web/
│   ├── app.py                # Flask 取证服务：信号、轮次锁、准确性轮询/超时/恢复、磁盘配置 API
│   ├── requirements.txt
│   └── templates/index.html  # 取证页面（原生 JS，700ms 轮询）
├── workers/
│   ├── sample_worker.py      # 同脚本两角色：transcode（转码+pending 槽）/ writer（慢盘落盘+合并）
│   └── entrypoint.sh         # 每路启动并看护 transcode + writer，退出自动按角色拉起
└── run-local.sh              # 无 Docker 环境的本机联调入口
```

## Docker Compose 运行

```bash
cd transcode-forensics
docker compose up --build
# 打开 http://localhost:8000
```

**配置现场写盘模拟延时**（三选一，优先级从高到低：页面保存的
`disk_config.json` > 按路环境变量 > Compose/Shell 的 `WORKER_WRITE_DELAY`）：

```bash
# 方式 A：启动时用环境变量覆盖（默认 0.5s；设大一点即可复现严重慢盘）
WORKER_WRITE_DELAY=2 docker compose up --build

# 方式 B：复制 .env.example 为 .env 后修改 WORKER_WRITE_DELAY
cp .env.example .env && sed -i 's/^WORKER_WRITE_DELAY=.*/WORKER_WRITE_DELAY=2/' .env
docker compose up --build

# 方式 C：容器运行后在页面“慢盘模拟配置”面板输入秒数并应用（或调
# POST /api/disk-config），writer 下一次写盘即采用，无需重启。
```

- `workers` 服务运行两路链路（共 4 个 Python 进程），状态/pid/pending 文件
  写入共享卷 `/data`；healthcheck 同时检查 4 个 pid 文件。
- `web` 服务通过 `pid: "service:workers"` 共享 PID 命名空间，才能对两路
  转码主进程发 SIGSTOP/SIGCONT；同样挂载 `/data` 读取全部文件。
- 页面“模拟进程退出”按钮对转码主进程发 SIGKILL，看护脚本约 0.25s 内按原
  角色拉起；同路 writer 与另一路不受影响，用于失败路径与实例计数重置演练。

## 本机无 Docker 联调

```bash
./run-local.sh /tmp/forensics-data          # 默认 8000 端口、WORKER_WRITE_DELAY=0.5
# 可覆盖：PORT=8010 WORKER_WRITE_DELAY=2 ./run-local.sh /tmp/forensics-data
```

需要本机 Python 3.11+ 且已安装 `flask==3.1.3`（`pip install -r web/requirements.txt`）。

## 页面操作与显示

- 每个进程卡片显示：转码实例 PID 与内核状态徽章、慢盘 writer PID/状态、
  落盘现场任务号/已转帧数/更新时间、**当前实例累计转码拍数**（pending 实时值，
  蓝色高亮）、**成功写盘次数**（正式现场 `writes_ok`）、**待写滞后拍数**
  （`pending.ticks_total - state.ticks_total`，大于 0 时橙色提示“已合并待写”）、
  页面预暂停标记；以及暂停 / 恢复 / 模拟进程退出按钮。
- “慢盘模拟配置”面板：0~30s 延时输入 + 应用按钮 + 快盘/0.2/0.8/3/8s 快捷档。
- 发起轮次面板：停顿上限（0.5~120s）与两路采集前延时（0~60s）。
- 报告表逐路给出：预检状态、**停稳时实际任务号 / 已转帧数**、累计拍数、
  成功写盘、读数时刻、轮询次数、本轮实际停顿、轮末恢复动作；下方为带相对
  时间戳的完整事件流。失败轮不展示读数，只给作废原因与最后观测。

## API 摘要

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| GET | `/api/status` | 两路快照（含 `state` 正式现场、`pending` 最新待写、`writer_pid/writer_state`）+ 最近一轮 + `disk_config` |
| GET | `/api/disk-config` | 当前生效写盘延时与来源（`config-file` / `env`） |
| POST | `/api/disk-config` | `{write_delay: 0~30}`，写入共享卷配置并即时生效 |
| POST | `/api/workers/<name>/pause` `/resume` `/kill` | 手动控制转码主进程（kill=SIGKILL 演练） |
| POST | `/api/rounds` | 发起一轮（body: `pause_limit`, `delays: {worker1, worker2}`） |
| GET | `/api/rounds/<id>` | 查询单轮报告（`readings` 含 task_id/frames_done/ticks_total/writes_ok/read_elapsed/poll_attempts） |

## 实测记录（交付前在本沙箱执行）

> 本构建沙箱**没有 Docker 守护进程/CLI、没有 Flask 且离线无法装包**，因此
> 未能实际 `docker compose up` 与打开真实浏览器。为完成交付前实测，使用与
> 生产完全相同的 `workers/entrypoint.sh`、`workers/sample_worker.py`、
> `web/app.py`（Flask 仅以一个实现了所用子集的标准库 WSGI 兼容层承载，
> 应用代码未改），在本机真实启动 2 转码 + 2 writer 进程与 HTTP 服务，
> 用 Python/urllib 跑完整 API 时序，并用 Node 在 DOM 桩中执行**页面原始
> 内联脚本**、调用其真实渲染/发起轮次/保存配置函数驱动同一后端。
> 此外用一个向 `PYTHONPATH` 注入该兼容层的 `python3` 包装器实际启动了
> 交付的 `run-local.sh`（含环境透传与退出清理），其上一轮取证同样成功
> （D=0.3s 时读数 `task=30/frames=10/ticks=358`，公式自洽，+0.266s 采信
> 并完成两路 SIGCONT 恢复）。

最近一次全量回归结果：**API/进程断言 68/68 通过，页面脚本驱动断言 19/19
通过**；在“首份现场立即落盘”的启动就绪性微调后又完整重跑一轮，结果仍为
**68/68 + 19/19 全绿**，另对失败/进行中报告分支与启动空窗卡片做了 14 项
渲染断言全部通过（连续多轮结果一致）。关键实测数据（`WORKER_WRITE_DELAY=0.7~0.8s`，
拍间隔 0.2s）：

- **转码不被慢盘阻塞**：1.2s 内两路累计拍数各 `13→19`（+6 拍），同期成功
  写盘仅 +2/+1 次；卡片/接口的 `ticks_total` 持续增长而 `writes_ok` 低速
  增长，待写滞后与合并行为可见。
- **数据自洽**：pending 与正式现场的任务号/帧数均满足
  `task = ticks//12+1, frames = ticks%12`（每 12 拍一个任务）。
- **预暂停一路读数精确命中**：先手动暂停 worker1 并等其追平，冻结真值
  `task=2/frames=11/ticks=23`；随后第 1 轮（worker1 预暂停、worker2 本轮
  暂停，上限 10s）成功，报告 worker1 读数 `2/11/ticks=23/pid=冻结PID`
  完全一致；worker2 读数 `task=3/frames=3/ticks=27/writes=8`，读取于
  `+0.507s`（正是等待 0.8s 慢写追平的耗时）。
- **两路都预暂停**：第 2 轮两路报告值与轮前冻结真值逐一相等
  （worker1 `2/11/t=23`、worker2 `3/6/t=30`），轮后两路仍保持 stopped，
  `resumed` 均为 false，未被误发 SIGCONT。
- **到上限拿不到准确读数即作废并恢复**：页面/API 把写盘延时调到 8s、
  轮次上限 2.5s，第 3 轮在 `2.62s` 判失败，原因附最后观测
  （如 `worker1(stopped, 已落盘拍数=23, 最新待写拍数=29, 写盘=7)`），
  事件流含“本轮作废，按原规则恢复进程”与两路 SIGCONT；轮后两路
  `/proc` 状态均恢复 running。
- **原超时/锁规则保留**：第 4 轮用 `worker1 采集前延时=4s、上限=4s`
  复现超时作废与两路恢复；轮次进行中第二次 POST `/api/rounds` 返回 409。
- **崩溃拉起与实例计数重置**：对 worker1 发 SIGKILL 后，看护在约 0.25s
  级拉起新转码进程（PID `6501→7327`），同路 writer PID `6502` 不变；
  新实例 pending/现场收敛后 `writes_ok=1, ticks=0`（按新实例重计）；
  之后第 5 轮取证成功、两路读数齐全。
- **网页脚本实测**：服务端渲染首页含全部新控件/文案且 `{{ ... | tojson }}`
  正确替换；内联 JS 通过 `node --check`；Node 执行真实页面脚本渲染两张
  卡片（含拍数/写盘/滞后/writer 徽章）与最近一轮报告新列；通过页面自身
  `saveDiskConfig(0.2)` 改延时，后端 `/api/disk-config` 确认生效；通过
  页面自身 `startRound()` 发起第 6 轮并经页面 `refresh()` 渲染出
  `success` 报告，表格含 4 个粗体任务号/帧数单元格与 SIGCONT 事件。

## 未完成项 / 与真实交付环境的差异

- 本沙箱无 Docker 运行时且离线，**未实际执行 `docker compose up --build`**、
  未构建镜像；`docker-compose.yml` 按原可用配置结构做了增量扩展并逐项核对
  （新增两个环境变量透传、healthcheck 增加两个 writer pid）。在具备 Docker
  的环境应按上文命令做一次构建与页面人工复核。
- 未使用真实浏览器（无 Chromium/Playwright 且无法联网安装）；页面逻辑通过
  Node + 极简 DOM 桩执行原始内联脚本验证，未覆盖真实浏览器的布局/交互
  （confirm 弹窗、CSS 视觉、700ms 定时器的真实调度）。
- 慢盘以“固定 sleep 模拟写盘服务时间”建模，未模拟真实磁盘的 fsync 抖动、
  写失败/半写等故障；写盘失败路径在 worker 中有计数回退与重试，但未做
  专门故障注入测试。
