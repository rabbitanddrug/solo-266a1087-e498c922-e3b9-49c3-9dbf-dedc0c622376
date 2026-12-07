# 转码工作进程取证台（Flask + Docker Compose）

转码队列卡住时，值班员用本页面核对两个工作进程的现场（任务号 / 已转帧数）。
两个样例工作进程随 Docker Compose 启动，持续更新各自的 JSON 状态文件；
页面通过 SIGSTOP/SIGCONT 暂停/恢复进程，完成一轮“停稳后取证”。

## 采集规则（实现语义）

1. **一次只采一轮**：服务端全局轮次锁，进行中的轮次未结束前再次发起返回 409。
2. **计时起点**：从本轮第一条暂停指令发出的时刻 `t0` 起计时，停顿上限覆盖整个轮次。
   本轮开始前就已暂停的进程不重复发 SIGSTOP，其停顿区间从 `t0` 起算。
3. **只采信停稳读数**：两路采集并发、各带独立延时；仅当某路读取瞬间该进程
   在内核中处于 stopped（T 态）时读数才有效，否则该轮判失败、报告作废。
4. **超时即失败**：到达停顿上限立刻判失败并进入恢复流程，**不等待仍在 sleep
   的慢采集线程返回**，迟到结果直接丢弃。
5. **进程退出即失败**：预检、停稳确认、采集验收三个环节均检查存活与 PID 一致性；
   样例由看护脚本自动重新拉起，PID 变更同样判退出，本轮报告作废。
6. **轮末恢复**：无论成败，立即对“本轮亲手暂停且仍存活（PID 未变）”的进程发
   SIGCONT；本轮前就暂停的进程保持暂停。
7. **实际停顿时长**：按进程在本轮时间窗内处于 stopped 的区间求和，页面逐进程展示。

## 目录结构

```
transcode-forensics/
├── docker-compose.yml        # workers + web 两服务，共享 PID 命名空间与数据卷
├── Dockerfile                # 两服务共用镜像
├── web/
│   ├── app.py                # Flask 取证服务（信号、轮次锁、采集/超时/恢复）
│   ├── requirements.txt
│   └── templates/index.html  # 取证页面（原生 JS，700ms 轮询）
├── workers/
│   ├── sample_worker.py      # 样例转码进程：持续写任务号/已转帧数
│   └── entrypoint.sh         # 启动两个进程并看护，退出自动拉起
└── run-local.sh              # 无 Docker 环境的本机联调入口
```

## Docker Compose 运行

```bash
docker compose up --build
# 打开 http://localhost:8000
```

- `workers` 服务运行两个样例进程，状态与 pid 文件写入共享卷 `/data`。
- `web` 服务通过 `pid: "service:workers"` 共享 PID 命名空间，才能对样例进程
  发 SIGSTOP/SIGCONT；同样挂载 `/data` 读取状态与 pid 文件。
- 页面“模拟进程退出”按钮对样例进程发 SIGKILL，看护脚本约 0.25s 内自动拉起，
  用于失败路径演练。

## 本机无 Docker 联调

```bash
./run-local.sh /tmp/forensics-data   # 默认 8000 端口，PORT 可改
```

## 页面操作

- 每个进程卡片可**暂停 / 恢复 / 模拟进程退出**；轮次进行中手动暂停/恢复会被拒绝。
- 配置**本轮停顿上限**与**两路采集延时**（各自独立，秒）。
- 点击“开始本轮采集”后页面轮询展示：预检状态、读数（仅成功轮）、各进程本轮
  实际停顿时长、轮末恢复动作、带相对时间戳的完整事件流。

## API 摘要

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| GET | `/api/status` | 两进程现场 + 最近一轮报告 |
| POST | `/api/workers/<name>/pause` `/resume` `/kill` | 手动控制（kill=SIGKILL 演练） |
| POST | `/api/rounds` | 发起一轮（body: `pause_limit`, `delays`） |
| GET | `/api/rounds/<id>` | 查询单轮报告 |
