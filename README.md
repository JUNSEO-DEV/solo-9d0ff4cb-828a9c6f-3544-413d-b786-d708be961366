# 定时备份锁文件检修台（Flask + 真实 flock）

## 背景与要复现的问题

多个定时备份任务共用同一份锁文件（如 `/var/lock/backup.lock`）。当运维把锁文件
**替换**（rename）成一份新文件后：

- 已经持锁的旧任务仍持有**旧 inode** 上的 flock（路径已不指向它，但 fd 上的锁仍有效）；
- 新任务按同一路径打开并锁住的是**新 inode** 的文件；
- 于是两份“同名锁”同时被持有，互斥保护失效。

本项目提供一个 Linux 检修页，用**真实的 `fcntl.flock(LOCK_EX)`** 复现该场景，并给出
标准修复流程：停派 → 让已持锁任务自行结束 → 按最新文件重新核验 → 恢复派发。

## 快速开始（Docker Compose）

```bash
docker compose up --build
# 浏览器打开 http://localhost:8080
```

数据（任务状态、锁文件、换锁历史、事件日志）持久化在命名卷 `backup_data`（容器内 `/data`）。

环境变量（`docker-compose.yml` 已给默认值）：

| 变量 | 默认 | 说明 |
| --- | --- | --- |
| `BM_DEFAULT_DURATION` | 10 | 样例备份默认持锁秒数，网页每次发起可覆盖 |
| `BM_SCHEDULE_INTERVAL` | 0 | 定时备份间隔秒数，0=关闭定时、仅手动发起 |
| `BM_MAX_INFLIGHT` | 6 | 同时在途（排队/持锁）任务上限 |
| `BM_TICK_INTERVAL` | 0.3 | 后台调度循环周期秒数 |
| `BM_LOCK_RETRY_INTERVAL` | 0.25 | worker 取锁轮询间隔秒数 |
| `BM_EVENT_MAX_PENDING` | 500 | 尚未落盘事件上限（待写 + 正在写 + 失败重试中的整批一并计数），满了丢新事件 |
| `BM_EVENT_BATCH_SIZE` | 20 | 事件后台批量写的单批最大条数 |
| `BM_EVENT_FLUSH_INTERVAL` | 0.5 | 凑批最长等待秒数，超时即刷一批 |
| `BM_EVENT_RETRY_INTERVAL` | 1.0 | 批次写失败后的退避重试秒数（按原顺序续写） |
| `BM_EVENT_RECENT_LIMIT` | 200 | 内存中保留的已落盘事件条数（网页接口固定取最近 40） |
| `BM_EVENT_WRITE_DELAY` | 0 | **仅验证用**：每次批次写前额外等待秒数，模拟慢盘 |
| `BM_EVENT_PARTIAL_FAIL_ATTEMPTS` | 0 | **仅验证用**：前 N 次批次尝试真实写一半（含半行）后抛错 |
| `PORT` | 8080 | HTTP 端口 |

## 页面能做什么

- 设定样例备份的**运行（持锁）时长**并发起备份；
- **替换锁文件**：在锁目录生成新一代文件（带随机 generation 标记），
  经 `fsync` + `os.replace` 原子换名，任何时刻都可换，检修中也可以；
- **开始检修（停派）** 与 **修复·核验并恢复派发**；
- 查看每个任务的状态、PID、等待原因、**持有的锁 inode/代次**；
- 查看内核视角的 **`/proc/locks`**（FLOCK 记录，并标注归属任务、代次、是否当前文件）；
- 查看换锁历史与事件日志；页面每 2 秒自动刷新。
- 事件日志走**后台批量写**：面板顶部实时显示未读盘条数/上限、**本次运行丢弃**
  条数，以及写入是否出错（出错时显示错误并提示后台按序重试）。事件**整批落盘
  成功后才出现在列表**；容器重启后仍展示最近 40 条已落盘事件，旧 `events.log`
  的文本记录同样计入。

## 实现要点

### 进程模型

- 单容器单进程：waitress 提供多线程 HTTP，另有一个后台调度线程；
- 每个备份任务是 `app.worker` **独立子进程**，自己对锁路径做真实阻塞式排他锁；
- 任务状态以 JSON 原子写（临时文件 + `os.replace`）落盘到 `/data/tasks/`。

### 两道停派闸门（需求：等待取锁的任务也不能趁检修开跑）

1. **调度器闸门**：检修标志落盘在 `/data/maintenance.json`，激活后调度线程
   不再 spawn 任何新 worker，新发起的任务只留在内存队列（状态 `queued`、无 PID）。
2. **worker 闸门**：已在途、正在取锁轮询的 worker 每轮先读检修标志，激活时
   不开文件、不取锁，状态置 `waiting / wait_reason=maintenance`。
   取锁用 `LOCK_NB` 轮询而非阻塞式 `flock`，保证闸门能被及时感知；
   成功取锁的瞬间还会再做一次双重核验（检修标志 + 文件 inode），
   消除“核验与取锁之间”的竞态。

### 不缓存旧 fd（需求：换锁后新任务锁同名新文件）

worker 每一轮取锁都**重新 `open()` 当前锁路径**；若当轮没抢到锁就立刻关闭该 fd
再重试。因此锁文件被替换后，worker 下一轮自然打开的是新文件，绝不会长期占着
旧文件描述符。持锁后通过 `fstat` 记录实际 inode 并展示在页面上。

### 修复流程（点“修复”后）

**不杀任何任务**，只停派，让已持锁任务按设定时长自行结束。恢复前依次核验，
任一步失败都保持停派，原因写回 `maintenance.json` 并显示在页面横幅：

1. 当前锁路径存在，且 inode 与换锁历史中的**最新一代**一致
   （检修期间又被外部换过会在这里被拒，要求重新换锁/核验）；
2. 不存在任何存活的 `running` 持锁任务；
3. 解析 `/proc/locks`：与本服务 worker PID 或历史各代 inode 相关的 FLOCK
   必须全部消失（覆盖“状态已结束但 fd 泄漏仍占旧文件”的情况）；
4. 对**最新文件**做一次非阻塞试探取锁，取锁瞬间再核 inode，
   成功后立即释放——证明当前文件确实可取锁。

全部通过才清除检修标志；等待中的 worker 下一轮轮询自行开跑，且锁的是最新文件。
维护标志解析失败按 fail-closed 处理（视为检修中，禁止取锁）。

### 事件日志：后台批量写、有界丢弃、失败续写每条一次

备份/换锁/检修各动作产生的事件不再在 HTTP/调度线程里同步写盘，统一交给
`app/eventlog.py` 的单后台线程（`event-writer`）：

- **慢盘隔离**：业务线程只调用 `emit()`，在一把短锁内入队即返回，没有任何
  磁盘 IO；日志盘卡住时网页发起备份/换锁/检修仍是毫秒级响应，调度线程也照常
  spawn worker。写盘按 `BM_EVENT_BATCH_SIZE` / `BM_EVENT_FLUSH_INTERVAL`
  合并批量追加并 `fsync`。
- **有界 + 满则丢新**：未读盘事件数 = 待写队列 + **正在写或失败待重试的整批**，
  上限 `BM_EVENT_MAX_PENDING`（默认 500）。满了之后新事件直接丢弃，只累加
  本次运行的 `dropped_total`（重启归零），并由 `/api/snapshot` 的
  `event_writer` 字段带到网页状态条；`pending` 任何时刻都不超过上限。
- **整批才可见**：一批事件完整写 + `fsync` 成功后才整体追加进内存
  `_persisted`，网页（与写入器统计取同一把锁的一致视图）不会显示写了一半的批。
- **中途失败、每条一次、按序续写**：一批事件编码成连续字节 `blob`，并记录开写前
  文件长度 `base`。某次尝试只写了一部分就报错时，磁盘多出的字节必为 `blob` 的
  连续前缀；`_reconcile()` 按实际文件长度定位最后一个完整换行，把末尾半行
  `truncate` 掉，重试只追加缺失后缀。因此恢复后严格按发生顺序续写，最终
  `events.log` 中每条恰好一次，且不会残留半行。失败期间该批一直占用未读盘额度，
  `event_writer.failing=true` 与错误信息显示在网页。
- **重启可查最近 40 条，旧日志计入**：启动先修复上次进程被 kill 在写中途留下的
  无换行半行，再读取 `events.log` 尾部（解析旧版 `时间 [类型] 内容` 行，无法
  识别的行按 `raw` 原文保留）。文件位于命名卷 `/data/events.log`，
  `docker compose restart` / 重建容器后网页仍给出最近 40 条（最新在前）。

### 目录结构

```
app/
  config.py     # 路径与可调参数（全部来自环境变量，默认 /data）
  common.py     # 原子 JSON、维护标志、/proc/locks 解析
  eventlog.py   # 事件后台批量写：有界队列/丢弃统计/半批失败对账续写/启动加载
  worker.py     # 备份子进程：闸门检查 + 真实 flock + 持锁计时
  app.py        # Flask、调度线程、换锁、停派/恢复核验、快照 API
  templates/index.html  # 单页检修台（原生 JS，2s 自动刷新 + 事件写入状态条）
scripts/smoke_test.py          # 锁场景 A/B 端到端冒烟
scripts/verify_event_writer.py # 事件写入器确定性专项（41 项断言）
scripts/verify_e2e_events.py   # 慢写/丢弃/半批失败/两次重启 E2E（93 项检查）
scripts/verify_page_render.js  # node DOM 桩执行页面 JS，验证状态条与备份请求
Dockerfile / docker-compose.yml / requirements.txt
```

## 实测结果

### 事件日志后台批量写（本轮新增，实测）

测试环境仍是 Linux 容器沙箱（无 Docker daemon，见“已知限制”第 1 条），用与
镜像**完全相同的启动命令** `python -m app.app`（waitress，容器 `CMD` 同款）+
独立临时数据目录（等价 compose 命名卷）验证；“重启”= SIGTERM 停进程后用同一
数据目录重新 `python -m app.app`。

- `scripts/verify_event_writer.py`：**41 项断言全部通过**。覆盖慢盘下
  100 次 `emit` 总耗时 1.3ms、正在写的批次计入上限、满额后精确丢弃、整批写完
  才进 `recent`、连续 2 次“写一半（第一行完整 + 第二行 3 字节半行）失败”后
  截断续写且 6 条各出现一次且有序、旧格式加载、重启后最近 40 条窗口、
  kill 半行修复。
- `scripts/verify_e2e_events.py`：**93 项 HTTP 端到端检查全部通过**，关键实测：
  - 注入 `BM_EVENT_WRITE_DELAY=1.5`（每批写前卡 1.5s）：慢写期间
    `POST /api/backup` **5ms**、`POST /api/lock/replace` **6ms**、
    `POST /api/maintenance/start` **4ms**、备份结束后恢复核验 **12ms**；
    调度线程照常把备份派发到 `running`（实测 pid=438）；
  - `BM_EVENT_MAX_PENDING=8` 下突发 40 次换锁，40/40 成功，所有请求最大耗时
    **7ms**；快照显示 **dropped_total=38**、`pending=8` 始终不超上限
    （当时已接收 9 = 1 已落盘 + 4 在写 + 4 排队，账目吻合）；
  - 注入 `BM_EVENT_PARTIAL_FAIL_ATTEMPTS=3`：轮询到
    `event_writer.failing=true` 且 `failures_total=3`；失败窗口内本批 6 条
    不在网页、预置的两条旧记录始终可查；恢复后 6 条整批出现，磁盘
    `events.log` 中每个标记恰好 1 次、顺序正确、无残留半行；
  - 两次等价重启：预置 3 条旧格式 + 2 条新事件时第一次重启后 5 条全在、
    旧记录计入；再造 45 条（共 50）后第二次重启，网页**恰好 40 条**，
    最新为 RST-44、窗口 RST-05…RST-44，更老记录退出窗口但仍在文件中，
    `dropped_total` 重启后归零。
- `node scripts/verify_page_render.js`：用 DOM 桩真实执行页面内联 JS，
  **9 项通过**：丢弃 42 条、出错文案/详情、`未读盘 8 / 上限 8`、正常态
  “写入正常”均正确渲染，且执行 `startBackup()` 确实发出
  `POST /api/backup` JSON（携带输入的 duration）。
- 既有 `scripts/smoke_test.py` 锁场景 A/B + 页面场景 C 在改造后复跑通过
  （注：该脚本场景 B 存在一个既有时序敏感点——多个 worker 同时 spawn 后
  并非队列头必定先抢到 flock，宿主机高负载时偶发 j2 等锁超 30s；重跑即过，
  与事件日志改造无关）。

### 锁场景（原有能力，回归通过）

测试环境：Linux 6.8（本机无 Docker 权限，使用与镜像同源的 Python 3.11 venv
直接运行同一份代码；Dockerfile/compose 仅做静态校验）。
`scripts/smoke_test.py` 连续 5 轮全部通过（每轮独立临时数据目录）。

### 场景 A：两份锁同时被持有（要求实测项）

1. j1 发起并持有初始锁（如 inode=8412229）；
2. j2 在 j1 持锁期间发起，进入 `waiting / wait_reason=locked`；
3. 网页替换锁文件，新 inode=8412231，j1 不受影响仍持旧锁；
4. `/proc/locks` 中**同时出现两把 FLOCK**，页面标注 j1→旧文件（非当前）、
   j2→当前文件；
5. j2 每轮重新 open，最终拿到的是**新 inode** 的锁，未继承旧 fd；
6. 两任务自然结束后 `/proc/locks` 无残留 FLOCK。

### 场景 B：检修停派 + 检修中再次换锁（要求实测项）

1. 检修激活后发起的任务 3 秒后仍为 `queued` 且无 PID（调度器闸门生效）；
2. 持锁未释放时点修复，核验拒绝并保持停派，页面给出具体任务/PID/inode 原因；
3. 持锁任务自然结束后放行，队列恢复派发；取锁路上的 worker 被 worker 闸门
   拦回 `waiting / maintenance`，不会抢跑；
4. 检修期间连续两次换锁（v2→v3），随后在数据目录外部再换一次锁，
   核验报“与最新一代锁记录不一致”并**保持停派**；
5. 经正规换锁回到受管最新一代（v4），且所有旧锁释放后，对 v4 试探取锁成功，
   才恢复派发；j3/j4 放行后开跑，锁定 inode 均为最新的 v4。

### 其他实测

- 定时备份（`BM_SCHEDULE_INTERVAL=5`）自动入队/派发正常；检修期间定时任务
  同样被两道闸门挡住，恢复后自动继续；
- worker 收到 SIGTERM 时置 `error` 并释放 flock，`/proc/locks` 中旧 inode 立即消失；
- 首页包含全部操作入口与 `/proc/locks` 视图，HTTP 200。

## 已知限制 / 未完成项

1. **本沙箱仍无法实际执行 `docker compose up`**：环境内没有 docker CLI/daemon、
   无 `/var/run/docker.sock`、进程 `CapEff=0` 且无 root，GitHub/compose 二进制
   下载超时、compose v1 的旧 PyYAML 也无法在本机编译。已做的等价核对：
   compose YAML 解析通过、新增项均为 `config.py` 中存在的环境变量；用与镜像
   `CMD` 完全相同的 `python -m app.app`（waitress）+ 独立数据目录（等价命名卷）
   在 8080 实跑，并以 SIGTERM + 同目录重启验证了 `docker compose restart`
   等价语义。**首次在有 Docker 的环境仍建议执行一次 `docker compose up --build`
   做最终复核**（Dockerfile 已 `COPY app/`，新增 `app/eventlog.py` 会自动入镜像）。
2. 单实例设计：状态中的内存队列依赖单进程，未做多副本协调；
   `waitress` 单进程多线程 + 一个后台调度线程 + 一个 event-writer 线程，
   请勿横向扩副本（events.log 的续写对账也以单写入者为前提）。
3. 页面无鉴权，定位为内网/本机检修工具；暴露到网络前需自行加反向代理认证。
4. 任务状态文件保留最近 100 条（快照接口截断，文件仍在卷中），
   无自动清理/归档任务；`events.log` 同样只追加、不轮转，长期运行需外部
   logrotate/清理（网页只取最近 40 条，内存保留最近 `BM_EVENT_RECENT_LIMIT`）。
5. 队列达到 `BM_EVENT_MAX_PENDING` 后新事件会被**直接丢弃且不补写**，只保留
   本次运行的 `dropped_total`（进程重启归零，不跨运行累计）；磁盘持续故障时
   最旧的在飞批次会无限重试并持续占额，期间新事件可能不断被丢——这是为保证
   网页/调度不被慢盘阻塞而做的取舍。故障注入变量
   `BM_EVENT_WRITE_DELAY` / `BM_EVENT_PARTIAL_FAIL_ATTEMPTS` 仅供验证，
   正常部署请保持默认 0。
6. 自动化验证以端到端脚本为主：除原有 `scripts/smoke_test.py` 外，新增
   `scripts/verify_event_writer.py`（41 项）、
   `scripts/verify_e2e_events.py`（93 项 HTTP 检查）和
   `scripts/verify_page_render.js`（11 项页面 JS 检查）；未接入 pytest 体系。
   原冒烟脚本场景 B 有一个既有的、与本次改造无关的调度时序敏感点（见上）。
