"""运行期路径与默认配置。

所有易变状态都放在 DATA_DIR 下，容器中该目录挂卷，便于复现与检查。
"""
import os

DATA_DIR = os.environ.get("BM_DATA_DIR", "/data")

STATE_DIR = os.path.join(DATA_DIR, "tasks")          # 每个备份任务一个 JSON 状态文件
LOCK_DIR = os.path.join(DATA_DIR, "locks")           # 锁文件目录
LOCK_PATH = os.path.join(LOCK_DIR, "backup.lock")    # 当前生效的锁文件路径
MAINT_PATH = os.path.join(DATA_DIR, "maintenance.json")
HISTORY_PATH = os.path.join(DATA_DIR, "lock_history.json")
EVENTS_PATH = os.path.join(DATA_DIR, "events.log")

# 默认样例备份持锁时长（秒），网页上可按次覆盖
DEFAULT_DURATION = int(os.environ.get("BM_DEFAULT_DURATION", "10"))
# 定时备份间隔（秒）；<=0 表示关闭定时派发，仅保留手动发起
SCHEDULE_INTERVAL = int(os.environ.get("BM_SCHEDULE_INTERVAL", "0"))
# 最多同时在途（排队/持锁）任务数
MAX_INFLIGHT = int(os.environ.get("BM_MAX_INFLIGHT", "6"))
# 后台调度循环周期（秒）
TICK_INTERVAL = float(os.environ.get("BM_TICK_INTERVAL", "0.3"))
# 取锁等待时的重试间隔（秒）
LOCK_RETRY_INTERVAL = float(os.environ.get("BM_LOCK_RETRY_INTERVAL", "0.25"))

# ---------------------------------------------------------------------------
# 事件日志：后台线程批量追加写，业务线程只入队、绝不等磁盘
# ---------------------------------------------------------------------------
# 尚未落盘事件的硬上限：待写队列 + 正在写/失败待重试的整批一并计数。
# 达到上限后新事件直接丢弃，只累加“本次运行丢弃数”，不阻塞任何操作。
EVENT_MAX_PENDING = int(os.environ.get("BM_EVENT_MAX_PENDING", "500"))
# 单批最多合并多少条事件
EVENT_BATCH_SIZE = int(os.environ.get("BM_EVENT_BATCH_SIZE", "20"))
# 凑批最长等待（秒）：第一条事件到来后最多等这么久就刷一批
EVENT_FLUSH_INTERVAL = float(os.environ.get("BM_EVENT_FLUSH_INTERVAL", "0.5"))
# 批次写失败后的重试间隔（秒）；重试期间该批仍占用未读盘额度
EVENT_RETRY_INTERVAL = float(os.environ.get("BM_EVENT_RETRY_INTERVAL", "1.0"))
# 内存中保留多少条“已落盘”事件用于网页展示（接口仍只取最近 40 条）
EVENT_RECENT_LIMIT = int(os.environ.get("BM_EVENT_RECENT_LIMIT", "200"))

# ---- 故障注入开关（仅交付前验证慢盘/中途失败使用，正常部署保持 0）----
# 每次批次写入尝试前额外等待的秒数，用来模拟日志盘很慢
EVENT_WRITE_DELAY = float(os.environ.get("BM_EVENT_WRITE_DELAY", "0"))
# 前 N 次批次写入尝试模拟“写到一半失败”：先真实写入前半段（含半行），
# 再抛出 OSError，用于验证截断半行、按序续写与每条只记一次。
EVENT_PARTIAL_FAIL_ATTEMPTS = int(
    os.environ.get("BM_EVENT_PARTIAL_FAIL_ATTEMPTS", "0"))

for _d in (DATA_DIR, STATE_DIR, LOCK_DIR):
    os.makedirs(_d, exist_ok=True)
