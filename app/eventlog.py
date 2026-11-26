"""事件日志的后台批量写入器（慢盘隔离 + 有界队列 + 失败续写、每条一次）。

为什么独立成模块
----------------
原来 ``Console.log_event`` 在业务线程（且常持有 Console 大锁）里直接
``open(...,"a") + write``，日志盘一抖，发起备份/换锁/检修的 HTTP 请求和
调度线程会一起卡在 IO 上。这里把“产生事件”和“落盘事件”彻底分开：

* 业务线程只调用 :meth:`EventWriter.emit`：在一把极短的锁内入队后立即返回，
  不做任何磁盘 IO，所以日志写得再慢，网页操作与调度派发都不受阻；
* 唯一的后台 ``event-writer`` 线程按“批大小 / 凑批等待”合并追加写；
* **有界**：尚未落盘的事件（待写队列 + 正在写或失败待重试的那一整批）
  总数不超过 ``max_pending``。满了之后新事件直接丢弃，只累加
  ``dropped_total``（本次运行累计），由快照带到网页；
* **整批可见**：一批事件完整写入并 fsync 成功后，才整体进入 ``recent``
  供网页展示，网页不会看到写了一半的批次；
* **中途失败也能每条只记一次**：一批事件编码成连续字节 ``blob``，记录开写前
  文件长度 ``base``。某次尝试写了一部分就报错时，磁盘上多出的字节必然是
  ``blob`` 的连续前缀；按实际文件长度核对已完整落盘的位置，把末尾可能存在的
  半行 truncate 掉，重试时只追加还没落盘的后缀。这样恢复后严格按发生顺序
  续写，最终 ``events.log`` 中每条事件恰好出现一次；
* **重启可查**：启动时先修复上次进程被 kill 在写中途留下的半行，再读取
  ``events.log`` 尾部（兼容旧版 ``时间 [类型] 内容`` 文本行）。文件在命名卷
  上，容器重启后最近 40 条已落盘事件（含旧 events.log 记录）照常展示。

注意：本类假定只有 EventWriter 一个写入者写该 events.log（旧的同步写路径
已删除）。单容器单进程模型下成立。
"""
from __future__ import annotations

import os
import threading
from collections import deque
from datetime import datetime, timezone
from typing import Any


def now_str() -> str:
    return datetime.now(timezone.utc).astimezone().isoformat(timespec="seconds")


def format_line(event: dict) -> str:
    """与旧版完全一致的行格式：``2026-..+00:00 [kind] message``。"""
    return f"{event['at']} [{event['kind']}] {event['message']}\n"


def parse_line(line: str) -> dict | None:
    """解析一行旧/新格式事件。无法识别的行按原文保留，绝不静默丢弃。"""
    line = line.rstrip("\n")
    if not line:
        return None
    parts = line.split(" [", 1)
    if len(parts) == 2:
        at, rest = parts
        kind, _, message = rest.partition("] ")
        if kind:
            return {"at": at, "kind": kind, "message": message}
    return {"at": "", "kind": "raw", "message": line}


class EventWriter:
    def __init__(
        self,
        path: str,
        *,
        max_pending: int = 500,
        batch_size: int = 20,
        flush_interval: float = 0.5,
        retry_interval: float = 1.0,
        recent_limit: int = 200,
        write_delay: float = 0.0,
        partial_fail_attempts: int = 0,
    ) -> None:
        self.path = path
        self.max_pending = max(1, int(max_pending))
        self.batch_size = max(1, int(batch_size))
        self.flush_interval = max(0.02, float(flush_interval))
        self.retry_interval = max(0.05, float(retry_interval))
        self.write_delay = max(0.0, float(write_delay))
        self._partial_fail_left = max(0, int(partial_fail_attempts))

        self._cond = threading.Condition(threading.RLock())
        self._incoming: deque[dict] = deque()   # 已接收、尚未组成批次
        self._in_flight: list[dict] = []        # 正在写 / 失败待重试的整批
        self._persisted: deque[dict] = deque(maxlen=max(40, int(recent_limit)))

        self._seq = 0
        # ---- 本次运行的可观测计数（重启清零，符合“本次运行丢了几条”）----
        self.dropped_total = 0
        self.accepted_total = 0
        self.written_total = 0
        self.write_attempts_total = 0
        self.failures_total = 0
        self.failing = False
        self.last_error: str | None = None
        self.last_error_at: str | None = None
        self.last_success_at: str | None = None

        self._stop = threading.Event()
        self._thread: threading.Thread | None = None

        directory = os.path.dirname(path) or "."
        os.makedirs(directory, exist_ok=True)
        # 构造时同步完成日志修复 + 历史加载（只读尾部，量级很小），
        # 保证 Console 一就绪就能返回重启前的已落盘事件。
        self._repair_torn_tail_on_startup()
        self._load_history()

    # ------------------------------------------------------------------ #
    # 生命周期
    # ------------------------------------------------------------------ #
    def start(self) -> None:
        if self._thread is not None:
            return
        self._thread = threading.Thread(
            target=self._run, name="event-writer", daemon=True)
        self._thread.start()

    def stop(self, timeout: float = 5.0) -> None:
        """通知后台线程退出并最多等待 timeout 秒（SIGTERM 收尾用）。"""
        self._stop.set()
        with self._cond:
            self._cond.notify_all()
        thread = self._thread
        if thread is not None and thread.is_alive() and \
                thread is not threading.current_thread():
            thread.join(timeout)

    # ------------------------------------------------------------------ #
    # 业务侧入口：只入队，绝不做 IO、绝不阻塞在慢盘上
    # ------------------------------------------------------------------ #
    def emit(self, kind: str, message: str) -> bool:
        """登记一条事件。队列（含在写/重试批）满时丢弃该事件。

        返回 True 表示已接收，False 表示因未读盘额度用尽而被丢弃。
        """
        with self._cond:
            self._seq += 1
            event = {
                "seq": self._seq,
                "at": now_str(),
                "kind": kind,
                "message": message,
            }
            outstanding = len(self._incoming) + len(self._in_flight)
            if outstanding >= self.max_pending:
                self.dropped_total += 1
                return False
            self._incoming.append(event)
            self.accepted_total += 1
            self._cond.notify_all()
            return True

    def outstanding(self) -> int:
        with self._cond:
            return len(self._incoming) + len(self._in_flight)

    def recent(self, limit: int = 40) -> list[dict]:
        """最近 limit 条 *已整批落盘* 的事件，最新在前（网页直接使用）。"""
        with self._cond:
            items = list(self._persisted)[-limit:]
        return items[::-1]

    def stats(self) -> dict[str, Any]:
        with self._cond:
            return self._stats_locked()

    def snapshot_view(self, limit: int = 40) -> tuple[list[dict], dict[str, Any]]:
        """同一把锁内取 (最近已落盘事件, 统计)，避免网页读到跨越批次成功
        瞬间的不一致组合（例如事件已出现但 failing 仍为 True）。"""
        with self._cond:
            items = list(self._persisted)[-limit:][::-1]
            return items, self._stats_locked()

    def _stats_locked(self) -> dict[str, Any]:
        pending = len(self._incoming) + len(self._in_flight)
        alive = bool(self._thread and self._thread.is_alive())
        return {
            "writer_alive": alive,
            "pending": pending,
            "max_pending": self.max_pending,
            "batch_size": self.batch_size,
            "dropped_total": self.dropped_total,
            "accepted_total": self.accepted_total,
            "written_total": self.written_total,
            "write_attempts_total": self.write_attempts_total,
            "failures_total": self.failures_total,
            "failing": self.failing,
            "error": self.last_error if self.failing else None,
            "last_error": self.last_error,
            "last_error_at": self.last_error_at,
            "last_success_at": self.last_success_at,
            "partial_fail_attempts_left": self._partial_fail_left,
            "write_delay": self.write_delay,
        }

    # ------------------------------------------------------------------ #
    # 启动时历史加载与半行修复
    # ------------------------------------------------------------------ #
    def _repair_torn_tail_on_startup(self) -> None:
        """上次进程若在 write 中途被 kill，文件末尾可能留着没有换行的半行。

        半行不是完整事件，直接截掉；完整行一条不动。之后 O_APPEND 续写时
        不会把新行黏到半行后面。
        """
        try:
            size = os.path.getsize(self.path)
        except OSError:
            return
        if size == 0:
            return
        try:
            with open(self.path, "rb+") as fh:
                fh.seek(max(0, size - 1))
                if fh.read(1) == b"\n":
                    return
                fh.seek(0)
                data = fh.read()
                last_nl = data.rfind(b"\n")
                cut = last_nl + 1  # 0 表示没有任何完整行，全部截掉
                fh.seek(0)
                fh.truncate(cut)
                fh.flush()
                os.fsync(fh.fileno())
        except OSError:
            # 修复失败不应阻止服务启动；后续追加至少不会更糟
            pass

    def _load_history(self) -> None:
        try:
            with open(self.path, "r", encoding="utf-8", errors="replace") as fh:
                lines = fh.readlines()[-self._persisted.maxlen:]  # type: ignore[operator]
        except FileNotFoundError:
            return
        except OSError:
            return
        for line in lines:
            event = parse_line(line)
            if event is not None:
                self._persisted.append(event)

    # ------------------------------------------------------------------ #
    # 后台线程：凑批 -> 写 -> 失败按序重试
    # ------------------------------------------------------------------ #
    def _run(self) -> None:
        while True:
            batch = self._take_batch()
            if batch is None:
                return  # 队列已空（可能同时收到了 stop）
            # 只有这一个线程会处理 _in_flight，无需额外锁保护重试过程，
            # 但读写统计字段时仍通过 _cond 与 emit/stats 同步。
            ok = self._persist_with_recovery(batch)
            with self._cond:
                if ok:
                    # 整批写成功后才对网页可见
                    self._persisted.extend(batch)
                    self.written_total += len(batch)
                    self._in_flight = []
                    self.failing = False
                    self.last_success_at = now_str()
                else:
                    # 收到 stop 且最后一次尝试失败：保留在飞批次后退出
                    self._in_flight = list(batch)
                    return

    def _take_batch(self) -> list[dict] | None:
        with self._cond:
            # 没有事件时一直等（stop 或新事件会唤醒）；wait 超时也只是
            # 重新检查条件，绝不能因此让写线程退出。
            while not self._incoming:
                if self._stop.is_set():
                    return None
                self._cond.wait(timeout=3600)
            # 正常运行时凑批：等满 batch_size 立即刷，否则到 linger 也刷。
            # 正在停止时不再等，有多少打包多少，尽力在退出前落盘。
            if not self._stop.is_set():
                self._cond.wait_for(
                    lambda: len(self._incoming) >= self.batch_size
                    or self._stop.is_set(),
                    timeout=self.flush_interval,
                )
            n = min(self.batch_size, len(self._incoming))
            batch = [self._incoming.popleft() for _ in range(n)]
            self._in_flight = list(batch)
            return batch

    # ------------------------------------------------------------------ #
    # 真正的写盘 + 中途失败对账续写
    # ------------------------------------------------------------------ #
    def _persist_with_recovery(self, batch: list[dict]) -> bool:
        blob = "".join(format_line(e) for e in batch).encode("utf-8")
        try:
            base = os.path.getsize(self.path)
        except OSError:
            base = 0
        # confirmed: blob 中已经作为“完整换行结尾记录”落盘的字节数
        confirmed = 0

        while True:
            if self.write_delay > 0:
                # 模拟慢盘；stop 会立刻唤醒，停止时不再干等，直接尝试写
                self._stop.wait(self.write_delay)
            try:
                with self._cond:
                    self.write_attempts_total += 1
                self._write_once(blob, confirmed)
                return True
            except OSError as exc:
                # 关键：按磁盘实际状态对账，推进 confirmed 并修掉半行
                try:
                    confirmed = self._reconcile(blob, base)
                except OSError as reconv_exc:
                    # 对账本身失败时，保守地从 0 重新核对（不直接重写整批，
                    # 否则可能重复）；下一轮 reconcile 会再算一次。
                    confirmed = 0
                    exc = OSError(f"{exc}; 对账失败: {reconv_exc}")
                with self._cond:
                    self.failures_total += 1
                    self.failing = True
                    self.last_error = f"{type(exc).__name__}: {exc}"
                    self.last_error_at = now_str()
                    self._in_flight = list(batch)
                if self._stop.is_set():
                    return False
                # 退避后按同一顺序重试；该批一直占着未读盘额度。
                # 若退避期间收到 stop，也结束，交给重启后的日志文件。
                if self._stop.wait(self.retry_interval):
                    return False

    def _write_once(self, blob: bytes, confirmed: int) -> None:
        """把 blob[confirmed:] 以 O_APPEND 追加并 fsync。

        正常路径循环 os.write 处理短写；故障注入路径先真实写入前缀再抛错。
        """
        payload = memoryview(blob)[confirmed:]
        fd = os.open(self.path, os.O_WRONLY | os.O_CREAT | os.O_APPEND, 0o644)
        try:
            if self._partial_fail_left > 0 and len(payload) > 0:
                self._partial_fail_left -= 1
                cut = self._injected_partial_cut(bytes(payload))
                if cut > 0:
                    written = 0
                    view = memoryview(payload)[:cut]
                    while view:
                        n = os.write(fd, view)
                        view = view[n:]
                        written += n
                raise OSError(
                    "BM_EVENT_PARTIAL_FAIL_ATTEMPTS 注入：事件批次写到一半"
                    f"失败（已真实写入前缀 {cut if 'cut' in locals() else 0} 字节）"
                )

            view = payload
            while view:
                n = os.write(fd, view)
                if n <= 0:
                    raise OSError("os.write 返回 0")
                view = view[n:]
            os.fsync(fd)
        finally:
            os.close(fd)

    @staticmethod
    def _injected_partial_cut(payload: bytes) -> int:
        """选一个“第一行完整 + 第二行只写几个字节”的截断点，刻意制造半行。"""
        nl1 = payload.find(b"\n")
        if nl1 == -1:
            return max(1, len(payload) // 2)
        cut = nl1 + 1
        rest = payload[cut:]
        nl2 = rest.find(b"\n")
        if nl2 > 4:
            return cut + 3  # 第二行只落 3 个字节，必然是半行
        if len(rest) > 1:
            return cut + max(1, len(rest) // 2)
        return cut  # 只有一行：整行已写但在 fsync 前报错

    def _reconcile(self, blob: bytes, base: int) -> int:
        """失败后核对磁盘上已有多少 blob 前缀，截断半行，返回完整前缀长度。"""
        try:
            size = os.path.getsize(self.path)
        except FileNotFoundError:
            return 0
        landed = size - base
        if landed <= 0:
            return 0
        if landed >= len(blob):
            # 字节已全部落盘（可能失败发生在 fsync 阶段），无需重写
            return len(blob)
        last_nl = blob.rfind(b"\n", 0, landed)
        confirmed = last_nl + 1 if last_nl != -1 else 0
        if confirmed < landed:
            with open(self.path, "r+b") as fh:
                fh.truncate(base + confirmed)
                fh.flush()
                os.fsync(fh.fileno())
        return confirmed
