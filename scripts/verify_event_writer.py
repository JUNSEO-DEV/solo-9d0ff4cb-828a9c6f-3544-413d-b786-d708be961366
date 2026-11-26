#!/usr/bin/env python3
"""EventWriter 专项验证（不起 HTTP，秒级、确定性较强）。

覆盖需求中与事件日志相关的硬指标：
  1. 慢盘（write_delay）时 emit 仍立即返回，业务线程不被拖慢；
  2. 未读盘额度有上限，“待写 + 正在写/重试中”一并计数，满了丢新事件并计数；
  3. 一批事件完整写成后才进入 recent（网页数据源），写的过程中不可见；
  4. 模拟“写到一半失败”（真实写入第一行 + 第二行前 3 字节半行后抛错），
     多次失败后恢复：按发生顺序续写，每条在 events.log 中恰好一次，无半行；
  5. 启动加载旧格式 events.log；重启后 recent 仍是最近 40 条，旧记录计入；
  6. 上次进程被 kill 留下的无换行半行会在启动时修复，不污染后续记录。

用法： .venv/bin/python scripts/verify_event_writer.py
退出码 0 全部通过，1 有断言失败。
"""
from __future__ import annotations

import os
import sys
import tempfile
import threading
import time
import uuid
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

from app.eventlog import EventWriter  # noqa: E402

PASS: list[str] = []


def check(cond: bool, msg: str) -> None:
    if not cond:
        raise AssertionError(msg)
    PASS.append(msg)
    print(f"  PASS  {msg}")


def wait_until(predicate, timeout: float = 10.0, interval: float = 0.01):
    deadline = time.monotonic() + timeout
    last = None
    while time.monotonic() < deadline:
        last = predicate()
        if last:
            return last
        time.sleep(interval)
    raise AssertionError(f"等待条件超时（最后值={last!r}）")


def new_writer(path: str, **kw) -> EventWriter:
    defaults = dict(max_pending=100, batch_size=5, flush_interval=0.03,
                    retry_interval=0.1)
    defaults.update(kw)
    return EventWriter(path, **defaults)


# --------------------------------------------------------------------------- #
def test_slow_write_does_not_block_emit(base: Path) -> None:
    print("\n[1] 慢盘时 emit 立即返回（业务/调度线程不等 IO）")
    path = str(base / "slow.log")
    w = new_writer(path, max_pending=1000, batch_size=1000, write_delay=1.0)
    w.start()
    try:
        w.emit("t", "先触发一批进入慢写")
        wait_until(lambda: w.stats()["pending"] >= 1, timeout=3)
        # 等后台取走批次并进入 1s 的慢盘等待，再打突发
        time.sleep(0.2)
        st0 = w.stats()
        check(st0["pending"] >= 1, "慢写期间该批计入未读盘")
        # 此时后台线程在 1s delay 中，连续 emit 100 条都必须飞快
        t0 = time.monotonic()
        for i in range(100):
            w.emit("t", f"nonblock-{i}")
        elapsed = time.monotonic() - t0
        check(elapsed < 0.2, f"100 次 emit 总耗时 {elapsed*1000:.1f}ms < 200ms")
        check(w.outstanding() <= 1000, "未读盘数量未超过上限")
        wait_until(lambda: w.stats()["written_total"] >= 101, timeout=15)
    finally:
        w.stop(timeout=5)
    check(w.stats()["dropped_total"] == 0, "额度足够时没有丢弃")


def test_cap_counts_inflight_and_drops(base: Path) -> None:
    print("\n[2] 上限包含正在写的批次；满了丢新事件并计数；整批写完才可见")
    path = str(base / "cap.log")
    w = new_writer(path, max_pending=5, batch_size=3, flush_interval=0.03)

    entered = threading.Event()
    release = threading.Event()
    orig_write_once = w._write_once

    def blocked_write(blob, confirmed):
        entered.set()
        release.wait(timeout=5)
        return orig_write_once(blob, confirmed)

    w._write_once = blocked_write  # type: ignore[method-assign]
    w.start()
    try:
        for i in range(3):
            w.emit("t", f"vis-{i}")
        check(entered.wait(2), "后台线程已进入批次写入")
        wait_until(lambda: len(w._in_flight) == 3, timeout=2)
        check(w.outstanding() == 3, "正在写的 3 条计入未读盘额度")
        check(w.recent(40) == [], "批次没写完前网页数据源中看不到这 3 条")

        check(w.emit("t", "acc-3") is True, "第 4 条仍可入队")
        check(w.emit("t", "acc-4") is True, "第 5 条仍可入队（达到上限）")
        t0 = time.monotonic()
        check(w.emit("t", "drop-a") is False, "第 6 条因额度满被丢弃")
        check(w.emit("t", "drop-b") is False, "第 7 条也被丢弃")
        check(time.monotonic() - t0 < 0.1, "队列满时丢弃路径不阻塞")
        st = w.stats()
        check(st["dropped_total"] == 2, f"本次运行丢弃数=2（实际 {st['dropped_total']}）")
        check(st["pending"] == 5, f"未读盘恰好为上限 5（实际 {st['pending']}）")

        release.set()
        wait_until(lambda: w.stats()["written_total"] == 5
                   and w.stats()["pending"] == 0, timeout=5)
        msgs = [e["message"] for e in w.recent(40)]
        check(msgs == ["acc-4", "acc-3", "vis-2", "vis-1", "vis-0"],
              f"整批写成后按最新在前、顺序正确（{msgs}）")
        check(all(f"drop-{x}" not in msgs for x in "ab"),
              "被丢弃的事件不会出现")
    finally:
        release.set()
        w.stop(timeout=5)


def test_partial_batch_failure_exactly_once(base: Path) -> None:
    print("\n[3] 批次中途失败：截断半行、按序续写、每条恰好一次、整批后可见")
    path = str(base / "partial.log")
    token = uuid.uuid4().hex[:8]
    w = new_writer(path, max_pending=100, batch_size=6, flush_interval=0.05,
                   retry_interval=0.4, partial_fail_attempts=2)
    w.start()
    tokens = [f"PART-{token}-{i}" for i in range(6)]
    try:
        for t in tokens:
            w.emit("part", t)

        saw_failing = False

        def observe():
            nonlocal saw_failing
            events, st = w.snapshot_view(40)
            if st["failing"]:
                saw_failing = True
                if st["pending"] != 6:
                    raise AssertionError(
                        f"等待重试的整批 6 条必须计入未读盘上限，实际 pending={st['pending']}")
                visible = " ".join(e["message"] for e in events)
                if any(t in visible for t in tokens):
                    raise AssertionError("失败重试期间整批不应提前可见")
            return st["written_total"] >= 6 and not st["failing"]

        wait_until(observe, timeout=15, interval=0.02)
        check(saw_failing, "过程中确实观测到写入出错状态（重试窗口）")
        check(w.stats()["failures_total"] >= 2,
              f"至少发生 2 次失败尝试（实际 {w.stats()['failures_total']}）")
    finally:
        w.stop(timeout=5)

    raw = Path(path).read_bytes()
    check(raw.endswith(b"\n"), "日志以换行结尾，没有残留半行")
    text = raw.decode("utf-8")
    lines = [ln for ln in text.splitlines() if ln.strip()]
    check(len(lines) == 6, f"物理有效行恰好 6 行（实际 {len(lines)}）")
    for t in tokens:
        check(text.count(t) == 1, f"{t} 在 events.log 中恰好出现 1 次")
    positions = [text.index(t) for t in tokens]
    check(positions == sorted(positions), "恢复后按发生顺序排列")
    # 每行都必须能被解析成事件，证明半行已被修复而不是留在文件里
    from app.eventlog import parse_line
    parsed = [parse_line(ln + "\n") for ln in lines]
    check(all(p and p["kind"] == "part" for p in parsed), "6 行均可解析为 part 事件")


def test_restart_last40_and_old_records(base: Path) -> None:
    print("\n[4] 重启加载：旧格式计入；最近 40 条上限；最新在前")
    path = str(base / "restart.log")
    with open(path, "w", encoding="utf-8") as fh:
        for i in range(3):
            fh.write(f"2020-01-0{i+1}T00:00:00+00:00 [old] 旧 events.log 记录 {i}\n")

    w = new_writer(path)
    check(len(w.recent(40)) == 3, "首次启动加载到 3 条旧格式记录")
    old = w.recent(40)
    check(old[-1]["message"] == "旧 events.log 记录 0" and old[0]["kind"] == "old",
          "旧记录字段正确解析（recent 最新在前）")
    w.start()
    try:
        for i in range(2):
            w.emit("early", f"EARLY-{i}")
        wait_until(lambda: w.stats()["written_total"] == 2, timeout=5)
    finally:
        w.stop(timeout=5)

    # 模拟容器重启：新建 Writer（重新读同一个 events.log）
    w2 = new_writer(path)
    view = w2.recent(40)
    check(len(view) == 5, f"旧 3 + 新 2 全部可见（实际 {len(view)}）")
    check(any("旧 events.log 记录" in e["message"] for e in view),
          "旧 events.log 的记录计入重启后的网页列表")

    # 再来 50 条，验证“最近 40 条”且旧记录被挤出
    w2.start()
    try:
        for i in range(50):
            w2.emit("new", f"NEW-{i:02d}")
        wait_until(lambda: w2.stats()["written_total"] == 50, timeout=10)
    finally:
        w2.stop(timeout=10)

    w3 = new_writer(path)
    r40 = w3.recent(40)
    check(len(r40) == 40, f"重启后网页接口固定取最近 40 条（实际 {len(r40)}）")
    msgs = [e["message"] for e in r40]
    check(msgs[0] == "NEW-49", f"第一条为最新 NEW-49（实际 {msgs[0]}）")
    check("NEW-10" in msgs and "NEW-09" not in msgs,
          "保留的是最后 40 条（NEW-10..NEW-49）")
    check(not any("旧 events.log" in m for m in msgs),
          "更早的旧记录按最近 40 条截断（文件中仍存在）")
    # 文件里旧记录并没有被删除，只是不在最近 40 条
    disk = Path(path).read_text(encoding="utf-8")
    check("旧 events.log 记录 0" in disk, "被截断的旧记录仍保留在 events.log 文件中")


def test_torn_tail_repair(base: Path) -> None:
    print("\n[5] kill 在写中途留下的半行：启动修复后续写不粘连、不重复")
    path = str(base / "torn.log")
    with open(path, "w", encoding="utf-8") as fh:
        fh.write("2026-01-01T00:00:00+00:00 [job] 完整旧行\n")
        fh.write("2026-01-01T00:00:01+00:00 [job] 写到一半没有换行的内容")
    w = new_writer(path)  # 构造时修复
    raw = Path(path).read_bytes()
    text = raw.decode("utf-8", "ignore")
    check("完整旧行" in text and raw.endswith(b"\n"),
          "完整旧行保留且文件以换行结尾")
    check("没有换行的内容" not in text,
          "无换行的半行被截掉")
    w.start()
    try:
        w.emit("job", "修复后续写的新行")
        wait_until(lambda: w.stats()["written_total"] == 1, timeout=5)
    finally:
        w.stop(timeout=5)
    lines = Path(path).read_text(encoding="utf-8").splitlines()
    check(len(lines) == 2, f"修复+续写后共 2 行（实际 {len(lines)}）")
    check(lines[-1].endswith("修复后续写的新行"), "新行没有和残行粘连")


def main() -> int:
    with tempfile.TemporaryDirectory(prefix="ew-verify-") as td:
        base = Path(td)
        tests = [
            test_slow_write_does_not_block_emit,
            test_cap_counts_inflight_and_drops,
            test_partial_batch_failure_exactly_once,
            test_restart_last40_and_old_records,
            test_torn_tail_repair,
        ]
        for fn in tests:
            sub = base / fn.__name__
            sub.mkdir()
            fn(sub)
    print(f"\n🎉 EventWriter 全部 {len(PASS)} 项断言通过（{len(tests)} 组场景）")
    return 0


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except AssertionError as exc:
        print(f"\n❌ 验证失败：{exc}", file=sys.stderr)
        raise SystemExit(1)
