#!/usr/bin/env python3
"""事件日志改造的端到端实测：起真实服务子进程 + HTTP（与网页按钮同一接口）。

三组场景，各自独立临时数据目录（等价于 compose 命名卷）：

A. 慢写隔离 + 有界丢弃
   - 注入 BM_EVENT_WRITE_DELAY 模拟日志盘很慢；
   - 慢写期间从 /api/backup 发起备份（网页“发起备份”按钮调用的同一接口），
     请求必须秒回，调度线程仍把任务派发到 running；
   - 换锁、开始/恢复检修同样秒回且功能正确；
   - 小上限下突发大量换锁事件，必然出现丢弃，snapshot 给出 dropped_total，
     pending 始终不超过上限；首页包含丢弃数/写入错误的渲染位。

B. 批次中途失败后续写、每条一次、整批后才上网页、旧记录仍可查
   - 注入前 3 次批次尝试“写到一半失败”（真实写前缀含半行后抛错）；
   - 轮询 snapshot 观察 failing；failing 期间本批 token 不得出现，
     但预先存在的旧 events.log 记录始终可查；
   - 恢复后整批出现；磁盘 events.log 中每个 token 恰好一次且有序。

C. 容器/Compose 重启等价验证（同一数据目录，杀进程后重新 `python -m app.app`）
   - 旧格式 events.log 记录在第一次重启后仍计入；
   - 50 条总量时网页恰好给最近 40 条；再重启一次仍然成立；
   - dropped_total 是“本次运行”计数，重启后归零。

用法： .venv/bin/python scripts/verify_e2e_events.py
"""
from __future__ import annotations

import json
import os
import shutil
import subprocess
import sys
import tempfile
import time
import uuid
from pathlib import Path

import requests

ROOT = Path(__file__).resolve().parent.parent
PY = sys.executable if "venv" in sys.executable else (
    str(ROOT / ".venv" / "bin" / "python")
    if (ROOT / ".venv" / "bin" / "python").exists() else sys.executable)

PASS: list[str] = []


def check(cond: bool, msg: str) -> None:
    if not cond:
        raise AssertionError(msg)
    PASS.append(msg)
    print(f"  PASS  {msg}")


def wait_for(predicate, desc: str, timeout: float = 30.0, interval: float = 0.2):
    deadline = time.monotonic() + timeout
    last = None
    while time.monotonic() < deadline:
        last = predicate()
        if last:
            return last
        time.sleep(interval)
    raise AssertionError(f"等待超时：{desc}（最后={json.dumps(last, ensure_ascii=False)[:500] if isinstance(last, (dict, list)) else last}）")


class Server:
    def __init__(self, label: str, port: int, data: str, extra_env: dict):
        self.label = label
        self.port = port
        self.data = data
        self.extra_env = extra_env
        self.proc: subprocess.Popen | None = None
        self.log_path = Path(data) / f"server-{label}.log"
        self._log_fh = None

    @property
    def base(self) -> str:
        return f"http://127.0.0.1:{self.port}"

    def start(self) -> None:
        env = dict(os.environ, BM_DATA_DIR=self.data, PORT=str(self.port),
                   PYTHONUNBUFFERED="1", BM_TICK_INTERVAL="0.1",
                   BM_LOCK_RETRY_INTERVAL="0.1", BM_SCHEDULE_INTERVAL="0")
        env.update(self.extra_env)
        self.log_path.parent.mkdir(parents=True, exist_ok=True)
        self._log_fh = open(self.log_path, "a", encoding="utf-8")
        self.proc = subprocess.Popen(
            [PY, "-m", "app.app"], cwd=str(ROOT), env=env,
            stdout=self._log_fh, stderr=subprocess.STDOUT)
        self.wait_up()

    def wait_up(self) -> dict:
        def up():
            try:
                r = requests.get(f"{self.base}/api/snapshot", timeout=1.5)
                return r.json() if r.status_code == 200 else None
            except (requests.RequestException, ValueError):
                return None
        return wait_for(up, f"{self.label} 服务启动", timeout=40, interval=0.3)

    def snap(self) -> dict:
        return requests.get(f"{self.base}/api/snapshot", timeout=8).json()

    def post(self, path: str, timeout: float = 10.0, **body):
        t0 = time.monotonic()
        r = requests.post(f"{self.base}{path}", json=body, timeout=timeout)
        elapsed = time.monotonic() - t0
        return r.json(), elapsed

    def get_page(self) -> str:
        return requests.get(f"{self.base}/", timeout=5).text

    def stop(self) -> None:
        if not self.proc:
            return
        self.proc.terminate()  # SIGTERM -> 事件写入器短促收尾后退出
        try:
            self.proc.wait(timeout=10)
        except subprocess.TimeoutExpired:
            self.proc.kill()
            self.proc.wait(timeout=5)
        if self._log_fh:
            self._log_fh.close()
            self._log_fh = None
        self.proc = None

    def restart(self) -> dict:
        self.stop()
        time.sleep(0.4)
        self.start()
        return self.wait_up()

    def job_file(self, job_id: str) -> dict | None:
        p = Path(self.data) / "tasks" / f"{job_id}.json"
        try:
            return json.loads(p.read_text(encoding="utf-8"))
        except (FileNotFoundError, json.JSONDecodeError):
            return None


# --------------------------------------------------------------------------- #
def scenario_slow_and_drop(base_dir: Path) -> None:
    print("\n=== E2E-A：慢写不阻塞网页/调度 + 队列满丢弃并在快照显示 ===")
    data = str(base_dir / "A-slow-drop")
    os.makedirs(data, exist_ok=True)
    srv = Server("A", 8111, data, {
        "BM_EVENT_WRITE_DELAY": "1.5",
        "BM_EVENT_MAX_PENDING": "8",
        "BM_EVENT_BATCH_SIZE": "4",
        "BM_EVENT_FLUSH_INTERVAL": "0.2",
        "BM_EVENT_RETRY_INTERVAL": "0.5",
        "BM_DEFAULT_DURATION": "2",
    })
    try:
        srv.start()
        html = srv.get_page()
        check('id="eventStatus"' in html, "首页包含事件写入状态条 eventStatus")
        check("本次运行丢弃" in html and "dropped_total" in html,
              "首页包含“本次运行丢弃 N 条”与 dropped_total 绑定")
        check('onclick="startBackup()"' in html, "首页保留“发起备份”按钮")

        # 触发第一批并等后台进入 1.5s 慢写
        _, dt = srv.post("/api/lock/replace", note="slow-trigger")
        check(dt < 1.0, f"触发慢写的换锁请求本身快速返回（{dt*1000:.0f}ms）")
        wait_for(lambda: srv.snap()["event_writer"]["pending"] >= 1,
                 "事件进入未读盘", timeout=5)
        time.sleep(0.5)  # 确保后台正卡在 write_delay 中

        # 1) 慢写期间从“网页按钮同一接口”发起备份，必须秒回
        res, dt = srv.post("/api/backup", duration=2)
        check(res.get("ok") and res.get("job_id"), f"备份发起成功：{res}")
        check(dt < 1.0, f"慢写期间发起备份仅 {dt*1000:.0f}ms < 1000ms")
        job_id = res["job_id"]

        # 2) 调度线程必须照常派发（不等事件盘），任务进入 running/done 且有 PID
        def dispatched():
            j = srv.job_file(job_id)
            return j if j and j.get("state") in ("running", "done") and j.get("pid") else None
        j = wait_for(dispatched, "调度器在慢写期间派发备份", timeout=10, interval=0.2)
        check(j["pid"] > 0, f"备份已派发 pid={j['pid']} state={j['state']}")
        print(f"        （慢写期间任务 {job_id} 已到 {j['state']}）")

        # 3) 换锁请求秒回
        rep, dt = srv.post("/api/lock/replace", note="slow-replace")
        check(rep.get("ok") and "inode" in rep, "慢写期间换锁成功")
        check(dt < 1.0, f"慢写期间换锁仅 {dt*1000:.0f}ms < 1000ms")

        # 4) 检修开始秒回；等备份自然结束后，恢复核验也能快速成功
        m, dt = srv.post("/api/maintenance/start", reason="慢写期间检修")
        check(m.get("ok"), f"开始检修成功：{m}")
        check(dt < 1.0, f"慢写期间开始检修仅 {dt*1000:.0f}ms < 1000ms")

        wait_for(lambda: (srv.job_file(job_id) or {}).get("state") == "done",
                 "备份自然结束", timeout=12)
        resume_ok = None
        for _ in range(10):
            r, dt = srv.post("/api/maintenance/resume")
            if r.get("ok"):
                resume_ok = (r, dt)
                break
            time.sleep(0.4)
        check(resume_ok is not None, f"备份结束后核验通过并恢复：{resume_ok}")
        check(resume_ok[1] < 2.0,
              f"恢复核验请求 {resume_ok[1]*1000:.0f}ms < 2000ms（不等慢事件盘）")

        # 5) 队列满丢弃：突发 40 次换锁（每次恰好产生 1 条事件）
        max_dt = 0.0
        ok_count = 0
        for i in range(40):
            r, dt = srv.post("/api/lock/replace", note=f"BURST-{i:02d}")
            max_dt = max(max_dt, dt)
            ok_count += 1 if r.get("ok") else 0
        check(ok_count == 40, f"突发期间 {ok_count}/40 次换锁仍全部成功")
        check(max_dt < 2.0, f"突发所有请求最大耗时 {max_dt*1000:.0f}ms < 2000ms")

        def dropped_seen():
            s = srv.snap()
            return s if s["event_writer"]["dropped_total"] > 0 else None
        st = wait_for(dropped_seen, "快照出现丢弃计数", timeout=5)
        ew = st["event_writer"]
        check(ew["dropped_total"] > 0,
              f"网页快照显示本次运行丢弃 {ew['dropped_total']} 条")
        check(ew["pending"] <= ew["max_pending"] == 8,
              f"未读盘 {ew['pending']} 始终不超过上限 {ew['max_pending']}")
        print(f"        （丢弃={ew['dropped_total']}，已接收={ew['accepted_total']}，"
              f"已写={ew['written_total']}）")
    finally:
        srv.stop()


def scenario_partial_failure(base_dir: Path) -> None:
    print("\n=== E2E-B：真实 HTTP 触发的批次中途失败与续写（每条一次） ===")
    data = str(base_dir / "B-partial")
    os.makedirs(data, exist_ok=True)
    # 预置两条“旧已落盘记录”，验证失败期间仍可查
    with open(Path(data) / "events.log", "w", encoding="utf-8") as fh:
        fh.write("2020-01-01T00:00:00+00:00 [old] 失败期间也要能查到的旧记录一\n")
        fh.write("2020-01-02T00:00:00+00:00 [old] 失败期间也要能查到的旧记录二\n")

    token = uuid.uuid4().hex[:8]
    marks = [f"MID-{token}-{i}" for i in range(6)]
    srv = Server("B", 8112, data, {
        "BM_EVENT_PARTIAL_FAIL_ATTEMPTS": "3",
        "BM_EVENT_BATCH_SIZE": "8",
        "BM_EVENT_FLUSH_INTERVAL": "0.2",
        "BM_EVENT_RETRY_INTERVAL": "0.4",
        "BM_EVENT_MAX_PENDING": "200",
    })
    saw_failing = False
    try:
        srv.start()
        snap = srv.snap()
        check(any("旧记录一" in e["message"] for e in snap["events"]),
              "启动后预置旧记录立即可查")

        for m in marks:
            r, _ = srv.post("/api/lock/replace", note=m)
            check(r.get("ok"), f"{m} 换锁成功")

        def poll():
            nonlocal saw_failing
            s = srv.snap()
            ew = s["event_writer"]
            visible = "\n".join(e["message"] for e in s["events"])
            if ew["failing"]:
                saw_failing = True
                if any(m in visible for m in marks):
                    raise AssertionError("failing 期间整批不得提前显示")
                if "旧记录一" not in visible or "旧记录二" not in visible:
                    raise AssertionError("写入失败期间已落盘旧记录必须仍可查")
            all_in = all(m in visible for m in marks)
            return s if (all_in and not ew["failing"]) else None

        final = wait_for(poll, "失败恢复后 6 条整批出现", timeout=20, interval=0.05)
        ew = final["event_writer"]
        check(saw_failing, "轮询中确实观测到 event_writer.failing=true（网页会显示写入出错）")
        check(ew["failures_total"] >= 3,
              f"至少 3 次失败尝试（实际 {ew['failures_total']}）")
        check(len(final["events"]) >= 8, "恢复后本批 + 旧记录都在网页列表")
    finally:
        srv.stop()

    text = (Path(data) / "events.log").read_text(encoding="utf-8")
    raw = (Path(data) / "events.log").read_bytes()
    check(raw.endswith(b"\n"), "修复续写后 events.log 仍以换行结尾（无残留半行）")
    for m in marks:
        check(text.count(m) == 1, f"{m} 在 events.log 中恰好 1 次")
    pos = [text.index(m) for m in marks]
    check(pos == sorted(pos), "6 条按发生顺序落盘")
    # 每个 MID 行恰好是一个完整可解析行
    mid_lines = [ln for ln in text.splitlines() if f"MID-{token}" in ln]
    check(len(mid_lines) == 6, f"MID 物理行恰好 6 行（实际 {len(mid_lines)}）")


def scenario_restart(base_dir: Path) -> None:
    print("\n=== E2E-C：两次等价 Compose 重启 + 旧记录计入 + 最近 40 条 ===")
    data = str(base_dir / "C-restart")
    os.makedirs(data, exist_ok=True)
    with open(Path(data) / "events.log", "w", encoding="utf-8") as fh:
        for i in range(3):
            fh.write(f"2020-03-0{i+1}T00:00:00+00:00 [old] RESTART-OLD-{i}\n")

    srv = Server("C", 8113, data, {
        "BM_EVENT_BATCH_SIZE": "10",
        "BM_EVENT_FLUSH_INTERVAL": "0.1",
    })
    try:
        srv.start()
        for i in range(2):
            r, _ = srv.post("/api/lock/replace", note=f"EARLY-{i}")
            check(r.get("ok"), f"EARLY-{i} 换锁成功")
        def early_visible():
            s = srv.snap()
            joined = "\n".join(e["message"] for e in s["events"])
            return s if all(f"EARLY-{i}" in joined for i in range(2)) else None
        wait_for(early_visible, "EARLY 事件可见", timeout=8)

        # 第一次“compose restart”：同一数据目录重新起进程
        s = srv.restart()
        msgs = [e["message"] for e in s["events"]]
        check(len(s["events"]) == 5, f"第一次重启后共 5 条（3 旧 + 2 新），实际 {len(s['events'])}")
        check(any("RESTART-OLD-0" in m for m in msgs), "第一次重启后旧 events.log 记录仍计入")
        check(s["event_writer"]["dropped_total"] == 0, "重启后 dropped_total 作为本次运行计数归零")
        check(s["event_writer"]["writer_alive"] is True, "重启后事件写入线程存活")

        # 再造 45 条 -> 总共 50 行
        for i in range(45):
            r, _ = srv.post("/api/lock/replace", note=f"RST-{i:02d}")
            check(r.get("ok"), f"RST-{i:02d} 换锁成功")
        wait_for(lambda: srv.snap() if "RST-44" in srv.snap()["events"][0]["message"] else None,
                 "最新 RST-44 出现在列表第一条", timeout=10)

        # 第二次重启，验证最近 40 条持久化
        s = srv.restart()
        events = s["events"]
        msgs = [e["message"] for e in events]
        joined = "\n".join(msgs)
        check(len(events) == 40, f"第二次重启后网页恰好显示最近 40 条（实际 {len(events)}）")
        check("RST-44" in msgs[0], f"第一条为最新 RST-44（实际 {msgs[0][:80]}）")
        check("RST-05" in joined and "RST-04" not in joined,
              "窗口为 RST-05..RST-44（最近 40 条）")
        check("RESTART-OLD-0" not in joined, "3 条更老的旧记录已不在最近 40 条窗口")
        check(s["event_writer"]["dropped_total"] == 0, "第二次重启后丢弃计数仍从 0 开始")

        disk = (Path(data) / "events.log").read_text(encoding="utf-8")
        check("RESTART-OLD-0" in disk and disk.count("RST-44") == 1,
              "被窗口截断的旧记录仍在文件中，RST-44 磁盘上仅 1 条")
    finally:
        srv.stop()


def main() -> int:
    base_dir = Path(tempfile.mkdtemp(prefix="bm-e2e-events-"))
    print(f"临时数据目录（等价命名卷）：{base_dir}")
    try:
        scenario_slow_and_drop(base_dir)
        scenario_partial_failure(base_dir)
        scenario_restart(base_dir)
    except Exception as exc:
        print(f"\n❌ E2E 失败：{exc!r}", file=sys.stderr)
        # 打印各服务日志尾部便于定位
        for log in base_dir.rglob("server-*.log"):
            print(f"\n----- {log} 尾部 -----", file=sys.stderr)
            try:
                lines = log.read_text(encoding="utf-8", errors="replace").splitlines()
                print("\n".join(lines[-25:]), file=sys.stderr)
            except OSError:
                pass
        return 1
    print(f"\n🎉 E2E 全部 {len(PASS)} 项检查通过")
    print(f"数据目录保留在：{base_dir}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
