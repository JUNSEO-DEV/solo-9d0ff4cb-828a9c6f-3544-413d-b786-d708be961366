#!/usr/bin/env node
/*
 * 用最小 DOM 桩真实执行 index.html 内联 JS：
 *   1. render() 能把 dropped_total / failing / error 渲染到事件状态条；
 *   2. 正常状态显示“写入正常”；
 *   3. startBackup() 确实向 /api/backup 发 POST JSON（网页按钮行为）。
 * 不依赖浏览器或 npm 包： node scripts/verify_page_render.js
 */
const fs = require("fs");
const path = require("path");
const vm = require("vm");

const html = fs.readFileSync(
  path.join(__dirname, "..", "app", "templates", "index.html"), "utf8");
const match = html.match(/<script>([\s\S]*?)<\/script>/);
if (!match) { console.error("未找到内联 <script>"); process.exit(1); }

function makeEl(id) {
  return {
    id, innerHTML: "", textContent: "", value: id === "duration" ? "3" : "",
    className: "", disabled: false, style: {},
  };
}
const els = {};
const documentStub = {
  getElementById: (id) => (els[id] || (els[id] = makeEl(id))),
};

const fetchCalls = [];
let nextSnapshot;
async function fetchStub(url, opts) {
  fetchCalls.push({ url, opts });
  if (opts && opts.method === "POST") {
    return { json: async () => ({ ok: true, job_id: "job-js-1", duration: 3 }) };
  }
  return { json: async () => nextSnapshot };
}

const sandbox = {
  document: documentStub,
  fetch: fetchStub,
  setInterval: () => 0,
  setTimeout, clearTimeout,
  console,
};
vm.createContext(sandbox);

function baseSnapshot(ew) {
  return {
    now: "2026-11-26T12:00:00+08:00",
    maintenance: { active: false, last_verify: { reason: "ok" } },
    lock: { path: "/data/locks/backup.lock", generation: "gen-x", inode: 123,
            device: "fd:00", mtime: 1764129600 },
    scheduler: { enabled: false, interval: 0, queued: [] },
    defaults: { duration: 10, max_inflight: 6 },
    inflight: 0, jobs: [], proc_locks: [], history: [],
    events: [{ at: "t", kind: "job", message: "m" }],
    event_writer: ew,
  };
}

async function main() {
  // ---- 场景 1：有丢弃 + 正在出错 ----
  nextSnapshot = baseSnapshot({
    dropped_total: 42, pending: 8, max_pending: 8, failing: true,
    error: "OSError: injected mid-batch", last_error: "OSError: injected",
    last_error_at: "2026-11-26T12:00:00+08:00", last_success_at: null,
  });
  vm.runInNewContext(match[1], sandbox);
  await new Promise((r) => setTimeout(r, 100));

  const status = els["eventStatus"].innerHTML;
  const chip1 = els["ewChip"];
  const checks = [
    [status.includes("42"), "状态条渲染本次运行丢弃 42 条"],
    [status.includes("写入出错"), "状态条显示写入出错"],
    [status.includes("injected mid-batch"), "状态条带出错误详情"],
    [status.includes(">8<") && status.includes("上限"), "状态条显示未读盘 8/上限 8"],
    [chip1.className.includes("error") && chip1.textContent.includes("写入出错")
      && chip1.textContent.includes("42"), "页首红色徽标提示写入出错与丢弃数"],
  ];

  // ---- 场景 2：正常状态 ----
  sandbox.render(baseSnapshot({
    dropped_total: 0, pending: 0, max_pending: 500, failing: false,
    error: null, last_error: null, last_error_at: null,
    last_success_at: "2026-11-26T12:00:01+08:00",
  }));
  const okStatus = els["eventStatus"].innerHTML;
  const chip2 = els["ewChip"];
  checks.push([okStatus.includes("写入正常"), "正常时显示写入正常"]);
  checks.push([okStatus.includes(">0<"), "丢弃数为 0 时也明确显示"]);
  checks.push([chip2.className.includes("done") && chip2.textContent.includes("丢弃 0"),
    "正常时页首绿色徽标显示写入正常/丢弃 0"]);

  // ---- 场景 3：真实执行 startBackup() 的请求构造 ----
  await sandbox.startBackup();
  await new Promise((r) => setTimeout(r, 50));
  const post = fetchCalls.find((c) => c.opts && c.opts.method === "POST"
    && c.url === "/api/backup");
  checks.push([!!post, "点击按钮会 POST /api/backup"]);
  checks.push([post && post.opts.headers["Content-Type"] === "application/json",
    "备份请求为 JSON"]);
  checks.push([post && post.opts.body.includes('"duration":"3"'),
    "备份请求携带页面输入的 duration=3"]);

  let failed = 0;
  for (const [ok, msg] of checks) {
    if (ok) { console.log(`  PASS  ${msg}`); }
    else { console.error(`  FAIL  ${msg}`); failed++; }
  }
  if (failed) { process.exit(1); }
  console.log(`\n🎉 页面 JS 渲染/请求 ${checks.length} 项检查全部通过`);
}
main().catch((e) => { console.error(e); process.exit(2); });
