#!/usr/bin/env node
// Real-browser verification for SpinCast + SpinTurbo:
// - Starts examples/turbo_server.rb (or native binary) with WORKERS=2
// - Opens two isolated Chromium tabs on different workers
// - Runs examples/turbo_worker.rb (or native binary) as a separate OS process
// - Proves both tabs receive the new item live without reload, exactly once, with 0 CSP errors

import { spawn, execFileSync } from "node:child_process";
import crypto from "node:crypto";
import fs from "node:fs";
import net from "node:net";
import os from "node:os";
import path from "node:path";

function findChromium() {
  if (process.env.CHROME_BIN && fs.existsSync(process.env.CHROME_BIN)) return process.env.CHROME_BIN;
  const home = os.homedir();
  for (const base of [
    path.join(home, "Library", "Caches", "ms-playwright"),
    path.join(home, ".cache", "ms-playwright"),
  ]) {
    if (!fs.existsSync(base)) continue;
    const entries = fs.readdirSync(base).filter((d) => d.startsWith("chromium_headless_shell-")).sort().reverse();
    for (const dir of entries) {
      for (const sub of ["chrome-headless-shell-mac-arm64", "chrome-headless-shell-mac-x64", "chrome-headless-shell-linux64"]) {
        const bin = path.join(base, dir, sub, "chrome-headless-shell");
        if (fs.existsSync(bin)) return bin;
      }
    }
  }
  for (const c of [
    "/Applications/Google Chrome.app/Contents/MacOS/Google Chrome",
    "/Applications/Chromium.app/Contents/MacOS/Chromium",
    "/usr/bin/chromium",
    "/usr/bin/google-chrome",
  ]) {
    if (fs.existsSync(c)) return c;
  }
  return null;
}

function freePort() {
  return new Promise((resolve, reject) => {
    const s = net.createServer();
    s.listen(0, "127.0.0.1", () => {
      const { port } = s.address();
      s.close(() => resolve(port));
    });
    s.on("error", reject);
  });
}

class CDP {
  constructor(wsUrl) {
    this.ws = new WebSocket(wsUrl);
    this.id = 0;
    this.pending = new Map();
    this.listeners = [];
    this.ready = new Promise((resolve, reject) => {
      this.ws.addEventListener("open", () => resolve());
      this.ws.addEventListener("error", (e) => reject(e));
    });
    this.ws.addEventListener("message", (ev) => {
      const msg = JSON.parse(ev.data);
      if (msg.id && this.pending.has(msg.id)) {
        const { resolve, reject } = this.pending.get(msg.id);
        this.pending.delete(msg.id);
        msg.error ? reject(new Error(msg.error.message)) : resolve(msg.result);
      } else if (msg.method) {
        for (const fn of this.listeners) fn(msg);
      }
    });
  }
  onEvent(fn) { this.listeners.push(fn); }
  async send(method, params = {}, sessionId = undefined) {
    await this.ready;
    const id = ++this.id;
    const payload = { id, method, params };
    if (sessionId) payload.sessionId = sessionId;
    return new Promise((resolve, reject) => {
      this.pending.set(id, { resolve, reject });
      this.ws.send(JSON.stringify(payload));
    });
  }
  async evalIn(sessionId, expression) {
    const res = await this.send("Runtime.evaluate", { expression, returnByValue: true, awaitPromise: true }, sessionId);
    if (res.exceptionDetails) throw new Error(`JS error: ${res.exceptionDetails.text}`);
    return res.result ? res.result.value : undefined;
  }
  close() { try { this.ws.close(); } catch (_) {} }
}

async function waitFor(fn, timeoutMs = 10000, label = "condition") {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    const val = await fn();
    if (val) return val;
    await new Promise((r) => setTimeout(r, 60));
  }
  throw new Error(`Timed out waiting for ${label}`);
}

async function startChrome(chromeBin, userDataDir) {
  const chrome = spawn(chromeBin, [
    "--headless=new", "--disable-gpu", "--no-sandbox", "--use-mock-keychain",
    "--password-store=basic", "--remote-debugging-port=0",
    `--user-data-dir=${userDataDir}`, "about:blank",
  ], { stdio: ["ignore", "pipe", "pipe"] });
  let buf = "";
  const wsUrl = await new Promise((resolve, reject) => {
    const timer = setTimeout(() => reject(new Error(`Chrome timeout: ${buf}`)), 10000);
    chrome.stderr.on("data", (c) => {
      buf += c.toString();
      const m = buf.match(/DevTools listening on (ws:\/\/[^\s]+)/);
      if (m) { clearTimeout(timer); resolve(m[1]); }
    });
    chrome.on("exit", (code) => { clearTimeout(timer); reject(new Error(`Chrome exited (${code}): ${buf}`)); });
  });
  return { chrome, cdp: new CDP(wsUrl) };
}

// Usage: verify_turbo_browser.mjs <label> --server <cmd...> --worker <cmd...>
const args = process.argv.slice(2);
const label = args[0];
const sIdx = args.indexOf("--server");
const wIdx = args.indexOf("--worker");
if (!label || sIdx < 0 || wIdx < 0) {
  console.error("Usage: verify_turbo_browser.mjs <label> --server <cmd...> --worker <cmd...>");
  process.exit(2);
}
const serverCmd = args.slice(sIdx + 1, wIdx);
const workerCmd = args.slice(wIdx + 1);

const chromeBin = findChromium();
if (!chromeBin) {
  console.error("No Chromium/Chrome binary found");
  process.exit(1);
}

const port = await freePort();
const baseUrl = `http://127.0.0.1:${port}`;
const dbPath = path.join(os.tmpdir(), `spin-cast-turbo-${label}-${process.pid}-${Date.now()}.sqlite3`);
const userDataDir = fs.mkdtempSync(path.join(os.tmpdir(), "spin-cast-chrome-"));

const server = spawn(serverCmd[0], serverCmd.slice(1), {
  env: { ...process.env, SESSION_SECRET: crypto.randomBytes(32).toString("hex"), BIND: "127.0.0.1", PORT: String(port), WORKERS: "2", DB_PATH: dbPath, POLL_INTERVAL: "0.05" },
  stdio: ["ignore", "pipe", "pipe"],
});
server.stderr.on("data", (d) => process.stderr.write(`[server] ${d}`));

let chrome, cdp;
try {
  await waitFor(async () => {
    try { return (await fetch(baseUrl)).status === 200; } catch (_) { return false; }
  }, 10000, "server ready");

  ({ chrome, cdp } = await startChrome(chromeBin, userDataDir));
  const cspErrors = [];
  const wsPids = new Map();
  cdp.onEvent((msg) => {
    if (msg.method === "Network.webSocketHandshakeResponseReceived") {
      const hdrs = msg.params.response?.headers || {};
      const pid = hdrs["x-worker-pid"] || hdrs["X-Worker-Pid"];
      if (pid) wsPids.set(msg.sessionId, pid);
    }
    if (msg.method === "Log.entryAdded" && msg.params.entry?.text?.includes("Content Security Policy")) {
      cspErrors.push(msg.params.entry.text);
    }
  });

  // Open Tab 1
  const t1 = await cdp.send("Target.createTarget", { url: "about:blank" });
  const s1 = (await cdp.send("Target.attachToTarget", { targetId: t1.targetId, flatten: true })).sessionId;
  await cdp.send("Network.enable", {}, s1);
  await cdp.send("Log.enable", {}, s1);
  await cdp.send("Runtime.enable", {}, s1);
  await cdp.send("Page.navigate", { url: baseUrl }, s1);
  await waitFor(() => cdp.evalIn(s1, `!!document.querySelector("turbo-cable-stream-source[connected]")`), 10000, "Tab 1 connected");

  // Open Tab 2 in isolated browser context
  const ctx2 = await cdp.send("Target.createBrowserContext", {});
  const t2 = await cdp.send("Target.createTarget", { url: "about:blank", browserContextId: ctx2.browserContextId });
  const s2 = (await cdp.send("Target.attachToTarget", { targetId: t2.targetId, flatten: true })).sessionId;
  await cdp.send("Network.enable", {}, s2);
  await cdp.send("Log.enable", {}, s2);
  await cdp.send("Runtime.enable", {}, s2);
  await cdp.send("Page.navigate", { url: baseUrl }, s2);
  await waitFor(() => cdp.evalIn(s2, `!!document.querySelector("turbo-cable-stream-source[connected]")`), 10000, "Tab 2 connected");

  const pid1 = wsPids.get(s1);
  let pid2 = wsPids.get(s2);
  for (let i = 0; i < 20 && pid2 === pid1; i++) {
    await cdp.send("Page.reload", {}, s2);
    await waitFor(() => cdp.evalIn(s2, `!!document.querySelector("turbo-cable-stream-source[connected]")`), 8000, "Tab 2 reload");
    pid2 = wsPids.get(s2);
  }
  if (!pid1 || !pid2 || pid1 === pid2) {
    throw new Error(`Expected Tab 1 (${pid1}) and Tab 2 (${pid2}) on different workers`);
  }

  await cdp.evalIn(s1, `window.__alive = true`);
  await cdp.evalIn(s2, `window.__alive = true`);

  // Wait briefly for server.every listener to initialize
  await new Promise((r) => setTimeout(r, 120));

  // Run separate job worker process
  const title = `Fresh from job (${label})`;
  const wOut = execFileSync(workerCmd[0], workerCmd.slice(1), {
    env: { ...process.env, DB_PATH: dbPath, ITEM_TITLE: title },
    encoding: "utf8",
  }).trim();

  await waitFor(() => cdp.evalIn(s1, `document.getElementById("items").innerText.includes(${JSON.stringify(title)})`), 8000, "Tab 1 item");
  await waitFor(() => cdp.evalIn(s2, `document.getElementById("items").innerText.includes(${JSON.stringify(title)})`), 8000, "Tab 2 item");

  // Wait another 250ms to verify no duplicate arrives
  await new Promise((r) => setTimeout(r, 250));
  const c1 = await cdp.evalIn(s1, `document.querySelectorAll("#items li").length`);
  const c2 = await cdp.evalIn(s2, `document.querySelectorAll("#items li").length`);
  const a1 = await cdp.evalIn(s1, `window.__alive === true`);
  const a2 = await cdp.evalIn(s2, `window.__alive === true`);
  if (c1 !== 1 || c2 !== 1) throw new Error(`Expected 1 item per tab, got tab1=${c1} tab2=${c2}`);
  if (!a1 || !a2) throw new Error("A tab reloaded unexpectedly");
  if (cspErrors.length > 0) throw new Error(`CSP violations: ${cspErrors.join("; ")}`);

  console.log(`PASS [turbo-browser-${label}] ${wOut} -> Tab1(worker ${pid1}) & Tab2(worker ${pid2}) each showed item once, 0 reloads, 0 CSP errors`);
} finally {
  cdp?.close();
  try { chrome?.kill("SIGTERM"); } catch (_) {}
  try { server.kill("SIGTERM"); } catch (_) {}
  try { fs.rmSync(userDataDir, { recursive: true, force: true }); } catch (_) {}
  for (const suffix of ["", "-wal", "-shm"]) {
    try { fs.rmSync(dbPath + suffix, { force: true }); } catch (_) {}
  }
}
