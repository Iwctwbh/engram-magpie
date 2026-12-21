// Shared by the Bun host and installer. Never put runtime state in plugins.json:
// changing that file restarts the host and can race Magpie's own settings writes.
import {appendFileSync, mkdirSync, readFileSync, renameSync, statSync, unlinkSync, writeFileSync} from "node:fs";
import {homedir} from "node:os";
import {join} from "node:path";
import {fileURLToPath} from "node:url";
import {pluginVersion} from "./service.mjs";

const home = homedir();
const base = join(home, ".config", "engram");
const statusFile = join(base, "bootstrap-status.json");
const logFile = join(base, "bootstrap.log");
const asset = fileURLToPath(new URL("./page/progress.js", import.meta.url));

export function clean(value) {
  return String(value).replace(/\x1b\[[\d;]*[A-Za-z]/g, "")
    .replace(/[\x00-\x1f\x7f\u2028\u2029]/g, " ")
    .replace(/\b(?:https?|socks\w*|file):\/\/\S+/gi, "[URL]")
    .replace(/\b(?:authorization|bearer|cookie|password|secret|token|api[_-]?key|managerKey|panelKey|proxyUrl|[A-Z_]*PROXY)\s*["'=:\s]+.*/gi, "[redacted]")
    .replace(/[\w.+-]+@[\w.-]+/g, "[redacted]")
    .replace(/\b(?:\d{1,3}\.){3}\d{1,3}(?::\d+)?/g, "[IP]")
    .replace(/[A-Za-z0-9_-]{32,}/g, "[redacted]")
    .split(home).join("~").slice(0, 320);
}

function atomic(path, data) {
  const temp = path + "." + process.pid + "." + Math.random().toString(36).slice(2) + ".tmp";
  writeFileSync(temp, data, {mode: 0o600, flag: "wx"});
  try {
    // Windows does not replace an existing file with renameSync. A direct
    // write keeps the page asset usable on the desktop install. Readers only
    // consume JSON and retry on a transient parse error.
    if (process.platform === "win32") writeFileSync(path, data, {mode: 0o600});
    else renameSync(temp, path);
  } catch (err) { try { unlinkSync(temp); } catch {} throw err; }
  try { unlinkSync(temp); } catch {}
}

export function snapshot() {
  try {
    const data = JSON.parse(readFileSync(statusFile, "utf8"));
    if (data.schema === 1 && Array.isArray(data.log)) return data;
  } catch {}
  return {schema: 1, log: []};
}

// Only allow display fields into the page. No command arguments, registration
// files or plugin options. Atomic replacement also breaks Bun cache hard links.
export function pageSnapshot(data = snapshot()) {
  const {stage, time, proxyConfigured, proxyMode, port, log} = data;
  const view = {
    version: pluginVersion,
    stage: /^[a-z-]{1,48}$/.test(stage) ? stage : "waiting-for-bootstrap",
    time: Number.isFinite(Date.parse(time)) ? new Date(time).toISOString() : undefined,
    heartbeat: new Date().toISOString(),
    proxyConfigured: typeof proxyConfigured === "boolean" ? proxyConfigured : undefined,
    proxyMode: ["manual","inherit","off"].includes(proxyMode) ? proxyMode : undefined,
    port: Number.isInteger(port) ? port : undefined,
    source: "backend",
    log: log.slice(-60).map(clean),
  };
  const json = JSON.stringify(view).replaceAll("<", "\\u003c").replaceAll(">", "\\u003e");
  atomic(asset, "window.engramProgress?.(" + json + ");\n");
}

let warned = false;
export function refresh(data) {
  try { pageSnapshot(data); }
  catch (err) {
    if (!warned) {
      warned = true;
      console.error("Engram: cannot publish page/progress.js", err.code || "IO_ERROR");
    }
  }
}

let heartbeat;
export function report(stage, message = "", metadata = {}) {
  // Only a reporting host or installer should publish progress. Importing
  // helpers in a test or command must not copy local logs into the checkout.
  if (!heartbeat) {
    heartbeat = setInterval(() => refresh(snapshot()), 10000);
    heartbeat.unref?.();
  }
  const time = new Date().toISOString();
  const line = clean(time + " [" + stage + "] " + message);
  const old = snapshot();
  const data = {schema: 1, source: "backend", stage, time, pid: process.pid, version: pluginVersion,
    proxyMode: metadata.proxyMode ?? old.proxyMode,
    proxyConfigured: metadata.proxyConfigured ?? old.proxyConfigured,
    port: metadata.port, log: [...old.log.slice(-59), line]};
  try {
    mkdirSync(base, {recursive: true, mode: 0o700});
    try { if (statSync(logFile).size > 512 * 1024) renameSync(logFile, logFile + ".1"); } catch {}
    appendFileSync(logFile, line + "\n", {mode: 0o600});
    atomic(statusFile, JSON.stringify(data));
  } catch (err) {
    data.log.push("Engram: cannot write bootstrap.log " + (err.code || "IO_ERROR"));
    console.error(data.log.at(-1));
  }
  refresh(data);
}

export function reportReady(port) {
  const status = snapshot();
  if (status.stage === "ready" && status.port === port && status.version === pluginVersion) return;
  report("ready", "本机记忆中心响应正常", {port});
}
