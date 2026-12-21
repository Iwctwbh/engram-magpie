// The Python service publishes its registration only after Uvicorn startup.
// Neither a surviving PID in a reused container nor a pairing log is proof
// that the web panel is available.
import {readFileSync} from "node:fs";
import {get} from "node:http";
import {homedir} from "node:os";
import {join} from "node:path";

export const pluginVersion = JSON.parse(readFileSync(new URL("./package.json", import.meta.url), "utf8")).version;
const registration = join(homedir(), ".config", "engram", "magpie-local.json");

export function registeredService() {
  try {
    const local = JSON.parse(readFileSync(registration, "utf8"));
    if (!Number.isSafeInteger(local?.pid) || local.pid < 1 ||
        !Number.isInteger(local.port) || local.port < 1 || local.port > 65535 ||
        typeof local.token !== "string" || local.token.length < 24) return;
    process.kill(local.pid, 0);
    return local;
  } catch { return; }
}

// No proxy, authentication material, redirects, ledger reads or model calls.
export function panelReady(local) {
  return new Promise(resolve => {
    const req = get({
      hostname: "127.0.0.1", port: local.port, path: "/magpie/app/",
      agent: false, signal: AbortSignal.timeout(2000),
    }, res => {
      let html = "";
      res.setEncoding("utf8");
      res.on("error", () => resolve(false));
      res.on("data", chunk => {
        html += chunk;
        if (html.length > 65536) { res.destroy(); resolve(false); }
      });
      res.on("end", () => {
        const current = registeredService();
        resolve(res.statusCode === 200 && html.includes("<title>Engram · 记忆中心</title>") &&
          current?.pid === local.pid && current.port === local.port && current.token === local.token);
      });
    });
    req.on("error", () => resolve(false));
  });
}
