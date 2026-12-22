// The Python service publishes its registration only after Uvicorn startup.
// Neither a surviving PID in a reused container nor a pairing log is proof
// that the web panel is available.
import {createHmac, randomBytes} from "node:crypto";
import {readFileSync} from "node:fs";
import {get} from "node:http";
import {homedir} from "node:os";
import {join} from "node:path";

export const pluginVersion = JSON.parse(readFileSync(new URL("./package.json", import.meta.url), "utf8")).version;
const registration = join(homedir(), ".config", "engram", "magpie-local.json");

function readRegistration() {
  try {
    const local = JSON.parse(readFileSync(registration, "utf8"));
    if (!Number.isSafeInteger(local?.pid) || local.pid < 1 ||
        !Number.isInteger(local.port) || local.port < 1 || local.port > 65535 ||
        typeof local.token !== "string" || local.token.length < 24) return;
    return local;
  } catch { return; }
}

export async function registeredService() {
  const local = readRegistration();
  if (!local) return;
  // Bun on Windows can block the entire hook for several seconds on a
  // synchronous PID probe, including while another request awaits its reply.
  // Require the current server to prove its identity without sending it the
  // bridge token. Keep the legacy PID probe for upgrades from older servers.
  if (process.platform === "win32" && process.versions.bun && local.version === pluginVersion) {
    if (await panelReady(local, true)) return local;
    return;
  }
  try {
    process.kill(local.pid, 0);
    return local;
  } catch { return; }
}

// No proxy, authentication material, redirects, ledger reads or model calls.
export function panelReady(local, verifyIdentity = false) {
  const challenge = verifyIdentity ? randomBytes(16).toString("hex") : "";
  return new Promise(resolve => {
    const req = get({
      hostname: "127.0.0.1", port: local.port, path: "/magpie/app/",
      headers: challenge ? {"x-engram-probe": challenge} : {},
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
        const current = readRegistration();
        if (challenge && res.headers["x-engram-proof"] !== createHmac("sha256", local.token)
            .update("engram-service-v1:" + local.pid + ":" + challenge).digest("hex")) {
          resolve(false);
          return;
        }
        resolve(res.statusCode === 200 && html.includes("<title>Engram · 记忆中心</title>") &&
          current?.pid === local.pid && current.port === local.port && current.token === local.token &&
          current.profile === local.profile && current.version === local.version);
      });
    });
    req.on("error", () => resolve(false));
  });
}
