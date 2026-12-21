(() => {
  const $ = id => document.getElementById(id);
  const bridge = window.magpie;
  const modes = {inherit:"继承 Magpie", manual:"手动代理", off:"不使用代理"};
  const labels = {
    "hook-loaded":"网关插件已加载", "hook-not-packaged":"插件包不完整", "waiting-for-service":"正在准备记忆服务",
    "starting-bootstrap":"正在启动初始化程序", "bootstrap-spawn-failed":"无法创建初始化进程",
    "bootstrap-timeout":"初始化程序无响应", "bootstrap-launch-failed":"初始化程序无法启动",
    "creating-venv":"创建 Python 环境", "downloading-uv":"下载 uv", "preparing-python":"准备 Python",
    "installing-dependencies":"安装 Python 依赖", starting:"启动记忆服务",
    pairing:"正在与 Magpie 配对", paired:"配对完成，正在检查服务", ready:"记忆服务已就绪",
    "waiting-for-port":"正在等待旧连接释放端口",
    "pairing-failed":"Magpie 配对失败", "service-failed":"记忆服务启动失败",
    "proxy-invalid":"代理地址无效", "uv-download-failed":"下载 uv 失败",
    "uv-hash-mismatch":"uv 文件校验失败", "uv-entry-missing":"uv 文件不完整",
    "unsupported-platform":"不支持当前平台", "launch-failed":"Python 进程启动失败",
    "python-install-failed":"安装 Python 失败", "dependency-install-failed":"安装依赖失败",
    "bootstrap-failed":"初始化失败", failed:"启动失败"
  };
  const history = [], seen = new Set();
  let started = Date.now(), snapshot, connected = false, configured = false, pending = false;
  let reconnectAt = 0;
  let blocked = "", opening = false, remoteShown = false, lastRead = 0, readError = "", issue = "";
  const clock = time => new Date(time).toLocaleTimeString("zh-CN", {hour12:false});
  function append(lines) {
    const log = $("log");
    const follow = log.scrollHeight - log.scrollTop - log.clientHeight < 35;
    history.push(...lines);
    if (history.length > 250) history.splice(0, history.length - 250);
    log.textContent = history.join("\n");
    if (follow) log.scrollTop = log.scrollHeight;
  }
  const note = message => append(["[" + clock(Date.now()) + "] [页面] " + message]);
  function display(stage, detail, kind = "") {
    $("stage").textContent = stage;
    $("stage").dataset.kind = kind;
    $("status").textContent = detail;
    const next = kind === "error" ? detail : "";
    if (next && issue !== next) note(next);
    issue = next;
  }
  function render() {
    const elapsed = Math.floor((Date.now() - started) / 1000);
    if (!snapshot) {
      if (elapsed >= 20) {
        display("未收到后台日志", "20 秒内未收到启动记录。请确认网关已启用 Engram，并检查服务器上的 bootstrap.log 是否存在。", "error");
      } else {
        display("等待后台首次上报", "启动日志每 2 秒刷新 · 已等待 " + elapsed + " 秒");
      }
      return;
    }
    if (snapshot.source === "placeholder" && elapsed >= 20) {
      display("未收到后台日志", "20 秒内没有收到后台启动记录。请确认网关已启用 Engram，或点击“重新检查”。", "error");
      return;
    }
    const {stage, time, heartbeat, proxyMode, proxyConfigured} = snapshot;
    if (typeof snapshot.version === "string") $("version").textContent = snapshot.version;
    if (stage !== "ready") remoteShown = false;
    const stamp = Date.parse(heartbeat || time);
    const age = Math.floor((Date.now() - stamp) / 1000);
    $("updated").textContent = Number.isFinite(stamp) ? "后台更新于 " + clock(stamp) : "缺少上报时间";
    $("network").textContent = (modes[proxyMode] || "未知模式") + " · " +
      (proxyConfigured === true ? "已检测到代理变量" : proxyConfigured === false ? "未检测到代理变量" : "尚未检测");
    const label = labels[stage] || stage;
    const failed = /failed|invalid|timeout|unsupported|missing|mismatch|not-packaged/.test(stage);
    if (failed) {
      display(label, "错误代码 " + stage + "。请查看下方日志，处理后重试。", "error");
    } else if (!Number.isFinite(age) || age > 40 || Date.now() - lastRead > 15000) {
      display("后台状态已过期", "最后记录为“" + label + "”。未收到新的心跳，请检查服务器日志及两端时钟。", "error");
    } else if (stage === "ready") {
      if (blocked && blocked.startsWith("缺少配对信息")) blocked = "";
      if (blocked) display(label, blocked, "error");
      else if (remoteShown) return;
      else if (connected) void openPanel();
      else {
        display(label, "Magpie 桥接尚未连接，正在自动重连。", "error");
        if (Date.now() >= reconnectAt) {
          reconnectAt = Date.now() + 5000;
          void connect();
        }
      }
    } else if (stage === "waiting-for-port") {
      display(label, "正在原端口重试，最多等待 75 秒。无需修改代理或重新配对。");
    } else if (stage === "paired") {
      const wait = Math.max(0, Math.floor((Date.now() - Date.parse(time)) / 1000)) || 0;
      display(label, wait < 60
        ? "正在检查网关本机的记忆中心，确认可用后会自动打开。已等待 " + wait + " 秒。"
        : "配对已超过 1 分钟，仍未确认本机服务可用。后台会继续检查，请查看启动日志。", wait < 60 ? "" : "error");
    } else if (Date.now() - Date.parse(time) > 300000) {
      display(label, "此阶段已持续超过 5 分钟，请检查下方日志及网络连接。", "error");
    } else {
      display(label, "正在自动刷新启动日志 · " + stage);
    }
  }

  // Magpie prohibits fetch in plugin frames. Its web bridge loads relative
  // script assets through the authenticated parent window on appendChild.
  window.engramProgress = value => {
    if (!value || typeof value.stage !== "string") return;
    const changed = snapshot?.stage !== value.stage;
    lastRead = Date.now();
    snapshot = value;
    readError = "";
    const lines = [];
    for (const line of (Array.isArray(value.log) ? value.log.slice(-150) : [])) {
      if (typeof line !== "string" || seen.has(line)) continue;
      seen.add(line);
      if (seen.size > 500) seen.delete(seen.values().next().value);
      lines.push(line);
    }
    if (lines.length) append(lines);
    else if (changed) note("收到后台状态 · " + (labels[value.stage] || value.stage));
    render();
  };
  function poll() {
    render();
    if (pending || bridge?.visible === false) return;
    pending = true;
    const script = document.createElement("script");
    const timer = setTimeout(() => end("读取启动日志超时"), 8000);
    function end(error = "") {
      clearTimeout(timer);
      script.onload = script.onerror = null;
      script.remove();
      pending = false;
      if (error && readError !== error) note(error);
      readError = error;
    }
    script.onload = () => end();
    script.onerror = event => { event.stopPropagation(); end("无法读取 progress.js，请核对插件目录和写入权限。"); };
    script.src = "progress.js?t=" + Date.now();
    document.head.appendChild(script);
  }
  async function timed(promise) {
    let timer;
    try {
      return await Promise.race([promise, new Promise((_, reject) => { timer = setTimeout(reject, 8000); })]);
    } finally { clearTimeout(timer); }
  }
  function setBusy(busy) {
    $("saveProxy").disabled = busy || !configured;
    $("retry").disabled = busy;
  }
  async function connect() {
    try {
      if (!bridge) throw Error();
      await timed(bridge.ready);
      connected = true;
      note("Magpie 桥接已连接");
      const current = await timed(bridge.options.get()) || {};
      $("proxyMode").value = Object.hasOwn(modes, current.proxyMode) ? current.proxyMode : "inherit";
      $("proxyMode").disabled = false;
      $("proxyUrl").value = current.proxyUrl || "";
      $("proxyMode").onchange();
      configured = true;
      note("已读取插件设置");
    } catch {
      note(connected ? "插件设置读取失败或超时，请检查插件是否启用。" : "Magpie 桥接不可用或超时，请重新打开插件页。");
    } finally {
      setBusy(false);
      render();
    }
  }
  const hex = bytes => Array.from(new Uint8Array(bytes), b => b.toString(16).padStart(2, "0")).join("");
  // Magpie may render this page over its internal HTTP bridge. In that
  // context Web Crypto is unavailable even though the authenticated service
  // bridge is present. Keep the same full memory-center route by signing the
  // challenge locally instead of falling back to the small panel page.
  function sha256Bytes(input) {
    const constants = [
      0x428a2f98,0x71374491,0xb5c0fbcf,0xe9b5dba5,0x3956c25b,0x59f111f1,0x923f82a4,0xab1c5ed5,
      0xd807aa98,0x12835b01,0x243185be,0x550c7dc3,0x72be5d74,0x80deb1fe,0x9bdc06a7,0xc19bf174,
      0xe49b69c1,0xefbe4786,0x0fc19dc6,0x240ca1cc,0x2de92c6f,0x4a7484aa,0x5cb0a9dc,0x76f988da,
      0x983e5152,0xa831c66d,0xb00327c8,0xbf597fc7,0xc6e00bf3,0xd5a79147,0x06ca6351,0x14292967,
      0x27b70a85,0x2e1b2138,0x4d2c6dfc,0x53380d13,0x650a7354,0x766a0abb,0x81c2c92e,0x92722c85,
      0xa2bfe8a1,0xa81a664b,0xc24b8b70,0xc76c51a3,0xd192e819,0xd6990624,0xf40e3585,0x106aa070,
      0x19a4c116,0x1e376c08,0x2748774c,0x34b0bcb5,0x391c0cb3,0x4ed8aa4a,0x5b9cca4f,0x682e6ff3,
      0x748f82ee,0x78a5636f,0x84c87814,0x8cc70208,0x90befffa,0xa4506ceb,0xbef9a3f7,0xc67178f2
    ];
    const state = [0x6a09e667,0xbb67ae85,0x3c6ef372,0xa54ff53a,0x510e527f,0x9b05688c,0x1f83d9ab,0x5be0cd19];
    const bytes = Array.from(input, value => value & 255);
    const bitLength = bytes.length * 8;
    bytes.push(0x80);
    while (bytes.length % 64 !== 56) bytes.push(0);
    for (let shift = 56; shift >= 0; shift -= 8) bytes.push(Math.floor(bitLength / 2 ** shift) & 255);
    const rotate = (value, count) => ((value >>> count) | (value << (32 - count))) >>> 0;
    for (let offset = 0; offset < bytes.length; offset += 64) {
      const words = new Uint32Array(64);
      for (let index = 0; index < 16; index++) {
        const at = offset + index * 4;
        words[index] = ((bytes[at] << 24) | (bytes[at + 1] << 16) | (bytes[at + 2] << 8) | bytes[at + 3]) >>> 0;
      }
      for (let index = 16; index < 64; index++) {
        const lower = rotate(words[index - 15], 7) ^ rotate(words[index - 15], 18) ^ (words[index - 15] >>> 3);
        const upper = rotate(words[index - 2], 17) ^ rotate(words[index - 2], 19) ^ (words[index - 2] >>> 10);
        words[index] = (words[index - 16] + lower + words[index - 7] + upper) >>> 0;
      }
      let [a, b, c, d, e, f, g, h] = state;
      for (let index = 0; index < 64; index++) {
        const upper = rotate(e, 6) ^ rotate(e, 11) ^ rotate(e, 25);
        const choice = (e & f) ^ (~e & g);
        const first = (h + upper + choice + constants[index] + words[index]) >>> 0;
        const lower = rotate(a, 2) ^ rotate(a, 13) ^ rotate(a, 22);
        const majority = (a & b) ^ (a & c) ^ (b & c);
        const second = (lower + majority) >>> 0;
        h = g; g = f; f = e; e = (d + first) >>> 0;
        d = c; c = b; b = a; a = (first + second) >>> 0;
      }
      state[0] = (state[0] + a) >>> 0; state[1] = (state[1] + b) >>> 0;
      state[2] = (state[2] + c) >>> 0; state[3] = (state[3] + d) >>> 0;
      state[4] = (state[4] + e) >>> 0; state[5] = (state[5] + f) >>> 0;
      state[6] = (state[6] + g) >>> 0; state[7] = (state[7] + h) >>> 0;
    }
    const output = [];
    for (const value of state) for (let shift = 24; shift >= 0; shift -= 8) output.push((value >>> shift) & 255);
    return output;
  }
  function hmacSha256(key, message) {
    const encode = value => Array.from(new TextEncoder().encode(value));
    let keyBytes = encode(key);
    if (keyBytes.length > 64) keyBytes = sha256Bytes(keyBytes);
    keyBytes = keyBytes.concat(Array(64 - keyBytes.length).fill(0));
    const inner = sha256Bytes(keyBytes.map(value => value ^ 0x36).concat(encode(message)));
    const outer = sha256Bytes(keyBytes.map(value => value ^ 0x5c).concat(inner));
    return outer.map(value => value.toString(16).padStart(2, "0")).join("");
  }
  async function openPanel() {
    if (opening) return;
    opening = true;
    // The bootstrap snapshot may not know the configured port yet. Read the
    // current bridge options once so custom ports do not redirect to 8321.
    let current = {};
    try { current = await timed(bridge.options.get()) || {}; } catch {}
    const reportedPort = Number(snapshot.port);
    const configuredPort = Number(current.port);
    const validPort = value => Number.isInteger(value) && value > 0 && value < 65536 ? value : 0;
    const port = validPort(configuredPort) || validPort(reportedPort) || 8321;
    const localRoot = "http://localhost:" + port;
    let serviceRoot = "";
    try {
      const service = typeof bridge.service === "string" ? bridge.service.trim() : "";
      if (service) {
        const url = new URL(service.endsWith("/") ? service : service + "/");
        if (["http:", "https:"].includes(url.protocol)) serviceRoot = url.href.replace(/\/+$/, "");
      }
    } catch {}
    const root = serviceRoot || localRoot;
    const remote = !serviceRoot && (window.__magpieInlined ||
      (/^https?:$/.test(location.protocol) && !/^(localhost|127\.0\.0\.1|\[::1\]|wails\.localhost)$/.test(location.hostname)));
    if (remote) {
      display("网关记忆服务已就绪", "当前 Magpie 没有提供服务桥接。请在网关本机打开 " + localRoot + "，或通过 SSH 转发访问。服务仍只监听本机 · ssh -N -L 8321:127.0.0.1:" + port + " user@server，然后访问 http://localhost:8321", "ready");
      remoteShown = true;
      opening = false;
      return;
    }
    try {
      display("记忆服务已就绪", "正在检查 Magpie 配对信息…", "ready");
      const {managerKey, panelKey, port: pairedPort} = current;
      if ((pairedPort != null && Number(pairedPort) !== port) || (!managerKey && !panelKey)) {
        blocked = "缺少配对信息或服务端口不匹配，请检查服务器上的 Magpie CLI。";
      } else if (!managerKey) {
        location.replace(root + "/magpie/#" + encodeURIComponent(panelKey));
      } else if (!window.crypto?.subtle) {
        // The Magpie web bridge may use HTTP, which disables Web Crypto. The
        // manager key still authorizes the full app, so use the local HMAC
        // implementation instead of opening the legacy simplified panel.
        const challenge = Math.floor(Date.now()/1000) + "." +
          Array.from(globalThis.crypto?.getRandomValues?.(new Uint8Array(16)) ||
            Array.from({length:16}, () => Math.floor(Math.random() * 256)),
          value => value.toString(16).padStart(2, "0")).join("");
        location.replace(root + "/magpie/app/#" + challenge + "." + hmacSha256(managerKey, challenge));
      } else {
        const encoder = new TextEncoder();
        const key = await crypto.subtle.importKey("raw", encoder.encode(managerKey), {name:"HMAC",hash:"SHA-256"}, false, ["sign"]);
        const challenge = Math.floor(Date.now()/1000) + "." + hex(crypto.getRandomValues(new Uint8Array(16)));
        const signature = hex(await crypto.subtle.sign("HMAC", key, encoder.encode(challenge)));
        location.replace(root + "/magpie/app/#" + challenge + "." + signature);
      }
    } catch {
      blocked = "读取配对信息、生成签名或打开页面失败，请在网关本机访问 " + root;
    }
    if (blocked) { opening = false; render(); }
  }

  async function retry(saveProxy) {
    setBusy(true);
    $("notice").textContent = "";
    try {
      if (!configured || !saveProxy) {
        configured = false;
        await connect();
        if (!configured) return;
        setBusy(true);
      }
      const changes = {};
      if (saveProxy) {
        changes.proxyMode = $("proxyMode").value;
        changes.proxyUrl = "";
        if (changes.proxyMode === "manual") {
          const text = $("proxyUrl").value.trim();
          try {
            const url = new URL(text);
            if (!/^https?:\/\/[^\s/?#@\\]+\/?$/i.test(text) || url.username || url.password || !url.hostname || url.port === "0") throw Error();
            changes.proxyUrl = url.origin;
          } catch {
            $("notice").textContent = "请输入 HTTP 或 HTTPS 代理地址，不含账号、密码、路径或查询参数。";
            return;
          }
        }
      }
      if (saveProxy) {
        const latest = await timed(bridge.options.get()) || {};
        await timed(bridge.options.set({...latest, ...changes}));
        // Saving plugin options may restart Magpie's host. Reconnect the
        // bridge instead of leaving the page with a stale connection.
        connected = false;
        await new Promise(resolve => setTimeout(resolve, 700));
        await connect();
      }
      blocked = "";
      remoteShown = false;
      started = Date.now();
      $("notice").textContent = saveProxy
        ? "已保存代理设置，后台会自动重试初始化。"
        : "已重新读取插件设置，正在检查服务状态。";
      note($("notice").textContent);
      poll();
    } catch {
      $("notice").textContent = "Magpie 未确认保存，请检查插件状态，稍后重试。";
      note($("notice").textContent);
    } finally { setBusy(false); }
  }
  async function copyText(text) {
    // Magpie versions before the clipboard bridge did not expose copy().
    // Prefer the bridge, then the secure browser clipboard, then a local
    // selection fallback. None of these paths sends diagnostics over HTTP.
    if (typeof bridge?.copy === "function") {
      try { return await timed(Promise.resolve().then(() => bridge.copy(text))); }
      catch { /* Fall through to the browser clipboard when the bridge declines. */ }
    }
    const clipboard = globalThis.navigator?.clipboard;
    if (globalThis.isSecureContext && typeof clipboard?.writeText === "function") {
      return timed(clipboard.writeText(text));
    }
    const area = document.createElement("textarea");
    area.value = text;
    area.setAttribute("readonly", "");
    area.style.cssText = "position:fixed;opacity:0;pointer-events:none";
    document.body.appendChild(area);
    area.select();
    try {
      if (typeof document.execCommand !== "function" || !document.execCommand("copy")) throw Error("clipboard-unavailable");
    } finally { area.remove(); }
  }
  $("copy").onclick = async () => {
    const text = [("Engram " + $("version").textContent).trim(), $("stage").textContent, $("status").textContent, $("updated").textContent, $("network").textContent, ...history].join("\n");
    try {
      await copyText(text);
      $("notice").textContent = "已复制诊断信息。";
    } catch {
      $("notice").textContent = "无法访问剪贴板，请选中日志手动复制。";
    }
  };
  $("retry").onclick = () => retry(false);
  $("saveProxy").onclick = () => retry(true);
  $("proxyMode").onchange = () => { $("proxyUrl").hidden = $("proxyMode").value !== "manual"; };
  note("诊断页已加载 · 正在连接 Magpie");
  void connect();
  poll();
  setInterval(poll, 2000);
})();
