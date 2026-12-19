const hex = bytes => Array.from(new Uint8Array(bytes), b => b.toString(16).padStart(2, "0")).join("");
async function openPanel() {
  const info = document.querySelector("#status");
  const diag = document.querySelector("#diag");
  const proxy = document.querySelector("#proxy");
  const proxyMode = document.querySelector("#proxyMode");
  const proxyUrl = document.querySelector("#proxyUrl");
  const saveProxy = document.querySelector("#saveProxy");
  const showStatus = (value) => {
    if (!value || !diag) return;
    const labels = {"waiting-for-bootstrap":"等待后台初始化","hook-loaded":"插件已加载，准备初始化","hook-not-packaged":"插件包不完整","starting-bootstrap":"正在启动初始化程序","bootstrap-spawn-failed":"初始化程序启动失败","bootstrap-timeout":"初始化程序无响应","bootstrap-launch-failed":"初始化程序无法启动","creating-venv":"创建 Python 环境","downloading-uv":"下载 Python 运行工具","preparing-python":"准备 Python","installing-dependencies":"安装 Python 依赖","starting":"启动记忆服务","paired":"已完成配对","pairing-failed":"配对失败","uv-download-failed":"下载运行工具失败","dependency-install-failed":"安装依赖失败","bootstrap-failed":"初始化失败"};
    const stage = labels[value.stage] || value.stage || "未知";
    diag.hidden = false;
    const proxyState = value.proxyConfigured === true ? "已传入" : value.proxyConfigured === false ? "未检测到" : "等待检测";
    diag.textContent = `初始化阶段  ${stage}\n代理环境    ${proxyState}\n代理来源    ${value.proxyMode || "继承 Magpie"}` +
      (value.error ? `\n错误        ${value.error}` : "") +
      (value.log?.length ? `\n\n最近状态\n${value.log.slice(-5).join("\n")}` : "");
  };
  try {
    await window.magpie.ready;
    let options = await window.magpie.options.get();
    let {panelKey, managerKey, port} = options;
    if (proxy) proxy.hidden = false;
    if (proxyMode) proxyMode.value = options.proxyMode || "inherit";
    if (proxyUrl) { proxyUrl.value = options.proxyUrl || ""; proxyUrl.hidden = proxyMode?.value !== "manual"; }
    showStatus(options.engramStatus || {stage:"waiting-for-bootstrap", proxyMode:options.proxyMode || "inherit"});
    proxyMode?.addEventListener("change", () => { proxyUrl.hidden = proxyMode.value !== "manual"; });
    saveProxy?.addEventListener("click", async () => {
      const next = {...options, proxyMode: proxyMode.value, proxyUrl: proxyUrl.value.trim()};
      if (next.proxyMode === "manual" && !/^https?:\/\/[^\s/?#]+(?::\d+)?$/.test(next.proxyUrl)) {
        info.textContent = "代理地址格式不正确，请填写 http(s)://主机:端口"; return;
      }
      options = await window.magpie.options.set(next);
      info.textContent = "代理设置已保存，后台会自动重试初始化。请稍候再点重新连接。";
    });
    for(let i=0;i<300&&!managerKey&&!panelKey;i++){
      info.textContent="正在初始化 Python 记忆服务，首次使用需联网下载依赖…";
      await new Promise(resolve=>setTimeout(resolve,1000));
      options = await window.magpie.options.get();
      ({panelKey,managerKey,port}=options);
      showStatus(options.engramStatus || {stage:"waiting-for-bootstrap", proxyMode:options.proxyMode || "inherit"});
    }
    // Keep desktop navigation on localhost like the Magpie WebView host.
    // The Python service still binds exclusively to IPv4 loopback.
    const root = "http://localhost:" + (Number(port) || 8321);
    if (window.magpie.service) {
      info.textContent = "请在网关本机打开 " + root + "，远程管理请通过 SSH 转发该端口。";
      return;
    }
    if (!managerKey && panelKey) {
      location.replace(root + "/magpie/#" + encodeURIComponent(panelKey));
      return;
    }
    if (!managerKey) {
      info.textContent = "尚未配对，请检查 Magpie CLI 及插件是否启用，然后重新进入。";
      return;
    }
    const encoder = new TextEncoder();
    const key = await crypto.subtle.importKey("raw", encoder.encode(managerKey),
      {name:"HMAC",hash:"SHA-256"}, false, ["sign"]);
    const challenge = Math.floor(Date.now()/1000) + "." + hex(crypto.getRandomValues(new Uint8Array(16)));
    const signature = hex(await crypto.subtle.sign("HMAC", key, encoder.encode(challenge)));
    location.replace(root + "/magpie/app/#" + challenge + "." + signature);
  } catch {
    showStatus({stage:"waiting-for-bootstrap", proxyMode:proxyMode?.value || "inherit"});
    info.textContent = "无法打开记忆中心，后台仍在等待或重试初始化。请稍后点击重新连接。";
  }
}
document.querySelector("#retry").onclick = openPanel;
void openPanel();
