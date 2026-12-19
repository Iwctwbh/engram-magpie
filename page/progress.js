(() => {
  // bootstrap.mjs replaces this file with the latest safe snapshot.
  window.engramProgress({
    stage: "waiting-for-bootstrap",
    source: "placeholder",
    time: new Date().toISOString(),
    proxyConfigured: false,
    proxyMode: "inherit",
    log: ["[页面] 等待 bootstrap 上报状态"]
  });
})();
