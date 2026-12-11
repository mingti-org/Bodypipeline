"use strict";
// Presentation only: never change the Profile's camera/channel order used by recording.
// Profiles may supply preview_order; existing semantic camera IDs have spatial defaults.
window.cameraPreviewOrder = cameras => {
  const positions = {left: 0, left_wrist: 0, head: 1, front: 1, right: 2, right_wrist: 2};
  const rank = (camera, index) => Number.isFinite(camera.preview_order)
    ? camera.preview_order : (positions[camera.id] ?? 100 + index);
  return cameras.map((camera, index) => ({camera, index}))
    .sort((a, b) => rank(a.camera, a.index) - rank(b.camera, b.index) || a.index - b.index)
    .map(({camera}) => camera);
};

// Appearance is local to this browser; it never changes robot or capture settings.
(() => {
  const key = 'bodypipeline-appearance';
  const system = window.matchMedia('(prefers-color-scheme: dark)');
  const valid = value => value === 'light' || value === 'dark';
  let saved;
  try { saved = localStorage.getItem(key); } catch {}
  let explicit = valid(saved);
  function apply(theme) {
    document.documentElement.dataset.theme = theme;
    const style = getComputedStyle(document.documentElement);
    window.ClientAppearance = Object.freeze({
      chartLabel: style.getPropertyValue('--chart-label').trim(),
      chartGrid: style.getPropertyValue('--chart-grid').trim(),
      chartCursor: style.getPropertyValue('--text').trim(),
      chartMissing: style.getPropertyValue('--surface-hover').trim(),
    });
    document.querySelectorAll('[data-theme-choice]').forEach(button => {
      button.setAttribute('aria-pressed', String(button.dataset.themeChoice === theme));
    });
    window.dispatchEvent(new CustomEvent('appearance-changed', {detail: {theme}}));
  }
  apply(explicit ? saved : system.matches ? 'dark' : 'light');
  document.addEventListener('click', event => {
    const button = event.target.closest('[data-theme-choice]');
    if (!button || !valid(button.dataset.themeChoice)) return;
    explicit = true;
    apply(button.dataset.themeChoice);
    try { localStorage.setItem(key, button.dataset.themeChoice); } catch {}
  });
  system.addEventListener('change', event => {
    if (!explicit) apply(event.matches ? 'dark' : 'light');
  });
  window.addEventListener('storage', event => {
    if (event.key !== key) return;
    explicit = valid(event.newValue);
    apply(explicit ? event.newValue : system.matches ? 'dark' : 'light');
  });
})();
// End workspace appearance.
"use strict";
const $ = (id) => document.getElementById(id);
const esc = (v) =>
  String(v ?? "").replace(
    /[&<>"']/g,
    (x) =>
      ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" })[
        x
      ],
  );
let config = null,
  captures = [],
  timer = null,
  frameTimer = null,
  healthTimer = null,
  clockTimer = null,
  frameController = null,
  frameFetching = false,
  previewPaused = false,
  clientHealth = null,
  busy = false,
  polling = false,
  selectedJob = null,
  serverUploads = [],
  serverCollections = [],
  activeCollection = null,
  selectedEpisodes = new Set(),
  serverJobs = [],
  serverTab = "convert",
  clientTab = "capture",
  selectedCheck = null,
  detailSignature = null,
  logText = "选择日志查看执行诊断。",
  requestKey = null;
const names = {
  DRAFT: "待启动",
  STARTING: "正在启动",
  RECORDING: "录制中",
  STOPPING: "正在停止",
  RECOVERY_REQUIRED: "待恢复",
  SAVED: "已保存",
  UPLOADING: "上传中",
  ACKED: "已上传",
  DISCARDED: "已删除",
  TRASHED: "已删除",
  QUEUED: "等待处理",
  RETRY: "等待重试",
  COMMITTING: "正在提交",
  COMMITTED: "已接收",
  RUNNING: "处理中",
  FAILED: "执行失败",
  QUARANTINED: "质检异常",
  BLOCKED: "待审批",
  INTERRUPTED: "任务中断",
  DEMO_READY: "演示完成",
  SYNTHETIC_READY: "模拟数据就绪",
  CONVERTED: "已转换 · 待质检",
  COMPLETED: "转换完成",
  MOCK: "模拟数据",
  PASS: "PASS",
  WARN: "WARN",
  FAIL: "FAIL",
  READY: "已就绪",
  STOPPED: "未启动",
  IMPORTED: "历史导入",
};
const sourceBadge = (job) => {
  const upload = serverUploads.find((u) => u.id === job.upload_id);
  if (job.capture_mode === "mock" || upload?.capture_mode === "mock") return badge("MOCK");
  if (job.capture_mode === "imported" || upload?.capture_mode === "imported" || upload?.source_kind === "raw_import") return badge("IMPORTED");
  return "";
};
const collectionLocation = (collection) => collection.target === "imported"
  ? collection.uploads?.[0]?.import_path || "历史数据目录"
  : `${collection.target}/${collection.prefix || ""}`;
const bytes = (n) =>
  n > 1024 ** 3
    ? (n / 1024 ** 3).toFixed(2) + " GB"
    : n > 1024 ** 2
      ? (n / 1024 ** 2).toFixed(1) + " MB"
      : (n / 1024).toFixed(1) + " KB";
const badge = (s) =>
  `<span class="badge ${["FAILED", "FAIL", "RECOVERY_REQUIRED"].includes(s) ? "error" : ["RUNNING", "RECORDING", "STARTING", "STOPPING"].includes(s) ? "busy" : ["BLOCKED", "QUARANTINED", "RETRY", "INTERRUPTED", "WARN", "CONVERTED"].includes(s) ? "warn" : ""}">${esc(names[s] || s)}</span>`;
function notice(message, error = false) {
  const box = $("notice");
  box.hidden = false;
  box.className = error ? "error" : "";
  box.textContent = message;
}
function noticeWithLink(prefix, label, href) {
  const box = $("notice");
  box.hidden = false;
  box.className = "";
  box.textContent = prefix + " ";
  const link = document.createElement("a");
  link.href = href;
  link.target = "_blank";
  link.rel = "noopener";
  link.textContent = label;
  box.append(link);
}
let uiWrites = 0;
async function api(path, method = "GET", body) {
  const writing = method !== "GET";
  if (writing) uiWrites++;
  const controller = new AbortController();
  // Writes get a longer budget, but never unbounded: a hung request must not
  // leave the page's busy flag stuck and swallow every later click.
  const endpoint = path.split("?")[0];
  const startup = endpoint === "/api/arm/enable" || endpoint === "/api/arm/prepare" || endpoint === "/api/arm/reset" || endpoint === "/api/inference/strategy" || endpoint === "/api/inference/start" || endpoint === "/api/inference/dagger" || endpoint === "/api/inference/stage1" || /^\/api\/inference\/rollouts\/[a-f0-9]+\/end$/.test(endpoint);
  const budget = endpoint === "/api/capture-live" ? 800 : startup ? 240000 : (endpoint === "/api/arm/enable" || endpoint === "/api/inference/enable" || endpoint === "/api/inference/prepare" || endpoint === "/api/inference/strategy/stop" || endpoint === "/api/inference/rlt" || endpoint === "/api/control-mode") ? 180000 : method === "GET" ? 12000 : 30000;
  const timeout = setTimeout(() => controller.abort(), budget);
  try {
  const r = await fetch(path, {
    signal: controller.signal,
    method,
    headers: body ? { "Content-Type": "application/json" } : {},
    body: body ? JSON.stringify(body) : undefined,
  });
  const raw = await r.text();
  let data;
  try { data = raw ? JSON.parse(raw) : {}; }
  catch { throw Error(`服务端返回无效响应（HTTP ${r.status}）`); }
  if (!r.ok) {
    if (r.status === 401) showLogin();
    throw Error(
      typeof data.detail === "string"
        ? data.detail
        : JSON.stringify(data.detail || data),
    );
  }
  return data;
  } catch (error) {
    if (error?.name === "AbortError") {
      if (endpoint === "/api/login") throw Error("H800 登录响应超时，请稍后重试或选择其他节点。");
      if (startup) throw Error("等待服务启动超时；服务可能仍在加载，请查看状态或稍后重试。");
      throw Error("请求等待超时或连接被取消；请检查相机观测和 Bridge 状态后重试。");
    }
    throw error;
  } finally { clearTimeout(timeout); if (writing) uiWrites--; }
}
function showLogin() {
  if (loginMode === "none") {
    $("login-view").hidden = true;
    return;
  }
  window.RobotControls?.deactivate();
  window.ClientInference?.deactivate();
  window.InferenceTabs?.deactivate();
  window.ClientTrajectory?.reset();
  window.InferenceTrace?.reset();
  window.ReplayTrace?.reset();
  window.ClientReplay.deactivate();
  clearTimeout(timer);
  clearTimeout(frameTimer);
  clearTimeout(healthTimer);
  clearInterval(clockTimer);
  frameController?.abort();
  $("login-view").hidden = false;
  document.title = "登录 · Arclient · Imply";
  $("app-view").hidden = true;
  config = null;
  captures = [];
  clientHealth = null;
  requestKey = null;
  setSidebarOpen(false);
}
async function action(fn) {
  if (busy) {
    notice("上一个操作仍在处理中，请稍候再试。");
    return;
  }
  busy = true;
  const client = config?.role === "client";
  if (client) {
    clearTimeout(frameTimer);
    frameController?.abort();
    renderClientCaptures();
  }
  try {
    await fn();
    if (!client) await refresh();
  } catch (e) {
    notice(e.message, true);
  } finally {
    busy = false;
    if (config?.role === "server") updateConversionSelection();
    if (client && config?.role === "client") {
      renderClientCaptures();
      void refresh();
      if (!frameFetching) {
        clearTimeout(frameTimer);
        frameTimer = setTimeout(refreshFrames, 100);
      }
    }
  }
}
let loginMode = null;
async function loadAuthOptions() {
  const button = $("login-submit");
  try {
    const options = await api("/api/auth/options");
    loginMode = options.mode;
    if (loginMode === "none") {
      $("login-view").hidden = true;
      return;
    }
    $("login-view").hidden = false;
    const atlas = loginMode === "atlas";
    $("login-username-field").hidden = !atlas;
    $("username").required = atlas;
    $("login-node-field").hidden = !atlas;
    $("login-password-label").textContent = atlas ? "密码" : "服务访问密钥";
    $("login-description").textContent = atlas ? "使用 H800 SSH 账号登录工作台" : "登录 Imply 工作台";
    if (atlas) {
      $("login-nodes").replaceChildren(...options.nodes.map((node, index) => {
        const label = document.createElement("label"), radio = document.createElement("input"), name = document.createElement("span");
        radio.type = "radio"; radio.name = "node"; radio.value = node; radio.checked = index === 0;
        name.textContent = node.replace("h800-", ""); label.append(radio, name); return label;
      }));
      try {
        const last = localStorage.getItem("arclient-login-node");
        if (options.nodes.includes(last)) $("login-form").elements.node.value = last;
      } catch {}
    }
    button.disabled = false; button.textContent = "登录";
  } catch {
    $("login-error").textContent = "无法连接登录服务，请点击重试。";
    button.disabled = false; button.textContent = "重试连接";
  }
}
$("login-submit").addEventListener("click", event => {
  if (!loginMode) { event.preventDefault(); void loadAuthOptions(); }
});
$("login-form").addEventListener("submit", async (e) => {
  e.preventDefault();
  if (!loginMode || loginMode === "none") return;
  const button = $("login-submit"), password = $("password");
  button.disabled = true; button.textContent = "正在验证…"; $("login-error").textContent = "";
  try {
    const node = $("login-form").elements.node?.value;
    await api("/api/login", "POST", loginMode === "atlas"
      ? { username: $("username").value.trim(), password: password.value, node }
      : { token: password.value });
    password.value = "";
    if (loginMode === "atlas") { try { localStorage.setItem("arclient-login-node", node); } catch {} }
    await boot();
    if (!config) throw Error("已验证账号，但工作台暂时无法连接，请重试。");
  } catch (err) {
    $("login-error").textContent = err.message;
    password.focus(); password.select();
  } finally { button.disabled = false; button.textContent = "登录"; }
});
$("logout").onclick = async () => {
  try {
    await api("/api/logout", "POST");
    $("password").value = ""; $("login-error").textContent = "";
    showLogin(); $("username").focus();
  } catch (err) { notice(err.message, true); }
};
void loadAuthOptions();
async function boot() {
  try {
    config = await api("/api/config");
  } catch {
    return;
  }
  $("login-view").hidden = true;
  $("app-view").hidden = false;
  await api("/api/auth/session").then(({user}) => {
    $("session-user").hidden = !user;
    $("session-user").textContent = user?.username || "";
    $("session-user").title = user ? `${user.username} · ${user.node}` : "";
  }).catch(() => {});
  $("logout").hidden = loginMode === "none";
  const client = config.role === "client";
  if (client && /^https?:\/\//.test(config.server_url || "")) {
    for (const serverLink of document.querySelectorAll("[data-workspace-server-link]")) {
      serverLink.href = config.server_url;
      serverLink.hidden = false;
    }
  }

  $("client-nav").hidden = !client;
  $("server-nav").hidden = client;
  $("current-page").textContent = client ? "采集工作台" : "数据转换";
  $("client-view").hidden = !client;
  $("server-view").hidden = client;
  $("client-replay-panel").hidden = true;
  $("workspace-label").textContent = client ? "机器人采集" : "中心数据服务";
  $("nav-label").textContent = client ? "采集工作台" : "数据管理台";
  $("page-title").textContent = client ? "采集工作台" : "数据管理台";
  $("page-eyebrow").textContent = client
    ? "TELEOPERATION COLLECTION"
    : "DATA OPERATIONS";
  $("page-description").textContent = client
    ? "录制后本地保存；下一条开始录制时，自动上传上一条未删除的数据。"
    : "从原始采集到可追溯、可审查的 LeRobot 数据版本。";
  $("mode-badge").textContent = client
    ? config.mode === "mock"
      ? "MOCK · 模拟模式"
      : "ROS2 · 遥操作"
    : config.processing_mode === "demo"
      ? "DEMO · 演示处理"
      : "SERVER · 中心服务";
  if (client) {
    window.RobotControls?.activate(api, async result => {
      if (result.capture) acceptCaptures([result.capture]);
      await refresh();
    });
    $("mock-warning").hidden = config.mode !== "mock";
    $("robot-label").textContent = config.robot_id;
    $("data-path-note").textContent = `数据根目录：${config.data_root} · 保存格式：任务/数采员/YYYYMMDD/episodeN.raw`;
    if (!$('collector-name').value && localStorage.getItem("bodypipeline-collector-name"))
      $('collector-name').value = localStorage.getItem("bodypipeline-collector-name");
    if (config.capture_destination) {
      const selected = config.capture_destination;
      setDataPath(selected.data_path, false);
      $("dataset-name").value = selected.task_name || "";
      $("collector-name").value = selected.collector_name || "";
    }
    const restoredCapture = window.ClientUIUpdate?.takeDraft('capture');
    if (restoredCapture) for (const id of ['dataset-name','collector-name','data-path'])
      if (typeof restoredCapture[id] === 'string') $(id).value = restoredCapture[id];
    $("camera-count").textContent = config.profile.cameras.length;
    $("camera-grid").style.setProperty("--camera-count", Math.max(1, config.profile.cameras.length));
    $("camera-grid").innerHTML = window.cameraPreviewOrder(config.profile.cameras)
      .map(
        (c) =>
          `<div class="camera-tile"><img id="cam-${esc(c.id)}" alt="${esc(c.label)} 实时预览"><div class="camera-error" id="err-${esc(c.id)}">等待相机图像…</div><div class="camera-caption">${esc(c.label)}</div></div>`,
      )
      .join("");
    $("health-label").hidden = true;
    setClientTab(location.hash.slice(1) || "capture", false);
    clearTimeout(healthTimer);
    void refreshClientHealth();
    if (config.mode_switching_enabled) api("/api/control-mode").then(showControlMode).catch(() => {});
    clearInterval(clockTimer);
    clockTimer = setInterval(updateCaptureClock, 250);
    clearTimeout(liveCaptureTimer);
    liveCapture = undefined;
    void refreshLiveCapture();
  } else {
    window.RobotControls?.deactivate();
    $("demo-warning").hidden = config.processing_mode !== "demo";
    $("health-label").hidden = false;
    $("health-label").textContent = "● 中心服务已连接";
    $("conversion-format").innerHTML = (config.conversion_formats || [])
      .map((f) => `<option value="${esc(f.id)}">${esc(f.label)}</option>`).join("");
    $("conversion-format").value = config.default_target_format || "v3.0";
    const roots = config.import_roots || [];
    $("import-roots").textContent = roots.length
      ? `允许导入路径：${roots.join("、")}`
      : "管理员尚未配置 import_roots；配置后重启 Server 才能导入历史目录。";
    $("import-submit").disabled = !roots.length;
    setServerTab(location.hash.slice(1) || serverTab, false);
  }
  void poll();
}
function inferPathFields(path) {
  const known = captures.find((row) => row.data_path === path);
  if (known) {
    $("dataset-name").value = known.task_name || known.dataset_name;
    $("collector-name").value = known.collector_name || "";
    updateClientDatasetSummary();
    return;
  }
  const root = String(config?.data_root || "").replace(/\/+$/, "");
  if (!root || !path.startsWith(root + "/")) return;
  const parts = path.slice(root.length + 1).split("/").filter(Boolean);
  if (parts.length === 3 && /^\d{8}$/.test(parts[2])) {
    $("dataset-name").value = parts[0];
    $("collector-name").value = parts[1];
    updateClientDatasetSummary();
    return;
  }
  const name = parts.at(-1) || "";
  const match = name.match(/^(.+)_([^_]+)_(\d{8})$/) || name.match(/^(.+)-([^-]+)$/);
  if (match) {
    $("dataset-name").value = match[1];
    $("collector-name").value = match[2];
  }
  updateClientDatasetSummary();
}
function setDataPath(path, infer = true) {
  requestKey = null;
  $("data-path").value = path || "";
  if (infer) inferPathFields(path || "");
}
async function selectDataPath(path, infer = true) {
  const prior = config.capture_destination || {
    data_path: $("data-path").value,
    task_name: $("dataset-name").value,
    collector_name: $("collector-name").value,
  };
  setDataPath(path, infer);
  try {
    const result = await api("/api/capture-destination", "POST", capturePayload());
    config.capture_destination = result.destination;
    setDataPath(result.destination.data_path, false);
    if (result.capture) acceptCaptures([result.capture]);
    requestKey = null;
    pathPickerClose();
    notice((result.applied === "next" ? "当前片段保留原目录；下一段使用：" : "采集目录已切换：") + result.destination.data_path);
  } catch (error) {
    setDataPath(prior.data_path, false);
    $("dataset-name").value = prior.task_name || "";
    $("collector-name").value = prior.collector_name || "";
    throw error;
  }
}
function pathPickerClose() {
  $("data-path-picker").hidden = true;
}
async function openPathPicker(path) {
  const current = path || config?.data_root || "";
  const data = await api("/api/data-paths?path=" + encodeURIComponent(current));
  $("data-path-picker").hidden = false;
  $("path-picker-current").textContent = data.path;
  const list = $("path-picker-list");
  list.replaceChildren();
  const choose = document.createElement("button");
  choose.type = "button"; choose.className = "secondary path-picker-choice";
  choose.textContent = "选择当前文件夹";
  choose.onclick = () => action(() => selectDataPath(data.path));
  list.append(choose);
  if (data.parent) {
    const up = document.createElement("button");
    up.type = "button"; up.className = "secondary path-picker-entry";
    up.textContent = "↩ 上一级";
    up.onclick = () => void openPathPicker(data.parent);
    list.append(up);
  }
  for (const entry of data.entries) {
    const row = document.createElement("div"); row.className = "path-picker-row";
    const enter = document.createElement("button");
    enter.type = "button"; enter.className = "secondary path-picker-entry";
    enter.textContent = "📁 " + entry.name;
    enter.onclick = () => void openPathPicker(entry.path);
    const select = document.createElement("button");
    select.type = "button"; select.className = "secondary"; select.textContent = "选择";
    select.onclick = () => action(() => selectDataPath(entry.path));
    row.append(enter, select); list.append(row);
  }
  if (!data.entries.length) {
    const empty = document.createElement("p"); empty.className = "small muted";
    empty.textContent = "此文件夹下暂无子文件夹，可以选择当前文件夹。"; list.append(empty);
  }
}
$("close-path-picker").onclick = pathPickerClose;
$("choose-data-path").onclick = () => action(() => openPathPicker($("data-path").value));
$("quick-create-path").onclick = () => action(async () => {
  const task = $("dataset-name").value.trim();
  const collector = $("collector-name").value.trim();
  if (!task || !collector) throw Error("请先填写任务名称和数采员名称");
  const result = await api("/api/data-paths", "POST", {task_name: task, collector_name: collector});
  await selectDataPath(result.path, false);
  localStorage.setItem("bodypipeline-collector-name", collector);
});
$("data-path").addEventListener("change", () => action(() => selectDataPath($("data-path").value)));
$("collector-name").addEventListener("input", () => {
  localStorage.setItem("bodypipeline-collector-name", $("collector-name").value.trim());
  updateClientDatasetSummary();
});

async function refreshFrames() {
  clearTimeout(frameTimer);
  if (!config || config.role !== "client" || frameFetching) return;
  const visible = () => config?.role === "client" && clientTab === "capture" && !previewPaused && !busy && !document.hidden;
  if (!visible()) {
    frameTimer = setTimeout(refreshFrames, 250);
    return;
  }
  frameFetching = true;
  const controller = new AbortController();
  frameController = controller;
  try {
    // One request per camera at a time; a slow camera cannot stall the others.
    await Promise.all(config.profile.cameras.map(async (c) => {
      const im = $("cam-" + c.id), err = $("err-" + c.id);
      while (visible() && !controller.signal.aborted) {
        const request = new AbortController();
        const cancel = () => request.abort();
        controller.signal.addEventListener("abort", cancel, {once: true});
        const timeout = setTimeout(cancel, 1500);
        let failed = false;
        try {
          const mode = $("preview-quality").value;
          const r = await fetch("/api/cameras/" + encodeURIComponent(c.id) + "/frame?preview=" + mode, {signal: request.signal, cache: "no-store"});
          if (!r.ok) throw Error();
          const blob = await r.blob();
          if (controller.signal.aborted || !visible()) break;
          const url = URL.createObjectURL(blob);
          if (im.dataset.url) URL.revokeObjectURL(im.dataset.url);
          im.dataset.url = url;
          im.src = url;
          err.hidden = true;
        } catch {
          failed = true;
          if (!controller.signal.aborted) { err.textContent = "预览暂未更新"; err.hidden = false; }
        } finally {
          clearTimeout(timeout);
          controller.signal.removeEventListener("abort", cancel);
        }
        if (!controller.signal.aborted && visible()) {
          await new Promise(resolve => setTimeout(resolve, failed ? 1000 : $("preview-quality").value === "low" ? 400 : 100));
        }
      }
    }));
  } finally {
    frameFetching = false;
    if (config?.role === "client") frameTimer = setTimeout(refreshFrames, 100);
  }
}
$("preview-quality").onchange = () => { frameController?.abort(); void refreshFrames(); };
$("preview-toggle").onclick = () => {
  previewPaused = !previewPaused;
  $("preview-toggle").textContent = previewPaused ? "恢复预览" : "暂停预览";
  $("preview-note").textContent = previewPaused ? "预览已暂停，原始录制不受影响" : "预览独立于原始录制；弱网时可暂停";
  if (previewPaused) frameController?.abort();
  else void refreshFrames();
};
async function refreshClientHealth() {
  if (config?.role !== "client") return;
  try {
    const health = await api("/api/health");
    if (config?.role !== "client") return;
    clientHealth = health;
    if (config.mode_switching_enabled && "control_mode" in health)
      showControlMode({mode: health.mode_error ? null : health.control_mode, switching: health.mode_switching, error: health.mode_error});
    $("health-detail").textContent = JSON.stringify(health, null, 2);
  } catch {
    clientHealth = null;
    $("health-detail").textContent = "健康检查暂未更新；采集控制独立刷新。";
  } finally {
    if (config?.role === "client") {
      renderClientCaptures();
      healthTimer = setTimeout(refreshClientHealth, 10000);
    }
  }
}
function capturePath(row) {
  return row.published_raw_path || row.published_path || row.data_path || row.saved_path || "—";
}
function acceptCaptures(rows) {
  const merged = new Map(captures.map((c) => [c.id, c]));
  for (const row of rows) {
    const previous = merged.get(row.id);
    if (!previous || (row.updated_at || 0) >= (previous.updated_at || 0)) {
      merged.set(row.id, row);
    }
  }
  if (liveCaptureReceivedAt && performance.now() - liveCaptureReceivedAt < 1000) {
    for (const row of [lastCompletedCapture, liveCapture]) {
      if (row) merged.set(row.id, {...merged.get(row.id), ...row});
    }
  }
  captures = [...merged.values()].sort((a, b) => b.created_at - a.created_at);
  window.ClientTrajectory?.setCapture(currentCapture());
  renderClientCaptures();
}
let liveCapture;
let liveCaptureTimer;
let liveCaptureReceivedAt = 0;
let liveCaptureSignature;
let liveCaptureServerTime = 0;
let lastCompletedCapture;
async function refreshLiveCapture() {
  if (config?.role !== "client") return;
  try {
    const result = await api("/api/capture-live");
    if (result.supported) {
      liveCapture = result.capture;
      const completed = [result.previous_capture, liveCapture].filter(row => row?.state === "SAVED" && row.started_at);
      for (const row of completed) {
        if (!lastCompletedCapture || row.stopped_at >= lastCompletedCapture.stopped_at) lastCompletedCapture = row;
      }
      liveCaptureReceivedAt = performance.now();
      liveCaptureServerTime = result.server_time;
      const signature = JSON.stringify([liveCapture?.id, liveCapture?.state, liveCapture?.save_requested_at, liveCapture?.conversion_state, result.previous_capture?.conversion_state]);
      if (signature !== liveCaptureSignature) {
        liveCaptureSignature = signature;
        const merged = new Map(captures.map(row => [row.id, row]));
        for (const row of [result.previous_capture, liveCapture]) {
          if (row) merged.set(row.id, {...merged.get(row.id), ...row});
        }
        captures = [...merged.values()].sort((a, b) => b.created_at - a.created_at);
        renderClientCaptures();
      } else renderCaptureStatus();
    }
  } catch {
    $("capture-state").textContent = "实时采集状态连接中…";
  } finally {
    if (config?.role === "client") liveCaptureTimer = setTimeout(refreshLiveCapture, 200);
  }
}
function currentCapture() {
  if (liveCapture !== undefined) {
    return liveCapture && ["STARTING", "RECORDING", "STOPPING", "RECOVERY_REQUIRED"].includes(liveCapture.state) ? liveCapture : null;
  }
  return captures.find((c) =>
    ["STARTING", "RECORDING", "STOPPING", "RECOVERY_REQUIRED"].includes(c.state),
  );
}
function updateCaptureClock() {
  const current = currentCapture();
  if (liveCaptureReceivedAt && performance.now() - liveCaptureReceivedAt > 1000) {
    $("capture-duration").textContent = "状态更新中";
    $("capture-state").textContent = "状态连接中";
    $("capture-state").title = "状态连接中";
    $("capture-status-bar").dataset.state = "STALE";
    renderCaptureQuality(null, true);
    return;
  }
  if (current?.state === "STARTING") {
    $("capture-duration").textContent = "—";
    return;
  }
  const clockNow = liveCaptureServerTime ? liveCaptureServerTime + (performance.now() - liveCaptureReceivedAt)/1000 : Date.now()/1000;
  const elapsed = current?.started_at ? Math.max(0, (current.stopped_at || clockNow) - current.started_at) : 0;
  $("capture-duration").textContent = String(Math.floor(elapsed/60)).padStart(2,"0") + ":" + String(Math.floor(elapsed%60)).padStart(2,"0");
}
const normalizedName = (v) => v.normalize("NFKC").trim().replace(/\s+/g, " ");
function updateClientDatasetSummary() {
  const name = normalizedName($("dataset-name").value);
  const collector = normalizedName($("collector-name").value);
  $("capture-dataset-summary").textContent = name
    ? `数据集：${name}${collector ? "-" + collector : ""}。下一条开始录制时，自动上传上一条未删除的 episode。`
    : "填写数据集和数采员名称；按“数据集-数采员”命名。";
}
$("dataset-name").oninput = updateClientDatasetSummary;
const hasRecordedEpisode = (row) => Boolean(row.started_at) || Number(row.frames) > 0;
let datasetPage = 0;
const datasetPageSize = 5;
$("dataset-prev").onclick = () => { datasetPage = Math.max(0, datasetPage - 1); renderClientDatasets(); };
$("dataset-next").onclick = () => { datasetPage += 1; renderClientDatasets(); };
function renderClientDatasets() {
  const names = [...new Set(captures.map((c) => c.task_name || c.dataset_name || c.instruction))];
  const options = names.map((name) => `<option value="${esc(name)}"></option>`).join("");
  if ($("dataset-names").innerHTML !== options) $("dataset-names").innerHTML = options;
  if (!$("dataset-name").dataset.initialized) {
    $("dataset-name").dataset.initialized = "true";
    if (!$("dataset-name").value && names.length) $("dataset-name").value = names[0];
  }
  const groups = new Map();
  for (const row of captures.filter(hasRecordedEpisode)) {
    const id = row.collection_id || row.id;
    if (!groups.has(id)) groups.set(id, []);
    groups.get(id).push(row);
  }
  const entries = [...groups];
  const pages = Math.max(1, Math.ceil(entries.length / datasetPageSize));
  datasetPage = Math.min(datasetPage, pages - 1);
  const visible = entries.slice(datasetPage * datasetPageSize, (datasetPage + 1) * datasetPageSize);
  $("dataset-prev").disabled = datasetPage === 0;
  $("dataset-next").disabled = datasetPage === pages - 1;
  $("dataset-page-label").textContent = `第 ${datasetPage + 1} / ${pages} 页 · 共 ${entries.length} 个数据集`;
  $("client-dataset-list").innerHTML = visible.length ? visible.map(([id, rows]) => {
    const c = rows[0];
    return `<tr><td><strong class="task-name">${esc(c.dataset_name || c.instruction)}</strong><span class="sub">${esc(id.slice(0, 12))}</span></td><td>${rows.filter((r) => r.state === "SAVED").length}<span class="sub">${rows.filter((r) => r.state === "RECORDING").length} 个录制中 · ${rows.filter((r) => r.state === "DISCARDED").length} 个已删除</span></td><td>${esc(c.data_path || "—")}</td></tr>`;
  }).join("") : '<tr><td colspan="3" class="empty">填写任务名称，开始第一段采集。</td></tr>';
  updateClientDatasetSummary();
}
let episodePage = 0;
const episodePageSize = 10;
$("capture-episode-prev").onclick = $("episode-prev").onclick = () => { episodePage = Math.max(0, episodePage - 1); renderClientEpisodes(); };
$("capture-episode-next").onclick = $("episode-next").onclick = () => { episodePage += 1; renderClientEpisodes(); };
function renderClientEpisodes() {
  const groups = new Map();
  captures.filter(hasRecordedEpisode).sort((a, b) => (a.created_at || 0) - (b.created_at || 0)).forEach((row) => {
    const id = row.collection_id || row.dataset_name || row.id;
    if (!groups.has(id)) groups.set(id, []);
    groups.get(id).push(row);
  });
  const entries = [];
  for (const rows of groups.values()) {
    rows.forEach((row, index) => entries.push({row, number: index + 1}));
  }
  entries.sort((a, b) => (b.row.created_at || 0) - (a.row.created_at || 0));
  const kept = entries.filter(({row}) => row.state === "SAVED" && row.upload_state !== "ACKED").length;
  const uploaded = entries.filter(({row}) => row.state === "SAVED" && row.upload_state === "ACKED").length;
  const deleted = entries.filter(({row}) => row.state === "DISCARDED").length;
  const waiting = captures.some((row) => row.state === "STARTING" && row.start_pending && !hasRecordedEpisode(row));
  $("capture-episode-summary").textContent = $("client-episode-summary").textContent = `${entries.length} 个 episodes · ${kept} 个已保存 · ${uploaded} 个已上传${deleted ? ` · ${deleted} 个已删除` : ""}${waiting ? " · 等待 data[0] 录制下一条" : ""}`;
  const pages = Math.max(1, Math.ceil(entries.length / episodePageSize));
  episodePage = Math.min(episodePage, pages - 1);
  const visible = entries.slice(episodePage * episodePageSize, (episodePage + 1) * episodePageSize);
  $("capture-episode-prev").disabled = $("episode-prev").disabled = episodePage === 0;
  $("capture-episode-next").disabled = $("episode-next").disabled = episodePage === pages - 1;
  $("capture-episode-page-label").textContent = $("episode-page-label").textContent = `第 ${episodePage + 1} / ${pages} 页 · 共 ${entries.length} 条`;
  const episodeMarkup = visible.length
    ? visible.map(({row, number}) => {
      const name = row.published_path ? row.published_path.split("/").pop().replace(/\.hdf5$/, "") : `Episode ${number}`;
      const quality = row.capture_quality;
      const historicalWarning = ["warning", "stalled", "error"].includes(quality?.state);
      const qualitySummary = quality?.error || `录制期间存在帧间隔告警，最大 ${Math.round(Math.max(0, ...(quality?.streams || []).map(stream => stream.max_gap_ms || 0)))} ms。转换结果以本条检查报告为准。`;
      const date = row.started_at || row.created_at;
      const duration = row.started_at && row.stopped_at ? `${Math.max(0, row.stopped_at - row.started_at).toFixed(1)} 秒` : "";
      return `<article class="capture-episode${row.state === "DISCARDED" ? " is-discarded" : ""}">
        <div class="episode-card-content"><div class="episode-card-title"><strong>${esc(name)}</strong><time>${date ? esc(new Date(date * 1000).toLocaleString("zh-CN")) : "—"}</time>${duration ? `<span>${esc(duration)}</span>` : ""}</div>
        <p class="episode-card-task" title="${esc(row.dataset_name || row.instruction || "")}">${esc(row.dataset_name || row.instruction || "未命名任务")}<span> · ${esc(row.collector_name || "未填写数采员")}</span></p>
        <div class="episode-card-status">${captureBadge(row)}${row.delete_error || row.error ? `<span class="job-error">${esc(row.delete_error || row.error)}</span>` : ""}${uploadSummary(row)}</div></div>
        <div class="episode-card-actions">${controls(row)}</div>
        <details class="episode-card-details"><summary>数据详情</summary>${historicalWarning ? `<p class="small">历史采集质量 · ${esc(qualitySummary)}</p>` : ""}<div class="episode-path"><code>${esc(capturePath(row))}</code><button class="secondary" data-copy-path="${esc(capturePath(row))}" type="button">复制路径</button></div></details>
      </article>`;
    }).join("")
    : '<p class="empty">还没有录制记录。按 0 开始第一条采集。</p>';
  for (const id of ["client-episode-list", "capture-episode-list"]) {
    const list = $(id);
    // Keep scroll position and open details stable during unchanged polls.
    if (list.dataset.renderedEpisodes !== episodeMarkup) {
      list.innerHTML = episodeMarkup;
      list.dataset.renderedEpisodes = episodeMarkup;
    }
  }
}
function captureBadge(c) {
  if (c.state === "STARTING" && c.start_pending) return '<span class="badge">等待录制</span>';
  if (c.state === "DISCARDED") return badge("DISCARDED");
  if (c.delete_pending) return '<span class="badge">等待安全删除</span>';
  if (c.delete_error) return '<span class="badge error">删除失败</span>';
  if (c.state === "SAVED" && !c.capture_failed) {
    if (c.conversion_state === "QUEUED") return '<span class="badge">原始数据已保存 · 等待转换</span>';
    if (c.conversion_state === "RUNNING") return '<span class="badge">原始数据已保存 · 正在转换</span>';
    if (c.conversion_state === "FAILED") return '<span class="badge error">原始数据已保存 · 转换失败</span>';
    if (c.upload_state === "QUEUED") return '<span class="badge">等待上传</span>';
    if (["ACKED", "UPLOADING", "RETRY"].includes(c.upload_state)) return badge(c.upload_state);
  }
  return c.capture_failed
    ? `<span class="badge error">${c.state === "SAVED" ? "已保存 · 采集异常" : "采集异常"}</span>`
    : badge(c.state);
}
const episodeActions = new Set();
async function episodeAction(id, fn) {
  if (episodeActions.has(id)) return;
  episodeActions.add(id);
  renderClientEpisodes();
  try { await fn(); } catch (e) { notice(e.message, true); }
  finally { episodeActions.delete(id); renderClientEpisodes(); void refresh(); }
}
function controls(c) {
  if (c.state === "DISCARDED") return '<span class="muted">—</span>';
  const retry = c.upload_state === "RETRY" && !c.discard_requested
    ? `<button class="secondary" data-capture="${esc(c.id)}" data-op="retry-upload">重试上传</button> ` : "";
  const reconvert = c.state === "SAVED" && c.conversion_state === "FAILED" && !c.capture_failed && !c.discard_requested
    ? `<button class="secondary" data-capture="${esc(c.id)}" data-op="retry-convert-upload"${busy || episodeActions.has(c.id) || c.delete_pending ? " disabled" : ""}>重新转换并上传</button> ` : "";
  return reconvert + retry + window.ClientVideo.button(c) + `<button class="danger" data-capture="${esc(c.id)}" data-op="delete"${busy || episodeActions.has(c.id) || c.delete_pending ? " disabled" : ""}>删除</button>`;
}
window.addEventListener("video-download-changed", () => {
  if (config?.role === "client") renderClientEpisodes();
});
function uploadSummary(c) {
  if (c.state !== "SAVED" || c.capture_failed) return "";
  if (c.conversion_error) return `<span class="sub job-error">${esc(c.conversion_error)}</span>`;
  if (["QUEUED", "RUNNING"].includes(c.conversion_state)) return `<span class="sub">${c.conversion_retry_upload ? "已请求重新转换，完成后自动上传" : "后台转换中，可继续采集；确认后等待转换完成再上传"}</span>`;
  if (!c.upload_state || c.upload_state === "NONE") return '<span class="sub">待确认：可删除，下一条录制开始后自动上传</span>';
  return (["UPLOADING", "RETRY"].includes(c.upload_state) ? `<span class="sub">${bytes(c.uploaded_bytes || 0)} / ${bytes(c.total_bytes || 0)}</span>` : "")
    + (c.upload_error ? `<span class="sub job-error">${esc(c.upload_error)}</span>` : "");
}
function capturePayload() {
  if (!$("dataset-name").value.trim()) throw Error("请填写任务名称");
  if (!$("collector-name").value.trim()) throw Error("请填写数采员名称");
  if (!$("data-path").value.trim()) throw Error("请填写或选择数据路径");
  if (!requestKey)
    requestKey = Array.from(crypto.getRandomValues(new Uint8Array(16)), (b) =>
      b.toString(16).padStart(2, "0"),
    ).join("");
  return {
    dataset_name: $("dataset-name").value.trim(),
    collector_name: $("collector-name").value.trim(),
    data_path: $("data-path").value.trim(),
    idempotency_key: requestKey,
    continuous: !!config?.continuous_capture,
  };
}
function showControlMode(row) {
  window.ClientInference?.setControlMode?.(row);
}
async function ensureControlMode(mode, force = false) {
  if (!config?.mode_switching_enabled) return;
  const state = await api("/api/control-mode");
  const result = force || state.mode !== mode || state.error || state.transition_required
    ? await api("/api/control-mode", "POST", {mode}) : state;
  showControlMode(result);
  return result;
}
window.addEventListener("control-mode-changed", event => showControlMode(event.detail));
async function prepareCapture() {
  if (config?.recording_enabled === false) throw Error("当前工作台采集已暂停。");
  if (window.RobotControls?.isBusy()) throw Error("请等待顶部机械臂操作完成。");
  const data = capturePayload();
  await ensureControlMode("capture");
  const health = await api("/api/health");
  if (!health.ready) throw Error("设备观测尚未就绪，请使用顶部机械臂使能恢复设备。");
  const selection = await api("/api/capture-destination", "POST", data);
  config.capture_destination = selection.destination;
  if (selection.capture) acceptCaptures([selection.capture]);
  const c = selection.capture?.start_pending ? selection.capture : await api("/api/captures/start", "POST", data);
  acceptCaptures([c]); requestKey = null;
  if (c.state === "STARTING" && c.start_pending) {
    notice(config.continuous_capture ? "连续采集已就绪：按 data[0] 开始、data[1] 回位保存，保存后自动等待下一条。" : "采集已准备，等待按键开始录制。");
  } else if (c.state === "RECORDING") notice("采集已开始。");
  else throw Error(c.error || "未能进入采集准备状态");
  void window.RobotControls?.refresh();
}
$("capture-form").onsubmit = event => {event.preventDefault(); $("capture-ready").click();};
$("capture-ready").onclick = () => action(prepareCapture);
window.addEventListener("robot-controls-changed", () => {if (config?.role === 'client') renderClientCaptures();});

async function captureShortcut(key) {
  if (key === "2") {
    if (!$("capture-form").reportValidity()) return;
    if (currentCapture()) throw Error("已有采集，请先保存或丢弃。");
    await prepareCapture();
    return;
  }
  const current = currentCapture();
  if (!current || !["RECORDING", "RECOVERY_REQUIRED"].includes(current.state))
    throw Error("当前没有可结束的采集。");
  notice(key === "1" ? "正在丢弃数据…" : "正在保存数据…");
  const row = await api(`/api/captures/${current.id}/${key === "1" ? "discard" : "stop"}`, "POST");
  acceptCaptures([row]);
  if (row.state !== (key === "1" ? "DISCARDED" : "SAVED") || (key === "3" && row.capture_failed))
    throw Error(row.error || "采集结束未确认，请检查状态。");
  notice(key === "1" ? "当前数据已丢弃。" : "当前数据已保存。");
}
// Capture keyboard shortcuts: never operate while typing, switching tabs or busy.
document.addEventListener("keydown", event => {
  if (config?.role !== "client" || clientTab !== "capture" || document.hidden ||
      $("app-view").hidden || $("workspace").inert ||
      event.defaultPrevented || event.repeat || event.isComposing ||
      event.ctrlKey || event.altKey || event.metaKey || event.shiftKey ||
      event.target.isContentEditable || event.target.closest("input, textarea, select, [role='textbox'], dialog")) return;
  if (!["1", "2", "3"].includes(event.key)) return;
  event.preventDefault();
  if (busy || window.RobotControls?.isBusy()) {
    notice("请等待当前操作完成。");
    return;
  }
  void action(() => captureShortcut(event.key));
});

document.addEventListener("click", (e) => {
  const copy = e.target.closest("[data-copy-path]");
  if (copy) {
    if (navigator.clipboard?.writeText) {
      navigator.clipboard.writeText(copy.dataset.copyPath).then(() => notice("已复制服务器数据集路径。")).catch(() => notice("无法自动复制，请选中显示的路径手动复制。", true));
    } else notice("请选中显示的路径手动复制（当前浏览器不支持自动复制）。");
  }
  const b = e.target.closest("[data-op]");
  if (b && ["delete", "retry-upload", "retry-convert-upload"].includes(b.dataset.op))
    episodeAction(b.dataset.capture, async () => {
      if (
        b.dataset.op === "delete" &&
        !confirm(
          "确认删除该片段？将立即标记为已删除并取消上传，不等待保存或转换。录制中的片段会结束，不触发机械臂回位。",
        )
      )
        return;
      b.disabled = true;
      notice(b.dataset.op === "delete" ? "正在标记删除并取消上传…" : b.dataset.op === "retry-convert-upload" ? "正在加入重新转换队列…" : "正在加入上传队列…");
      const c = await api(
        `/api/captures/${b.dataset.capture}/${b.dataset.op}`,
        "POST",
      );
      acceptCaptures([c]);
      if (c.delete_pending) notice("正在结束并删除当前片段，不进行格式转换，也不触发机械臂回位。请手动放回合适位置，再按开始键录制下一条。");
      else if (c.error && c.state !== "DISCARDED") notice(c.error, true);
      else notice(b.dataset.op === "delete" ? "会话已更新：" + (names[c.state] || c.state) : b.dataset.op === "retry-convert-upload" ? "已加入重新转换队列，成功后自动上传。" : "已加入后台上传队列。");
    });
  const p = e.target.closest("[data-process]");
  if (p)
    action(async () => {
      $("conversion-upload").value = p.dataset.process;
      setServerTab("convert");
      updateConversionSelection();
      $("conversion-form").scrollIntoView({ behavior: "smooth", block: "start" });
    });
  const d = e.target.closest("[data-detail]");
  if (d) {
    selectJob(d.dataset.detail);
    setServerTab("results");
    action(showJob);
  }
  const closePreview = e.target.closest("[data-close-preview]");
  if (closePreview)
    action(async () => {
      await api(`/api/jobs/${closePreview.dataset.closePreview}/viewer`, "DELETE");
      notice("已关闭该数据集的预览链接。");
    });
  const reportPage = e.target.closest("[data-report-page]");
  if (reportPage) {
    window.location.assign("/report/" + encodeURIComponent(reportPage.dataset.reportPage));
    return;
  }
  const v = e.target.closest("[data-viewer]");
  if (v) {
    // Open the tab inside the click so the popup blocker allows it; it shows a
    // waiting page until the always-on Visualizer serves the dataset.
    const popup = window.open("about:blank", "_blank");
    if (popup) {
      popup.opener = null;
      popup.document.title = "正在打开数据预览";
      popup.document.body.innerHTML =
        '<main style="max-width:620px;margin:15vh auto;padding:32px;background:#fff;border:1px solid #dedee3;border-radius:12px;font:15px system-ui,sans-serif;color:#202124;line-height:1.7"><h1 style="font-size:22px;margin:0 0 12px">正在打开数据预览</h1><p style="margin:0">Visualizer 就绪后会自动显示所选数据集。</p></main>';
    }
    action(async () => {
      try {
        const preview = await api(`/api/jobs/${v.dataset.viewer}/viewer`, "POST");
        selectJob(v.dataset.viewer);
        setServerTab("results");
        if (popup && !popup.closed) {
          popup.location.replace(preview.url);
          notice("已打开数据预览。同时可以打开多个数据集，各自独立。");
        } else {
          noticeWithLink("浏览器拦截了新标签页，点击打开：", "打开数据预览 ↗", preview.url);
        }
      } catch (error) {
        if (popup && !popup.closed) popup.close();
        throw error;
      }
    });
  }
  const tab = e.target.closest("[data-server-tab]");
  if (tab) setServerTab(tab.dataset.serverTab);
  const check = e.target.closest("[data-doctor]");
  if (check) action(async () => {
    const r = await api(`/api/jobs/${check.dataset.doctor}/checks`, "POST");
    selectJob(check.dataset.doctor);
    selectedCheck = r.id;
    setServerTab("results");
    notice("Doctor 已进入质检队列。报告独立保存，不改变转换结果。");
  });
  const report = e.target.closest("[data-report]");
  if (report) {
    selectedCheck = report.dataset.report || null;
    detailSignature = null;
    action(showJob);
  }
  const l = e.target.closest("[data-log]");
  if (l)
    action(async () => {
      const path = l.dataset.checkLog
        ? `/api/checks/${l.dataset.checkLog}/logs/${l.dataset.log}`
        : `/api/jobs/${selectedJob}/logs/${l.dataset.log}`;
      const r = await api(path);
      logText = r.text;
      $("log-output").textContent = logText;
    });
});
function captureEpisodeName(row, rows) {
  const published = value => (value.published_path || value.published_raw_path || "").split("/").pop().match(/^episode([1-9][0-9]*)\.(?:hdf5|raw)$/);
  const own = published(row);
  if (own) return `episode${own[1]}`;
  const same = rows.filter(value => row.data_path ? value.data_path === row.data_path : value.collection_id === row.collection_id);
  const allocated = Math.max(0, ...same.map(value => Number(published(value)?.[1] || 0)));
  const pending = same.filter(value => !published(value) && value.state !== "DISCARDED" && hasRecordedEpisode(value))
    .sort((a, b) => (a.created_at || 0) - (b.created_at || 0));
  return `episode${allocated + Math.max(1, pending.findIndex(value => value.id === row.id) + 1)}`;
}
function captureStatusText(active, rows) {
  if (active?.capture_failed || active?.state === "RECOVERY_REQUIRED") return "采集异常";
  if (active?.state === "RECORDING" && active.save_requested_at) return "回位中 · 仍在录制";
  if (active?.state === "RECORDING") return "录制中";
  if (active?.state === "STOPPING") return active.delete_pending ? "已结束 · 删除中" : "已结束 · 保存中";
  if (active?.state === "STARTING") return "已就绪 · 按 0 开始";
  return "采集空闲";
}
function renderCaptureQuality(quality, stale = false) {
  const panel = $("capture-quality");
  const state = quality?.state;
  panel.hidden = stale || !["warning", "stalled", "error"].includes(state);
  if (panel.hidden) {
    panel.open = false;
    return;
  }
  panel.dataset.state = state;
  const titles = {warning: "帧缺口", stalled: "传感器消息中断", error: "原始数据写入异常"};
  $("capture-quality-state").textContent = titles[state];
  const streams = quality?.streams || [];
  const worst = [...streams].sort((a, b) => b.max_gap_ms - a.max_gap_ms)[0];
  const stopped = streams.filter(stream => stream.stalled);
  let summary;
  if (state === "error") summary = quality.error;
  else if (state === "stalled") summary = stopped.map(stream => `${stream.label} ${Math.round(stream.age_ms)} ms 无消息`).join(" · ");
  else if (state === "warning") summary = `${worst.label} 最大 ${Math.round(worst.max_gap_ms)} ms · 本条累计 ${streams.reduce((sum, stream) => sum + stream.gap_count, 0)} 处`;
  $("capture-quality-summary").textContent = summary;
  $("capture-quality-streams").innerHTML = streams.map(stream => `<div class="capture-stream" data-warning="${stream.gap_count > 0 || stream.stalled}"><strong>${esc(stream.label)}</strong><span>${Number(stream.rate_hz).toFixed(1)} Hz</span><span>最大 ${Math.round(stream.max_gap_ms)} ms · ${stream.gap_count} 处缺口</span></div>`).join("");
  $("capture-quality-note").textContent = quality ? `消息时间戳间隔或接收间隔超过 ${quality.threshold_ms} ms 时提示，包含相机与关节。当前条已出现的缺口会保留；转换结果以服务器检查为准。` : "";
}
function renderClientCaptures() {
  const rows = captures;
  renderClientDatasets();
  renderClientEpisodes();
  renderCaptureStatus();
}
function renderCaptureStatus() {
  const rows = captures;
  const active = currentCapture();
  const waiting = active?.state === "STARTING" && active.start_pending;
  $("capture-ready").disabled = config?.recording_enabled === false || busy || !!window.RobotControls?.isBusy() || (!!active && !waiting);
  $("capture-status-bar").dataset.state = active?.state === "RECORDING" && active.save_requested_at ? "RETURNING" : active?.state || "IDLE";
  const state = captureStatusText(active, rows);
  $("capture-state").textContent = state;
  $("capture-state").title = state;
  $("capture-context").textContent = active
    ? `${active.dataset_name || active.task_name || active.instruction || "未命名数据集"} · ${captureEpisodeName(active, rows)}`
    : "按 2 开始采集";
  renderCaptureQuality(active?.capture_quality);
  const recent = lastCompletedCapture;
  if (recent) {
    const stored = captures.find(row => row.id === recent.id) || {};
    const row = {...recent, ...stored, state: recent.state, started_at: recent.started_at, stopped_at: recent.stopped_at};
    const duration = Math.max(0, row.stopped_at - row.started_at).toFixed(1);
    const stage = row.conversion_state === "FAILED" ? "转换失败，可在列表重试" : row.conversion_state === "DONE" ? "转换完成" : row.conversion_state === "RUNNING" ? "原始数据已保存，正在转换" : row.conversion_state === "QUEUED" ? "原始数据已保存，等待转换" : "原始数据已保存";
    const failure = row.capture_failed ? " · 采集未完整结束，详情见记录" : "";
    $("capture-recent").textContent = `上一条 ${captureEpisodeName(row, captures)} · ${duration} 秒 · ${stage}${failure}`;
    $("capture-recent").dataset.warning = !!row.capture_failed || row.conversion_state === "FAILED";
  } else {
    $("capture-recent").textContent = "1 丢弃数据 · 2 开始采集 · 3 保存数据";
    $("capture-recent").dataset.warning = false;
  }
  updateCaptureClock();

}
async function refresh() {
  if (!config || polling) return;
  polling = true;
  try {
    if (config.role === "client") {
      const rows = await api("/api/capture-status");
      if (config?.role === "client") acceptCaptures(rows);
    } else {
      const [uploads, jobs, v] = await Promise.all([
        api("/api/collections"),
        api("/api/jobs"),
        api("/api/viewer"),
      ]);
      serverCollections = uploads;
      serverUploads = uploads.flatMap((c) => c.uploads);
      serverJobs = jobs;
      renderServer(serverUploads, jobs);
      renderViewerStatus(v);
      if (selectedJob) await showJob();
    }
  } catch (e) {
    notice(e.message, true);
  } finally {
    polling = false;
  }
}
function setSidebarOpen(open, restoreFocus = false) {
  if (open && !matchMedia("(max-width: 850px)").matches) return;
  $("app-view").classList.toggle("sidebar-open", open);
  $("menu-toggle").setAttribute("aria-expanded", String(open));
  $("sidebar-overlay").hidden = !open;
  $("workspace").inert = open;
  if (open) {
    const nav = $("sidebar").querySelector("nav:not([hidden])");
    (nav.querySelector('[aria-pressed="true"]') || nav.querySelector(".nav-item")).focus();
  } else if (restoreFocus) $("menu-toggle").focus();
}
$("menu-toggle").onclick = () => setSidebarOpen(!$("app-view").classList.contains("sidebar-open"));
$("menu-close").onclick = $("sidebar-overlay").onclick = () => setSidebarOpen(false, true);
document.querySelectorAll("[data-client-tab]").forEach((button) => {
  button.onclick = () => setClientTab(button.dataset.clientTab);
});
matchMedia("(max-width: 850px)").addEventListener("change", () => setSidebarOpen(false));
document.addEventListener("keydown", (event) => {
  if (!$("app-view").classList.contains("sidebar-open")) return;
  if (event.key === "Escape") { event.preventDefault(); setSidebarOpen(false, true); }
  if (event.key === "Tab") {
    const items = [...$("sidebar").querySelectorAll("button, a[href]")].filter((el) => el.getClientRects().length);
    const first = items[0], last = items[items.length - 1];
    if (event.shiftKey && document.activeElement === first) { event.preventDefault(); last.focus(); }
    else if (!event.shiftKey && document.activeElement === last) { event.preventDefault(); first.focus(); }
  }
});
window.addEventListener("hashchange", () => {
  if (config?.role === "server") setServerTab(location.hash.slice(1), false);
  else if (config?.role === "client") setClientTab(location.hash.slice(1), false);
});
function setClientTab(value, updateHistory = true) {
  const requested = value.split("?")[0];
  const tab = ["capture", "replay", "inference"].includes(requested) ? requested : "capture";
  clientTab = tab;
  if (updateHistory && location.hash !== "#" + value) { location.hash = value; return; }
  $("client-view").hidden = tab !== "capture";
  $("client-replay-panel").hidden = tab !== "replay";
  $("client-inference-panel").hidden = tab !== "inference";
  document.querySelectorAll("[data-client-tab]").forEach((button) => {
    const active = button.dataset.clientTab === tab;
    button.classList.toggle("active", active);
    button.setAttribute("aria-pressed", String(active));
    if (active) button.setAttribute("aria-current", "page");
    else button.removeAttribute("aria-current");
  });
  const title = {capture: "采集工作台", replay: "数据回放", inference: "模型推理"}[tab];
  $("page-title").textContent = $("current-page").textContent = title;
  document.title = title + " · Arclient · Imply";
  $("page-eyebrow").textContent = {capture: "TELEOPERATION COLLECTION", replay: "ROBOT REPLAY", inference: "MODEL INFERENCE"}[tab];
  $("page-description").textContent = {
    capture: "录制后本地保存；下一条开始录制时，自动上传上一条未删除的数据。",
    replay: "选择本机 Episode，查看轨迹信息、执行进度和日志。",
    inference: "推理控制、DAgger 数据、Rollout 记录与闭环分析，按标签切换。",
  }[tab];
  $("notice").hidden = true;
  clearTimeout(frameTimer); frameController?.abort();
  window.ClientReplay.deactivate();
  window.ClientInference.deactivate();
  window.InferenceTabs?.deactivate();
  window.ClientTrajectory?.deactivate();
  window.InferenceTrace?.deactivate();
  window.ReplayTrace?.deactivate();
  if (tab === "replay") {
    void window.ClientReplay.activate(api, config.robot_id, config.profile);
    window.ReplayTrace?.activate(api, config);
  }
  else if (tab === "inference") {
    $("mode-badge").textContent = config.mode === "mock" ? "MOCK · 模拟监控" : "ROS2 · 模型推理";
    window.InferenceTabs?.activate(api, config);
    void window.ClientInference.activate(api, config);
  } else {
    $("mode-badge").textContent = config.mode === "mock" ? "MOCK · 模拟模式" : "ROS2 · 遥操作";
    void refreshFrames();
    void window.ClientTrajectory?.activate();
  }
  const wasOpen = $("app-view").classList.contains("sidebar-open");
  setSidebarOpen(false, wasOpen);
}
function setServerTab(tab, updateHistory = true) {
  if (!["uploads", "convert", "results"].includes(tab)) tab = "convert";
  serverTab = tab;
  if (location.hash === "#replay") history.replaceState(null, "", "#" + tab);
  if (updateHistory && location.hash !== "#" + tab) location.hash = tab;
  document.querySelectorAll("[data-server-panel]").forEach((el) => {
    el.hidden = el.dataset.serverPanel !== tab;
  });
  document.querySelectorAll("[data-server-tab]").forEach((el) => {
    const active = el.dataset.serverTab === tab;
    el.setAttribute("aria-pressed", String(active));
    el.classList.toggle("active", active);
    if (active) el.setAttribute("aria-current", "page");
    else el.removeAttribute("aria-current");
  });
  const title = { uploads: "原始数据", convert: "数据转换", results: "预览与质检" }[tab];
  $("page-title").textContent = $("current-page").textContent = title;
  $("page-description").textContent = {
    uploads: "按任务组织原始采集，同一数据集持续接收新的 episodes。",
    convert: "填写 instruction，批量转换所选 episodes 为一个 LeRobot 数据集。",
    results: "浏览转换结果、预览多路视频，并查看数据质量报告。",
  }[tab];
  document.title = title + " · Arclient · Imply";
  $("job-detail-panel").hidden = !selectedJob || tab !== "results";
  $("demo-warning").hidden = config?.processing_mode !== "demo";
  $("mode-badge").textContent = config?.processing_mode === "demo" ? "DEMO · 演示处理" : "SERVER · 中心服务";
  const wasOpen = $("app-view").classList.contains("sidebar-open");
  setSidebarOpen(false, wasOpen);
}
function selectJob(id) {
  if (id !== selectedJob) {
    selectedCheck = null;
    logText = "选择日志查看执行诊断。";
  }
  selectedJob = id;
  detailSignature = null;
}
const unknownRobotType = "__unknown__";
function rowRobotType(row) {
  return row.robot_type || row.profile?.robot_type || serverUploads.find((u) => u.id === row.upload_id)?.robot_type || unknownRobotType;
}
function robotTypeLabel(type) {
  const label = (config.runtimes || []).find((r) => r.robot_type === type)?.label;
  if (label && label !== type) return `${label} · ${type}`;
  return type === unknownRobotType ? "未标注类型（历史数据）" : type === "agilex_aloha" ? "松灵 AgileX ALOHA · agilex_aloha" : type;
}
function replaceOptions(element, options, selected) {
  if (element.dataset.options !== options) {
    element.dataset.options = options;
    element.innerHTML = options;
    element.value = selected;
  }
}
$("server-robot-type").onchange = () => {
  $("conversion-upload").value = "";
  selectedJob = null;
  selectedCheck = null;
  detailSignature = null;
  $("job-detail-panel").hidden = true;
  $("notice").hidden = true;
  renderServer(serverUploads, serverJobs);
};
function chosenCollection() {
  return serverCollections.find((c) => c.id === $("conversion-upload").value && rowRobotType(c) === $("server-robot-type").value);
}
function updateConversionSelection() {
  const type = $("server-robot-type").value, c = chosenCollection();
  if (activeCollection !== (c?.id || null)) {
    activeCollection = c?.id || null;
    selectedEpisodes = new Set((c?.uploads || []).filter((u) => u.state === "COMMITTED").map((u) => u.id));
    $("conversion-instruction").value = "";
  }
  const ready = (c?.uploads || []).filter((u) => u.state === "COMMITTED");
  selectedEpisodes = new Set([...selectedEpisodes].filter((id) => ready.some((u) => u.id === id)));
  $("server-robot-type").disabled = busy;
  $("conversion-upload").disabled = busy || !type;
  $("conversion-source").innerHTML = c
    ? `<strong>${esc(c.dataset_name)}</strong><br>${c.ready_count} / ${c.episode_count} 个 episode 已接收 · ${bytes(c.total_bytes)}<br><span class="path-hint">数据集 ${esc(c.id)} · ${esc(collectionLocation(c))}</span>`
    : "请选择原始数据集；同一任务的多次采集将合并转换。";
  $("episode-picker").hidden = !c;
  const selected = ready.filter((u) => selectedEpisodes.has(u.id));
  const rows = (c?.uploads || []).map((u, index) => `<tr><td><input aria-label="选择采集 ${esc(u.id)}" data-episode="${esc(u.id)}" type="checkbox" ${selectedEpisodes.has(u.id) ? "checked" : ""} ${u.state !== "COMMITTED" || busy ? "disabled" : ""} /></td><td><strong>${index + 1} · ${esc(u.id.slice(0, 12))}</strong><span class="sub">${esc(u.robot_id)} · ${new Date(u.created_at * 1000).toLocaleString("zh-CN")}</span>${u.conversion_blockers?.length ? '<span class="sub job-error">转换配置待核实</span>' : ""}</td><td>${bytes(u.total_bytes)}<span class="sub">${u.file_count} 个文件</span></td><td>${badge(u.state)}</td></tr>`).join("");
  if ($("episode-list").dataset.content !== rows) {
    const focused = document.activeElement?.dataset.episode;
    $("episode-list").innerHTML = rows;
    $("episode-list").dataset.content = rows;
    if (focused) [...$("episode-list").querySelectorAll("[data-episode]")].find((el) => el.dataset.episode === focused)?.focus();
  }
  $("episode-all").checked = ready.length > 0 && selected.length === ready.length;
  $("episode-all").indeterminate = selected.length > 0 && selected.length < ready.length;
  $("episode-all").disabled = busy || !ready.length;
  $("episode-selection-count").textContent = `已选 ${selected.length} / ${ready.length} 段可转换采集`;
  const problems = [...new Set(selected.flatMap((u) => (u.conversion_blockers || []).map((b) => b.message)))];
  if (config.processing_mode === "real" && !config.letools_available) problems.push("服务器尚未配置可执行的 letools。");
  $("conversion-warning").hidden = !problems.length;
  $("conversion-warning").innerHTML = problems.length ? `<strong>转换前需要完成以下配置：</strong><ul>${problems.map((message) => `<li>${esc(message)}</li>`).join("")}</ul>` : "";
  const instruction = $("conversion-instruction").value.trim();
  $("conversion-submit").disabled = busy || !c || !selected.length || selected.length > 1000 || !instruction || !$("conversion-format").value || problems.length > 0;
  $("conversion-submit").textContent = config.processing_mode === "demo" ? "提交批量演示" : `批量转换 ${selected.length} 个 episodes`;
  $("conversion-help").textContent = problems.length ? "所选采集的配置检查未通过。" : !instruction ? "请填写训练 instruction。" : "本次选择保存为固定快照；后续上传不会改变正在执行的任务。";
}
$("import-form").onsubmit = (event) => {
  event.preventDefault();
  action(async () => {
    $("import-submit").disabled = true;
    try {
      const row = await api("/api/imports", "POST", {
        path: $("import-path").value.trim(),
        robot_type: $("import-robot-type").value.trim() || null,
      });
      $("server-robot-type").value = row.robot_type;
      $("import-path").value = "";
      $("import-robot-type").value = "";
      await refresh();
      if (row.kind === "raw") {
        setServerTab("convert");
        notice(`已导入原始数据集「${row.dataset_name}」：${row.file_count} 个文件，${bytes(row.total_bytes)}。请选择该数据集并提交批量转换。`);
      } else {
        setServerTab("results");
        notice(`已导入 LeRobot ${row.target_format} 数据集「${row.dataset_name}」：${row.episode_count} 个 episodes。现在可以直接预览或运行 Doctor。`);
      }
    } finally {
      $("import-submit").disabled = !(config.import_roots || []).length;
    }
  });
};
$("conversion-upload").onchange = updateConversionSelection;
$("conversion-format").onchange = updateConversionSelection;
$("conversion-instruction").oninput = updateConversionSelection;
$("episode-all").onchange = () => {
  selectedEpisodes = new Set($("episode-all").checked ? chosenCollection().uploads.filter((u) => u.state === "COMMITTED").map((u) => u.id) : []);
  updateConversionSelection();
};
$("episode-list").onchange = (e) => {
  const id = e.target.dataset.episode;
  if (id) { if (e.target.checked) selectedEpisodes.add(id); else selectedEpisodes.delete(id); updateConversionSelection(); }
};
$("conversion-form").onsubmit = (event) => {
  event.preventDefault();
  action(async () => {
    $("conversion-submit").disabled = true;
    const row = await api(`/api/collections/${$("conversion-upload").value}/process`, "POST", {
      target_format: $("conversion-format").value, run_doctor: $("conversion-doctor").checked,
      instruction: $("conversion-instruction").value.trim(), upload_ids: [...selectedEpisodes],
    });
    notice(`数据集 ${row.dataset_name} · ${row.source_count} 个 episodes · ${row.target_format} · ${names[row.state] || row.state}。`);
  });
};
function availableRobotTypes(runtimeTypes, records) {
  return [...new Set([...runtimeTypes, ...records.map(rowRobotType)])].sort();
}
function renderServer(uploads, jobs) {
  const runtimeTypes = (config.runtimes || []).map((r) => r.robot_type).filter(Boolean);
  const types = availableRobotTypes(runtimeTypes, [...uploads, ...jobs]);
  const oldType = $("server-robot-type").value;
  const type = types.includes(oldType) ? oldType : "";
  if (oldType && !type) {
    selectedJob = null;
    detailSignature = null;
    $("job-detail-panel").hidden = true;
  }
  replaceOptions($("server-robot-type"), '<option value="">请选择机器人类型</option>' + types.map((t) => `<option value="${esc(t)}">${esc(robotTypeLabel(t))}</option>`).join(""), type);
  const robotTypes = [...new Set([config.profile?.robot_type, ...runtimeTypes, ...types].filter(Boolean))];
  replaceOptions($("import-robot-types"), robotTypes.map((t) => `<option value="${esc(t)}">${esc(robotTypeLabel(t))}</option>`).join(""), $("import-robot-type").value);
  $("robot-scope-hint").textContent = type ? `当前范围：${robotTypeLabel(type)}。下方数据、任务、结果仅显示此类型；同类型多台设备通过设备 ID 区分。` : "选择后，再选择该类型下的数据集。原始数据、转换任务和预览结果会一起筛选。";
  uploads = uploads.filter((u) => rowRobotType(u) === type);
  jobs = jobs.filter((j) => rowRobotType(j) === type);
  $("metric-uploads").textContent = uploads.filter((x) => x.state === "COMMITTED").length;
  $("metric-jobs").textContent = jobs.length;
  $("nav-upload-count").textContent = uploads.length;
  $("nav-job-count").textContent = jobs.length;
  $("nav-result-count").textContent = jobs.filter((j) => j.dataset_available).length;
  $("metric-completed").textContent = jobs.filter((x) => x.dataset_available).length;
  const collections = serverCollections.filter((c) => rowRobotType(c) === type);
  $("nav-upload-count").textContent = collections.length;
  const selected = $("conversion-upload").value;
  const options = '<option value="">请选择数据集</option>' + collections.map((c) => `<option value="${esc(c.id)}">${c.capture_mode === "mock" ? "[模拟] " : ""}${esc(c.dataset_name)} · ${c.ready_count}/${c.episode_count} episodes · ${esc(c.target)}/${esc(c.prefix)} · ${esc(c.id.slice(0, 6))}</option>`).join("");
  replaceOptions($("conversion-upload"), options, collections.some((c) => c.id === selected) ? selected : "");
  updateConversionSelection();
  $("upload-list").innerHTML = collections.length ? collections.map((c) =>
    `<tr><td><strong class="task-name">${esc(c.dataset_name)}</strong><span class="sub">${esc(c.id.slice(0, 12))} · ${esc(collectionLocation(c))}</span></td><td>${esc([...new Set(c.uploads.map((u) => u.robot_id))].join(", "))} ${c.capture_mode === "mock" ? badge("MOCK") : c.target === "imported" ? badge("IMPORTED") : ""}</td><td>${bytes(c.total_bytes)}<span class="sub">${c.episode_count} 个 episodes</span></td><td>${c.ready_count} / ${c.episode_count}</td><td><button class="secondary" data-process="${esc(c.id)}">查看 / 批量转换</button></td></tr>`
  ).join("") : '<tr><td colspan="5" class="empty">请选择机器人类型；该类型的数据集将在此显示。</td></tr>';
  $("job-list").innerHTML = jobs.length ? jobs.map((j) =>
    `<tr><td><strong class="task-name">${esc(j.dataset_name || j.instruction || j.id.slice(0, 12))}</strong><span class="sub">${esc(j.id.slice(0, 12))} · ${j.source_count || 1} 个 episodes</span></td><td>LeRobot ${esc(j.target_format)}<span class="sub">${j.run_doctor === false ? "仅转换" : "转换 + Doctor"}</span></td><td>${esc(j.state === "CONVERTED" ? "转换完成（独立质检见报告）" : j.stage)}${j.error ? `<span class="sub job-error">${esc(j.error)}</span>` : ""}</td><td>${badge(j.state)} ${sourceBadge(j)}</td><td><button class="secondary" data-detail="${esc(j.id)}">详情与结果</button></td></tr>`
  ).join("") : '<tr><td colspan="5" class="empty">请选择机器人类型，查看该类型的转换任务。</td></tr>';
  const available = jobs.filter((j) => j.dataset_available);
  $("result-list").innerHTML = available.length ? available.map((j) =>
    `<tr><td><strong class="task-name">${esc(j.dataset_name || j.instruction || j.id.slice(0, 12))}</strong><span class="sub">${esc(j.id.slice(0, 12))} · ${j.source_count || j.episode_count || 1} 个 episodes</span><span class="sub">${esc(j.instruction)}</span></td><td>LeRobot ${esc(j.target_format)}</td><td>${badge(j.state)} ${sourceBadge(j)}</td><td>${datasetLocation(j)}</td><td><div class="action-row"><button class="primary" data-viewer="${esc(j.id)}">预览数据</button><button class="secondary" data-doctor="${esc(j.id)}">运行质检</button><button class="secondary" data-report-page="${esc(j.id)}">查看报告</button></div></td></tr>`
  ).join("") : '<tr><td colspan="5" class="empty">请选择机器人类型，查看该类型已转换的数据集。受阻任务的原因可在“数据转换”查看。</td></tr>';
}
function datasetLocation(job) {
  if (!job.dataset_available) return '<span class="small muted">尚无可用转换结果</span>';
  return `<div class="dataset-location"><span class="small muted">服务器文件系统路径</span><code>${esc(job.dataset_path)}</code><button type="button" class="secondary" data-copy-path="${esc(job.dataset_path)}">复制路径</button></div>`;
}
function doctorReport(report, gate) {
  if (!report) return '<p class="small muted">尚无 Doctor 报告。完成转换后可运行质检。</p>';
  return `<div class="report-summary">${badge(report.overall_severity)}<span>${esc(report.total_episodes)} 个 episode · ${esc(report.total_frames)} 帧</span></div>
    <div class="table-scroll"><table class="doctor-table"><thead><tr><th>检查项</th><th>结论</th><th>说明</th></tr></thead><tbody>${(report.checks || []).map((c) =>
      `<tr><td>${esc(c.name)}</td><td>${badge(c.severity)}</td><td>${(c.messages || []).map((m) => `<div>${esc(m.message)}</div>`).join("") || "—"}</td></tr>`
    ).join("")}</tbody></table></div>
    ${gate?.skipped?.length ? `<div class="warning small">未覆盖项：${esc(gate.skipped.map((s) => s.check + "：" + s.reasons.join("；")).join("；"))}</div>` : ""}
    <details class="report-json"><summary>原始 Doctor 报告</summary><pre>${esc(JSON.stringify(report, null, 2))}</pre></details>`;
}
async function showJob() {
  const id = selectedJob;
  if (!id) return;
  const [j, checks] = await Promise.all([api("/api/jobs/" + id), api(`/api/jobs/${id}/checks`)]);
  if (selectedJob !== id) return;
  $("job-detail-panel").hidden = serverTab !== "results";
  const signature = JSON.stringify([j, checks, selectedCheck]);
  if (signature === detailSignature) return;
  detailSignature = signature;
  $("job-detail-title").textContent = "任务 " + j.id.slice(0, 12) + " · LeRobot " + j.target_format;
  const latest = selectedCheck === "automatic" ? null : checks.find((c) => c.id === selectedCheck) || checks[0];
  const report = latest ? latest.doctor_report : j.doctor_report;
  const gate = latest ? latest.quality_gate : j.quality_gate;
  $("job-detail").innerHTML = `
    <p class="small"><strong>${esc(j.dataset_name || "历史数据集")}</strong> · ${j.source_count || j.episode_count || 1} 个 episodes</p>
    <p class="small">Instruction：${esc(j.instruction || "—")}</p>
    ${badge(j.state)} ${sourceBadge(j)} <span class="small muted">${esc(j.state === "CONVERTED" ? "转换完成（独立质检见报告）" : j.stage)}</span>
    ${j.error && !j.blockers?.length ? `<p class="job-error">${esc(j.error)}</p>` : ""}
    ${j.state === "BLOCKED" ? `<div class="warning preflight-detail"><strong>转换尚未启动：此任务使用的机器人配置尚未完成核实</strong><ul>${(j.blockers || []).map((b) => `<li><code>${esc(b.field)}</code>：${esc(b.message)}</li>`).join("")}</ul><p>请核实关节顺序、单位、动作来源和时钟，更新服务器 Profile 后重新提交转换。旧任务保留提交时的配置与阻断记录。</p></div>` : ""}
    ${datasetLocation(j)}
    ${j.dataset_available ? "" : `<p class="small muted">${esc(j.dataset_unavailable_reason)}</p>`}
    ${j.work_path ? `<p class="path-hint">任务工作目录：${esc(j.work_path)}</p>` : ""}
    <div class="action-row">${j.dataset_available ? `<button class="primary" data-viewer="${esc(j.id)}">打开数据预览</button><button class="secondary" data-doctor="${esc(j.id)}">运行 / 重新运行质检</button>` : ""}<button class="secondary" data-report-page="${esc(j.id)}">打开独立报告页</button><button class="secondary" data-log="convert">转换日志</button><button class="secondary" data-log="validate">验证日志</button><button class="secondary" data-log="doctor">自动质检日志</button></div>
    <h3 class="section-label">LeRobot Doctor 质量报告</h3>
    <p class="small muted">Doctor 报告只用于展示数据质量，不会修改或删除已转换的数据集。模拟数据始终保留模拟标识。</p>
    <div class="action-row"><button class="secondary" data-report="automatic">转换时的报告</button>${checks.map((c) => `<button class="secondary" data-report="${esc(c.id)}">${esc(new Date(c.created_at * 1000).toLocaleTimeString("zh-CN"))} · ${esc(names[c.state] || c.state)}${c.severity ? " · " + esc(c.severity) : ""}</button>`).join("")}</div>
    ${latest ? `<p class="small">${badge(latest.state)} ${esc(latest.stage)}${latest.error ? `<span class="job-error"> ${esc(latest.error)}</span>` : ""}</p><div class="action-row"><button class="secondary" data-log="doctor" data-check-log="${esc(latest.id)}">本次质检日志</button><button class="secondary" data-log="validate" data-check-log="${esc(latest.id)}">本次验证日志</button></div>` : ""}
    ${j.processing_mode === "demo" ? '<p class="small muted">演示模式不生成 LeRobot 数据或 Doctor 报告。</p>' : j.state === "BLOCKED" ? '<p class="small muted">机器人配置检查未通过，Doctor 尚未运行；这不是质检失败。</p>' : doctorReport(report, gate)}
    <details class="report-json"><summary>时间对齐与转换检查</summary><pre>${esc(JSON.stringify({ alignment: j.alignment_report, robot: j.robot_report, quality_gate: j.quality_gate }, null, 2))}</pre></details>
    <pre id="log-output">${esc(logText)}</pre>`;
}
$("close-detail").onclick = () => {
  selectedJob = null;
  $("job-detail-panel").hidden = true;
};
function renderViewerStatus(v) {
  const previews = v.previews || [];
  const label = { READY: "运行中", STARTING: "启动中", FAILED: "已退出", UNAVAILABLE: "不可用", STOPPED: "未启动", INTERRUPTED: "已中断" }[v.state] || v.state;
  const cls = v.state === "READY" ? "" : ["FAILED", "UNAVAILABLE"].includes(v.state) ? "error" : "busy";
  const rows = previews
    .map((p) => {
      const job = serverJobs.find((j) => j.id === p.job_id);
      const name = job?.dataset_name || job?.instruction || p.job_id.slice(0, 12);
      return `<li><span>${esc(name)}</span> <a href="${esc(p.url)}" target="_blank" rel="noopener">打开 ↗</a> <button type="button" class="text-button" data-close-preview="${esc(p.job_id)}">关闭</button></li>`;
    })
    .join("");
  $("viewer-status").innerHTML =
    `<span class="badge ${cls}">${esc(label)}</span>` +
    (previews.length ? `<ul class="preview-list">${rows}</ul>` : '<span class="sub small muted">尚无打开的预览</span>') +
    (v.error ? `<p class="job-error">${esc(v.error)}</p>` : "");
}
async function poll() {
  if (!config) return;
  await refresh();
  if (config) timer = setTimeout(poll, config.role === "client" ? 10000 : 2000);
}
window.addEventListener("client-auth-expired", () => showLogin());
window.ClientUIUpdate = (() => {
  const key = 'arclient-ui-update-draft';
  const build = document.querySelector('meta[name="arclient-ui-build"]')?.content;
  let saved = null, candidate = null, checking = false, reloadBuild = null, lastInput = Date.now();
  try { saved = JSON.parse(sessionStorage.getItem(key) || 'null'); sessionStorage.removeItem(key); } catch {}
  function takeDraft(section) {
    if (!saved || saved.build !== build || Date.now() - saved.at > 300000 || saved.user !== $('session-user').textContent) return null;
    const value = saved[section]; delete saved[section]; return value;
  }
  function localIdle() {
    return config?.role === 'client' && !document.hidden && !uiWrites && !busy
      && !window.RobotControls?.isBusy() && !window.ClientInference?.isBusy()
      && !window.ClientRollout?.isBusy() && !document.querySelector('dialog[open]')
      && !document.activeElement?.matches('input,textarea,select,[contenteditable="true"]')
      && Date.now() - lastInput >= 15000;
  }
  function serverIdle(arm, inference, recordings, rollout, replay) {
    return arm && !arm.operation && !arm.mode?.switching
      && inference?.connected && !inference.activity_uncertain
      && !['preparing','arm_operation','inference_active','stage2_active','dagger_active','rlt_session_active','automatic_rlt'].some(name => inference[name])
      && Array.isArray(recordings) && !recordings.some(row => ['STARTING','RECORDING','STOPPING','RECOVERY_REQUIRED'].includes(row.state))
      && rollout && !rollout.current && replay && typeof replay.state === 'string'
      && !['PREPARING','RUNNING','STOPPING','RECOVERY_REQUIRED'].includes(replay.state);
  }
  function hint(text) {
    let label = $('client-update-state');
    if (!label) { label = document.createElement('span'); label.id = 'client-update-state'; label.className = 'small muted'; label.setAttribute('role','status'); $('session-user').after(label); }
    label.textContent = text;
  }
  function saveDraft(targetBuild = build) {
    if (config?.role !== 'client') return;
    const draft = {build:targetBuild, at:Date.now(), user:$('session-user').textContent,
      capture:Object.fromEntries(['dataset-name','collector-name','data-path'].map(id => [id,$(id).value])),
      inference:window.ClientInference?.getDraft(), rollout:window.ClientRollout?.getDraft()};
    sessionStorage.setItem(key, JSON.stringify(draft));
  }
  async function check() {
    if (checking || !build || config?.role !== 'client' || document.hidden) return;
    checking = true;
    const controller = new AbortController(), timeout = setTimeout(() => controller.abort(), 10000);
    try {
      const response = await fetch('/?ui-update=' + Date.now(), {cache:'no-store',signal:controller.signal});
      if (!response.ok) return;
      const html = new DOMParser().parseFromString(await response.text(), 'text/html');
      const next = html.querySelector('meta[name="arclient-ui-build"]')?.content;
      if (!next || next === build) {candidate = null; return;}
      hint('界面更新已准备 · 空闲时自动应用');
      if (candidate !== next) {candidate = next; return;}
      if (!localIdle()) return;
      const states = await Promise.all(['/api/arm/status','/api/inference/status','/api/capture-status','/api/inference/rollouts','/api/replay/status'].map(path => api(path)));
      if (!serverIdle(...states) || !localIdle()) return;
      try { saveDraft(next); reloadBuild = next; } catch {hint('界面更新等待保存当前输入'); return;}
      hint('正在应用界面更新…');
      location.reload();
    } catch { /* Retry on the next tick; never reload with unknown activity. */ }
    finally {clearTimeout(timeout); checking = false;}
  }
  for (const event of ['pointerdown','keydown','input']) document.addEventListener(event, () => {lastInput = Date.now();}, {passive:true});
  window.addEventListener('pagehide', () => {try {saveDraft(reloadBuild || build);} catch {}});
  window.addEventListener('online', () => void check());
  document.addEventListener('visibilitychange', () => {if (!document.hidden) void check();});
  setInterval(() => void check(), 30000);
  return {takeDraft};
})();
boot();
