"use strict";
window.ClientReplay = (() => {
  const $ = (id) => document.getElementById("cr-" + id);
  const running = (row) => ["PREPARING", "RUNNING", "STOPPING", "RECOVERY_REQUIRED"].includes(row?.state);
  let api, visible = false, timer, version = 0, choiceVersion = 0;
  let latest = null, selected = null, episodes = [], source = "captures", directory = "";
  let pending = false, locating = false, connected = false, requestId = null, requestedSpeed = null;
  let jointCharts = null, jointProfile = {}, jointTimer, jointController;
  const labels = {IDLE:"空闲", PREPARING:"准备数据", RUNNING:"回放中", STOPPING:"停止中", STOPPED:"已停止", COMPLETED:"全部帧已发送", FAILED:"回放失败", RECOVERY_REQUIRED:"上次回放中断"};
  const replayModeReady = () => !latest?.control_mode || (latest.control_mode.mode === "replay" && !latest.control_mode.switching && !latest.control_mode.error);
  function message(text = "") {$("message").hidden = !text; $("message").textContent = text;}
  function controls() {
    const locked = pending || locating || running(latest) || !!window.RobotControls?.isBusy();
    for (const id of ["source-captures", "source-files", "dataset", "root", "up", "path-input", "path-load"]) $(id).disabled = locked || !connected;
    $("refresh").disabled = pending;
    $("up").disabled ||= !directory;
    $("start").disabled = locked || !connected || !selected?.supported || !latest?.enabled || !replayModeReady();
    $("slow-start").disabled = $("start").disabled || !(latest?.provider?.speed_scales || [1]).includes(0.2);
    $("stop").disabled = pending || !connected || !running(latest);
  }
  function resetSelection() {
    choiceVersion++; selected = null; requestId = null; requestedSpeed = null;
    window.ReplayTrace?.setPlaybackSelection(null);
    $("selected").textContent = "选择左侧 Episode";
    $("details").textContent = latest?.provider?.input_description || "请选择当前机器人支持的轨迹文件。";
    controls();
  }
  function call(operation, method = "GET", body, query) {
    const suffix = query ? "?" + new URLSearchParams(query) : "";
    return api(`/api/replay/${operation}${suffix}`, method, body);
  }
  function render(row) {
    latest = row; connected = true;
    if (visible) document.getElementById("mode-badge").textContent = row.simulated ? "REPLAY · 模拟回放" : "REPLAY · 真机回放";
    $("connection").textContent = row.simulated ? "已连接 · 本地模拟" : "客户端已连接";
    $("simulation").hidden = !row.simulated;
    $("provider").textContent = row.provider ? `${row.robot_type} · ${row.provider.label}` : row.unavailable_reason;
    if (!selected) $("details").textContent = row.provider?.input_description || row.unavailable_reason;
    $("start").textContent = row.simulated ? "开始模拟回放" : "开始真机回放";
    $("slow-start").textContent = row.simulated ? "慢速模拟回放（20%）" : "慢速回放（20%）";
    $("speed").textContent = (row.request_id ? (running(row) ? "本次" : "上次") + "回放速度：" : "默认回放速度：") + ((row.speed_scale ?? 1) === 0.2 ? "20% · 慢速" : "100% · 正常");
    $("mode-note").textContent = !row.enabled
      ? "当前尚未启用回放执行，可加载并检查轨迹文件。"
      : !replayModeReady()
        ? "请通过顶部公共控制栏切换到数据回放模式，再开始真机回放。"
        : row.simulated
        ? "本机模拟执行，不加载 ROS 或发送机器人运动指令。"
        : "由当前机器人执行。停止按钮结束本次回放进程。";
    $("state").textContent = row.simulated && row.state === "COMPLETED" ? "模拟完成"
      : row.simulated && row.state === "RUNNING" ? "模拟回放中" : labels[row.state] || row.state;
    $("progress").max = row.frames || 1; $("progress").value = row.frame || 0;
    $("counter").textContent = `${row.frame || 0} / ${row.frames || 0} 帧`;
    $("log").textContent = (row.log || []).join("\n");
    if (running(row) || (!selected && row.path)) $("selected").textContent = row.path;
    if (row.error) message(row.error);
    controls();
  }
  function showSelection(info, root, path, button) {
    selected = {...info, root, path};
    window.ReplayTrace?.setPlaybackSelection({...selected});
    $("selected").textContent = info.path;
    $("details").textContent = info.supported ? `${info.frames} 帧${info.fps ? ` · ${info.fps} Hz` : ""} · ${info.description}` : info.error;
    document.querySelectorAll(".client-replay-entry.selected").forEach((entry) => entry.classList.remove("selected"));
    button?.classList.add("selected"); controls();
  }
  async function select(root, path, button) {
    if (pending || locating || running(latest)) return;
    resetSelection(); message();
    const rev = version, choice = choiceVersion;
    try {
      const info = await call("inspect", "GET", undefined, {root, path});
      if (rev !== version || choice !== choiceVersion || running(latest)) return;
      showSelection(info, root, path, button);
    } catch (error) {if (rev === version && choice === choiceVersion) message(error.message);}
  }
  function renderEpisodes() {
    $("episodes").replaceChildren();
    const rows = episodes.filter((row) => row.collection_id === $("dataset").value);
    for (const row of rows) {
      const button = document.createElement("button");
      button.type = "button"; button.className = "client-replay-entry";
      button.dataset.captureId = row.id;
      button.textContent = `Episode ${row.id.slice(0,8)}${row.available ? "" : " · 文件不存在"}`;
      const date = document.createElement("small"); date.textContent = new Date(row.created_at * 1000).toLocaleString("zh-CN");
      button.append(date); button.disabled = !row.available;
      button.onclick = () => select(row.root, row.path, button);
      $("episodes").append(button);
    }
    if (!rows.length) $("episodes").textContent = "这台机器人暂无已保留的采集。也可切换到机器人本地文件。";
  }
  function showSource(value) {
    source = value;
    $("capture-source").hidden = value !== "captures";
    $("file-source").hidden = value !== "files";
    $("source-captures").classList.toggle("active", value === "captures");
    $("source-files").classList.toggle("active", value === "files");
  }
  function renderFiles(value, root, dir) {
    $("directory").textContent = dir || "/"; $("files").replaceChildren();
    for (const entry of value.entries) {
      const button = document.createElement("button");
      button.type = "button"; button.className = "client-replay-entry";
      button.textContent = `${entry.directory ? "▸" : "▷"} ${entry.name}`;
      button.onclick = () => {
        if (pending || locating || running(latest)) return;
        if (entry.directory) {resetSelection(); directory = entry.path; void browse();}
        else void select(root, entry.path, button);
      };
      $("files").append(button);
    }
    if (!value.entries.length) $("files").textContent = "此目录没有当前适配器支持的轨迹文件或子目录。";
    if (value.truncated) message("仅显示前 500 项，请选择更具体的数据目录。");
    controls();
  }
  async function browse() {
    const root = $("root").value, rev = version, dir = directory;
    if (!root) {$("files").textContent = "客户端尚未配置数据目录。"; return;}
    try {
      const value = await call("files", "GET", undefined, {root, directory: dir});
      if (rev !== version || dir !== directory || root !== $("root").value) return;
      renderFiles(value, root, dir);
    } catch (error) {if (rev === version) message(error.message);}
  }
  function resolvePath(value) {
    const input = value.trim();
    if (!input) throw new Error("请输入回放文件或目录路径。");
    const parts = input.split("/");
    if (parts.includes("..") || input.includes("\0")) throw new Error("请输入不含 .. 的文件或目录路径。");
    const normalized = (input.startsWith("/") ? "/" : "") + parts.filter((part) => part && part !== ".").join("/");
    const roots = latest?.roots || [];
    if (!input.startsWith("/")) {
      const root = roots.find((item) => item.id === $("root").value);
      if (!root) throw new Error("请先选择机器人数据目录。");
      return {root: root.id, path: normalized};
    }
    const matches = roots.map((root) => ({...root, base: root.path.replace(/\/+$/, "")}))
      .filter((root) => normalized === root.base || normalized.startsWith(root.base + "/"))
      .sort((a, b) => b.base.length - a.base.length);
    if (!matches.length) throw new Error(`路径不在当前可回放目录内：${roots.map((root) => root.path).join("、") || "尚未配置数据目录"}`);
    return {root: matches[0].id, path: normalized.slice(matches[0].base.length).replace(/^\//, "")};
  }
  async function loadPath() {
    if (pending || locating || running(latest) || !connected) return;
    resetSelection(); message();
    const rev = version, choice = choiceVersion;
    locating = true; controls();
    try {
      const target = resolvePath($("path-input").value);
      let files, info;
      try {
        files = await call("files", "GET", undefined, {root: target.root, directory: target.path});
      } catch (error) {
        if (rev !== version || choice !== choiceVersion) return;
        const extensions = latest?.provider?.file_extensions || [];
        if (!extensions.some((ext) => target.path.toLowerCase().endsWith(ext.toLowerCase()))) throw error;
        info = await call("inspect", "GET", undefined, target);
      }
      if (rev !== version || choice !== choiceVersion || running(latest)) return;
      showSource("files"); $("root").value = target.root;
      if (files) {
        directory = target.path; renderFiles(files, target.root, directory);
      } else {
        directory = target.path.split("/").slice(0, -1).join("/");
        renderFiles({entries: [{name: target.path.split("/").pop(), path: target.path, directory: false}]}, target.root, directory);
        showSelection(info, target.root, target.path, $("files").firstElementChild);
      }
    } catch (error) {if (rev === version && choice === choiceVersion) message(error.message);}
    finally {locating = false; controls();}
  }
  async function pollJoints(rev) {
    if (!visible || rev !== version) return;
    const controller = new AbortController();
    jointController = controller;
    const timeout = setTimeout(() => controller.abort(), 9500);
    try {
      if (!document.hidden) {
        const response = await fetch("/api/joints", {signal: controller.signal, cache: "no-store"});
        if (!response.ok) throw new Error("暂未收到关节反馈");
        const row = await response.json();
        if (visible && rev === version) jointCharts.update(row);
      }
    } catch {
      if (visible && rev === version) jointCharts.update({positions: [], timestamp: Date.now() / 1000});
    } finally {
      clearTimeout(timeout);
      if (jointController === controller) jointController = null;
      if (visible && rev === version) jointTimer = setTimeout(() => pollJoints(rev), 200);
    }
  }
  async function loadData() {
    clearTimeout(timer); clearTimeout(jointTimer); jointController?.abort();
    const rev = ++version;
    latest = null; connected = false;
    episodes = []; directory = ""; resetSelection(); message();
    $("dataset").replaceChildren(); $("root").replaceChildren(); $("episodes").replaceChildren(); $("files").replaceChildren();
    $("progress").value = 0; $("counter").textContent = "0 / 0 帧"; $("log").textContent = "";
    $("state").textContent = "空闲"; $("simulation").hidden = true;
    $("connection").textContent = "读取本机状态…";
    try {
      const [row, captures] = await Promise.all([call("status"), call("captures")]);
      if (rev !== version) return;
      render(row); episodes = captures;
      window.ReplayTrace?.setReferenceChoices(episodes);
      const groups = new Map(episodes.map((episode) => [episode.collection_id, episode.dataset_name]));
      for (const [id, name] of groups) $("dataset").add(new Option(name, id));
      for (const root of row.roots) $("root").add(new Option(`${root.id} · ${root.path}`, root.id));
      renderEpisodes();
      const captureId = new URLSearchParams(location.hash.split("?")[1] || "").get("capture");
      const chosen = episodes.find((episode) => episode.id === captureId);
      if (chosen) {
        showSource("captures"); $("dataset").value = chosen.collection_id; renderEpisodes();
        const button = Array.from($("episodes").children).find((entry) => entry.dataset.captureId === chosen.id);
        await select(chosen.root, chosen.path, button);
      } else if (captureId) message("这条采集记录尚未保留或本地文件不可用。");
      if (source === "files") await browse();
      if (!row.enabled) message(row.unavailable_reason || "当前机器人尚未启用回放，可查看数据，但暂不能执行。");
    } catch (error) {
      if (rev === version) {$("connection").textContent = "客户端不可达"; message(error.message); controls();}
    } finally {if (rev === version && visible) {timer = setTimeout(poll, 1000); void pollJoints(rev);}}
  }
  async function poll() {
    if (!visible) return;
    const rev = version;
    try {
      const row = await call("status");
      if (rev === version) render(row);
    } catch (error) {
      if (rev === version) {connected = false; $("connection").textContent = "连接中断"; message(error.message); controls();}
    } finally {if (rev === version && visible) timer = setTimeout(poll, 1000);}
  }
  async function activate(fetchApi, robotId, profile = {}) {
    api = fetchApi;
    visible = true; jointProfile = profile;
    jointCharts ||= window.JointCharts.create("cr", () => jointProfile);
    jointCharts.reset();
    $("robot").textContent = robotId;
    await loadData();
  }
  function deactivate() {
    visible = false; version++; clearTimeout(timer); clearTimeout(jointTimer);
    jointController?.abort(); jointCharts?.disconnect();
  }
  $("refresh").onclick = () => void loadData();
  $("path-form").onsubmit = (event) => {event.preventDefault(); void loadPath();};
  $("dataset").onchange = () => {resetSelection(); renderEpisodes();};
  $("source-captures").onclick = () => {resetSelection(); showSource("captures");};
  $("source-files").onclick = () => {resetSelection(); showSource("files"); void browse();};
  $("root").onchange = () => {resetSelection(); directory = ""; void browse();};
  $("up").onclick = () => {resetSelection(); directory = directory.split("/").slice(0,-1).join("/"); void browse();};
  async function startReplay(speedScale = 1) {
    if (!selected?.supported || pending || locating || running(latest) || !connected || !latest?.enabled || !replayModeReady()) return;
    if (!(latest?.provider?.speed_scales || [1]).includes(speedScale)) return;
    if (requestId && requestedSpeed !== speedScale) {
      message("上次启动结果尚未确认，请刷新回放状态后再选择另一速度。"); return;
    }
    const speedLabel = speedScale === 0.2 ? "20% 慢速（约 5 倍时长）" : "正常速度";
    if (!latest.simulated && !confirm(`在 ${$("robot").textContent} 上以${speedLabel}回放 ${selected.path}？机械臂将执行这条轨迹。`)) return;
    const rev = version;
    pending = true; controls(); message();
    requestId ||= Array.from(crypto.getRandomValues(new Uint8Array(16)), (b) => b.toString(16).padStart(2,"0")).join("");
    requestedSpeed = speedScale;
    try {
      const row = await call("start", "POST", {root:selected.root, path:selected.path, request_id:requestId, speed_scale:speedScale});
      if (rev === version) {render(row); requestId = null; requestedSpeed = null;}
    } catch (error) {if (rev === version) message(error.message);}
    finally {pending = false; controls();}
  }
  $("start").onclick = () => startReplay(1);
  $("slow-start").onclick = () => startReplay(0.2);
  $("stop").onclick = async () => {
    const rev = version;
    pending = true; controls(); message();
    try {const row = await call("stop", "POST", {}); if (rev === version) render(row);}
    catch (error) {if (rev === version) message(error.message);}
    finally {pending = false; controls();}
  };
  window.addEventListener("robot-controls-changed", controls);
  return {activate, deactivate};
})();
