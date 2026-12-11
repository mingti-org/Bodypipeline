"use strict";
// Shared measured-joint charts used by inference and replay, with separate histories.
window.JointCharts = (() => {
  function create(prefix, getProfile, onStatus) {
    const $ = id => document.getElementById(prefix + "-" + id);
    const valid = value => typeof value === "number" && Number.isFinite(value);
    const maxSamples = 320, windowSeconds = 60;
    let samples = [], charts = [], resizeObserver, chartLayout = "", jointCount = 0, lastSample = null;
    function jointLayout(row = {}) {
      const profile = getProfile() || {};
      const names = row.names || profile.joint_names || [];
      const units = row.units || profile.joint_units || [];
      const groups = row.groups || profile.joint_groups || [
        {label: "关节反馈", indices: names.map((_, index) => index)},
      ];
      return {names, units, groups};
    }
    function createCharts(layout = jointLayout()) {
      $("joint-groups").replaceChildren(); charts = [];
      const {names, units, groups} = layout;
      jointCount = names.length;
      chartLayout = JSON.stringify(layout);
      for (const [groupIndex, spec] of groups.entries()) {
        const group = document.createElement("div"); group.className = "inference-arm-group";
        const title = document.createElement("h3"); title.textContent = spec.label;
        const grid = document.createElement("div"); grid.className = "inference-joint-grid";
        for (const [joint, index] of spec.indices.entries()) {
          const tile = document.createElement("div"); tile.className = "inference-joint-tile";
          const label = document.createElement("div"); label.className = "inference-joint-label";
          const name = document.createElement("strong"); name.textContent = spec.labels?.[joint] || names[index] || `J${index + 1}`;
          const unit = document.createElement("span"); unit.textContent = units[index] || "rad";
          label.append(name, unit);
          const value = document.createElement("output"); value.className = "inference-joint-value"; value.textContent = "—";
          const canvas = document.createElement("canvas");
          canvas.setAttribute("role", "img");
          canvas.setAttribute("aria-label", `${spec.label} ${name.textContent} 实时曲线`);
          tile.title = names[index] || name.textContent;
          tile.append(label, value, canvas); grid.append(tile);
          charts.push({canvas, value, index, color: ["#4268d4", "#238b83", "#9965b5"][groupIndex % 3]});
        }
        group.append(title, grid); $("joint-groups").append(group);
      }
      resizeObserver?.disconnect();
      if (typeof ResizeObserver !== "undefined") {
        resizeObserver = new ResizeObserver(() => drawCharts());
        resizeObserver.observe($("joint-groups"));
      }
      drawCharts();
    }
    function drawCharts() {
      const now = Date.now() / 1000, start = now - windowSeconds;
      for (const chart of charts) {
        const canvas = chart.canvas, w = Math.max(90, canvas.clientWidth || 140), h = 100;
        const dpr = Math.min(window.devicePixelRatio || 1, 2);
        if (canvas.width !== Math.round(w * dpr) || canvas.height !== Math.round(h * dpr)) {
          canvas.width = Math.round(w * dpr); canvas.height = Math.round(h * dpr);
        }
        const ctx = canvas.getContext("2d");
        if (!ctx) continue;
        ctx.setTransform(dpr, 0, 0, dpr, 0, 0); ctx.clearRect(0, 0, w, h);
        const left = 29, right = w - 5, top = 10, bottom = h - 19;
        const data = samples.filter((sample) => sample.time >= start);
        const values = data.map((sample) => sample.positions[chart.index]).filter(valid);
        let min = values.length ? Math.min(...values) : -0.5, max = values.length ? Math.max(...values) : 0.5;
        const padding = Math.max(0.03, (max - min) * 0.15); min -= padding; max += padding;
        ctx.font = "9px sans-serif"; ctx.lineWidth = 1;
        for (let tick = 0; tick <= 2; tick++) {
          const y = top + (bottom - top) * tick / 2;
          ctx.strokeStyle = window.ClientAppearance?.chartGrid || "#e8edf4"; ctx.beginPath(); ctx.moveTo(left, y); ctx.lineTo(right, y); ctx.stroke();
          ctx.fillStyle = window.ClientAppearance?.chartLabel || "#929eae"; ctx.textAlign = "right"; ctx.fillText((max - (max - min) * tick / 2).toFixed(2), left - 4, y + 3);
        }
        ctx.textAlign = "left"; ctx.fillText("−60s", left, h - 4);
        ctx.textAlign = "right"; ctx.fillText("现在", right, h - 4);
        ctx.strokeStyle = chart.color; ctx.lineWidth = 1.6; ctx.beginPath();
        let drawing = false, previous = null;
        for (const sample of data) {
          const q = sample.positions[chart.index];
          if (!valid(q)) {drawing = false; previous = null; continue;}
          const x = left + (sample.time - start) / windowSeconds * (right - left);
          const y = bottom - (q - min) / (max - min) * (bottom - top);
          if (!drawing || (previous !== null && sample.time - previous > 1)) ctx.moveTo(x, y);
          else ctx.lineTo(x, y);
          drawing = true; previous = sample.time;
        }
        ctx.stroke();
      }
    }
    function showPositions(row) {
      const positions = Array.isArray(row.positions) ? row.positions : [];
      const layout = jointLayout(row);
      if (JSON.stringify(layout) !== chartLayout) createCharts(layout);
      for (const chart of charts) chart.value.textContent = valid(positions[chart.index]) ? positions[chart.index].toFixed(3) : "—";
      const count = positions.filter(valid).length;
      onStatus?.({row, count, jointCount});
      $("joint-status").textContent = row.simulated ? `模拟数据 · ${count} / ${jointCount} 路` : count ? `${count} / ${jointCount} 路在线 · 5 Hz 刷新` : "关节反馈离线";
      if (row.sample_id && row.sample_id === lastSample) {drawCharts(); return;}
      lastSample = row.sample_id || null;
      const time = valid(row.timestamp) ? row.timestamp : Date.now() / 1000;
      samples.push({time, positions: Array.from({length: jointCount}, (_, index) => valid(positions[index]) ? positions[index] : null)});
      samples = samples.filter((sample) => sample.time >= Date.now() / 1000 - windowSeconds).slice(-maxSamples);
      drawCharts();
    }
    function clear() {samples = []; lastSample = null; drawCharts();}
    function reset() {
      samples = []; lastSample = null;
      $("joint-status").textContent = "等待关节反馈";
      createCharts();
    }
    function disconnect() {resizeObserver?.disconnect();}
    $("chart-clear").onclick = clear;
    return {update: showPositions, reset, clear, disconnect};
  }
  return {create};
})();

window.ClientInference = (() => {
  const $ = (id) => document.getElementById("inf-" + id);
  const valid = (value) => typeof value === "number" && Number.isFinite(value);
  let visible = false, version = 0, api, config, latest = null, pending = false;
  let discardRetrySession = null;
  let statusRevision = 0, horizonDirty = false;
  let ratesDirty = false;
  let telemetryTimer, cameraTimer, statusTimer, episodeTimer, paused = false;
  let episodeRows = [], episodeFilter = "all", episodeBusy = false;
  let episodeDataset = '', pureDaggerPath = '';
  let daggerEnabled = false;
  let daggerRun = null;
  let activeBackend = null, selectionRevision = 0;
  const backendDrafts = new Map();
  let cameraViews = [];
  let checkpointFilled = false, promptFilled = false, datasetNameFilled = false;
  let trainingRun = null;
  let strategyClosing = false;
  let rltSource = 'continue', sourceOptions = [], sourceKey = '', sourceRevision = 0, sourceMessage = '';
  let sourceChosen = false;
  let measuredCriticDraft = false;
  let annotationKey = '', annotationDismissed = '';
  let stage2End = null;
  const stage2Key = row => JSON.stringify([row?.session_id, row?.rl_training?.run_id, row?.rl_training?.episode_id]);
  const stage2Ending = () => stage2End?.phase === 'waiting';
  const stoppedStage2 = training => !training?.running && (
    !!training?.execution_error || !!(training?.actor_guard_fallback && training?.phase === 'awaiting_label'));
  const stage2VlaRunning = training => training?.running && training?.source === 'vla';
  function reconcileStage2End(row) {
    // Missing/disconnected status is not an acknowledgement of completion.
    if (!row?.connected) return;
    if (stage2End && stage2End.key !== stage2Key(row)) stage2End = null;
    if (!stage2End || !row.rl_training?.run_id) return;
    const active = row.stage2_segment_active ?? row.rl_training.stage2_active;
    const switching = row.rl_training.phase_handoff_pending || row.rl_training.control_pending;
    const training = row.rl_training;
    if (stage2End.phase === 'waiting' && stoppedStage2(training)) {
      stage2End.phase = 'failed';
      stage2End.error = '本回合因执行异常停止，未切回 VLA。';
      return;
    }
    const resultConfirmed = !stage2End.outcome || training.stage2_outcome === stage2End.outcome;
    if (active === false && !switching && resultConfirmed
        && (!stage2End.outcome || !training.running || stage2VlaRunning(training))) {
      if (stage2End.phase !== 'done') stage2End.settled = performance.now();
      stage2End.phase = 'done';
    }
    else if (switching) {stage2End.phase = 'waiting'; stage2End.error = '';}
    else if (stage2Ending() && stage2End.submitted && performance.now() - stage2End.started > 30000) {
      stage2End.phase = 'failed';
      stage2End.error = '后台尚未确认 Stage 2 切换，请检查当前回合状态。';
    }
  }
  function stage2EndMessage() {
    if (!stage2End || stage2End.key !== stage2Key(latest)) return '';
    if (stage2End.phase === 'failed') return stage2End.error;
    if (stage2End.phase === 'done') return performance.now() - stage2End.settled > 5000 ? ''
      : stage2VlaRunning(latest?.rl_training) ? 'Stage 2 已结束，VLA 继续执行。' : 'Stage 2 已结束。';
    return !latest?.connected ? '连接中断，正在自动确认 Stage 2 退出状态，请勿重复点击。'
      : performance.now() - stage2End.started > 15000
        ? 'Stage 2 退出仍待后台确认，正在自动检查；无需重复点击。'
        : stage2End.outcome ? '正在提交 Stage 2 结果，等待动作边界确认。'
        : '正在结束 Stage 2，等待当前动作块完成；Training RTC 保持连续。';
  }
  const controllers = new Set();
  const jointCharts = window.JointCharts.create("inf", () => config?.profile, ({count, jointCount}) => {
    if (visible) document.getElementById("health-label").textContent = jointCount > 0 && count === jointCount ? "● 机器人观测在线" : count ? "○ 部分关节反馈离线" : "○ 等待机器人观测";
  });
  const escape = value => String(value ?? "").replace(/[&<>"']/g, character => ({"&":"&amp;","<":"&lt;",">":"&gt;",'"':"&quot;","'":"&#39;"}[character]));
  const bytes = value => {const size=Number(value)||0;return size>=1073741824?`${(size/1073741824).toFixed(1)} GB`:size>=1048576?`${(size/1048576).toFixed(1)} MB`:size>=1024?`${(size/1024).toFixed(0)} KB`:`${size} B`;};


  const replayWarmup = () => latest?.rlt_warmup?.schema === 'replay_chunks_critic_updates_v1'
    || latest?.rl_training?.training_contract?.schema === 'replay_chunks_critic_updates_v1';

  async function rltControl(action) {
    if (action.startsWith('actor_preview_')) return; // Historical preview status is read-only.
    if (pending || !latest?.session_id) return;
    if (action === 'stage2_end' && ($('stage2-end').disabled || stage2Ending())) return;
    const ending = action === 'stage2_end';
    const endRequest = ending ? {key:stage2Key(latest), phase:'waiting', started:performance.now(), submitted:false} : null;
    if (ending) stage2End = endRequest;
    const messages = {mark_intervention:'已标记本次 Stage 2 人工干预；策略继续执行，回合结束后校验实测轨迹入池。', episode_end: '正在结束当前 RLT Episode，停止后请选择 Stage 2 来源；确认后才会开始更新…', stage2_end: '正在结束 Stage 2，切回 VLA…'};
    pending = true; controls();
    if (ending) message(stage2EndMessage());
    try {
      const row = await command('/api/inference/rlt/control', 'POST', {action, session_id:latest.session_id, run_id:latest?.rl_training?.run_id || null, request_id:requestId()});
      if (endRequest) endRequest.submitted = true;
      renderStatus({...latest,...row});
      message(ending ? stage2EndMessage() : action === 'mark_intervention' ? messages[action] : row.message || messages[action] || '操作已确认。');
    } catch(error) {
      // command() reconciles lost responses first. Never resend a mutation automatically.
      if (endRequest && stage2End === endRequest) {
        endRequest.submitted = true;
        if (endRequest.phase !== 'done' && latest?.connected && !latest?.rl_training?.phase_handoff_pending && !latest?.rl_training?.control_pending) {
          endRequest.phase = 'failed'; endRequest.error = '结束 Stage 2 未完成：' + error.message;
        }
        message(stage2EndMessage(), endRequest.phase === 'failed');
      } else message(error.message,true);
    }
    finally {pending=false;controls();}
  }

  function pendingEpisode(row) {
    return row.state === "SAVED" && row.upload_state !== "ACKED" && !row.delete_requested && !row.deleted_at;
  }
  function renderEpisodes() {
    const batches = [...new Set(episodeRows.map(row => row.dataset_path).filter(Boolean))].sort().reverse();
    const markup = '<option value="">全部纯 DAgger 数据集</option>' + batches.map(path => `<option value="${escape(path)}">${escape(path)}</option>`).join('');
    if ($('episode-dataset').innerHTML !== markup) $('episode-dataset').innerHTML = markup;
    $('episode-dataset').value = episodeDataset;
    const scoped = episodeRows.filter(row => !episodeDataset || row.dataset_path === episodeDataset);
    $('episode-dataset-path').textContent = episodeDataset || (pureDaggerPath ? `当前保存目录：${pureDaggerPath}` : '选择数据集查看连续编号的采集记录。');
    $("episode-total").textContent = scoped.filter(row => row.state !== "DISCARDED").length;
    $("episode-saved").textContent = scoped.filter(row => (row.published_raw_path || row.import_state === "DONE") && row.state !== "DISCARDED").length;
    $("episode-pending").textContent = scoped.filter(pendingEpisode).length;
    $("episode-uploaded").textContent = scoped.filter(row => row.upload_state === "ACKED" && row.state !== "DISCARDED").length;
    const rows = scoped.filter(row => episodeFilter === "all" || (episodeFilter === "recording" && row.state === "RECORDING")
      || (episodeFilter === "pending" && pendingEpisode(row)) || (episodeFilter === "uploaded" && row.upload_state === "ACKED" && row.state !== "DISCARDED"));
    $("episode-summary").textContent = `${scoped.length} 个 Episodes · ${scoped.filter(row=>row.state==="RECORDING").length} 个录制中${episodeDataset ? '' : ` · ${batches.length} 个数据集`}`;
    $("episode-list").innerHTML = rows.length ? rows.map(row => {
      const discarded = row.state === "DISCARDED", recording = row.state === "RECORDING";
      const deleted = !!row.deleted_at || !!row.deleted;
      const deleting = !!row.delete_pending, deleteFailed = row.delete_state === "RETRY";
      const saved = row.import_state === "DONE", failed = row.import_state === "RETRY" || row.state === "ERROR";
      const localLabel = deleted ? "已删除" : deleting ? (row.delete_state === "WAITING_UPLOAD" ? "等待传输结束后删除" : "正在删除")
        : deleteFailed ? "删除失败 · 自动重试" : discarded ? "已丢弃" : recording ? "逐帧保存中" : row.state === "RECOVERY_REQUIRED" ? "原始帧已保留 · 需恢复"
        : failed ? (row.published_raw_path ? "转换失败 · raw 已保留" : "保存失败 · 原始帧已保留") : saved ? "HDF5 已保存" : row.published_raw_path ? "raw 已保存 · 正在转 HDF5" : "原始帧已保存 · 正在归档";
      const localClass = deleted || deleting ? "" : deleteFailed ? "error" : recording ? "live" : failed ? "error" : saved ? "done" : "";
      let uploadLabel = discarded ? "不上传" : recording ? "保存后自动上传" : row.published_raw_path ? "转换完成后自动上传" : "等待本地保存";
      let uploadClass = "", progress = "";
      if (!discarded && saved) {
        const names = {QUEUED:"等待上传",UPLOADING:"正在上传",ACKED:"已上传",RETRY:"上传失败 · 自动重试"};
        uploadLabel = names[row.upload_state] || "等待上传";
        uploadClass = row.upload_state === "ACKED" ? "done" : row.upload_state === "RETRY" ? "error" : "";
        if (["UPLOADING","RETRY"].includes(row.upload_state)) {
          const percentage = row.total_bytes ? Math.min(100,Math.max(0,Math.round((row.uploaded_bytes||0)/row.total_bytes*100))) : 0;
          progress = `<div class="dagger-upload-progress" role="progressbar" aria-label="上传进度" aria-valuemin="0" aria-valuemax="100" aria-valuenow="${percentage}"><span style="width:${percentage}%"></span></div><span class="sub">${percentage}% · ${bytes(row.uploaded_bytes)} / ${bytes(row.total_bytes)}</span>`;
        }
      }
      const timestamp = row.started_at ? new Date(row.started_at*1000).toLocaleString("zh-CN",{hour12:false}) : "—";
      const path = row.saved_path || row.source_path || "等待分配保存位置";
      const rawPath = row.published_raw_path && row.published_raw_path !== path && !deleted ? `<span class="sub">raw：${escape(row.published_raw_path)}</span>` : "";
      const remote = row.remote_path ? `<span class="sub">远端：${escape(row.remote_path)}</span>` : "";
      const error = row.delete_error || row.upload_error || row.conversion_error || row.import_error || row.error;
      const retry = !discarded && !row.delete_requested && (row.upload_state === "RETRY" || row.import_state === "RETRY" || row.state === "ERROR")
        ? `<button type="button" class="secondary" data-dagger-retry="${escape(row.id)}"${episodeBusy?" disabled":""}>${saved?"重试上传":"重试保存"}</button>` : "";
      const remove = deleted ? '<span class="muted small">已移入回收站</span>'
        : `<button type="button" class="danger" data-dagger-delete="${escape(row.id)}"${episodeBusy||deleting||recording?" disabled":""}${recording?' title="请先保留或丢弃当前纠偏"':""}>${deleting?"正在删除…":deleteFailed?"重试删除":"删除"}</button>`;
      if(deleted) {uploadLabel="已移入回收站";uploadClass="";progress="";}
      else if(row.delete_requested) {uploadLabel=row.delete_state==="WAITING_UPLOAD"?"传输结束后自动回收":"停止后续上传 · 正在回收";progress="";}
      const episodeNumber = row.published_path?.match(/\/episode([1-9][0-9]*)\.hdf5$/)?.[1] || row.published_raw_path?.match(/\/episode([1-9][0-9]*)\.raw$/)?.[1] || (recording ? null : row.episode_index);
      return `<tr${recording?' class="is-recording"':""}><td><strong>${episodeNumber ? `Episode ${String(episodeNumber).padStart(3,"0")}` : '录制中 · 待归档编号'}</strong><span class="sub dagger-episode-task">${escape(row.checkpoint_name||row.checkpoint?.split("/").pop()||row.task_name||"纠偏")}</span><span class="sub">${escape(timestamp)} · ${escape(row.session_id?.slice(-8)||"")}</span></td>
        <td><strong>${Number(row.duration_s||0).toFixed(1)} s</strong><span class="sub">${Number(row.saved_frames||row.frames||0)} 帧已落盘</span></td>
        <td><span class="dagger-state ${localClass}">${escape(localLabel)}</span></td><td><span class="dagger-state ${uploadClass}">${escape(uploadLabel)}</span>${progress}${error?`<span class="sub job-error">${escape(error)}</span>`:""}</td>
        <td class="dagger-episode-path"><span>${escape(path)}</span>${rawPath}${remote}</td><td><div class="dagger-episode-actions">${retry}${window.ClientVideo.button(row)}${deleted?"":`<button type="button" class="secondary" data-dagger-copy="${escape(path)}">复制路径</button>`}${remove}</div></td></tr>`;
    }).join("") : `<tr><td colspan="6" class="empty">${episodeRows.length?"当前筛选条件下没有 Episodes。":"尚无历史按段纠偏记录；整段 DAgger 数据请查看「Rollout 记录」。"}</td></tr>`;
  }
  window.addEventListener("video-download-changed", () => {
    if (visible) renderEpisodes();
  });
  async function pollEpisodes(rev) {
    if (!visible || rev !== version) return;
    if (window.InferenceTabs?.isSelected('dagger') === false) {
      episodeTimer = setTimeout(() => pollEpisodes(rev), 1000); return;
    }
    try {
      const data = await request("/api/inference/dagger/episodes");
      if (!visible || rev !== version) return;
      episodeRows = data.episodes || [];
      pureDaggerPath = data.dataset_path || '';
      $("episode-live").textContent = data.enabled ? "自动保存 · 自动上传" : "Episode 同步未启用";
      $("episode-live").className = "badge" + (data.error ? " warn" : "");
      $("episode-error").hidden = !data.error;
      $("episode-error").textContent = data.error ? "Episode 同步暂未更新，已保存数据保留：" + data.error : "";
      renderEpisodes();
      renderDaggerStatus();
    } catch (error) {
      if (visible && rev === version) {$("episode-error").hidden=false;$("episode-error").textContent=error.message;}
    } finally {if (visible && rev===version) episodeTimer=setTimeout(()=>pollEpisodes(rev),1000);}
  }
  function message(text, error = false) {
    $("message").textContent = text;
    $("message").className = "inference-message" + (error ? " error" : "");
    $("config-feedback").classList.toggle("is-error", error);
  }
  async function request(path, binary = false) {
    const controller = new AbortController(); controllers.add(controller);
    const timer = setTimeout(() => controller.abort(), binary ? 4500 : 9500);
    try {
      const response = await fetch(path, {signal: controller.signal, cache: "no-store"});
      if (response.status === 401) window.dispatchEvent(new Event('client-auth-expired'));
      if (!response.ok) throw Error(response.status === 401 ? "登录已失效，请重新登录。" : "暂未收到实时数据");
      return binary ? await response.blob() : await response.json();
    } finally {clearTimeout(timer); controllers.delete(controller);}
  }
  function executionHorizon() {
    const raw = $("execution-horizon").value.trim();
    const value = Number(raw), maximum = latest?.execution_horizon_max
      ? latest.execution_horizon_max - (latest?.inference_rtc?.enabled ? 1 : 0) : 1000;
    return /^\d+$/.test(raw) && Number.isSafeInteger(value) && value >= 1 && value <= maximum ? value : null;
  }
  function requireExecutionHorizon() {
    const value = executionHorizon();
    if (value === null) message(`请填写有效的执行步长（1～${latest?.execution_horizon_max || 1000} 的整数）。`, true);
    return value;
  }
  function currentWarmup() {
    return !!latest?.rlt_warmup && !!(latest.automatic_rlt || latest.rlt_session_active);
  }
  function rateValues() {return {model_hz:Number($('model-hz').value), publish_hz:Number($('publish-hz').value)};}
  function rateError() {
    const {model_hz:m,publish_hz:p}=rateValues();
    if (!Number.isFinite(m)||m<1||m>200) return 'model_hz 请填写 1～200 Hz';
    if (!Number.isFinite(p)||p<1||p>1000) return 'publish_hz 请填写 1～1000 Hz';
    return p<m ? 'publish_hz 必须大于或等于 model_hz' : '';
  }
  function ratePayload() {return latest?.control_rates_supported === true ? rateValues() : {};}
  function startBlockReason() {
    if (latest?.control_rates_supported === true && rateError()) return rateError();
    const row = latest, caps = row?.capabilities || {}, rtc = row?.inference_rtc || {}, training = row?.rl_training || {};
    if (pending) return '正在处理上一项操作…';
    if (window.RobotControls?.isBusy()) return '等待机械臂操作完成';
    if (!row) return '正在读取推理状态…';
    if (row.start_blocked_reason) return row.start_blocked_reason;
    if (row.preparing || row.arm_operation) return '等待模型或机械臂准备完成';
    if (!row.connected) return '执行服务未连接，正在自动重连';
    if (window.ClientRollout?.isBusy()) return '正在保存录制设置或结束本轮';
    if (currentWarmup() && ['starting','loading','interrupted','failed','cancelled','closed'].includes(row.rlt_warmup.phase))
      return ['starting','loading'].includes(row.rlt_warmup.phase) ? '预热模型准备中' : '当前预热会话已结束或异常，请关闭策略后重新准备';
    if (row.rlt_session_active) {
      if (!caps.stage1) return '当前训练服务尚未就绪';
      if (training.training_paused) return '训练已暂停，请检查训练诊断';
      if (training.phase !== 'ready') return '等待当前回合结束、标注和更新';
    } else {
      if (row.inference_active || row.stage2_active || row.dagger_active) return '当前回合已在执行';
      if (!caps.inference && !row.policy_start_supported) return '请先启动策略服务';
      if (daggerEnabled && (!caps.dagger || (rtc.enabled && rtc.dagger_supported === false))) return 'DAgger 当前不可用，可取消启用后进行普通推理';
      if (row.arm_prepare_required !== false && row.robot_enable_supported && (!row.robot_enabled || row.arm_state !== 'prepared')) return '请先完成机械臂预备';
      if (rtc.enabled && !rtc.phase_managed && row.policy_connected && !rtc.active) return 'RTC 与已加载模型尚未同步，请关闭策略后重新启动';
    }
    if (!daggerEnabled && !row.rlt_session_active) {
      const recordingReason = window.ClientRollout?.startBlockedReason?.();
      if (recordingReason) return recordingReason;
    }
    if (executionHorizon() === null) return '请填写有效的执行步长';
    if (!$('checkpoint').value.trim() || !$('prompt').value.trim()) return '请填写权重路径和任务指令';
    return '';
  }
  function controls() {
    const caps = latest?.capabilities || {};
    const training = latest?.rl_training || {}, managed = !!latest?.rlt_session_active;
    renderSourceAnnotation(training);
    const paperWarmup = currentWarmup();
    const locked = pending || !!window.RobotControls?.isBusy();
    const rtc = latest?.inference_rtc || {};
    const rlt = latest?.rlt || {
      available: latest?.supports_stage2 !== false,
      enabled: latest?.supports_stage2 !== false,
      editable: true,
    };
    const rltEnabled = !!rlt.available && !!rlt.enabled;
    const rltLocked = locked || !rlt.editable || !!window.ClientRollout?.isRecording();
    const inferenceEnabled = !!(rtc.inference_enabled ?? (rtc.enabled && !rtc.training_enabled));
    const trainingEnabled = !!rtc.training_enabled;
    const rtcLocked = locked || !rtc.editable || !!window.ClientRollout?.isRecording();
    const metrics = rtc.metrics || {};
    const rtcUnavailable = rtc.capabilities_reported === false
      ? (latest?.executor_connected ? '执行器待更新' : '执行器未连接') : '当前后端暂不支持';
    if ($('rtc-enabled')) {
      const guidanceSupported = rtc.supported && rtc.guidance_supported !== false;
      $('rtc-enabled').checked = inferenceEnabled;
      $('rtc-enabled').disabled = rtcLocked || !guidanceSupported;
      $('rtc-state').textContent = !guidanceSupported ? rtcUnavailable : inferenceEnabled && rtc.active ? '已生效' : inferenceEnabled ? '已开启 · 待启动策略' : '已关闭';
      $('rtc-state').className = 'badge' + (inferenceEnabled && rtc.active ? ' inference-rtc-active' : '');
      $('rtc-help').textContent = !rtc.supported ? (rtc.capabilities_reported === false ? '执行器尚未报告 RTC 能力，请确认执行器已加载兼容版本。' : '当前后端或执行器未提供 Inference RTC。') : '使用推理时引导衔接动作块。与 Training RTC 互斥，关闭策略后可切换。';
      if (rtc.guidance_supported === false) $('rtc-help').textContent = 'Inference RTC 请使用自动选择或 Enactive 原生。当前 PhyAI 用于普通推理，Training RTC 请使用 Enactive 原生。';
      $('rtc-metrics').textContent = inferenceEnabled && rtc.active && Number.isFinite(metrics.delay_steps)
        ? `重叠执行 ${metrics.delay_steps} 步 · 最近推理 ${Number(metrics.inference_ms || 0).toFixed(0)} ms`
        : inferenceEnabled && latest?.policy_connected && !rtc.active ? '模型与执行器尚未确认一致，请重新启动策略。' : '';
    }
    if ($('training-rtc-enabled')) {
      $('training-rtc-enabled').checked = trainingEnabled;
      $('training-rtc-enabled').disabled = rtcLocked || !rtc.training_supported;
      $('training-rtc-state').textContent = rtc.phase_managed
        ? (rtc.handoff_pending ? '等待当前动作段完成' : !latest?.rl_training?.running ? '分阶段 RTC · 待执行' : rtc.effective_mode === 'off' ? '插入阶段 · RTC 已暂停' : latest?.rl_training?.stage2_active ? 'Stage 2 记录中 · VLA · Training RTC 开启' : 'VLA · Training RTC 已生效')
        : !rtc.training_supported ? rtcUnavailable : trainingEnabled && rtc.active ? '已生效' : trainingEnabled ? '已开启 · 待启动策略' : '已关闭';
      $('training-rtc-state').className = 'badge' + (trainingEnabled && rtc.active ? ' inference-rtc-active' : '');
      $('training-rtc-help').textContent = rtc.phase_managed
        ? '预热时进入、退出 Stage 2 保持 VLA 与 Training RTC 连续执行；获得资格且路由、gate 放行后，Actor 接管区间使用普通动作块。'
        : '使用当前选定的 training-time RTC 权重，按训练过的动作前缀衔接。开启后自动关闭 Inference RTC。';
      $('training-rtc-enabled').title = rtc.switch_blocked_reason || '';
      if (rtc.switch_blocked_reason) $('training-rtc-help').textContent += ' ' + rtc.switch_blocked_reason;
      const maximum = Number(rtc.train_max_delay_steps), hz = Number(rtc.model_hz);
      const budget = Number.isFinite(maximum) && maximum > 0 ? `训练延迟范围：最多 ${maximum} 步${hz > 0 ? '（约 ' + Math.round(maximum * 1000 / hz) + ' ms）' : ''}` : '';
      $('training-rtc-metrics').textContent = trainingEnabled
        ? [budget, rtc.active && Number.isFinite(metrics.delay_steps) ? `实际重叠 ${metrics.delay_steps} 步 · 推理 ${Number(metrics.inference_ms || 0).toFixed(0)} ms` : '', metrics.latency_exceeds_overlap ? '当前推理耗时超过可重叠时间，仍可能等待模型。' : ''].filter(Boolean).join('；')
        : rtc.trained_checkpoint ? '当前已加载权重支持 Training RTC，尚未启用此模式。' : '';
    }
    if ($('rlt-enabled')) {
      $('rlt-enabled').checked = rltEnabled;
      $('rlt-enabled').disabled = rltLocked || !rlt.available;
      $('rlt-state').textContent = !rlt.available ? '未配置' : rltEnabled ? '已启用' : '已关闭';
      $('rlt-state').className = 'badge' + (rltEnabled ? ' inference-rtc-active' : '');
      // The header describes the same current setting as the switch, never a closed historical session.
      const phase = latest?.rlt_warmup?.phase;
      const phaseLabels = {starting:'准备中', loading:'加载中', standby:'等待回合', waiting:'等待回合',
        collecting:'采集中', awaiting_label:'待标注', updating:'学习中', ready:replayWarmup() ? 'Actor 资格已开放' : '预热完成',
        failed:'训练失败', interrupted:'训练已中断'};
      const header = $('training-phase');
      header.textContent = !rlt.available ? '未配置' : !rltEnabled ? '已关闭'
        : phaseLabels[phase] || (training.running ? '学习中' : '已启用 · 待启动');
      header.className = 'badge ' + (!rlt.available || !rltEnabled ? 'inference-offline'
        : ['failed','interrupted'].includes(phase) ? 'failed' : phase === 'ready' ? 'success' : 'busy');
      $('rlt-help').textContent = !rlt.available
        ? '当前部署或所选后端未配置 RLT Profile。'
        : rltEnabled
          ? '启动策略时会同时准备 Stage 2；可在准备完成后手动进入。'
          : '普通推理不会自动准备 Stage 2；已保存的训练数据保留。';
    }
    const horizon = executionHorizon();
    const executionBusy = locked || latest?.preparing || latest?.arm_operation || latest?.inference_active
      || latest?.stage2_active || latest?.dagger_active || managed || latest?.dagger?.mode === 'human';
    for (const id of ['model-hz','publish-hz']) $(id).disabled = !!executionBusy;
    const rates = rateValues(), rateErr = rateError();
    const ratesChanged = !rateErr && (
      (latest?.model_hz != null && Math.abs(rates.model_hz - Number(latest.model_hz)) > 1e-6)
      || (latest?.publish_hz != null && Math.abs(rates.publish_hz - Number(latest.publish_hz)) > 1e-6)
      || (ratesDirty && (latest?.model_hz == null || latest?.publish_hz == null))
    );
    $('rates-apply').disabled = !!executionBusy || latest?.control_rates_supported !== true || !!rateErr || !ratesChanged;
    $('rates-reset').disabled = !!executionBusy || (Math.abs(rates.model_hz - (latest?.default_model_hz ?? 30)) <= 1e-6 && Math.abs(rates.publish_hz - (latest?.default_publish_hz ?? 200)) <= 1e-6);
    const interpSteps = latest?.model_hz > 0 && latest?.publish_hz > 0 ? Math.max(1, Math.floor(Number(latest.publish_hz) / Number(latest.model_hz))) : null;
    $('rates-current').textContent = `当前生效：${latest?.model_hz ?? '—'} / ${latest?.publish_hz ?? '—'} Hz${interpSteps ? `（插值 ${interpSteps} 步）` : ''}${ratesChanged ? ' · 新值待应用' : ''}`;
    $('rates-help').textContent = latest?.control_rates_supported === false ? '执行器尚未报告频率接口，请更新执行器' : rateErr || 'publish_hz ≥ model_hz；恢复默认后请应用。';
    $("execution-horizon").disabled = !!executionBusy;
    $("execution-horizon").max = latest?.execution_horizon_max || 1000;
    if (rtc.enabled && latest?.execution_horizon_max) $("execution-horizon").max = Math.max(1, latest.execution_horizon_max - 1);
    $("execution-current").textContent = latest?.execution_horizon
      ? `当前生效：${latest.execution_horizon} 步${horizon !== null && horizon !== latest.execution_horizon ? ' · 新值待应用' : ''}`
      : latest?.executor_connected && !latest?.execution_horizon_supported
        ? "当前生效：执行器尚未报告步长接口，请更新执行器"
        : "当前生效：执行服务尚未报告";
    $("execution-apply").disabled = executionBusy || horizon === null || !latest?.execution_horizon_supported
      || (horizon === latest?.execution_horizon && !!rtc.enabled === !!rtc.executor_enabled && (!rtc.mode || rtc.mode === rtc.executor_mode));
    $("backend").disabled = locked || !latest?.backends || latest?.preparing || latest?.arm_operation || latest?.arm_controls_blocked || latest?.inference_active || latest?.dagger_active || latest?.stage2_active;
    $("pause").disabled = pending || !latest?.connected || !(latest?.stage2_preparing || (managed ? training.running : latest?.inference_active));
    const executorConnected = latest?.executor_connected ?? latest?.connected;
    const strategySupported = latest?.strategy_start_supported ?? (executorConnected && latest?.policy_start_supported);
    $("strategy").disabled = (latest?.control_rates_supported === true && !!rateError()) || horizon === null || managed || locked || !strategySupported || (executorConnected && latest?.policy_connected);
    $("strategy").textContent = strategyClosing ? "策略关闭中" : executorConnected && latest?.policy_connected ? "策略已启动" : "启动策略";
    $("strategy").title = strategySupported ? "启动执行服务并加载模型；就绪后点击“开始推理”执行。" : "尚未配置服务自动启动，请联系管理员。";
    $("strategy-stop").disabled = (managed && !latest?.automatic_rlt) || locked || (latest?.preparing && !latest?.stage2_preparing) || latest?.arm_operation || !latest?.policy_stop_supported;
    $("strategy-stop").title = latest?.policy_stop_supported ? "选择本轮结果并保存，然后暂停推理、关闭模型服务。" : "当前没有可关闭的工作台策略进程。";
    $("strategy-stop").textContent = strategyClosing ? "正在关闭…" : "关闭策略";
    $("start").textContent = "开始推理";
    $("pause").textContent = "暂停推理";
    if ($('policy-title')) $('policy-title').textContent = '推理';
    if ($('policy-help')) $('policy-help').textContent = '使用当前权重与 prompt 执行模型推理。';
    const stage2Active = !!(latest?.stage2_segment_active ?? training.stage2_active);
    $("stage2").disabled = !rltEnabled || locked || latest?.preparing || !latest?.connected || !caps.stage2 || stage2Active || (!replayWarmup() && !!training.actor_preview) || !!training.phase_handoff_pending || (latest?.inference_rtc?.phase_managed && Number(training.stage2_segment_id) > 0) || !(training.running || latest?.inference_active) || training.human_control || (managed && training.source === 'actor') || training.training_paused || (latest?.stage2_requires_ready && !paperWarmup && !managed && !latest?.stage2_ready);
    if ($('stage2-end')) {
      const ending = stage2Ending();
      const switching = !!training.phase_handoff_pending || !!training.control_pending;
      $('stage2-end').disabled = locked || ending || switching || stoppedStage2(training)
        || !latest?.connected || !stage2Active || !training.control_actions?.includes('stage2_end');
      $('stage2-end').textContent = ending ? '正在结束…' : switching && stage2Active ? '阶段切换中…' : '结束 Stage 2';
      $('stage2-end').setAttribute('aria-busy', String(ending || (switching && stage2Active)));
      $('stage2-end').title = '结束本段记录后 VLA 继续执行；不会暂停机械臂。';
    }
    if ($('episode-end')) $('episode-end').disabled = locked || !latest?.connected || !managed
      || !(training.running || training.awaiting_label) || stage2Active || (!replayWarmup() && training.running && training.actor_preview?.state === 'review') || training.human_control
      || stage2Ending() || training.control_pending || training.phase_handoff_pending || training.awaiting_label
      || stoppedStage2(training) || training.training_paused || !training.control_actions?.includes('episode_end')
      || (!!training.result_annotation_supported && Number(training.stage2_segment_id) > 0
        && !training.stage2_outcome && (replayWarmup() || !training.actor_preview));
    const daggerUnavailable = !latest?.connected || !caps.dagger || (rtc.enabled && rtc.dagger_supported === false);
    $("dagger").disabled = locked || managed || !!latest?.preparing || !!latest?.arm_operation
      || (latest?.dagger_active ? !latest.dagger_controls?.includes("finish")
        : !daggerEnabled && (daggerUnavailable || latest?.supports_dagger === false || latest?.inference_active || latest?.stage2_active));
    $("dagger").textContent = managed ? "RLT 回合中" : latest?.dagger_active ? "结束并关闭 DAgger" : daggerEnabled ? "关闭 DAgger" : "启用 DAgger";
    if ($('dagger-help')) $('dagger-help').textContent = managed ? '沿用 DAgger 整段录制；保留并接回策略后继续任务，结束采集后整段上传。' : '启用后点击“开始推理”即开始整段录制；需要纠偏时点击“拖动接管”，等待显示“人工纠偏中”后再拖动执行臂。';
    $("dagger").setAttribute("aria-pressed", String(daggerEnabled));
    $("dagger").className = daggerEnabled ? "primary" : "secondary";
    const dagger = latest?.dagger || {}, teaching = dagger.mode === "human";
    for (const action of ["takeover", "resume", "save", "discard", "finish"]) {
      const supported = latest?.dagger_controls?.includes(action);
      $("dagger-" + action).hidden = !supported;
      $("dagger-" + action).disabled = locked || latest?.preparing || !latest?.dagger_active
        || (action === "takeover" && teaching) || (action === "discard" && !dagger.segment_id)
        || (action === "resume" && dagger.mode === "policy");
    }
    const discardSession = $("dagger-discard-session");
    discardSession.hidden = !!managed || !latest?.dagger_controls?.includes("finish");
    discardSession.disabled = locked || latest?.preparing
      || (!latest?.dagger_active && !latest?.rollout?.discard_requested
          && discardRetrySession !== latest?.dagger?.session_id);
    discardSession.title = "结束当前 DAgger，整条数据不转换、不上传；原始数据保留。";
    for (const action of ['vla','stop']) {
      const button = $('rlt-' + action);
      if (button) button.disabled = locked || latest?.preparing || !training.control_actions?.includes(action) || !training.running || (action === 'vla' && (training.human_control || training.source === 'vla'));
    }
    if ($('rlt-reset')) $('rlt-reset').disabled = pending || !training.control_actions?.includes('episode_reset') || training.phase !== 'ready' || training.running || training.awaiting_label;
    if ($('rlt-metrics')) $('rlt-metrics').textContent = training.phase ? `状态：${training.phase} · 控制来源：${training.source || '—'} · Actor 更新：${training.actor_updates || 0} · Critic 更新：${training.critic_updates || 0} · Replay：${training.qualified_replay_episodes ?? training.replay_episodes ?? '—'} 回合 / ${training.replay_size || 0} 动作块 · 已接纳版本：${training.accepted_policy_version ?? '—'}` : '训练服务尚未连接';
    if ($('rlt-learning')) {
      const replay = training.replay_readiness, human = training.human_bc;
      const progress = replay ? replay.ready ? '训练样本已就绪' : `等待合格回合：${replay.indexed_trajectories ?? 0}/${replay.minimum ?? '—'}` : '等待训练进度';
      const examples = human ? `人工示范：${human['human_bc/windows'] ?? 0} 个窗口已采纳 · 已抽样 ${human['human_bc/sampled'] ?? 0} 次 · 未采纳记录 ${human['human_bc/rejected'] ?? 0}` : training.human_learning?.mode === 'disabled' ? '人工模仿学习未启用' : '等待人工示范统计';
      const update = training.training_paused ? '候选验收未通过，训练已暂停' : training.candidate_pending ? '候选策略验收中' : training.phase === 'updating' ? '回合结束，正在整理数据和更新' : '通过验收的更新用于下一回合';
      $('rlt-learning').textContent = training.phase ? `${progress}；${examples}。${update}。` : '启动策略后显示学习进度。';
      const recording = training.human_recording;
      if (recording?.mode === 'independent') {
        const states = {ready:'独立录制器已就绪',recording:'正在独立录制，目标 30 Hz',saved_boundary:'录制已截断，等待回合结果',processing:'正在转换录制数据',complete:'录制数据已处理',failed:'录制处理失败'};
        const rates = recording.segments?.map(segment=>Number(segment.actual_hz).toFixed(2)+' Hz').join(' / ');
        $('rlt-learning').textContent += ` ${states[recording.state] || recording.state}${rates ? '（实测 '+rates+'）' : ''}${recording.error ? '：'+recording.error : '。'}`;
      }
      if (training.human_feature_admission?.reasons?.length) $('rlt-learning').textContent += ` 人工示范未采纳：${training.human_feature_admission.reasons.join('、')}。`;
      if (training.rtc_replay?.state === 'processing') $('rlt-learning').textContent += ' 正在整理 RTC 动作记录。';
      if (training.rtc_replay?.state === 'rejected') $('rlt-learning').textContent += ` RTC 记录未入池：${training.rtc_replay.reason}。`;
    }
    if ($('rlt-output')) $('rlt-output').textContent = training.run_output_dir ? `本次训练目录：${training.run_output_dir}` : '';
    const stage2SegmentStarted = stage2Active || Number(training.stage2_segment_id) > 0;
    const feedbackReady = latest?.session_id && latest?.feedback_allowed
      && (training.running || training.awaiting_label)
      && !latest?.feedback_recorded && !training.human_control;
    const executionStopped = stoppedStage2(training);
    const canLabel = !stage2Ending() && !executionStopped && !training.source_annotation
      && (!training.result_annotation_supported || training.running || !!training.actor_preview)
      && feedbackReady && (latest?.whole_episode_rlt || stage2SegmentStarted) && ((replayWarmup() || !training.actor_preview) || stage2Active)
      && !training.control_pending && !training.phase_handoff_pending && !training.stage2_outcome;
    $('rlt-round-results').hidden = latest?.supports_stage2 === false;
    $("failed").disabled = $("success").disabled = locked || !latest?.connected || !canLabel;
    const discardAvailable = feedbackReady && training.control_actions?.includes('discard');
    $('rlt-discard').hidden = !discardAvailable;
    $('rlt-discard').disabled = locked || stage2Ending() || !latest?.connected || !discardAvailable
      || !!training.control_pending || !!training.phase_handoff_pending;
    const label = {success:'成功', failed:'失败'}[latest?.last_feedback];
    const resultText = label && !stage2Ending() && (!training.result_annotation_supported || training.stage2_outcome)
      ? 'Stage 2 已标记' + label + '。' + (stage2VlaRunning(training) ? 'VLA 继续执行。' : '')
      : '';
    $('feedback').textContent = latest?.last_feedback === 'discard' ? '本回合已弃用。'
      : executionStopped ? '本回合因执行异常停止。可在后台结束处理后点击“弃用”。'
      : stage2Ending() ? '等待执行端确认 Stage 2 切换。'
      : resultText || (canLabel ? '请选择本回合结果。'
        : training.stage2_outcome ? 'Stage 2 结果已封存。'
        : training.stage2_active ? 'Stage 2 区间进行中。'
        : '本回合进入 Stage 2 区间后可标注。');
    for (const [id, feature] of [["start", "inference"], ["stage2", "stage2"], ["dagger", "dagger"]]) {
      $(id).title = latest?.feature_messages?.[feature] || "";
    }
    if (latest?.start_blocked_reason) $("start").title = latest.start_blocked_reason;
    if (daggerEnabled && !caps.dagger) $("start").title = latest?.feature_messages?.dagger || "DAgger 执行服务未连接，请恢复连接或取消启用 DAgger。";
    if (latest?.dagger_active && !managed) $("dagger").title = "保存并结束本轮采集，下次开始推理使用普通推理。";
    else if (!daggerEnabled && rtc.enabled && rtc.dagger_supported === false) $("dagger").title = "当前执行器尚未报告 DAgger 与 RTC 联用能力。";
    else if (!$("dagger").disabled) $("dagger").title = daggerEnabled ? "点击取消启用；下次开始推理将使用普通推理。" : "启用后，点击“开始推理”启动策略，再通过“拖动接管”记录纠偏。";
    $("checkpoint").disabled = $("prompt").disabled = pending || latest?.dagger_active || managed;
    $("dataset-name").disabled = pending || latest?.dagger_active || !!window.ClientRollout?.isRecording();
    if (window.ClientRollout?.isRecording()) {
      for (const id of ["checkpoint", "prompt", "backend", "execution-horizon", "execution-apply"]) if ($(id)) $(id).disabled = true;
    }
    if (window.ClientRollout?.isBusy()) {
      for (const id of ["start", "pause", "strategy", "strategy-stop", "dagger-takeover", "dagger-resume", "dagger-save", "dagger-discard", "dagger-finish"]) if ($(id)) $(id).disabled = true;
    }
    $('rlt-source-field').hidden = !rltEnabled || !latest?.stage2_requires_ready || latest?.supports_stage2 === false;
    $('rlt-source').disabled = locked || latest?.preparing;
    if (latest?.automatic_rlt && !sourceChosen) rltSource = latest.rlt_source || 'continue';
    const listed = sourceOptions.filter(option => option.id !== 'continue');
    if (!latest?.whole_episode_rlt && !listed.some(option => option.id === 'initial')) listed.unshift({id:'initial',label:'从初始 Actor 重新训练'});
    if (rltSource === 'continue' && !latest?.automatic_rlt) rltSource = listed.find(option => option.kind === 'resume' && option.compatible !== false)?.id || (latest?.whole_episode_rlt ? 'paper_warmup' : 'initial');
    if (!listed.some(option => option.id === rltSource)) listed.push({id:rltSource,label:'已选训练起点',path:latest?.rlt_origin?.path});
    const sourceMarkup = listed.map(option => `<option value="${escape(option.id)}" ${option.compatible === false ? 'disabled' : ''} title="${escape(option.reason || option.path || option.label)}">${escape(option.label || option.path)}${option.reason ? ' · ' + escape(option.reason) : ''}</option>`).join('');
    if ($('rlt-source').innerHTML !== sourceMarkup) $('rlt-source').innerHTML = sourceMarkup;
    $('rlt-source').value = rltSource;
    const origin = latest?.rlt_origin;
    const selected = listed.find(option => option.id === rltSource);
    $('rlt-source').title = selected?.path || selected?.label || '';
    const currentLabel = origin?.kind === 'initial' ? '初始 Actor' : sourceOptions.find(option => option.path === origin?.path)?.label || '已保存快照';
    $('rlt-origin').textContent = latest?.automatic_rlt && origin?.path ? `当前训练起点：${currentLabel}` : selected?.label || '';
    $('rlt-source-path').textContent = selected?.path || (latest?.automatic_rlt ? origin?.path : '') || '';
    $('rlt-source-details').hidden = !$('rlt-source-path').textContent;
    $('rlt-source-help').textContent = rltSource === 'paper_warmup' && !latest?.automatic_rlt ? '新建 Actor、Critic 和 Replay，先执行 VLA 回合积累预热数据。' : latest?.automatic_rlt ?
      sourceChosen && rltSource !== latest.rlt_source ? '已预选新起点，将在关闭并重新启动策略后生效。当前训练继续运行。' : '可展开查看保存路径；新起点在下次启动策略时生效。' :
      sourceMessage ? sourceMessage :
      rltSource === 'initial' ? '启动策略时自动创建新数据集，不继承旧 Replay、优化器、更新次数和暂停状态；历史结果保留。' :
      '恢复完整训练状态，包括 Actor、Critic、Replay、优化器和暂停状态。';
    const dataset = latest?.automatic_rlt || managed ? latest?.rlt_dataset : selected?.dataset;
    $('rlt-dataset').textContent = dataset?.name || dataset?.path || (rltSource === 'paper_warmup'
      ? '准备论文式预热时自动创建新数据集'
      : rltSource === 'initial' ? '启动策略时自动创建新数据集' : '使用所选快照对应的数据集');
    $('rlt-dataset').title = dataset?.path || '';
    $('rlt-dagger-path').textContent = dataset?.human_raw_path || '保存在对应 RLT 数据集的 human_raw 目录';
    if (managed) {
      const executionSource = latest?.actor_control?.source || latest?.rlt_warmup?.actor_control?.source || training.source;
      const stage2Label = replayWarmup() ? `Stage 2 区间 · ${{vla:'VLA',actor:'Actor',human:'人工干预'}[executionSource] || '—'}` : 'Stage 2 执行中';
      $('policy-state').textContent = latest.rlt_stage === 'stage1' ? 'Stage 1 执行中' : latest.rlt_stage === 'stage2' ? stage2Label : latest.rlt_stage === 'human' ? '人工纠偏中' : latest.policy_connected ? '基础模型已加载' : '训练模型加载中';
      $('policy-state').className = latest.policy_connected ? 'badge' : 'badge inference-offline';
      const stageLabels = {stage2:stage2Label,human:'人工纠偏中',
        awaiting_label:training.source === 'actor' ? 'Stage 2 已暂停 · 等待结果' : '回合已暂停 · 等待结果',
        updating:'策略更新中',initializing:'策略准备中',failed:'Stage 2 异常'};
      $('stage-state').textContent = stageLabels[latest.rlt_stage] || '待切入 Stage 2';
      $('stage-state').title = training.message || '';
      $('stage-state').className = 'badge' + (['awaiting_label','failed'].includes(latest.rlt_stage) ? ' warn' : '');
    } else if (latest?.stage2_requires_ready) {
      $('stage-state').textContent = training.training_paused ? '在线训练已暂停' : latest.stage2_warming ? 'Stage 2 准备中' : latest.stage2_ready ? 'Stage 2 已就绪' : 'Stage 2 未就绪';
      $('stage-state').title = latest.stage2_message || '';
      $('stage-state').className = 'badge';
      if (!latest.stage2_ready) $('stage2').title = latest.stage2_message || '请先启动策略，等待强化学习策略准备完成。';
    }
    renderWarmup(locked);
    const startReason = startBlockReason();
    $('start').disabled = !!startReason;
    $('start').title = startReason || '开始当前模型推理';
    if ($('start-reason')) {
      $('start-reason').textContent = startReason;
      $('start-reason').hidden = !startReason;
    }
    if (startReason && $('message').textContent?.includes('可以开始推理')) message(startReason);
    $('rlt-enabled').title = rltLocked ? '暂停推理并结束当前回合与录制后可切换在线 RLT' : '控制在线训练，不改变已有权重或 Training RTC';

    if (strategyClosing) {
      $('policy-state').textContent = '策略关闭中';
      $('stage-state').textContent = '策略关闭中';
    }
  }
  function renderDaggerStatus() {
    const dagger = latest?.dagger || {};
    $('dagger-route').textContent = latest?.rlt_session_active ? 'RLT DAgger' : '纯 DAgger';
    if (latest?.rlt_session_active) {
      const training = latest.rl_training || {};
      $('dagger-state').textContent = training.human_control ? '人工纠偏中' : training.running ? '可拖动接管' : '等待开始回合';
      $('dagger-state').className = latest.capabilities?.dagger ? 'badge' : 'badge inference-offline';
      $('dagger-feedback').textContent = training.human_control ? '正在记录人工纠偏；完成后点击“保留并接回策略”。' : (training.human_learning?.mode === 'disabled' ? 'DAgger 接管与执行中人工干预分别标记；当前未启用 DAgger 人工片段在线学习。' : '人工纠偏随训练回合保存；合格片段按训练配置参与学习。');
      $('dagger-output').textContent = latest.rlt_dataset?.human_raw_path ? `RLT DAgger 保存目录：${latest.rlt_dataset.human_raw_path}` : '';
      return;
    }
    const daggerModes = {human: "人工纠偏中", policy: "策略执行中", hold: "已暂停"};
    $("dagger-state").textContent = latest?.dagger_active ? (daggerModes[dagger.mode] || "DAgger 中") : daggerEnabled ? "已启用 · 待推理" : "未启用";
    $("dagger-feedback").textContent = latest?.dagger_active
      ? `整段录制中 · 已保留 ${dagger.saved_segments || 0} 段 · 已丢弃 ${dagger.discarded_segments || 0} 段${dagger.segment_id ? ` · 当前 ${dagger.frames || 0} 帧` : ""}`
      : `${dagger.output && dagger.saved_segments ? `上次采集保留 ${dagger.saved_segments} 段纠偏。` : ""}${daggerEnabled ? "已启用，点击“开始推理”后整段录制，可随时拖动接管。" : "启用 DAgger 后，点击“开始推理”启动策略并整段录制。"}`;
    const handoff = latest?.handoff;
    if (latest?.dagger_active && handoff) {
      if (handoff.phase === 'arming_recording') $('dagger-state').textContent = '人工控制已生效 · 录制准备中';
      if (handoff.phase === 'awaiting_policy') $('dagger-state').textContent = '策略已接回 · 等待模型动作';
      if (Number.isFinite(handoff.control_ms)) $('dagger-feedback').textContent += ` · 控制切换 ${Math.round(handoff.control_ms)} ms`;
      if (Number.isFinite(handoff.first_action_ms)) $('dagger-feedback').textContent += ` · 首动作 ${(handoff.first_action_ms/1000).toFixed(2)} s`;
    }
    $("dagger-output").textContent = pureDaggerPath ? `纯 DAgger 保存目录：${pureDaggerPath}` : dagger.output ? `当前录制会话：${dagger.output}` : "";
    const connected = !!latest?.capabilities?.dagger;
    if (!connected) $("dagger-state").textContent = "未连接";
    $("dagger-state").className = connected ? "badge" : "badge inference-offline";
  }
  function renderLatency(row) {
    const panel = document.getElementById("inf-latency");
    if (!panel || !panel.querySelectorAll) return;
    const telemetry = row.chunk_latency;
    const samples = Array.isArray(telemetry?.samples) ? telemetry.samples : [];
    const last = samples[samples.length - 1] || {};
    const fmt = value => Number.isFinite(value) ? value.toFixed(1) : "—";
    for (const node of panel.querySelectorAll("[data-lat]")) node.textContent = fmt(last[node.dataset.lat]);
    const offline = row.executor_connected === false || row.connected === false;
    const live = !offline && row.state === "RUNNING";
    panel.dataset.live = String(live && !!samples.length);
    document.getElementById("lat-state").textContent = offline ? "连接中断" : telemetry?.event ||
      (!telemetry ? "当前执行器暂无指标" : !samples.length ? "等待首个动作块" : live ? "实时更新" : "已暂停 · 最后一笔");
    const totals = samples.map(item => item.total_ms).filter(Number.isFinite);
    const sorted = [...totals].sort((a,b) => a-b);
    document.getElementById("lat-count").textContent = "最近 " + totals.length + " 个动作块";
    document.getElementById("lat-p95").textContent = fmt(sorted[Math.ceil(sorted.length * .95) - 1]);
    const min = sorted[0], range = sorted[sorted.length-1] - min || 1;
    document.getElementById("lat-line").setAttribute("points", totals.map((value, i) =>
      [i * 180 / Math.max(1, totals.length - 1), 27 - 24 * (value - min) / range].join(",")).join(" "));
    document.getElementById("lat-request").textContent = last.request_id ?
      "请求 " + last.request_id + (last.replan_rounds ? " · 重规划 " + last.replan_rounds + " 次（传输指标为最后一轮）" : "") : "";
  }

  function renderStatus(row) {
    renderLatency(row);
    window.InferenceTrace?.setBackend(row?.execution_provider || row?.backend, row?.rlt_session_active || row?.stage2_active);
    if (row.backend && row.backend !== activeBackend) {
      if (activeBackend) backendDrafts.set(activeBackend, {checkpoint: $("checkpoint").value, prompt: $("prompt").value, executionHorizon: $("execution-horizon").value, rltSource, sourceChosen});
      activeBackend = row.backend;
      const draft = row.unified_engine && latest?.unified_engine
        ? {checkpoint: $('checkpoint').value, prompt: $('prompt').value, executionHorizon: $('execution-horizon').value, rltSource, sourceChosen}
        : backendDrafts.get(activeBackend);
      rltSource = draft?.rltSource || row.rlt_source || 'continue';
      sourceChosen = !!draft?.sourceChosen;
      sourceOptions = []; sourceKey = ''; sourceRevision++;
      $("checkpoint").value = draft?.checkpoint ?? row.checkpoint_path ?? row.default_checkpoint_path ?? "";
      $("prompt").value = draft?.prompt ?? row.prompt ?? "";
      $("execution-horizon").value = draft?.executionHorizon ?? (row.execution_horizon == null ? "" : String(row.execution_horizon));
      checkpointFilled = !!$("checkpoint").value; promptFilled = !!$("prompt").value;
      horizonDirty = !!draft;
      if (!row.unified_engine) daggerEnabled = false;
      daggerRun = null;
    }
    if (row.backends) {
      const markup = row.backends.map(backend => `<option value="${escape(backend.id)}">${escape(backend.label)}</option>`).join("");
      if ($("backend").innerHTML !== markup) $("backend").innerHTML = markup;
      $("backend").value = row.backend;
    }
    $("provider-label").textContent = row.backend_label || "Enactive";
    if (row.unified_engine && $('backend-help')) {
      const actual = row.compute_engine === 'phyai' ? 'PhyAI 加速' : 'Enactive 原生';
      $('backend-help').textContent = row.compute_engine
        ? `VLA：${actual}${row.rlt_compute_engine ? ' · RLT VLA：' + (row.rlt_compute_engine === 'phyai' ? 'PhyAI 加速' : 'Enactive 原生') : ''}。${row.backend === 'phyai' ? 'PhyAI 用于普通推理；RLT 与 Training RTC 使用 Enactive 原生。' : ''}${row.engine_fallback_reason || row.rlt_engine_fallback_reason || ''}`
        : '共用 Enactive 权重、录制与 DAgger。切换后点击启动策略。';
    }
    $("checkpoint-help").textContent = row.checkpoint_hint || "选择模型权重目录，更换权重前请先关闭策略。";
    if (row.supports_dagger === false) daggerEnabled = false;
    latest = row;
    reconcileStage2End(row);
    if (!horizonDirty && Number.isInteger(row.execution_horizon) && row.execution_horizon > 0)
      $('execution-horizon').value = String(row.execution_horizon);
    if (!ratesDirty) {
      $('model-hz').value = String(row.model_hz ?? row.default_model_hz ?? 30);
      $('publish-hz').value = String(row.publish_hz ?? row.default_publish_hz ?? 200);
    }
    const restored = window.ClientUIUpdate?.takeDraft('inference');
    if (restored && restored.backend === row.backend) {
      for (const id of ['checkpoint','prompt','execution-horizon','dataset-name','model-hz','publish-hz'])
        if (typeof restored[id] === 'string') $(id).value = restored[id];
      ratesDirty = typeof restored['model-hz'] === 'string' || typeof restored['publish-hz'] === 'string';
      horizonDirty = true;
      if (!row.rlt_session_active && !row.dagger_active) daggerEnabled = !!restored.daggerEnabled;
    }
    if (visible && api) void loadTrainingSources();
    // Stage 2 enables the same DAgger selection as ordinary inference. Keep
    // that selection when feedback ends a round and the learner returns idle.
    const run = row.rl_training?.run_id;
    const usedTraining = row.rlt_session_active || (row.rlt?.enabled !== false && row.automatic_rlt && Number(row.rl_training?.episode_id) > 0);
    if (row.supports_dagger !== false && (row.dagger_active || row.rlt_session_active || (usedTraining && run && run !== daggerRun))) daggerEnabled = true;
    if (usedTraining && run) daggerRun = run;
    if (row.rlt_session_active && row.rl_training?.run_id !== trainingRun) {
      trainingRun = row.rl_training?.run_id;
      if (row.checkpoint_path) {$("checkpoint").value = row.checkpoint_path; checkpointFilled = true;}
      if (row.prompt) {$("prompt").value = row.prompt; promptFilled = true;}
    } else if (!row.rlt_session_active) trainingRun = null;
    if (row.control_mode) setControlMode({mode: row.control_mode});
    $("connection").textContent = row.connected ? "执行服务已连接" : "执行服务未连接";
    $("connection").className = "badge" + (row.connected ? "" : " warn");
    $("policy-state").textContent = row.activity_uncertain ? "执行状态待确认" : row.inference_active ? "推理中" : row.policy_connected ? "策略已启动" : "策略待启动";
    if ($('tabs-execution')) $('tabs-execution').textContent = row.activity_uncertain ? (row.control_recovery_supported ? '○ 执行服务离线 · 可通过使能恢复' : '○ 执行服务离线 · 待恢复连接') : row.dagger?.mode === 'human' ? '● 人工接管中' : row.inference_active ? (row.inference_rtc?.active ? (row.inference_rtc.training_enabled ? '● Training RTC 推理中' : '● Inference RTC 推理中') : '● 推理中') : row.preparing ? '正在处理操作…' : '执行已暂停';
    if (!checkpointFilled && row.checkpoint_path) {
      if (!$("checkpoint").value) $("checkpoint").value = row.checkpoint_path;
      checkpointFilled = true;
    }
    if (!promptFilled && row.prompt) {
      if (!$("prompt").value) $("prompt").value = row.prompt;
      promptFilled = true;
    }
    if (!datasetNameFilled) {
      const saved = row.dataset_names?.dagger || (row.mode === "dagger" ? row.dataset_name : null);
      if (saved && !$("dataset-name").value) $("dataset-name").value = saved;
      datasetNameFilled = true;
    }
    $("loaded-model").textContent = row.policy_connected ? (row.checkpoint_path || "模型已连接，尚未报告权重路径") : (row.connected ? "尚未加载模型权重" : "等待模型服务连接");
    $("model-indicator").classList.toggle("is-online", !!row.policy_connected && !!row.checkpoint_path);
    updatePromptCount();
    $("stage-state").textContent = row.stage2_active || row.mode === "stage2" || row.state === "STAGE2" ? "Stage 2" : "未进入";
    renderDaggerStatus();
    if (row.supports_dagger === false) {
      $("dagger-state").textContent = "暂不支持";
      $("dagger-feedback").textContent = "当前后端支持普通推理；DAgger 请切换到 Enactive。";
    }
    if (!pending) message(row.message || (row.handoff?.phase === 'awaiting_policy'
      ? '策略控制已接回，正在等待当前观测的第一段模型动作。'
      : row.connected ? "执行服务已连接，选择权重并输入 prompt 后开始。" : "推理执行服务尚未连接，实时相机和关节监控可独立使用。"));
    if (!pending && stage2EndMessage()) message(stage2EndMessage(), stage2End?.phase === 'failed');
    for (const [id, feature] of [["policy-state", "inference"], ["stage-state", "stage2"], ["dagger-state", "dagger"]]) {
      const connected = !!row.capabilities?.[feature];
      if (!connected && feature !== "inference") $(id).textContent = (feature === "dagger" && row.supports_dagger === false) || (feature === "stage2" && row.supports_stage2 === false) ? "暂不支持" : "未连接";
      $(id).className = connected ? "badge" : "badge inference-offline";
    }
    controls();
    window.TrainingLossCharts?.update(row);
  }
  async function pollStatus(rev) {
    if (!visible || rev !== version) return;
    const selection = selectionRevision, stamp = statusRevision;
    try {
      const row = await request("/api/inference/status");
      if (!visible || rev !== version || selection !== selectionRevision || stamp !== statusRevision) return;
      renderStatus(row);
    } catch (error) {
      if (visible && rev === version && selection === selectionRevision && stamp === statusRevision) {renderStatus({...latest, connected: false, executor_connected: false, capabilities: {}, strategy_start_supported: false}); message(error.message, true);}
    } finally {
      if (visible && rev === version) statusTimer = setTimeout(() => pollStatus(rev), stage2Ending() || latest?.rl_training?.phase_handoff_pending ? 500 : 2000);
    }
  }
  function createCameras() {
    $("cameras").replaceChildren(); cameraViews = [];
    const cameras = window.cameraPreviewOrder(config.profile.cameras);
    $("camera-labels").textContent = cameras.map((camera) => camera.label).join(" / ");
    $("cameras").style.setProperty("--inference-camera-count", Math.max(1, cameras.length));
    for (const camera of cameras) {
      const view = document.createElement("div"); view.className = "inference-camera-view";
      const img = document.createElement("img"); img.alt = camera.label + " 实时视角";
      const empty = document.createElement("div"); empty.className = "inference-camera-empty"; empty.textContent = "等待相机图像";
      const caption = document.createElement("div"); caption.className = "camera-caption";
      caption.textContent = camera.label;
      view.append(img, empty, caption); $("cameras").append(view);
      cameraViews.push({camera, img, empty, url: null});
    }
  }
  async function pollCameras(rev) {
    if (!visible || rev !== version) return;
    if (!paused && !document.hidden && window.InferenceTabs?.isSelected('control') !== false) {
      let received = 0;
      await Promise.allSettled(cameraViews.map(async (view) => {
        try {
          const blob = await request(`/api/cameras/${encodeURIComponent(view.camera.id)}/frame?preview=full`, true);
          if (!visible || rev !== version || paused) return;
          const url = URL.createObjectURL(blob);
          if (view.url) URL.revokeObjectURL(view.url);
          view.url = url; view.img.src = url; view.empty.hidden = true; received++;
        } catch {
          if (visible && rev === version) {view.empty.hidden = false; view.empty.textContent = "相机暂未更新";}
        }
      }));
      if (visible && rev === version && !paused) $("camera-status").textContent = `${received} / ${cameraViews.length} 路在线`;
    }
    if (visible && rev === version) cameraTimer = setTimeout(() => pollCameras(rev), 750);
  }
  async function pollJoints(rev) {
    if (!visible || rev !== version) return;
    try {
      if (!document.hidden && window.InferenceTabs?.isSelected('control') !== false) {
        const row = await request("/api/joints");
        if (visible && rev === version) jointCharts.update(row);
      }
    } catch {
      if (visible && rev === version) jointCharts.update({positions: [], timestamp: Date.now() / 1000});
    } finally {
      if (visible && rev === version) telemetryTimer = setTimeout(() => pollJoints(rev), 200);
    }
  }
  function requestId() {
    return Array.from(crypto.getRandomValues(new Uint8Array(16)), (b) => b.toString(16).padStart(2, "0")).join("");
  }
  function renderWarmup(locked) {
    const progress = latest?.rlt_warmup;
    const supported = sourceOptions.some(option => option.kind === 'warmup');
    const available = latest?.supports_stage2 !== false;
    const rltEnabled = !!(latest?.rlt?.enabled ?? latest?.supports_stage2 !== false);
    const rtcEnabled = !!latest?.inference_rtc?.enabled &&
      !(latest.inference_rtc.training_enabled && latest.inference_rtc.phase_rtc_available);
    const bindingPresent = !!$('checkpoint').value.trim() && !!$('prompt').value.trim();
    const active = latest?.automatic_rlt || latest?.rlt_session_active;
    const warmup = $('warmup');
    warmup.hidden = !available;
    warmup.disabled = !available || !rltEnabled || locked || !bindingPresent || !supported || active || latest?.preparing ||
      latest?.inference_active || latest?.dagger_active || latest?.stage2_active || latest?.arm_operation ||
      rtcEnabled || !(latest?.strategy_start_supported ?? latest?.policy_start_supported);
    warmup.textContent = active && progress ? '预热已开启' : '开启预热';
    $('warmup-panel').hidden = !available;
    $('warmup-settings').hidden = !available || (!rltEnabled && !active);
    const criticSwitch = $('rlt-measured-critic');
    const criticAction = progress && latest?.automatic_rlt ? latest?.rl_training?.critic_action : null;
    criticSwitch.disabled = warmup.disabled || latest?.measured_critic_supported === false;
    criticSwitch.checked = latest?.automatic_rlt
      ? criticAction === 'measured_position_normalized_v1'
      : measuredCriticDraft;
    const prerequisite = latest?.rlt?.available === false ? '当前后端未配置 RLT。'
      : !rltEnabled ? '启用 RLT 后可准备论文式预热。'
      : rtcEnabled && latest?.inference_rtc?.training_enabled ? 'Client 尚未加载分阶段 Training RTC，请重载 Client 后再准备预热。'
      : rtcEnabled ? '关闭 Inference RTC 后可准备论文式预热；Training RTC 可保留。' : '';
    $('rlt-measured-critic-help').textContent = criticAction === 'measured_position_normalized_v1'
      ? '当前预热任务使用实测关节角。'
      : criticAction === 'executed_normalized' ? '当前预热任务使用执行器下发的目标角。'
      : '';
    $('warmup-settings-help').textContent =
      'Replay 达到最小样本门槛后即开始学习，Actor / Critic 立即更新。达到最少 Critic 更新次数后，两项 Loss 在连续联合更新中同时达标即可结束预热。';
    const modern = replayWarmup();
    if ($('warmup-tracks')) $('warmup-tracks').hidden = !modern;
    $('warmup-streak').hidden = modern;
    $('actor-eligibility').hidden = !modern;
    const display = value => typeof value === 'number' && Number.isFinite(value) ? value.toLocaleString('zh-CN', {maximumFractionDigits:4}) : '—';
    const track = (id, value, maximum) => {
      const element = $(id);
      if (!element) return;
      const known = Number.isFinite(value) && value !== null && Number.isFinite(maximum) && maximum > 0;
      element.max = known ? maximum : 1;
      element.classList?.toggle('is-complete', known && value >= maximum);
      if (known) element.value = Math.min(maximum, Math.max(0, value));
      else element.removeAttribute?.('value');
      element.setAttribute('aria-valuetext', known ? `${value} / ${maximum}` : '—');
    };
    if (modern) {
      const weights = progress?.weight_schedule || {};
      const rampStep = Number.isFinite(weights.step) && Number.isFinite(weights.warmup_updates)
        && Number.isFinite(weights.ramp_updates) && weights.ramp_updates > 0
        ? Math.min(weights.ramp_updates, Math.max(0, weights.step - weights.warmup_updates)) : null;
      $('warmup-settings-help').textContent = 'Replay 达标后 Actor 与 Critic 同时训练；接管资格取决于 Critic 更新次数。权重保持期结束后逐步过渡，Loss 仅作诊断。';
      $('warmup-replay-count').textContent = `${display(progress?.replay_records)} / ${display(progress?.min_replay_records)}`;
      $('warmup-critic-count').textContent = `${display(progress?.critic_updates)} / ${display(progress?.actor_enable_after_critic_updates)}`;
      $('warmup-actor-count').textContent = `次 Critic 更新 · Actor 已更新 ${display(progress?.actor_updates)} 次`;
      $('rlt-weight-count').textContent = `${display(rampStep)} / ${display(weights.ramp_updates)}`;
      $('rlt-weights').textContent = `当前权重  BC ${display(weights.bc_weight)} · Q ${display(weights.q_weight)}`;
      $('rlt-weight-count').title = `BC ${display(weights.warmup_bc_weight)} → ${display(weights.online_bc_weight)} · Q ${display(weights.warmup_q_weight)} → ${display(weights.online_q_weight)}`;
      track('warmup-replay-progress', progress?.replay_records, progress?.min_replay_records);
      track('warmup-critic-progress', progress?.critic_updates, progress?.actor_enable_after_critic_updates);
      track('rlt-weight-progress', rampStep, weights.ramp_updates);
      $('actor-eligibility').className = 'badge ' + (progress?.actor_eligible ? 'success' : 'busy');
      $('actor-eligibility').textContent = progress?.actor_eligible ? 'Actor 可接管'
        : progress?.replay_ready ? 'Actor 训练中' : '等待 Replay';
      const control = progress?.actor_control || latest?.actor_control || {};
      const segment = latest?.stage2_segment_active ?? control.stage2_segment_active;
      const training = latest?.rl_training;
      const guardStopped = stoppedStage2(training)
        && (training.actor_guard_fallback || control.gate?.reason === 'guard_fallback');
      $('actor-routing-status').title = guardStopped ? training.execution_error || training.message || '' : '';
      $('actor-routing-status').textContent = guardStopped ? 'Actor 动作超限，执行保护已停止本回合'
        : control.source === 'human' || training?.human_control ? '人工接管中'
        : control.active && control.source === 'actor' ? 'Actor 执行中'
        : !segment ? '当前由 VLA 执行：未进入 Stage 2'
        : !progress?.actor_eligible ? '当前由 VLA 执行（Stage 2 采集/后台训练中）'
        : control.policy_synced !== true ? '等待策略同步'
        : control.gate?.allowed !== true ? `gate 未放行${control.gate?.reason ? '：' + control.gate.reason : ''}`
        : control.route_selected !== true ? '当前由 VLA 执行：等待 Actor 路由'
        : '等待 Actor 执行边界确认';
    }
    const collected = progress?.completed_episodes;
    const collectedKnown = Number.isInteger(collected) && collected >= 0;
    $('warmup-count').textContent = collectedKnown
      ? `${progress?.replay_scope === 'insertion_v1' ? '插入阶段' : ''}完整回合（采集诊断）：${collected}` : '';
    const successes = progress?.successful_episodes;
    const successesKnown = Number.isInteger(successes) && successes >= 0;
    $('warmup-success-count').textContent = successesKnown
      ? `${progress?.replay_scope === 'insertion_v1' ? '插入阶段' : ''}成功回合（采集诊断）：${successes}` : '';
    const lossValue = value => typeof value === 'number' && Number.isFinite(value);
    const lossDisplay = (value, threshold) =>
      `${lossValue(value) ? value.toFixed(4) : '—'} / ${lossValue(threshold) ? threshold.toFixed(4) : '—'}`;
    const lossesKnown = lossValue(progress?.critic_loss_threshold) || lossValue(progress?.actor_bc_loss_threshold);
    $('warmup-losses').textContent = lossesKnown
      ? `Critic Loss：${lossDisplay(progress?.joint_critic_loss, progress?.critic_loss_threshold)} · ` +
        `Actor BC Loss：${lossDisplay(progress?.joint_actor_bc_loss, progress?.actor_bc_loss_threshold)}`
      : '';
    if (modern) {
      $('warmup-count').textContent = `完整 ${display(collected)}`;
      $('warmup-success-count').textContent = `成功 ${display(successes)}`;
      const diagnostic = value => lossValue(value) ? (value !== 0 && Math.abs(value) < .0001 ? value.toExponential(2) : value.toFixed(4)) : '—';
      $('warmup-losses').textContent = `Loss 诊断 · Critic ${diagnostic(progress?.joint_critic_loss)} · Actor BC ${diagnostic(progress?.joint_actor_bc_loss)}`;
      $('warmup-losses').title = `Critic: ${progress?.joint_critic_loss ?? '—'} · Actor BC: ${progress?.joint_actor_bc_loss ?? '—'}`;
    }
    const streak = progress?.consecutive_joint_updates;
    const streakTarget = progress?.consecutive_joint_updates_target;
    const streakKnown = Number.isInteger(streak) && streak >= 0 && Number.isInteger(streakTarget) && streakTarget > 0;
    $('warmup-streak').textContent = streakKnown ? `连续达标 Joint Update：${streak} / ${streakTarget}` : '';
    const names = {starting:'预热模型准备中', loading:'预热模型加载中', standby:'等待开始 VLA 回合',
      waiting:'等待开始 VLA 回合', collecting:'正在采集 VLA 预热回合', awaiting_label:'等待标注本回合',
      updating:'正在更新 Actor / Critic', ready:modern ? 'Actor 已获得接管资格' : '预热完成 · 可手动进入 Stage 2',
      failed:'预热任务失败', cancelled:'预热任务已取消', closed:'预热会话已关闭', interrupted:'预热会话已中断'};
    $('warmup-state').textContent = progress ? names[progress.phase] || '等待预热状态' : '论文式预热';
    const failed = progress && ['failed','cancelled','interrupted'].includes(progress.phase);
    $('warmup-help').textContent = !available ? ''
      : !active && prerequisite ? prerequisite
      : !active && !bindingPresent ? '先填写权重路径和任务指令。'
      : !active && !supported ? '当前任务尚未提供论文式预热配置。'
      : failed ? progress.message : progress?.actor_ready
      ? (progress.manual_acceptance
        ? `Actor 版本 ${progress.manual_acceptance.policy_version} 已通过试跑验收，在线训练已启用。`
        : `Actor 已更新 ${progress.actor_updates} 次，Critic 已更新 ${progress.critic_updates} 次。`)
      : '开始推理后采集回合；两项 Loss 在连续联合更新中同时达标后完成预热。';
    if (modern && active && !failed) $('warmup-help').textContent = 'Stage 2 可随时标记采集区间；Actor 获得资格后，由执行端确认路由、同步及 gate 再接管。';
    $('warmup-help').classList.toggle('is-error', !!failed);
    if ($('preview-controls')) {
      const training = latest?.rl_training || {};
      const preview = training.actor_preview;
      const canPreview = training.control_actions?.includes('actor_preview_start');
      const decision = ['running', 'review'].includes(preview?.state);
      $('preview-controls').hidden = modern || !active || !canPreview || (progress?.actor_ready && !preview);
      for (const id of ['preview-start', 'preview-accept', 'preview-resume']) $(id).disabled = true;
      $('preview-status').textContent = preview?.state === 'accepted' ? '已确认。结束 Episode 后进入在线训练。'
        : preview?.state === 'cancelled' ? '已切回 VLA。结束 Episode 后继续预热。'
        : decision ? `Actor 版本 ${preview.policy_version} · 已完成 ${preview.chunks} 个动作块` +
            (preview.interrupted ? ' · 本次试跑有人为接管，请恢复预热。' : preview.state === 'review' ? ' · VLA 正在执行，等待确认。' : ' · 试跑中')
        : '开始推理后，可在本回合进入 Stage 2 前试跑已同步的 Actor。';
    }
    const warmupTerminalFailure = progress && ['failed','cancelled','interrupted','closed'].includes(progress.phase);
    if (active && warmupTerminalFailure) $('stage2').disabled = true;

  }

  async function execute(operation) {
    if (pending) return;
    const paperWarmup = currentWarmup();
    if (operation === 'stage2' && currentWarmup() &&
        ['failed','cancelled','interrupted','closed'].includes(latest.rlt_warmup.phase)) return;
    if (operation === 'start' && (latest?.rlt_session_active || latest?.rlt_warmup && latest?.automatic_rlt)) operation = 'stage1';
    if (operation === "start" && (latest?.inference_active || latest?.stage2_active || latest?.dagger_active)) return;
    if (operation === 'stage1' && (latest?.rl_training?.phase !== 'ready' || latest?.rl_training?.running)) return;
    if (operation === 'stage2' && (!(latest?.rl_training?.running || latest?.inference_active) || latest?.rl_training?.human_control || (latest?.rlt_session_active && latest?.rl_training?.source === 'actor') || (latest?.stage2_requires_ready && !paperWarmup && !latest?.rlt_session_active && !latest?.stage2_ready))) return;
    const daggerStart = operation === "start" && daggerEnabled;
    if (daggerStart && latest?.inference_rtc?.enabled && latest.inference_rtc.dagger_supported === false) {
      message("当前执行器尚未报告 DAgger 与 RTC 联用能力。", true); return;
    }
    const caps = latest?.capabilities || {};
    const capability = daggerStart ? "dagger" : operation === "start" ? "inference" : operation;
    if (!latest?.connected || (!caps[capability] && !(operation === "start" && !daggerStart && latest?.policy_start_supported))) {message("当前执行服务尚不支持此操作。", true); return;}
    const checkpoint = $("checkpoint").value.trim(), prompt = $("prompt").value.trim();
    const datasetName = daggerStart ? $("dataset-name").value.trim() : "";
    let recording = {};
    if (!daggerStart && ['start', 'stage1'].includes(operation)) {
      try {recording = window.ClientRollout?.startParameters() || {};}
      catch (error) {message(error.message, true); return;}
    }
    if (!checkpoint || !prompt) {message("请填写权重路径和 prompt。", true); return;}
    if (latest?.control_rates_supported === true && rateError()) {message(rateError(), true); return;}
    const execution_horizon = requireExecutionHorizon();
    if (execution_horizon === null) return;
    pending = true; controls(); message("正在提交操作，请稍候…");
    try {
      if (daggerStart && !latest?.policy_connected && latest?.policy_start_supported) {
        message("正在启动策略服务…");
        await command("/api/inference/strategy", "POST", {checkpoint_path: checkpoint, prompt, execution_horizon, ...ratePayload(), rlt_source: rltSource});
      }
      const staged = ['stage1','stage2'].includes(operation);
      const row = await command(`/api/inference/${daggerStart ? "dagger" : operation}`, "POST", {checkpoint_path: checkpoint, prompt, execution_horizon, ...ratePayload(), dataset_name: datasetName || null, ...recording, run_id: staged ? latest?.rl_training?.run_id || null : null, session_id: staged ? latest?.session_id || null : null, request_id: requestId()});
      renderStatus({...latest, ...row});
      message(row.message || "操作已提交，等待执行服务更新状态。");
    } catch (error) {message(error.message, true);}
    finally {pending = false; controls();}
  }
  async function feedback(result) {
    if (pending || !latest?.session_id || $(result === 'discard' ? 'rlt-discard' : result).disabled) return;
    const training = latest.rl_training || {};
    const handoff = result !== 'discard' && !training.actor_preview
      && (training.result_annotation_supported || training.stage2_active);
    const endRequest = handoff ? {key:stage2Key(latest), phase:'waiting', started:performance.now(),
      submitted:false, outcome:result === 'failed' ? 'failure' : 'success'} : null;
    if (endRequest) stage2End = endRequest;
    pending = true; controls();
    if (endRequest) message(stage2EndMessage());
    try {
      const row = await command("/api/inference/feedback", "POST", {result, session_id: latest.session_id, run_id: training.run_id || null, request_id: requestId()});
      if (endRequest) endRequest.submitted = true;
      renderStatus({...latest, ...row});
      message(endRequest ? stage2EndMessage() : row.message || "回合结果已提交。");
    } catch (error) {
      if (endRequest && stage2End === endRequest) {
        endRequest.submitted = true;
        if (endRequest.phase === 'waiting' && latest?.connected
            && !latest.rl_training?.phase_handoff_pending && !latest.rl_training?.control_pending) {
          endRequest.phase = 'failed';
          endRequest.error = 'Stage 2 结果未确认：' + error.message;
        }
        message(stage2EndMessage(), endRequest.phase === 'failed');
      } else message(error.message, true);
    }
    finally {pending = false; controls();}
  }
  function renderSourceAnnotation(training) {
    const dialog = $('source-dialog'), status = $('source-status');
    if (!dialog || !status) return;
    const record = training.source_annotation;
    const waiting = ['stopping','awaiting_source','stop_failed'].includes(record?.state);
    status.hidden = !record;
    const key = record ? `${training.run_id}:${record.episode_uuid}` : '';
    if (annotationKey !== key) {
      annotationKey = key; annotationDismissed = '';
      $('source-error').textContent = '';
      if (dialog.open) dialog.close();
    }
    const stopped = waiting && record.state === 'awaiting_source' && record.stop_confirmed && !training.running;
    const names = {vla:'VLA',actor:'Actor',human:'人工干预'};
    $('source-status-text').textContent = !record ? '' : record.state === 'committed'
      ? `本段已标注：${names[record.source]} · ${record.outcome === 'success' ? '成功' : '失败'}${training.phase === 'ready' ? '' : '，正在校验记录。'}`
      : record.state === 'discarded' ? '本段已弃用。'
      : record.state === 'stop_failed' ? '停止确认失败，请重试；本段尚未入池。'
      : stopped ? '本段待选择来源，尚未入池。' : '正在停止机械臂，等待执行器确认…';
    if (record?.state === 'committed' && training.background_processing) {
      const replay = training.rtc_replay || {};
      $('source-status-text').textContent += replay.state === 'processing'
        ? ` 正在整理 RTC 记录 ${replay.processed ?? 0}/${replay.chunks ?? '—'}；机械臂已释放，可复位。`
        : ' 正在校验记录和更新策略；机械臂已释放，可复位。';
    }
    $('source-open').hidden = !stopped;
    $('source-open').disabled = pending;
    $('source-retry').hidden = record?.state !== 'stop_failed';
    $('source-retry').disabled = pending;
    for (const source of ['vla','actor','human']) {
      const available = source === 'human' ? !!training.direct_intervention_supported
        : record?.execution_source === source && !training.direct_intervention;
      $('source-'+source).disabled = pending || !stopped || !available;
      $('source-'+source).title = available ? '' : source === 'human' ? '当前任务未提供实测干预记录' : '本段实际控制来源与此选项不同';
    }
    if (stopped) {
      $('source-outcome').textContent = record.outcome === 'success' ? '本段成功' : '本段失败';
      $('source-context').textContent = `实际策略：${names[record.execution_source] || '待确认'} · 若执行时有人拖拽，请选“人工干预”。`;
      if (!dialog.open && annotationDismissed !== key) dialog.showModal?.();
    } else if (dialog.open) dialog.close();
  }
  async function labelSource(source) {
    const record = latest?.rl_training?.source_annotation;
    if (pending || record?.state !== 'awaiting_source' || !record.stop_confirmed) return;
    const key = annotationKey;
    pending = true; $('source-error').textContent = ''; controls();
    try {
      const row = await command('/api/inference/rlt/control','POST', {action:'label_source',source,
        session_id:latest.session_id,run_id:latest.rl_training.run_id,request_id:requestId()});
      renderStatus({...latest,...row});
      message('来源已保存，记录通过校验后进入回放池。');
    } catch(error) {
      if (annotationKey === key) $('source-error').textContent = error.message;
    } finally {pending = false; controls();}
  }
  async function daggerControl(action, disableAfterFinish = false) {
    if (pending || !latest?.dagger?.session_id) return;
    if (action === 'discard_session' && !window.confirm('确认丢弃本轮 DAgger？将停止执行并结束整段录制，本轮不转换、不上传。原始数据会保留。')) return;
    if (action === 'discard_session') discardRetrySession = latest.dagger.session_id;
    pending = true; controls();
    const messages = {takeover: "正在切换人工接管，等待状态显示人工纠偏中再拖动…", resume: "正在保留纠偏并接回策略…",
      save: "正在保留本段纠偏并暂停…", discard: "正在丢弃本段纠偏并暂停…", finish: "正在保留纠偏并结束采集…",
      discard_session: "正在停止执行并丢弃整轮数据，请等待确认…"};
    message(messages[action]);
    try {
      const body = {action, session_id: latest.dagger.session_id, request_id: requestId()};
      if (action === 'discard_session') {
        // Resolve the recorder identity on every click, including after reload
        // and a start response lost before this browser learned the Rollout ID.
        const snapshot = await command('/api/inference/rollouts');
        const current = snapshot.current;
        if (!current || current.operation !== 'dagger' || (activeBackend && current.backend !== activeBackend))
          throw Error('无法确认当前 DAgger 整段录制；本次未确认丢弃，请勿按正常保存结束。');
        if (latest.rollout ? latest.rollout.id !== current.id : current.dagger_session_id !== latest.dagger.session_id)
          throw Error('当前录制已经变化，本次未确认丢弃，请刷新状态后重试。');
        body.rollout_id = current.id;
      }
      if (latest.rlt_session_active) body.run_id = latest.rl_training?.run_id || null;
      let row = await command("/api/inference/dagger/control", "POST", body);
      if (action === 'discard_session') discardRetrySession = null;
      renderStatus({...latest, ...row});
      const revision = row.requested_revision;
      if (revision != null && !body.run_id) {
        const deadline = performance.now() + 15000;
        while (performance.now() < deadline) {
          const result = row.last_control_result || {};
          if (result.revision === revision) {
            if (!result.ok) throw Error(row.message || "接管切换失败，请检查执行状态。");
            break;
          }
          if (Number(row.control_revision) > revision) throw Error("控制操作已被更新请求替代，请确认当前控制权。");
          if (row.handoff?.revision === revision && row.handoff.phase === 'arming_recording')
            message('人工控制已切换，正在确认纠偏录制就绪…');
          else message(messages[action]);
          await new Promise(resolve => setTimeout(resolve, 80));
          row = await command('/api/inference/dagger/status' + (activeBackend ? '?backend=' + encodeURIComponent(activeBackend) : ''));
          renderStatus({...latest, ...row});
        }
        if (row.last_control_result?.revision !== revision) throw Error('等待控制切换确认超时；请以当前控制权状态为准，不要重复点击。');
      }
      if (disableAfterFinish) {
        const deadline = performance.now() + 15000;
        while (row.dagger_active && row.dagger?.session_id === body.session_id && performance.now() < deadline) {
          await new Promise(resolve => setTimeout(resolve, 150));
          row = await command('/api/inference/dagger/status' + (activeBackend ? '?backend=' + encodeURIComponent(activeBackend) : ''));
        }
        if (row.dagger_active !== false || row.dagger?.session_id !== body.session_id)
          throw Error('尚未确认该 DAgger 会话结束，请刷新状态。');
        daggerEnabled = false;
        renderStatus({...latest, ...row});
        message("DAgger 已关闭，下次开始推理将使用普通推理。");
        return;
      }
      const timing = row.handoff?.ready_ms;
      const suffix = Number.isFinite(timing) ? `（执行器确认 ${Math.round(timing)} ms）` : '';
      message(action === 'takeover' && row.dagger?.mode === 'human' && !row.preparing
        ? '人工接管与纠偏录制已就绪。' + suffix
        : action === 'resume' && !row.preparing ? '策略控制已接回，等待基于当前观测的首个新动作。' + suffix
        : row.preparing ? messages[action] : row.message || '操作已确认。' + suffix);
    } catch (error) {
      message(action === 'discard_session' ? '丢弃尚未完整确认：' + error.message + '。请勿按正常保存结束；机械臂是否停止请以执行状态为准。' : error.message, true);
    }
    finally {pending = false; controls();}
  }
  function setControlMode(row) {
    if (latest) latest.control_mode = row.mode;
  }
  async function nativeControl(operation) {
    if (pending) return;
    pending = true; controls();
    message(operation === "enable" ? "正在启动与恢复 CAN、相机和双臂控制器…" : operation === "prepare" ? latest?.arm_prepare_after_discard ? "正在弃用未标注回合，随后进行机械臂预备…" : "正在进入推理准备位姿…" : operation === "reset" ? "正在暂停推理并返回合拢位置…" : "正在暂停推理…");
    try {
      renderStatus(await command(`/api/inference/${operation}`, "POST", {}));
    } catch (error) {message(error.message, true);}
    finally {pending = false; controls();}
  }
  $("pause").onclick = () => latest?.rlt_session_active && !latest?.stage2_preparing ? rltControl('stop') : nativeControl("pause");
  function updatePromptCount() {
    $("prompt-count").textContent = `${$("prompt").value.length} / ${$("prompt").maxLength}`;
  }
  async function loadTrainingSources(force = false) {
    if (!visible || !api || latest?.supports_stage2 === false || !latest?.rlt?.enabled || !latest?.stage2_requires_ready) return;
    const checkpoint = $('checkpoint').value.trim(), prompt = $('prompt').value.trim();
    if (!checkpoint || !prompt) return;
    const key = `${activeBackend || ''}\n${checkpoint}\n${prompt}`;
    if (!force && key === sourceKey) return;
    if (key !== sourceKey && !latest?.automatic_rlt) {
      sourceOptions = [];
      sourceMessage = '';
      sourceChosen = false;
      rltSource = 'initial';
    }
    sourceKey = key;
    const rev = ++sourceRevision, backend = activeBackend;
    const query = `checkpoint_path=${encodeURIComponent(checkpoint)}&prompt=${encodeURIComponent(prompt)}` +
      (backend ? `&backend=${encodeURIComponent(backend)}` : '');
    try {
      const row = await command('/api/inference/rlt/sources?' + query);
      if (rev !== sourceRevision || backend !== activeBackend) return;
      sourceOptions = row.options || [];
      sourceMessage = row.message || '';
      if (!latest?.automatic_rlt && (!sourceChosen || !sourceOptions.some(option => option.id === rltSource))) rltSource = row.enabled ? (row.default_selection || 'initial') : 'continue';
      controls();
    } catch (error) {
      if (rev === sourceRevision) {
        sourceKey = '';
        $('rlt-source-help').textContent = '读取训练起点失败：' + error.message;
      }
    }
  }
  async function command(path, method = "GET", body) {
    if (method !== "GET" && activeBackend && path.startsWith("/api/inference/") && path !== "/api/inference/backend" && !path.startsWith("/api/inference/dagger/episodes")) {
      path += (path.includes("?") ? "&" : "?") + "backend=" + encodeURIComponent(activeBackend);
    }
    const rev = version, writes = method !== 'GET';
    if (writes) statusRevision++;
    try {
      const row = await api(path, method, body);
      if (rev !== version) throw Error('页面已切换，正在同步当前操作状态。');
      return row;
    } catch (error) {
      // Reconcile failed writes: the server may have accepted a timed-out request.
      // Do not retry the mutation or allow an old poll to restore stale locks.
      if (writes && rev === version) {
        try {
          const state = await request('/api/inference/status');
          if (rev === version) renderStatus(state);
        } catch (_) {
          if (stage2Ending() && rev === version)
            renderStatus({...latest, connected:false, executor_connected:false, capabilities:{}, strategy_start_supported:false});
        }
      }
      throw error;
    } finally { if (writes) statusRevision++; }
  }
  if ($('rtc-enabled')) $('rtc-enabled').onchange = async () => {
    if (pending) return;
    const enabled = $('rtc-enabled').checked;
    pending = true; controls(); message('正在保存 RTC 设置…');
    try {
      const row = await command('/api/inference/rtc', 'POST', {enabled});
      renderStatus(row); message(row.message || 'RTC 设置已保存。');
    } catch (error) {message(error.message, true);}
    finally {pending = false; controls();}
  };
  if ($('training-rtc-enabled')) $('training-rtc-enabled').onchange = async () => {
    if (pending) return;
    const enabled = $('training-rtc-enabled').checked, checkpoint_path = $('checkpoint').value.trim();
    if (enabled && !checkpoint_path) {controls(); message('请先填写 training-time RTC 权重路径。', true); return;}
    pending = true; controls(); message('正在校验 Training RTC 权重并保存设置…');
    try {
      const row = await command('/api/inference/training-rtc', 'POST', {enabled, checkpoint_path: checkpoint_path || null});
      renderStatus(row); message(row.message || 'Training RTC 设置已保存。');
    } catch (error) {message(error.message, true);}
    finally {pending = false; controls();}
  };
  if ($('rlt-enabled')) $('rlt-enabled').onchange = async () => {
    if (pending) return;
    const enabled = $('rlt-enabled').checked;
    pending = true; controls(); message(enabled ? '正在启用在线 RLT…' : '正在关闭在线 RLT，保存训练状态…');
    try {
      const row = await command('/api/inference/rlt', 'POST', {enabled});
      sourceOptions = []; sourceMessage = ''; sourceKey = '';
      renderStatus(row);
      if (enabled) await loadTrainingSources(true);
      message(row.message || 'RLT 设置已保存。');
    } catch (error) {message(error.message, true);}
    finally {pending = false; controls();}
  };
  $("backend").onchange = async () => {
    if (pending || $("backend").disabled) return;
    const backend = $("backend").value, expected = activeBackend;
    selectionRevision++; pending = true; controls();
    message("正在切换推理后端…");
    try {
      const row = await command("/api/inference/backend", "POST", {backend, expected_backend: expected});
      renderStatus(row); message(row.message || "推理后端已切换。");
    } catch (error) {$("backend").value = activeBackend; message(error.message, true);}
    finally {pending = false; controls();}
  };
  $("checkpoint").addEventListener("input", () => {checkpointFilled = true;});
  $("prompt").addEventListener("input", () => {promptFilled = true; updatePromptCount();});
  $("dataset-name").addEventListener("input", () => {datasetNameFilled = true;});
  for (const id of ['checkpoint','prompt']) $(id).addEventListener('change', () => void loadTrainingSources(true));
  $('rlt-measured-critic').onchange = () => {
    if (!$('rlt-measured-critic').disabled) measuredCriticDraft = $('rlt-measured-critic').checked;
  };
  $('rlt-source').onchange = () => {
    if ($('rlt-source').disabled) return;
    rltSource = $('rlt-source').value || 'continue';
    sourceChosen = true;
    controls();
  };
  async function prepareStrategy(warmup = false) {
    if ($(warmup ? "warmup" : "strategy").disabled) return;
    if (warmup) {rltSource = 'paper_warmup'; sourceChosen = true;}
    const checkpoint = $("checkpoint").value.trim();
    if (!checkpoint) {message("请先填写权重路径。", true); return;}
    if (latest?.control_rates_supported === true && rateError()) {message(rateError(), true); return;}
    const execution_horizon = requireExecutionHorizon();
    if (execution_horizon === null) return;
    const body = {checkpoint_path: checkpoint, prompt: $("prompt").value.trim(), execution_horizon, ...ratePayload(),
      rlt_source: latest?.supports_stage2 === false || latest?.rlt?.enabled === false ? 'continue' : rltSource};
    if (body.rlt_source === 'paper_warmup' && !$('rlt-measured-critic').disabled) {
      body.critic_use_measured_positions = measuredCriticDraft;
    }
    pending = true; controls(); message("正在连接执行服务并加载模型，请稍候…");
    try { const row = await command("/api/inference/strategy", "POST", body); renderStatus({...latest, ...row}); message(row.message || "策略服务已启动。"); }
    catch (error) { message(error.message, true); }
    finally { pending = false; controls(); }
  };
  for (const [id, value] of [['model-hz','30'],['publish-hz','200']]) {
    if (!$(id).value) $(id).value=value;
    $(id).addEventListener('input',()=>{ratesDirty=true;controls();});
  }
  $('rates-reset').onclick=()=>{if ($('rates-reset').disabled) return; $('model-hz').value=String(latest?.default_model_hz??30); $('publish-hz').value=String(latest?.default_publish_hz??200);ratesDirty=true;controls();};
  $('rates-apply').onclick=async()=>{
    if ($('rates-apply').disabled) return;
    pending=true;controls();message('正在应用推理频率…');
    try {const row=await command('/api/inference/settings','POST',rateValues());ratesDirty=false;renderStatus({...latest,...row});message(row.message||'频率设置已生效。');}
    catch(error){message(error.message,true);}finally{pending=false;controls();}
  };
  $("strategy").onclick = () => prepareStrategy();
  $("warmup").onclick = () => prepareStrategy(true);
  $("execution-horizon").addEventListener("input", () => {horizonDirty = true; controls();});
  $("execution-apply").onclick = async () => {
    if ($("execution-apply").disabled) return;
    const execution_horizon = requireExecutionHorizon();
    if (execution_horizon === null) return;
    pending = true; controls(); message("正在应用执行步长…");
    try {
      const row = await command("/api/inference/settings", "POST", {execution_horizon});
      horizonDirty = false; renderStatus({...latest, ...row}); message(row.message || "执行步长已生效。");
    } catch (error) {message(error.message, true);}
    finally {pending = false; controls();}
  };
  $("start").onclick = () => execute("start");
  $("strategy-stop").onclick = async () => {
    if ($("strategy-stop").disabled) return;
    const rollout = window.ClientRollout;
    let result = null;
    if (rollout?.isRecording()) {
      result = await rollout.chooseResult('关闭策略并保存本轮');
      if (!result) {message("已取消关闭策略。"); return;}
    }
    strategyClosing = true; pending = true; controls();
    message(result ? "正在保存本轮结果并关闭策略…" : "正在暂停推理、保留当前纠偏并关闭策略…");
    try {
      if (result && !(await rollout.endActive(result))) throw new Error("本轮保存失败，策略未关闭。");
      const row = await command("/api/inference/strategy/stop", "POST", {});
      strategyClosing = false;
      renderStatus(row); message(row.message || (result ? "本轮已保存，策略已关闭。" : "策略已关闭。"));
      void loadTrainingSources(true);
    } catch (error) {strategyClosing = false; if (latest) renderStatus(latest); message(error.message, true);}
    finally {strategyClosing = false; pending = false; controls();}
  };
  $("stage2").onclick = () => execute("stage2");
  for (const [id, action] of Object.entries({
  })) {
    const button = $(id);
    if (button) button.onclick = () => { if (!button.disabled) return rltControl(action); };
  }
  if ($('stage2-end')) $('stage2-end').onclick = () => void rltControl('stage2_end');
  if ($('episode-end')) $('episode-end').onclick = () => void rltControl('episode_end');
  $("dagger").onclick = () => {
    if ($("dagger").disabled) return;
    if (latest?.dagger_active) {
      if (window.confirm("结束并保存本轮 DAgger 采集，同时关闭 DAgger？"))
        return daggerControl("finish", true);
      return;
    }
    daggerEnabled = !daggerEnabled;
    renderDaggerStatus(); controls();
    message(daggerEnabled ? "DAgger 已启用。点击“开始推理”执行策略，再点击“拖动接管”进行纠偏。" : "DAgger 已关闭，下次开始推理将使用普通推理。");
  };
  $('episode-dataset').onchange = () => {
    episodeDataset = $('episode-dataset').value;
    renderEpisodes();
  };
  for (const button of document.querySelectorAll("[data-dagger-filter]")) {
    button.onclick = () => {
      episodeFilter=button.dataset.daggerFilter;
      for (const item of document.querySelectorAll("[data-dagger-filter]")) {const selected=item===button;item.classList.toggle("is-selected",selected);item.setAttribute("aria-pressed",String(selected));}
      renderEpisodes();
    };
  }
  $("episode-list").onclick = async event => {
    const retry=event.target.closest("[data-dagger-retry]"), copy=event.target.closest("[data-dagger-copy]");
    const deletion=event.target.closest("[data-dagger-delete]");
    if(deletion && !episodeBusy) {
      episodeBusy=true;renderEpisodes();
      try {
        const result=await command(`/api/inference/dagger/episodes/${encodeURIComponent(deletion.dataset.daggerDelete)}/delete`,"POST",{});
        const row=episodeRows.find(item=>item.id===deletion.dataset.daggerDelete);
        if(row)Object.assign(row,{delete_requested:true,delete_pending:!result.deleted,delete_error:null});
        message(result.message || "已提交删除，本地及已上传副本将移入回收站。");
      } catch(error){message(error.message,true);}finally{episodeBusy=false;renderEpisodes();}
    } else if (retry && !episodeBusy) {
      episodeBusy=true;renderEpisodes();
      try {await command(`/api/inference/dagger/episodes/${encodeURIComponent(retry.dataset.daggerRetry)}/retry`,"POST",{});message("已重新加入保存或上传队列。");}
      catch(error){message(error.message,true);}finally{episodeBusy=false;renderEpisodes();}
    } else if(copy) {
      try {
        if(navigator.clipboard && window.isSecureContext) await navigator.clipboard.writeText(copy.dataset.daggerCopy);
        else {const area=document.createElement("textarea");area.value=copy.dataset.daggerCopy;area.style.position="fixed";area.style.opacity="0";document.body.append(area);area.select();document.execCommand("copy");area.remove();}
        message("已复制数据路径。");
      } catch {message("复制失败，请直接选择表格中的路径。",true);}
    }
  };
  for (const action of ["takeover", "resume", "save", "discard", "finish", "discard-session"]) {
    $("dagger-" + action).onclick = () => daggerControl(action.replace('-', '_'));
  }
  for (const action of ['vla','stop']) if ($('rlt-'+action)) $('rlt-'+action).onclick = () => void rltControl(action);
  if ($('rlt-reset')) $('rlt-reset').onclick = () => void rltControl('episode_reset');
  if ($('rlt-discard')) $('rlt-discard').onclick = () => feedback('discard');
  $("failed").onclick = () => void feedback("failed");
  $("success").onclick = () => void feedback("success");
  for (const source of ['vla','actor','human']) if ($('source-'+source))
    $('source-'+source).onclick = () => void labelSource(source);
  const dismissAnnotation = () => {annotationDismissed = annotationKey; $('source-dialog').close();};
  if ($('source-later')) $('source-later').onclick = dismissAnnotation;
  if ($('source-dialog')) $('source-dialog').addEventListener('cancel', event => {event.preventDefault(); dismissAnnotation();});
  if ($('source-open')) $('source-open').onclick = () => {annotationDismissed = ''; renderSourceAnnotation(latest?.rl_training || {});};
  if ($('source-retry')) $('source-retry').onclick = () => void rltControl('episode_end');
  $("preview-toggle").onclick = () => {
    paused = !paused; $("preview-toggle").textContent = paused ? "恢复预览" : "暂停预览";
    $("camera-status").textContent = paused ? "预览已暂停" : "正在恢复预览";
  };
  function deactivate() {
    if ($('source-dialog')?.open) $('source-dialog').close();
    annotationKey = annotationDismissed = '';
    window.TrainingLossCharts?.deactivate();
    window.ClientRollout?.deactivate();
    visible = false; version++; sourceRevision++; sourceKey = "";
    clearTimeout(telemetryTimer); clearTimeout(cameraTimer); clearTimeout(statusTimer); clearTimeout(episodeTimer);
    for (const controller of controllers) controller.abort();
    controllers.clear(); jointCharts.disconnect();
    for (const view of cameraViews) {if (view.url) URL.revokeObjectURL(view.url); view.url = null;}
  }
  async function activate(apiFn, settings) {
    deactivate(); api = apiFn; config = settings; visible = true;
    const rev = version; latest = null; datasetNameFilled = false;
    paused = false; $("preview-toggle").textContent = "暂停预览";
    createCameras(); jointCharts.reset(); controls();
    window.ClientRollout?.activate(api);
    window.TrainingLossCharts?.activate(api);
    void pollStatus(rev); void pollCameras(rev); void pollJoints(rev); void pollEpisodes(rev);
  }
  window.addEventListener("rollout-state-changed", controls);
  window.addEventListener("robot-controls-changed", controls);
  return {activate, deactivate, setControlMode, isBusy: () => pending || episodeBusy || stage2Ending(),
    getDraft: () => ({backend: activeBackend, daggerEnabled,
      ...Object.fromEntries(['checkpoint','prompt','execution-horizon','dataset-name','model-hz','publish-hz'].map(id => [id, $(id).value]))})};
})();
