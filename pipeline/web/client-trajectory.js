(() => {
  'use strict';
  const $ = id => document.getElementById(id);
  let scene = null, model = null, generation = 0, active = false, timer = null, controller = null;
  let captureID = null, lastSample = null, sampleChangedAt = 0;
  let meshController = null;
  const cards = [];
  const status = text => { $('trajectory-status').textContent = text; };
  function missing(message) {
    scene?.gap(); status(message);
    for (const card of cards) { card.position.textContent = '—'; card.raw.textContent = '等待新鲜反馈'; }
  }
  function buildCards() {
    cards.length = 0; $('trajectory-readouts').replaceChildren();
    for (const [index, instance] of model.instances.entries()) {
      const card = document.createElement('div'); card.className = 'trajectory-card';
      const heading = document.createElement('strong'); heading.textContent = instance.label;
      heading.className = 'trajectory-arm-' + (index % 4);
      const frame = document.createElement('span'); frame.textContent = instance.tool.label + (instance.calibrated ? ' · 公共坐标系 / m' : ' · 本臂基座坐标 / m');
      const position = document.createElement('output'); position.textContent = '—';
      const raw = document.createElement('span'); raw.textContent = '等待新鲜反馈';
      card.append(heading, frame, position, raw); $('trajectory-readouts').append(card);
      cards.push({position, raw});
    }
  }
  async function read(path, signal) {
    const response = await fetch(path, {signal, cache: 'no-store'});
    if (!response.ok) throw Error(response.status === 401 ? '登录已过期' : `数据暂不可用（${response.status}）`);
    return response.json();
  }
  async function poll(epoch) {
    if (!active || epoch !== generation || document.hidden || !scene) return;
    const request = new AbortController(); controller = request;
    const timeout = setTimeout(() => request.abort(), 1500);
    try {
      const snapshot = await read('/api/joints', request.signal);
      if (!active || epoch !== generation) return;
      const sample = snapshot.sample_id ?? snapshot.timestamp;
      if (sample != null && sample !== lastSample) { lastSample = sample; sampleChangedAt = performance.now(); }
      if (sample == null || performance.now() - sampleChangedAt > 600) {
        missing('反馈已过期'); return;
      }
      const positions = scene.update(snapshot);
      const valid = positions.filter(Boolean).length;
      status((snapshot.simulated ? '模拟数据 · ' : '实时反馈 · ') + valid + ' / ' + positions.length + ' 臂');
      const values = new Map((snapshot.names || []).map((name, i) => [name, snapshot.positions?.[i]]));
      for (const [i, point] of positions.entries()) {
        cards[i].position.textContent = point ? point.map((v, axis) => 'XYZ'[axis] + ' ' + v.toFixed(3)).join('   ') : '—';
        const raw = model.instances[i].telemetry.map(name => {
          const value = values.get(name);
          return name + ': ' + (typeof value === 'number' && Number.isFinite(value) ? value.toFixed(3) : '—');
        });
        cards[i].raw.textContent = point ? raw.join(' · ') : '反馈缺失或过期';
      }
      $('trajectory-count').textContent = scene.arms.map(arm => arm.spec.label + ' ' + arm.trail.count).join(' / ') + ' 段';
    } catch (error) {
      if (active && epoch === generation) missing(error.name === 'AbortError' ? '反馈超时' : error.message);
    } finally {
      clearTimeout(timeout);
      if (controller === request) controller = null;
      if (active && epoch === generation && !document.hidden) timer = setTimeout(() => poll(epoch), 100);
    }
  }
  async function activate() {
    deactivate(); active = true;
    const epoch = generation;
    if (document.hidden) return;
    if (!scene) {
      const request = new AbortController(); controller = request;
      const timeout = setTimeout(() => request.abort(), 10000);
      status('加载三维视图…');
      try {
        const description = await read('/api/robot-model', request.signal);
        if (!active || epoch !== generation) return;
        model = description;
        $('trajectory-notes').textContent = description.available ? description.notes.join(' ') : description.reason;
        $('trajectory-body').hidden = !description.available;
        $('trajectory-actions').hidden = !description.available;
        if (!description.available) { status('模型未就绪'); return; }
        const {RobotScene} = await import('/assets/robot-scene.js');
        if (!active || epoch !== generation) return;
        scene = new RobotScene($('trajectory-world'), model);
        $('trajectory-model').textContent = model.name;
        buildCards();
        meshController = new AbortController();
        const current = scene;
        void scene.loadMeshes(meshController.signal).then(failures => {
          if (scene !== current) return;
          if (failures.length || model.missing_meshes.length) $('trajectory-notes').textContent += ' 部分外观网格缺失，关节骨架仍可显示。';
        });
        scene.renderer.domElement.addEventListener('webglcontextlost', event => {
          event.preventDefault(); deactivate(); status('三维图形上下文丢失，请刷新页面');
        });
      } catch (error) {
        if (active && epoch === generation) {
          status('三维视图不可用'); $('trajectory-notes').textContent = '模型或 WebGL 加载失败：' + error.message;
        }
        return;
      } finally { clearTimeout(timeout); if (controller === request) controller = null; }
    }
    if (active && epoch === generation) { scene.resize(); scene.setActive(true); void poll(epoch); }
  }
  function deactivate() {
    active = false; generation += 1; clearTimeout(timer); timer = null;
    controller?.abort(); controller = null; lastSample = null; sampleChangedAt = 0;
    scene?.setActive(false); scene?.gap();
  }
  function reset() {
    deactivate(); meshController?.abort(); scene?.dispose(); scene = null; model = null; captureID = null;
    cards.length = 0; $('trajectory-readouts')?.replaceChildren();
  }
  function setCapture(row) {
    if (row?.state !== 'RECORDING' || row.id === captureID) return;
    captureID = row.id; scene?.clear(); $('trajectory-count').textContent = '0 段';
  }
  function clear() { scene?.clear(); $('trajectory-count').textContent = '0 段'; }
  document.addEventListener('DOMContentLoaded', () => {
    $('trajectory-fit').onclick = () => scene?.fit();
    $('trajectory-clear').onclick = clear;
    $('trajectory-view').onchange = event => {
      if (!scene) return;
      const value = event.target.value;
      const direction = {iso: [1.2, -1.5, 1], top: [.001, 0, 1], front: [1, 0, .001], side: [0, -1, .001]}[value];
      scene.fit();
      const distance = scene.camera.position.distanceTo(scene.controls.target);
      const norm = Math.hypot(...direction);
      scene.camera.position.set(...direction.map((v, i) => scene.controls.target.getComponent(i) + v / norm * distance));
      scene.controls.update();
    };
    $('trajectory-fullscreen').onclick = async () => {
      try {
        if (document.fullscreenElement) await document.exitFullscreen();
        else await $('capture-trajectory').requestFullscreen();
      } catch { status('当前浏览器不支持全屏'); }
    };
  });
  document.addEventListener('visibilitychange', () => {
    const resume = active;
    if (document.hidden) { clearTimeout(timer); controller?.abort(); scene?.setActive(false); scene?.gap(); }
    else if (resume) void activate();
  });
  window.addEventListener('pagehide', reset);
  window.ClientTrajectory = {activate, deactivate, reset, setCapture};
})();
