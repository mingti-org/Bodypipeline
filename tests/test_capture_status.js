'use strict';
const assert = require('node:assert/strict');
const fs = require('node:fs');
const vm = require('node:vm');
const test = require('node:test');

function page() {
  const source = fs.readFileSync('pipeline/web/app.js', 'utf8');
  const elements = new Map();
  const context = vm.createContext({
    $: id => {
      if (!elements.has(id)) elements.set(id, {dataset: {}, hidden: false});
      return elements.get(id);
    },
    captures: [], config: {}, busy: false, window: {},
    active: null, liveCapture: null, lastCompletedCapture: null,
    currentCapture() {return context.active;},
    captureEpisodeName: () => 'episode69',
    updateCaptureClock() {},
  });
  vm.runInContext(source.slice(source.indexOf('function captureStatusText('), source.indexOf('async function refresh()')), context);
  return {context, elements, render: () => context.renderCaptureStatus()};
}

const warning = {state: 'warning', streams: [], threshold_ms: 100};
const saved = {id: 'one', state: 'SAVED', started_at: 100, stopped_at: 201.7,
  conversion_state: 'DONE', capture_quality: warning};

test('completed episode quality does not persist as a live alert', () => {
  const ui = page();
  ui.context.liveCapture = saved;
  ui.context.lastCompletedCapture = saved;
  ui.context.captures = [saved];
  ui.render();
  assert.equal(ui.elements.get('capture-quality').hidden, true);
  assert.equal(ui.elements.get('capture-recent').dataset.warning, false);
  assert.equal(ui.elements.get('capture-recent').textContent, '上一条 episode69 · 101.7 秒 · 转换完成');
  assert.equal(saved.capture_quality.state, 'warning');
  ui.context.active = {state: 'STARTING'};
  ui.render();
  assert.equal(ui.elements.get('capture-quality').hidden, true);
});

test('current recording errors remain visible and clear when recording ends', () => {
  const ui = page();
  ui.context.active = {state: 'RECORDING', capture_quality: {state: 'error', error: 'write failed', streams: []}};
  ui.render();
  assert.equal(ui.elements.get('capture-quality').hidden, false);
  assert.equal(ui.elements.get('capture-quality-summary').textContent, 'write failed');
  ui.context.active = null;
  ui.render();
  assert.equal(ui.elements.get('capture-quality').hidden, true);
});

test('actual capture and conversion failures remain visible', () => {
  const ui = page();
  ui.context.lastCompletedCapture = {...saved, conversion_state: 'FAILED'};
  ui.render();
  assert.equal(ui.elements.get('capture-recent').dataset.warning, true);
  assert.match(ui.elements.get('capture-recent').textContent, /转换失败/);
  ui.context.lastCompletedCapture = {...saved, capture_failed: true};
  ui.render();
  assert.match(ui.elements.get('capture-recent').textContent, /采集未完整结束/);
  ui.context.lastCompletedCapture = null;
  ui.render();
  assert.equal(ui.elements.get('capture-recent').dataset.warning, false);
});
