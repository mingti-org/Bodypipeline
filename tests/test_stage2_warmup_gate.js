"use strict";
const assert = require("node:assert/strict");
const fs = require("node:fs");
const vm = require("node:vm");
const test = require("node:test");
const {webcrypto} = require("node:crypto");

function page() {
  const elements = new Map();
  const document = {
    getElementById(id) {
      if (!elements.has(id)) elements.set(id, {
        value: "", maxLength: 2000, listeners: {}, addEventListener(type, fn) {this.listeners[type] = fn;},
        attributes: {}, setAttribute(name, value) {this.attributes[name] = value;},
        classList: {toggle() {}},
      });
      return elements.get(id);
    },
    querySelectorAll() {return [];},
  };
  let confirmed = true;
  const context = vm.createContext({document, crypto: webcrypto, performance, setTimeout, window: {addEventListener() {}, confirm: () => confirmed}});
  const source = fs.readFileSync("pipeline/web/client-inference.js", "utf8")
    .replace("return {activate, deactivate,", "return {setSources: rows => {sourceOptions = rows;}, renderStatus, bindApi: fn => {api = fn;}, activate, deactivate,");
  vm.runInContext(source, context);
  // Existing control tests explicitly supply a valid step count.
  elements.get("inf-execution-horizon").value = "10";
  return {
    sources: context.window.ClientInference.setSources,
    render: context.window.ClientInference.renderStatus,
    disabled: id => !!elements.get("inf-" + id).disabled,
    text: id => elements.get("inf-" + id).textContent,
    title: id => elements.get("inf-" + id).title,
    attr: (id, name) => elements.get("inf-" + id).attributes[name],
    click: id => elements.get("inf-" + id).onclick(),
    bindApi: context.window.ClientInference.bindApi,
    fill: (id, value) => {const el = elements.get("inf-" + id); el.value = value; el.listeners.input?.();},
    value: id => elements.get("inf-" + id).value,
    check: (id, value) => {elements.get("inf-" + id).checked = value;},
    checked: id => !!elements.get("inf-" + id).checked,
    change: id => elements.get("inf-" + id).onchange(),
    confirm: value => {confirmed = value;},
    hidden: id => !!elements.get("inf-" + id).hidden,
    rollout: value => {context.window.ClientRollout = {isRecording:()=>false,isBusy:()=>false,...value};},
  };
}

function ready(overrides = {}) {
  return {connected: true, policy_connected: true,
    execution_horizon: 10, execution_horizon_supported: true, execution_horizon_max: 50,
    capabilities: {inference: true, dagger: true},
    robot_enable_supported: true, robot_enabled: true, arm_state: "prepared",
    dagger_controls: ["takeover", "resume", "save", "discard", "finish"],
    checkpoint_path: "/weights/one", prompt: "Pour water.", ...overrides};
}

function warmup(overrides = {}) {
  return ready({rlt:{available:true,enabled:true}, rlt_session_active:true,
    stage2_requires_ready:true, stage2_ready:false, stage2_active:true,
    session_id:'42', feedback_allowed:true, capabilities:{stage1:true,stage2:true},
    rlt_warmup:{schema:'replay_chunks_critic_updates_v1',phase:'collecting',actor_ready:false,actor_eligible:false},
    rl_training:{run_id:'run',running:true,phase:'running',source:'vla',
      stage2_active:false,stage2_segment_id:0, control_actions:['stage2_start','stage2_end','discard'],
      insertion_phase:{required:true,started:false}}, ...overrides});
}

test('warmup can enter a Stage 2 segment before actor readiness and carries episode identity', async () => {
  const ui=page(), calls=[], state=warmup();
  ui.render(state);
  assert.equal(ui.disabled('stage2'), false);
  assert.equal(ui.disabled('success'), true);
  assert.equal(ui.disabled('failed'), true);
  assert.equal(ui.disabled('rlt-discard'), false);
  assert.match(ui.text('warmup-help'), /Actor 获得资格后/);
  ui.bindApi(async (path,method,body) => {calls.push({path,body});return {
    ...state, stage2_segment_active:true,
    rl_training:{...state.rl_training,stage2_active:true,stage2_segment_id:1}};});
  await ui.click('stage2');
  assert.equal(calls.length,1);
  assert.equal(calls[0].path,'/api/inference/stage2');
  assert.equal(calls[0].body.run_id,'run');
  assert.equal(calls[0].body.session_id,'42');
  assert.equal(ui.disabled('stage2'),true);
  assert.equal(ui.disabled('stage2-end'),false);
  assert.equal(ui.disabled('success'),false);
});

test('only paper warmup bypasses the standby readiness UI guard', async () => {
  for (const paper of [true,false]) {
    const ui=page(),calls=[];
    const state=warmup({rlt_session_active:false,automatic_rlt:paper,inference_active:true,rlt_warmup:paper?{phase:'collecting',actor_ready:false}:null});
    ui.render(state);
    assert.equal(ui.disabled('stage2'),!paper);
    ui.bindApi(async (path,method,body) => {calls.push(body);return state;});
    await ui.click('stage2');
    assert.equal(calls.length,paper?1:0);
  }
});

test('ended segment can be labeled and a new episode loses label eligibility', () => {
  const ui=page(),state=warmup();
  ui.render({...state,stage2_segment_active:false,rl_training:{...state.rl_training,stage2_segment_id:1}});
  assert.equal(ui.disabled('success'),false);
  assert.equal(ui.disabled('failed'),false);
  assert.equal(ui.disabled('stage2-end'),true);
  ui.render({...state,session_id:'43'});
  assert.equal(ui.disabled('success'),true);
  assert.equal(ui.disabled('failed'),true);
});

for (const variant of ['denied','human','recorded','idle','disconnected']) {
  test('segment feedback respects '+variant, () => {
    const ui=page(),state=warmup();
    const row={...state,rl_training:{...state.rl_training,stage2_segment_id:1}};
    if(variant==='denied') row.feedback_allowed=false;
    if(variant==='human') row.rl_training.human_control=true;
    if(variant==='recorded') row.feedback_recorded=true;
    if(variant==='idle') row.rl_training.running=false;
    if(variant==='disconnected') row.connected=false;
    ui.render(row);
    assert.equal(ui.disabled('success'),true);
    assert.equal(ui.disabled('failed'),true);
  });
}

for (const phase of ['failed','cancelled','interrupted','closed']) {
  test('terminal warmup '+phase+' cannot start a segment', async () => {
    const ui=page(),calls=[],state=warmup({rlt_warmup:{phase,actor_ready:false}});
    ui.render(state);
    ui.bindApi(async () => {calls.push(true);return state;});
    assert.equal(ui.disabled('stage2'),true);
    await ui.click('stage2');
    assert.equal(calls.length,0);
  });
}

test('RTC capability restriction keeps warmup Stage 2 unavailable', async () => {
  const ui=page(),calls=[],state=warmup({capabilities:{stage2:false},inference_rtc:{enabled:true}});
  ui.render(state);
  ui.bindApi(async()=>{calls.push(true);return state;});
  assert.equal(ui.disabled('stage2'),true);
  await ui.click('stage2');
  assert.equal(calls.length,0);
});

