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
        open:false, showModal(){this.open=true;}, close(){this.open=false;}, value: "", maxLength: 2000, listeners: {}, addEventListener(type, fn) {this.listeners[type] = fn;},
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
    open: () => !!elements.get("inf-source-dialog").open, sources: context.window.ClientInference.setSources,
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


const annotation={state:'awaiting_source',stop_confirmed:true,episode_uuid:'ep',execution_source:'vla',outcome:'success'};
const training={run_id:'run',episode_id:7,running:false,phase:'awaiting_source',awaiting_label:true,
  stage2_segment_id:1,direct_intervention_supported:true,control_actions:['stage2_result','label_source'],source_annotation:annotation};
const state=()=>ready({rlt:{enabled:true},rlt_session_active:true,session_id:'7',rl_training:structuredClone(training)});

test('modal waits for confirmed stop and source is a separate idempotent write',async()=>{
  const ui=page(),calls=[];
  ui.bindApi(async(url,method,body)=>{calls.push([url,method,body]);return {...state(),rl_training:{...training,source_annotation:{...annotation,state:'committed',source:body.source}}};});
  ui.render({...state(),rl_training:{...training,running:true,source_annotation:{...annotation,state:'stopping',stop_confirmed:false}}});
  assert.equal(ui.open(),false);
  ui.render(state());assert.equal(ui.open(),true);assert.equal(ui.disabled('source-human'),false);
  assert.equal(ui.disabled('source-actor'),true);
  await ui.click('source-human');await new Promise(resolve=>setImmediate(resolve));
  assert.equal(calls.length,1);assert.equal(calls[0][2].action,'label_source');assert.equal(calls[0][2].source,'human');
  assert.equal(calls[0][2].run_id,'run');assert.equal(ui.open(),false);
  ui.render({...state(),rl_training:{...training,source_annotation:{...annotation,state:'committed',source:'human'}}});
  assert.match(ui.text('source-status-text'),/人工干预/);
});

test('later labeling remains pending and polling does not force reopen; reconnect restores modal',()=>{
  const ui=page();ui.render(state());ui.click('source-later');assert.equal(ui.open(),false);
  ui.render(state());assert.equal(ui.open(),false);assert.equal(ui.hidden('source-open'),false);
  ui.click('source-open');assert.equal(ui.open(),true);
  const reloaded=page();reloaded.render(state());assert.equal(reloaded.open(),true);
});

test('stop timeout never enables labeling and failed submission is retryable',async()=>{
  const ui=page();ui.render({...state(),rl_training:{...training,source_annotation:{...annotation,state:'stop_failed',stop_confirmed:false}}});
  assert.equal(ui.open(),false);assert.equal(ui.disabled('source-human'),true);assert.equal(ui.hidden('source-retry'),false);
  ui.render(state());ui.bindApi(async()=>{throw Error('connection lost');});
  await ui.click('source-vla');await new Promise(resolve=>setImmediate(resolve));
  assert.equal(ui.open(),true);assert.equal(ui.disabled('source-vla'),false);assert.match(ui.text('source-error'),/connection lost/);
});

test('new episode closes the old modal and preserves real policy source',()=>{
  const ui=page();ui.render(state());
  ui.render({...state(),session_id:'8',rl_training:{...training,episode_id:8,running:true,source_annotation:null}});
  assert.equal(ui.open(),false);
  ui.render({...state(),rl_training:{...training,source_annotation:{...annotation,execution_source:'actor'}}});
  assert.equal(ui.disabled('source-vla'),true);assert.equal(ui.disabled('source-actor'),false);
});

test('warmup RTC state follows polling without page refresh',()=>{
  const ui=page();const rtc={phase_managed:true,training_supported:true,training_enabled:true,effective_mode:'training_prefix',active:true};
  const running={...state(),rl_training:{...training,running:true,stage2_active:true,source_annotation:null},inference_rtc:rtc};
  ui.render({...running,inference_rtc:{...rtc,handoff_pending:true}});assert.match(ui.text('training-rtc-state'),/等待当前动作段/);
  ui.render(running);assert.match(ui.text('training-rtc-state'),/Stage 2 记录中.*Training RTC 开启/);
  ui.render({...running,rl_training:{...running.rl_training,stage2_active:false}});assert.equal(ui.text('training-rtc-state'),'VLA · Training RTC 已生效');
});


test('background replay progress updates without reopening modal or refresh',()=>{
 const ui=page();
 const t={...training,phase:'updating',background_processing:true,awaiting_label:false,
   source_annotation:{...annotation,state:'committed',source:'human'},rtc_replay:{state:'processing',processed:3,chunks:114}};
 ui.render({...state(),rlt_session_active:false,rl_training:t});
 assert.equal(ui.open(),false);assert.match(ui.text('source-status-text'),/3\/114.*可复位/);
 ui.render({...state(),rlt_session_active:false,rl_training:{...t,rtc_replay:{state:'processing',processed:8,chunks:114}}});
 assert.match(ui.text('source-status-text'),/8\/114/);
});

for (const outcome of ['success','failed']) for (const source of ['vla','actor','human']) {
  test(`new contract ${outcome} then End Episode retains ${source} source popup`,async()=>{
    const ui=page(),calls=[],schema='replay_chunks_critic_updates_v1';
    const execution=source==='actor'?'actor':'vla';
    let current=ready({rlt:{available:true,enabled:true},rlt_session_active:true,session_id:'7',
      feedback_allowed:true,stage2_segment_active:true,capabilities:{stage1:true,stage2:true},
      rlt_warmup:{schema,phase:'collecting',actor_eligible:source==='actor'},
      rl_training:{...training,running:true,awaiting_label:false,phase:'running',source:execution,
        stage2_active:true,source_annotation:null,training_contract:{schema},
        control_actions:['stage2_result','episode_end','label_source']}});
    ui.bindApi(async(url,method,body)=>{
      calls.push(body);
      if(url==='/api/inference/feedback') current={...current,stage2_segment_active:false,
        rl_training:{...current.rl_training,stage2_active:false,stage2_outcome:outcome}};
      else if(body.action==='episode_end') current={...current,rl_training:{...current.rl_training,
        running:false,awaiting_label:true,phase:'awaiting_source',source_annotation:{...annotation,outcome,execution_source:execution}}};
      else if(body.action==='label_source') current={...current,rl_training:{...current.rl_training,
        source_annotation:{...current.rl_training.source_annotation,state:'committed',source:body.source}}};
      return current;
    });
    ui.render(current);await ui.click(outcome);await new Promise(resolve=>setImmediate(resolve));assert.equal(ui.open(),false);
    await ui.click('episode-end');await new Promise(resolve=>setImmediate(resolve));assert.equal(ui.open(),true);
    assert.equal(ui.disabled('source-'+source),false);
    await ui.click('source-'+source);await new Promise(resolve=>setImmediate(resolve));
    assert.equal(ui.open(),false);assert.deepEqual(calls.map(c=>c.action||c.result),[outcome,'episode_end','label_source']);
    assert.equal(calls[2].source,source);
  });
}
