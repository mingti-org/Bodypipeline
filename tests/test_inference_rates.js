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
    draft: context.window.ClientInference.getDraft,
    restore: draft => {context.window.ClientUIUpdate={takeDraft:()=>draft};},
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


test('rates hydrate, preserve edits, validate, reset and apply', async()=>{
 const ui=page(),calls=[];
 assert.equal(ui.value('model-hz'),'30');assert.equal(ui.value('publish-hz'),'200');
 const state=ready({control_rates_supported:true,model_hz:40,publish_hz:240});ui.render(state);
 assert.equal(ui.value('model-hz'),'40');
 ui.fill('model-hz','50');ui.render(state);assert.equal(ui.value('model-hz'),'50');
 for(const [id,value] of [['model-hz','0'],['model-hz','201'],['model-hz','Infinity'],['publish-hz','1001'],['publish-hz','1']]){
 ui.fill('model-hz','50');ui.fill('publish-hz','240');ui.fill(id,value);assert.equal(ui.disabled('rates-apply'),true);assert.equal(ui.disabled('start'),true);
 }
 await ui.click('rates-reset');assert.equal(ui.value('model-hz'),'30');assert.equal(ui.value('publish-hz'),'200');
 ui.bindApi(async(path,method,body)=>{calls.push({path,body});return {...state,...body};});
 await ui.click('rates-apply');assert.equal(calls[0].path,'/api/inference/settings');assert.equal(calls[0].body.model_hz,30);assert.equal(ui.disabled('rates-apply'),true);
});
test('rates defaults and busy locks',()=>{
 for(const extra of [{inference_active:true},{dagger_active:true},{rlt_session_active:true},{preparing:true}]){
 const ui=page();ui.render(ready({control_rates_supported:true,default_model_hz:25,default_publish_hz:150,...extra}));
 assert.equal(ui.value('model-hz'),'25');assert.equal(ui.value('publish-hz'),'150');assert.equal(ui.disabled('model-hz'),true);assert.equal(ui.disabled('rates-reset'),true);
 }
});
for(const supported of [true,false,undefined]) test('rate forwarding '+supported,async()=>{
 const ui=page(),calls=[];const state=ready({control_rates_supported:supported});ui.render(state);
 ui.bindApi(async(path,method,body)=>{calls.push({path,body});return state;});await ui.click('start');
 assert.equal(calls[0].body.model_hz,supported===true?30:undefined);
 const other=page();other.render({...state,policy_connected:false,strategy_start_supported:true});other.bindApi(async(path,method,body)=>{calls.push({path,body});return state;});await other.click('strategy');
 assert.equal(calls[1].body.publish_hz,supported===true?200:undefined);
});

test('rate drafts restore and persist',()=>{
 const ui=page();ui.render(ready());ui.fill('model-hz','45');ui.fill('publish-hz','225');const draft=ui.draft();
 assert.equal(draft['model-hz'],'45');assert.equal(draft['publish-hz'],'225');
 const restored=page();restored.restore({...draft,backend:'enactive'});restored.render(ready({backend:'enactive',model_hz:30}));assert.equal(restored.value('model-hz'),'45');
});
