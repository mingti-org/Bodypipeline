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
  const context = vm.createContext({document, crypto: webcrypto, performance, setTimeout() {}, window: {addEventListener() {}, confirm: () => confirmed}});
  const source = fs.readFileSync("pipeline/web/client-inference.js", "utf8")
    .replace("return {activate, deactivate,", "return {setSources: rows => {sourceOptions = rows;}, pollStatus, command, setVisible: () => {visible = true;}, renderStatus, bindApi: fn => {api = fn;}, activate, deactivate,");
  vm.runInContext(source, context);
  // Existing control tests explicitly supply a valid step count.
  elements.get("inf-execution-horizon").value = "10";
  return {
    poll: () => context.window.ClientInference.pollStatus(0),
    show: context.window.ClientInference.setVisible,
    command: context.window.ClientInference.command,
    context,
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
    rlt_warmup:{phase:'collecting',actor_ready:false},
    rl_training:{run_id:'run',running:true,phase:'running',source:'vla',
      stage2_active:false,stage2_segment_id:0, control_actions:['stage2_start','stage2_end','discard'],
      insertion_phase:{required:true,started:false}}, ...overrides});
}


for (const phase of ['starting','loading','interrupted','failed','cancelled','closed']) {
 test('historical warmup '+phase+' never locks ordinary start',()=>{
  const ui=page();ui.render(ready({automatic_rlt:false,rlt_session_active:false,rlt_warmup:{phase},rlt:{available:true,enabled:true}}));
  assert.equal(ui.disabled('start'),false);assert.equal(ui.text('start-reason'),'');
 });
 test('current warmup '+phase+' retains start protection',()=>{
  const ui=page();ui.render(ready({automatic_rlt:true,rlt_session_active:true,rlt_warmup:{phase},capabilities:{stage1:true},rl_training:{phase:'ready'}}));
  assert.equal(ui.disabled('start'),true);assert.ok(ui.text('start-reason'));
 });
}
test('horizon restores after refresh but never overwrites a user draft',()=>{
 const ui=page();ui.render(ready({backend:'enactive',execution_horizon:25}));assert.equal(ui.value('execution-horizon'),'25');
 ui.fill('execution-horizon','8');ui.render(ready({backend:'enactive',execution_horizon:25}));assert.equal(ui.value('execution-horizon'),'8');
 ui.fill('execution-horizon','');ui.render(ready({backend:'enactive'}));assert.equal(ui.disabled('start'),true);assert.match(ui.text('start-reason'),/步长/);
});
test('all temporary start guards clear on fresh ready status',()=>{
 for(const extra of [{connected:false},{preparing:true},{arm_operation:'prepare'},{inference_active:true},{arm_state:'folded'},{start_blocked_reason:'mode pending'},{inference_rtc:{enabled:true,active:false}}]){
  const ui=page();ui.render(ready(extra));assert.equal(ui.disabled('start'),true);assert.ok(ui.text('start-reason'));
  ui.render(ready());assert.equal(ui.disabled('start'),false);assert.equal(ui.text('start-reason'),'');assert.doesNotMatch(ui.title('start'),/mode pending/);
 }
});
test('an old status response cannot revert a completed switch',async()=>{
 const ui=page();ui.show();let resolve;
 ui.context.fetch=()=>new Promise(r=>{resolve=r;});ui.context.AbortController=AbortController;ui.context.clearTimeout=()=>{};
 ui.render(ready());const poll=ui.poll();
 const updated=ready({rlt:{available:true,enabled:false,editable:true}});
 ui.bindApi(async()=>updated);await ui.command('/api/inference/rlt','POST',{enabled:false});ui.render(updated);
 resolve({ok:true,json:async()=>ready({rlt:{available:true,enabled:true,editable:true}})});await poll;
 assert.equal(ui.checked('rlt-enabled'),false);
});
test('historical warmup cannot bypass Stage 2 readiness',()=>{
 const ui=page();ui.render(ready({inference_active:true,stage2_requires_ready:true,stage2_ready:false,capabilities:{inference:true,stage2:true},rlt:{available:true,enabled:true},rlt_warmup:{phase:'closed'}}));
 assert.equal(ui.disabled('stage2'),true);
});

test('unified engines preserve drafts and enabled DAgger across switches',()=>{
 const ui=page();
 ui.render(ready({backend:'enactive',unified_engine:true,supports_dagger:true}));
 ui.fill('checkpoint','/weights/a-new-checkpoint');ui.fill('prompt','New task');ui.fill('execution-horizon','25');
 ui.click('dagger');
 ui.render(ready({backend:'phyai',unified_engine:true,supports_dagger:true}));
 assert.equal(ui.value('checkpoint'),'/weights/a-new-checkpoint');
 assert.equal(ui.value('prompt'),'New task');assert.equal(ui.value('execution-horizon'),'25');
 assert.equal(ui.context.window.ClientInference.getDraft().daggerEnabled,true);
 assert.equal(ui.disabled('start'),false);
});

test('lost switch response reconciles selected engine and unlocks without reload',async()=>{
 const ui=page();ui.show();ui.context.AbortController=AbortController;ui.context.clearTimeout=()=>{};
 const backends=[{id:'enactive',label:'Enactive'},{id:'phyai',label:'PhyAI'}];
 ui.render(ready({backend:'enactive',unified_engine:true,backends}));
 ui.context.fetch=async()=>({ok:true,json:async()=>ready({backend:'phyai',unified_engine:true,backends})});
 ui.bindApi(async()=>{throw Error('reply timeout');});
 ui.fill('backend','phyai');await ui.change('backend');
 assert.equal(ui.value('backend'),'phyai');assert.equal(ui.disabled('backend'),false);
 assert.equal(ui.disabled('start'),false);assert.equal(ui.context.window.ClientInference.isBusy(),false);
});
