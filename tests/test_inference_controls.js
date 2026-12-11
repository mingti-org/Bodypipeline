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

test('Stage 2 recording is allowed before Actor eligibility and labels require a segment', async () => {
  const ui = page(), calls = [];
  ui.fill('checkpoint','/weights/one');ui.fill('prompt','Pour water.');
  const state = ready({rlt:{available:true,enabled:true},rlt_session_active:true,session_id:'42',
    feedback_allowed:true,capabilities:{stage1:true,stage2:true},
    rlt_warmup:{schema:'replay_chunks_critic_updates_v1',phase:'collecting',actor_eligible:false},
    rl_training:{run_id:'run-one',running:true,phase:'running',source:'vla',stage2_segment_id:0,
      control_actions:['stage2_start','stage2_end','discard']}});
  ui.render(state);
  assert.equal(ui.disabled('stage2'),false);assert.equal(ui.disabled('success'),true);
  ui.bindApi(async(path,method,body)=>{calls.push({path,method,body});return {...state,
    stage2_segment_active:true,rl_training:{...state.rl_training,stage2_active:true,stage2_segment_id:1}};});
  await ui.click('stage2');
  assert.equal(calls.length,1);assert.equal(calls[0].path,'/api/inference/stage2');
  assert.equal(ui.disabled('stage2'),true);assert.equal(ui.disabled('success'),false);
  assert.equal(ui.disabled('failed'),false);
});

test('RTC toggle saves only settings and displays pending startup', async () => {
  const ui = page(), calls = [];
  const state = ready({policy_connected: false, inference_rtc: {supported:true, editable:true, enabled:false, active:false}});
  ui.render(state);
  assert.equal(ui.disabled('rtc-enabled'), false);
  ui.bindApi(async (path, method, body) => {calls.push({path, method, body});return {...state, inference_rtc:{...state.inference_rtc,enabled:true}};});
  ui.check('rtc-enabled', true);
  await ui.change('rtc-enabled');
  assert.equal(calls.length, 1);
  assert.equal(calls[0].path, '/api/inference/rtc');
  assert.equal(calls[0].body.enabled, true);
  assert.match(ui.text('rtc-state'), /待启动策略/);
});

test('RTC cannot be edited with a loaded policy and requires matching executor before start', () => {
  const ui = page();
  ui.render(ready({inference_rtc:{supported:true,editable:false,enabled:true,active:false}}));
  assert.equal(ui.disabled('rtc-enabled'), true);
  assert.equal(ui.disabled('start'), true);
  ui.render(ready({inference_rtc:{supported:true,editable:false,enabled:true,active:true}}));
  assert.equal(ui.disabled('start'), false);
  assert.equal(ui.text('rtc-state'), '已生效');
});

test('RTC reserves overlap space in execution horizon validation', async () => {
  const ui = page(), calls = [];
  ui.render(ready({policy_connected:false,inference_rtc:{supported:true,editable:true,enabled:true,active:false}}));
  ui.bindApi(async (...args) => {calls.push(args);return {};});
  ui.fill('execution-horizon', '50');
  await ui.click('strategy');
  assert.equal(calls.length, 0);
});

test("RLT actor selection carries run and episode without starting another episode", async () => {
  const state = ready({capabilities:{stage2:true}, stage2_active:true, session_id:'7',
    rl_training:{run_id:'run-one', phase:'running',running:true,control_actions:['actor','vla','stop'],actor_updates:2,critic_updates:8}});
  const {ui,calls}=interactivePage(state);
  assert.equal(ui.disabled('stage2'),false);
  await ui.click('stage2');
  assert.equal(calls.length,1);
  assert.equal(calls[0].path,'/api/inference/stage2');
  assert.equal(calls[0].body.session_id,'7');
  assert.equal(calls[0].body.run_id,'run-one');
  assert.match(ui.text('rlt-metrics'),/Critic 更新：8/);
});

test("RLT reset is offered between episodes and never during execution", () => {
  const ui=page();
  ui.render(ready({stage2_active:true,rl_training:{phase:'ready',running:false,control_actions:['episode_reset']}}));
  assert.equal(ui.disabled('rlt-reset'),false);
  ui.render(ready({stage2_active:true,rl_training:{phase:'running',running:true,control_actions:['episode_reset']}}));
  assert.equal(ui.disabled('rlt-reset'),true);
});

function interactivePage(state = ready(), respond = () => state) {
  const ui = page(), calls = [];
  ui.bindApi(async (path, method, body) => {
    calls.push({path, method, body: JSON.parse(JSON.stringify(body))});
    return respond(path, body);
  });
  ui.render(state);
  ui.fill('execution-horizon', '10');
  ui.render(state);
  return {ui, calls};
}

test("execution horizon is required and invalid input never starts a policy", async () => {
  const state = ready({policy_connected:false, strategy_start_supported:true});
  const {ui,calls} = interactivePage(state);
  for (const value of ['', '0', '-1', '1.5', '51']) {
    ui.fill('execution-horizon', value); ui.render(state);
    assert.equal(ui.disabled('strategy'), true);
    assert.equal(ui.disabled('start'), true);
    await ui.click('strategy');
  }
  assert.deepEqual(calls, []);
  ui.fill('execution-horizon', '25'); ui.render(state);
  await ui.click('strategy');
  assert.equal(calls[0].body.execution_horizon, 25);
});

test("execution horizon can be applied while paused and is locked during movement", async () => {
  const state = ready();
  const {ui,calls} = interactivePage(state, (path, body) => ({...state,execution_horizon:body.execution_horizon}));
  ui.fill('execution-horizon', '5'); ui.render(state);
  assert.equal(ui.disabled('execution-apply'), false);
  await ui.click('execution-apply');
  assert.equal(calls[0].path, '/api/inference/settings');
  assert.equal(calls[0].body.execution_horizon, 5);
  assert.match(ui.text('execution-current'), /5 步/);
  ui.render({...state,inference_active:true});
  assert.equal(ui.disabled('execution-horizon'), true);
  assert.equal(ui.disabled('execution-apply'), true);
});

test("offline services can be started without sending any robot action", async () => {
  const {ui, calls} = interactivePage(ready({connected: false, executor_connected: false,
    policy_connected: false, strategy_start_supported: true, capabilities: {},
    robot_enabled: false, arm_state: "other"}),
    () => ready({executor_connected: true, strategy_start_supported: true, robot_enabled: false, arm_state: "other"}));
  assert.equal(ui.disabled("strategy"), false);
  assert.equal(ui.disabled("start"), true);
  await ui.click("strategy");
  assert.deepEqual(calls.map(row => row.path), ["/api/inference/strategy"]);
  assert.equal(calls[0].body.checkpoint_path, "/weights/one");
  assert.equal(ui.text("strategy"), "策略已启动");
  assert.equal(ui.disabled("strategy"), true);
  assert.equal(ui.disabled("start"), true);
});

test("strategy startup errors unlock retry and pending startup prevents duplicates", async () => {
  let reject;
  const {ui, calls} = interactivePage(ready({connected: false, policy_connected: false,
    strategy_start_supported: true}), () => new Promise((resolve, fail) => {reject = fail;}));
  const pending = ui.click("strategy");
  assert.equal(ui.disabled("strategy"), true);
  await ui.click("strategy");
  assert.equal(calls.length, 1);
  reject(new Error("执行服务启动失败"));
  await pending;
  assert.equal(ui.disabled("strategy"), false);
  assert.equal(ui.disabled("start"), true);
});

test("startup uses the primary executor and requires an available startup configuration", async () => {
  const {ui, calls} = interactivePage(ready({executor_connected: false, strategy_start_supported: true}));
  assert.equal(ui.disabled("strategy"), false);
  assert.equal(ui.text("strategy"), "启动策略");
  ui.render(ready({executor_connected: false, strategy_start_supported: false}));
  assert.equal(ui.disabled("strategy"), true);
  await ui.click("strategy");
  assert.deepEqual(calls, []);
});

test("strategy and inference requests allow cold startup instead of aborting at 30 seconds", async () => {
  const source = fs.readFileSync("pipeline/web/app.js", "utf8");
  const apiSource = source.slice(source.indexOf("async function api("), source.indexOf("function showLogin()"));
  const budgets = [];
  const context = vm.createContext({AbortController, uiWrites:0,
    setTimeout(fn, delay) {budgets.push(delay); return 1;}, clearTimeout() {},
    fetch: async () => ({ok: true, status: 200, text: async () => '{}'}),
  });
  vm.runInContext(apiSource, context);
  await context.api("/api/inference/strategy", "POST", {checkpoint_path: "/weights/one"});
  await context.api("/api/inference/start", "POST", {});
  await context.api("/api/inference/status");
  assert.deepEqual(budgets, [240000, 240000, 12000]);
});

test("enabling DAgger sends no requests and survives status polling before inference starts", async () => {
  const {ui, calls} = interactivePage(ready({robot_enabled: false, arm_state: "other"}));
  assert.equal(ui.disabled("dagger"), false);
  await ui.click("dagger");
  ui.render(ready());
  assert.equal(ui.attr("dagger", "aria-pressed"), "true");
  assert.equal(ui.text("dagger-state"), "已启用 · 待推理");
  assert.equal(ui.disabled("start"), false);
  assert.equal(ui.disabled("dagger-takeover"), true);
  assert.deepEqual(calls, []);
});

test("one inference click starts DAgger policy; only takeover enters human mode", async () => {
  const base = ready(), active = {...base, dagger_active: true, inference_active: true,
    dagger: {session_id: "s1", mode: "policy"}};
  const {ui, calls} = interactivePage(base, (path, body) => {
    if (path === "/api/inference/dagger") return active;
    assert.equal(body.action, "takeover");
    return {...active, inference_active: false, dagger: {...active.dagger, mode: "human", segment_id: "seg1"}};
  });
  await ui.click("dagger");
  await ui.click("start");
  assert.deepEqual(calls.map(row => row.path), ["/api/inference/dagger"]);
  assert.equal(calls[0].body.checkpoint_path, "/weights/one");
  assert.equal(calls[0].body.prompt, "Pour water.");
  assert.ok(calls[0].body.request_id);
  assert.equal(ui.text("dagger-state"), "策略执行中");
  assert.equal(ui.disabled("start"), true);
  assert.equal(ui.disabled("dagger"), false);
  assert.equal(ui.text("dagger"), "结束并关闭 DAgger");
  assert.equal(ui.disabled("dagger-takeover"), false);
  await ui.click("start");
  ui.confirm(false);
  await ui.click("dagger");
  assert.equal(calls.length, 1);
  await ui.click("dagger-takeover");
  assert.equal(calls[1].path, "/api/inference/dagger/control");
  assert.equal(calls[1].body.session_id, "s1");
  assert.equal(ui.text("dagger-state"), "人工纠偏中");
  assert.equal(ui.disabled("dagger-takeover"), true);
});

test("normal inference and cancelling DAgger use the ordinary start endpoint", async () => {
  for (const toggleTwice of [false, true]) {
    const {ui, calls} = interactivePage();
    if (toggleTwice) {await ui.click("dagger"); await ui.click("dagger");}
    await ui.click("start");
    assert.deepEqual(calls.map(row => row.path), ["/api/inference/start"]);
    assert.equal(ui.attr("dagger", "aria-pressed"), "false");
  }
});

test("selected DAgger starts a configured strategy before starting inference", async () => {
  const {ui, calls} = interactivePage(ready({policy_connected: false, policy_start_supported: true,
    capabilities: {inference: false, dagger: true}}));
  await ui.click("dagger");
  assert.deepEqual(calls, []);
  await ui.click("start");
  assert.deepEqual(calls.map(row => row.path), ["/api/inference/strategy", "/api/inference/dagger"]);
});

test("failed strategy startup does not start a DAgger session or clear the selection", async () => {
  const {ui, calls} = interactivePage(ready({policy_connected: false, policy_start_supported: true}),
    () => {throw Error("策略启动失败");});
  await ui.click("dagger");
  await ui.click("start");
  assert.deepEqual(calls.map(row => row.path), ["/api/inference/strategy"]);
  assert.equal(ui.attr("dagger", "aria-pressed"), "true");
  assert.equal(ui.text("message"), "策略启动失败");
  assert.equal(ui.disabled("start"), false);
});

test("reopening a live correction recovers the selection; resume and finish keep their contracts", async () => {
  const active = ready({dagger_active: true, dagger: {session_id: "s1", mode: "human", segment_id: "seg1"}});
  const {ui, calls} = interactivePage(active, (path, body) => ({...active,
    dagger_active: body.action !== "finish", inference_active: body.action === "resume",
    dagger: {session_id: "s1", mode: body.action === "resume" ? "policy" : "hold", saved_segments: 1}}));
  assert.equal(ui.attr("dagger", "aria-pressed"), "true");
  assert.equal(ui.disabled("dagger"), false);
  await ui.click("dagger-resume");
  assert.equal(ui.text("dagger-state"), "策略执行中");
  await ui.click("dagger-finish");
  assert.deepEqual(calls.map(row => row.body.action), ["resume", "finish"]);
  assert.equal(ui.text("dagger-state"), "已启用 · 待推理");
  assert.equal(ui.disabled("dagger"), false);
  await ui.click("dagger");
  assert.equal(ui.attr("dagger", "aria-pressed"), "false");
});

test("an unavailable DAgger service cannot silently fall back to ordinary inference", async () => {
  const {ui, calls} = interactivePage();
  await ui.click("dagger");
  ui.render(ready({policy_start_supported: true, capabilities: {inference: true, dagger: false}}));
  assert.equal(ui.disabled("start"), true);
  await ui.click("start");
  assert.deepEqual(calls, []);
  assert.equal(ui.disabled("dagger"), false);
  await ui.click("dagger");
  assert.equal(ui.disabled("start"), false);
  await ui.click("start");
  assert.deepEqual(calls.map(row => row.path), ["/api/inference/start"]);
});

for (const field of ["inference_active", "stage2_active", "preparing", "arm_operation"]) {
  test(`DAgger selection is locked during ${field}`, async () => {
    const {ui, calls} = interactivePage(ready({[field]: true}));
    assert.equal(ui.disabled("dagger"), true);
    await ui.click("dagger");
    assert.equal(ui.attr("dagger", "aria-pressed"), "false");
    assert.deepEqual(calls, []);
  });
}

test("loaded strategy remains visible across polls and allows inference at the measured prepared pose", () => {
  const ui = page();
  const state = ready();
  ui.render(state);
  ui.render({...state});
  assert.equal(ui.text("policy-state"), "策略已启动");
  assert.equal(ui.text("strategy"), "策略已启动");
  assert.equal(ui.disabled("start"), false);
});

test("loaded strategy is independent of preparation and disabled inference explains its reason", () => {
  const ui = page();
  ui.render({connected: true, policy_connected: true, capabilities: {inference: true},
    robot_enable_supported: true, robot_enabled: true, arm_state: "other",
    start_blocked_reason: "机械臂尚未到达预备位"});
  assert.equal(ui.text("policy-state"), "策略已启动");
  assert.equal(ui.disabled("start"), true);
  assert.equal(ui.title("start"), "机械臂尚未到达预备位");
});

// Shared arm availability is now covered by test_shared_arm_controls.py and the global toolbar browser checks.

test("close strategy is available during policy execution and resets the model status", async () => {
  const {ui, calls} = interactivePage(ready({policy_stop_supported: true, inference_active: true}),
    () => ready({policy_connected: false, policy_stop_supported: false, policy_start_supported: true,
      capabilities: {inference: false, dagger: true}, message: "策略已关闭。"}));
  assert.equal(ui.disabled("strategy-stop"), false);
  await ui.click("strategy-stop");
  assert.deepEqual(calls.map(row => row.path), ["/api/inference/strategy/stop"]);
  assert.equal(calls[0].method, "POST");
  assert.deepEqual(calls[0].body, {});
  assert.equal(ui.text("policy-state"), "策略待启动");
  assert.equal(ui.text("strategy"), "启动策略");
  assert.equal(ui.disabled("strategy-stop"), true);
});

test("close strategy is available during human correction and forwards no extra motion commands", async () => {
  const {ui, calls} = interactivePage(ready({policy_stop_supported: true, dagger_active: true,
    dagger: {session_id: "s1", mode: "human", segment_id: "seg1"}}),
    () => ready({policy_connected: false, policy_stop_supported: false, dagger_active: false,
      dagger: {session_id: "s1", mode: "hold", saved_segments: 1}}));
  assert.equal(ui.disabled("strategy-stop"), false);
  await ui.click("strategy-stop");
  assert.deepEqual(calls.map(row => row.path), ["/api/inference/strategy/stop"]);
  assert.equal(ui.text("dagger-state"), "已启用 · 待推理");
});

test("failed close preserves model controls and shows the error", async () => {
  const {ui, calls} = interactivePage(ready({policy_stop_supported: true}),
    () => {throw Error("暂停确认失败");});
  await ui.click("strategy-stop");
  assert.equal(ui.text("message"), "暂停确认失败");
  assert.equal(ui.text("policy-state"), "策略已启动");
  assert.equal(ui.disabled("strategy-stop"), false);
});

test("an unmanaged model cannot be closed from the page", async () => {
  const {ui, calls} = interactivePage(ready({policy_stop_supported: false}));
  assert.equal(ui.disabled("strategy-stop"), true);
  await ui.click("strategy-stop");
  assert.deepEqual(calls, []);
});


test("new task starts base policy even when its RLT actor needs initialization", async () => {
  const {ui, calls} = interactivePage(ready({connected:true, policy_connected:false,
    strategy_start_supported:true, stage2_requires_ready:true}),
    () => ready({checkpoint_path:'/new/checkpoint-18297', prompt:'A different task.', strategy_started:true, message:'基础策略已就绪。当前任务需要初始化 Actor。'}));
  ui.fill('checkpoint','/new/checkpoint-18297');
  ui.fill('prompt','A different task.');
  await ui.click('strategy');
  assert.equal(calls.length,1);
  assert.equal(calls[0].body.checkpoint_path,'/new/checkpoint-18297');
  assert.equal(calls[0].body.prompt,'A different task.');
  assert.equal(ui.text('policy-state'),'策略已启动');
  assert.equal(ui.disabled('start'),false);
});


for (const training of [
  {stage2_requires_ready:true, stage2_ready:false, stage2_warming:false},
  {stage2_requires_ready:true, stage2_ready:false, stage2_warming:true},
  {stage2_requires_ready:true, stage2_ready:true, stage2_warming:false},
]) test(`loaded base policy disables startup regardless of RLT readiness ${JSON.stringify(training)}`, async () => {
  const {ui,calls}=interactivePage(ready({executor_connected:true, policy_connected:true,
    strategy_start_supported:true, ...training}));
  assert.equal(ui.disabled('strategy'),true);
  assert.equal(ui.text('strategy'),'策略已启动');
  assert.equal(ui.disabled('start'),false);
  await ui.click('strategy');
  assert.equal(calls.length,0);
});

test('loaded model with disconnected executor still permits reconnect', async () => {
  const {ui,calls}=interactivePage(ready({executor_connected:false, policy_connected:true,
    strategy_start_supported:true, stage2_requires_ready:true, stage2_ready:false}),
    () => ready({executor_connected:true, policy_connected:true, strategy_start_supported:true}));
  assert.equal(ui.disabled('strategy'),false);
  await ui.click('strategy');
  assert.equal(calls.length,1);
  assert.equal(ui.disabled('strategy'),true);
});


test('takeover follows lightweight native acknowledgement instead of normal status polling', async () => {
  const ui=page(), calls=[];
  const active=ready({dagger_active:true,inference_active:true,dagger:{session_id:'fast-session',mode:'policy'}});
  ui.render(active);
  ui.bindApi(async (path, method, body) => {
    calls.push(path);
    if(method==='POST')return {preparing:true,requested_revision:42,control_revision:41,dagger:active.dagger};
    return {preparing:false,control_revision:42,last_control_result:{revision:42,ok:true},
      dagger_active:true,inference_active:false,dagger:{session_id:'fast-session',mode:'human'},handoff:{ready_ms:350,control_ms:320,phase:'human'}};
  });
  await ui.click('dagger-takeover');
  assert.deepEqual(calls,['/api/inference/dagger/control','/api/inference/dagger/status']);
  assert.match(ui.text('message'),/人工接管与纠偏录制已就绪/);
  assert.match(ui.text('message'),/350 ms/);
});

test('failed handoff acknowledgement never claims human control is ready', async () => {
  const ui=page();
  ui.render(ready({dagger_active:true,inference_active:true,dagger:{session_id:'fast-session',mode:'policy'}}));
  ui.bindApi(async()=>({preparing:false,requested_revision:42,last_control_result:{revision:42,ok:false},message:'controller failed'}));
  await ui.click('dagger-takeover');
  assert.equal(ui.text('message'),'controller failed');
});


test('Training RTC validates the selected weight path and switches the pair exclusively', async () => {
  const ui=page(),calls=[];
  const rtc={supported:true,training_supported:true,editable:true,enabled:true,inference_enabled:true,training_enabled:false,mode:'inference_guidance',active:false};
  const state=ready({policy_connected:false,inference_rtc:rtc});ui.render(state);
  ui.fill('checkpoint','/weights/training-rtc');
  ui.bindApi(async(path,method,body)=>{calls.push({path,body});return {...state,inference_rtc:{...rtc,inference_enabled:false,training_enabled:true,mode:'training_prefix'}};});
  ui.check('training-rtc-enabled',true);await ui.change('training-rtc-enabled');
  assert.equal(calls.length,1);
  assert.equal(calls[0].path,'/api/inference/training-rtc');
  assert.equal(calls[0].body.checkpoint_path,'/weights/training-rtc');
  assert.equal(ui.checked('training-rtc-enabled'),true);
  assert.equal(ui.checked('rtc-enabled'),false);
  assert.match(ui.text('training-rtc-state'),/待启动策略/);
});

test('Training RTC shows bounded overlap and locks both mode toggles while loaded',()=>{
  const ui=page();
  ui.render(ready({inference_rtc:{supported:true,training_supported:true,editable:false,enabled:true,inference_enabled:false,training_enabled:true,active:true,mode:'training_prefix',executor_mode:'training_prefix',executor_enabled:true,train_max_delay_steps:5,model_hz:30,metrics:{delay_steps:5,inference_ms:330,latency_exceeds_overlap:true}}}));
  assert.equal(ui.disabled('rtc-enabled'),true);assert.equal(ui.disabled('training-rtc-enabled'),true);
  assert.equal(ui.text('training-rtc-state'),'已生效');
  assert.match(ui.text('training-rtc-metrics'),/167 ms/);
  assert.match(ui.text('training-rtc-metrics'),/仍可能等待模型/);
});

test('Training RTC rejects an empty checkpoint before sending a request',async()=>{
  const ui=page(),calls=[];
  ui.render(ready({policy_connected:false,inference_rtc:{supported:true,training_supported:true,editable:true,enabled:false}}));
  ui.fill('checkpoint','');ui.bindApi(async(...args)=>{calls.push(args);return {};});
  ui.check('training-rtc-enabled',true);await ui.change('training-rtc-enabled');
  assert.equal(calls.length,0);assert.match(ui.text('message'),/权重路径/);
});

test("DAgger name is restored independently and never leaks into ordinary inference", async () => {
  const state = ready({dataset_names: {rollout: "Saved rollout", dagger: "Saved dagger"}});
  const {ui, calls} = interactivePage(state);
  assert.equal(ui.value("dataset-name"), "Saved dagger");
  await ui.click("start");
  assert.equal(calls[0].path, "/api/inference/start");
  assert.equal(calls[0].body.dataset_name, null);
});

test("ordinary inference sends generated Rollout destination", async () => {
  const {ui,calls}=interactivePage(ready());
  ui.rollout({startParameters:()=>({dataset_name:'rollout_task_20261120',rollout_path:'/data/rollout_task_20261120',record_rollout:true})});
  await ui.click('start');
  assert.equal(calls[0].body.rollout_path,'/data/rollout_task_20261120');
  assert.equal(calls[0].body.dataset_name,'rollout_task_20261120');
});

test("missing Rollout generation blocks inference before any request", async () => {
  const {ui,calls}=interactivePage(ready());
  ui.rollout({startParameters:()=>{throw new Error('请先自动生成');}});
  await ui.click('start');
  assert.equal(calls.length,0);
  assert.match(ui.text('message'),/自动生成/);
});

test("blank dataset name keeps the automatic rollout naming", async () => {
  const {ui, calls} = interactivePage(ready({dataset_names: {rollout: null, dagger: null}}));
  ui.fill("dataset-name", "   ");
  await ui.click("start");
  assert.equal(calls[0].body.dataset_name, null);
});

for (const mode of ['policy', 'human', 'hold']) {
  test(`discard whole DAgger is available in ${mode} without a correction segment`, async () => {
    const ui = page(), calls = [];
    const state = ready({dagger_active: true, dagger: {session_id: 'owner', mode, segment_id: null}});
    ui.render(state);
    assert.equal(ui.disabled('dagger-discard-session'), false);
    ui.bindApi(async (path, method, body) => {
      calls.push({path, method, body});
      if (path === '/api/inference/rollouts') return {current: {id: 'a'.repeat(32), operation: 'dagger', dagger_session_id: 'owner'}};
      return {...state, dagger_active: false, message: '本轮已丢弃，不上传'};
    });
    ui.confirm(false);
    await ui.click('dagger-discard-session');
    assert.equal(calls.length, 0);
    ui.confirm(true);
    await ui.click('dagger-discard-session');
    assert.equal(calls[1].body.action, 'discard_session');
    assert.equal(calls[1].body.session_id, 'owner');
    assert.equal(calls[1].body.rollout_id, 'a'.repeat(32));
    assert.match(ui.text('message'), /本轮已丢弃/);
  });
}

test('whole-session discard is hidden for RLT and disabled when idle', () => {
  const ui = page();
  ui.render(ready({dagger_active: false}));
  assert.equal(ui.disabled('dagger-discard-session'), true);
  ui.render(ready({rlt_session_active: true, dagger_active: true, rl_training: {session_active: true}}));
  assert.equal(ui.hidden('dagger-discard-session'), true);
});

test('discard never targets a replacement rollout and reports failure explicitly', async () => {
  const ui = page(), calls = [];
  ui.render(ready({dagger_active: true, rollout: {id: 'a'.repeat(32)}, dagger: {session_id: 'owner', mode: 'policy'}}));
  ui.bindApi(async path => {
    calls.push(path);
    return {current: {id: 'b'.repeat(32), operation: 'dagger', dagger_session_id: 'owner'}};
  });
  await ui.click('dagger-discard-session');
  assert.equal(calls.length, 1);
  assert.match(ui.text('message'), /丢弃尚未完整确认/);
  assert.match(ui.text('message'), /请勿按正常保存结束/);
});

test('discard identifies its rollout despite a stale binding and never falls back to finish on error', async () => {
  const ui = page(), calls = [];
  ui.render(ready({dagger_active: true, rollout: {id: 'a'.repeat(32)}, dagger: {session_id: 'new-owner', mode: 'human'}}));
  ui.bindApi(async (path, method, body) => {
    calls.push({path, body});
    if (path === '/api/inference/rollouts')
      return {current: {id: 'a'.repeat(32), operation: 'dagger', dagger_session_id: 'old-owner'}};
    throw Error('上传已取消，但执行停止尚未确认');
  });
  await ui.click('dagger-discard-session');
  assert.equal(calls.length, 2);
  assert.equal(calls[1].body.rollout_id, 'a'.repeat(32));
  assert.equal(calls[1].body.action, 'discard_session');
  assert.match(ui.text('message'), /丢弃尚未完整确认/);
  assert.match(ui.text('message'), /上传已取消/);
});


test('paper warmup button prepares the chosen task without beginning a robot episode', async () => {
  const ui = page(), calls = [];
  ui.sources([{id:'paper_warmup', kind:'warmup', label:'新建论文式预热'}]);
  ui.render(ready({policy_connected:false, strategy_start_supported:true}));
  assert.equal(ui.hidden('warmup'), false);
  assert.equal(ui.disabled('warmup'), false);
  ui.bindApi(async (path, method, body) => {calls.push({path, method, body}); return ready({automatic_rlt:true,
    rlt_warmup:{phase:'loading', completed_episodes:null,successful_episodes:null,actor_ready:false}});});
  await ui.click('warmup');
  assert.equal(calls.length, 1);
  assert.equal('warmup' in calls[0].body, false);
  assert.equal(calls[0].path, '/api/inference/strategy');
  assert.equal(calls[0].body.rlt_source, 'paper_warmup');
  assert.equal(calls[0].body.checkpoint_path, '/weights/one');
  assert.equal(ui.disabled('stage2'), true);
  assert.equal(ui.disabled('start'), true);
});

test('paper warmup shows loss convergence while episode counts stay diagnostic', () => {
  const ui = page();
  const state = ready({automatic_rlt:true, rlt_session_active:true, stage2_requires_ready:true,
    capabilities:{inference:true,stage1:true,stage2:true},
    rl_training:{running:true,source:'vla'},
    rlt_warmup:{phase:'collecting', completed_episodes:3,successful_episodes:1,
      critic_loss_threshold:0.02,actor_bc_loss_threshold:0.01,joint_critic_loss:null,joint_actor_bc_loss:null,
      consecutive_joint_updates:0,consecutive_joint_updates_target:5,actor_ready:false}});
  ui.render(state);
  assert.equal(ui.text('warmup-count'), '完整回合（采集诊断）：3');
  assert.equal(ui.text('warmup-success-count'), '成功回合（采集诊断）：1');
  assert.equal(ui.text('warmup-losses'), 'Critic Loss：— / 0.0200 · Actor BC Loss：— / 0.0100');
  assert.equal(ui.text('warmup-streak'), '连续达标 Joint Update：0 / 5');
  assert.equal(ui.hidden('warmup-panel'), false);
  assert.equal(ui.disabled('stage2'), false);
  ui.render({...state, rlt_warmup:{...state.rlt_warmup,phase:'updating',completed_episodes:4,successful_episodes:2,
    joint_critic_loss:0.015,joint_actor_bc_loss:0.006,consecutive_joint_updates:3,actor_ready:false}});
  assert.equal(ui.disabled('stage2'), false);
  assert.equal(ui.text('warmup-losses'), 'Critic Loss：0.0150 / 0.0200 · Actor BC Loss：0.0060 / 0.0100');
  assert.equal(ui.text('warmup-streak'), '连续达标 Joint Update：3 / 5');
  ui.render({...state, rlt_warmup:{phase:'ready',completed_episodes:0,successful_episodes:0,actor_ready:true,
    critic_loss_threshold:0.02,actor_bc_loss_threshold:0.01,joint_critic_loss:0.015,joint_actor_bc_loss:0.006,
    consecutive_joint_updates:5,consecutive_joint_updates_target:5,actor_updates:4,critic_updates:8}});
  assert.equal(ui.disabled('stage2'), false);
  assert.match(ui.text('warmup-help'), /Actor 已更新 4 次/);
  ui.render({...state, rlt_warmup:{phase:'failed',actor_ready:false,message:'worker failed'}});
  assert.equal(ui.text('warmup-help'), 'worker failed');
  assert.equal(ui.disabled('stage2'), true);
  ui.render({...state, rlt_warmup:{phase:'failed',actor_ready:true,message:'worker failed'}});
  assert.equal(ui.disabled('stage2'), true);
});

test('paper warmup start goes through the episode-bound learner VLA endpoint', async () => {
  const ui = page(), calls = [];
  const state = ready({automatic_rlt:true,rlt_session_active:false,session_id:'0',
    capabilities:{inference:true,stage1:true},rl_training:{phase:'ready',run_id:'paper-run',episode_id:0},
    rlt_warmup:{phase:'waiting',completed_episodes:0,successful_episodes:0,actor_ready:false}});
  ui.render(state);
  ui.bindApi(async (path, method, body) => {calls.push({path,body});return state;});
  await ui.click('start');
  assert.equal(calls.length, 1);
  assert.equal(calls[0].path, '/api/inference/stage1');
  assert.equal(calls[0].body.run_id, 'paper-run');
  assert.equal(calls[0].body.session_id, '0');
});

test('paper warmup remains discoverable before task inputs and explains missing configuration', () => {
  const ui = page();
  ui.render(ready({supports_stage2:true, policy_connected:false, strategy_start_supported:true,
    checkpoint_path:'', prompt:''}));
  assert.equal(ui.hidden('warmup'), false);
  assert.equal(ui.text('warmup'), '开启预热');
  assert.equal(ui.hidden('warmup-panel'), false);
  assert.equal(ui.hidden('rlt-round-results'), false);
  assert.equal(ui.disabled('success'), true);
  assert.equal(ui.disabled('failed'), true);
  assert.equal(ui.disabled('warmup'), true);
  assert.match(ui.text('warmup-help'), /先填写/);
  ui.fill('checkpoint', '/weights/one'); ui.fill('prompt', 'Pour water.');
  ui.render(ready({supports_stage2:true, policy_connected:false, strategy_start_supported:true}));
  assert.equal(ui.disabled('warmup'), true);
  assert.match(ui.text('warmup-help'), /尚未提供论文式预热配置/);
  ui.sources([{id:'paper_warmup',kind:'warmup'}]);
  ui.render(ready({supports_stage2:true, policy_connected:false, strategy_start_supported:true}));
  assert.equal(ui.disabled('warmup'), false);
  ui.fill('checkpoint','');
  ui.render(ready({supports_stage2:true, checkpoint_path:'', policy_connected:false, strategy_start_supported:true}));
  assert.equal(ui.disabled('warmup'), true);
});
test('paper warmup stays hidden for a backend without RLT support', () => {
  const ui = page();
  ui.render(ready({supports_stage2:false}));
  assert.equal(ui.hidden('warmup'), true);
  assert.equal(ui.hidden('warmup-panel'), true);
});

test("RTC distinguishes an old executor from an explicit unsupported capability", () => {
  const ui = page();
  ui.render(ready({executor_connected:true, execution_horizon:null, execution_horizon_supported:false,
    inference_rtc:{capabilities_reported:false, supported:false, training_supported:false, editable:true}}));
  assert.equal(ui.text("rtc-state"),"执行器待更新");
  assert.equal(ui.text("training-rtc-state"),"执行器待更新");
  assert.match(ui.text("execution-current"),/请更新执行器/);
  assert.equal(ui.disabled("rtc-enabled"),true);
  ui.render(ready({executor_connected:true,
    inference_rtc:{capabilities_reported:true, supported:false, training_supported:false, editable:true}}));
  assert.equal(ui.text("rtc-state"),"当前后端暂不支持");
  ui.render(ready({executor_connected:false,
    inference_rtc:{capabilities_reported:false, supported:false, training_supported:false, editable:true}}));
  assert.equal(ui.text("rtc-state"),"执行器未连接");
});

for (const mode of ["training_prefix", "inference_guidance"]) {
  test(`DAgger can be enabled and disabled independently with ${mode}`, async () => {
    const state = ready({inference_rtc: {enabled: true, mode, active: true, dagger_supported: true}});
    const {ui, calls} = interactivePage(state);
    await ui.click("dagger");
    ui.render(state);
    assert.equal(ui.text("dagger"), "关闭 DAgger");
    await ui.click("start");
    await ui.click("dagger");
    ui.render(state);
    assert.equal(ui.text("dagger-state"), "未启用");
    await ui.click("start");
    assert.deepEqual(calls.map(c => c.path), ["/api/inference/dagger", "/api/inference/start"]);
  });
}

test("close a live DAgger session saves it and clears the next start selection", async () => {
  const state = ready({dagger_active: true, dagger: {session_id: "one", mode: "policy"}});
  const idle = {...state, dagger_active: false, dagger: {session_id: "one", mode: "hold"}};
  const {ui, calls} = interactivePage(state, () => idle);
  ui.confirm(false);
  await ui.click("dagger");
  assert.equal(calls.length, 0);
  ui.confirm(true);
  await ui.click("dagger");
  assert.equal(calls[0].body.action, "finish");
  assert.equal(ui.text("dagger-state"), "未启用");
  await ui.click("start");
  assert.equal(calls[1].path, "/api/inference/start");
});

test("DAgger and horizon edits are gated consistently with the native RTC contract", () => {
  const ui = page();
  ui.render(ready({inference_rtc:{supported:true, enabled:true, editable:true, dagger_supported:false}}));
  assert.equal(ui.disabled("dagger"),true);
  assert.match(ui.title("dagger"),/联用能力/);
  ui.render(ready({dagger_active:true, inference_rtc:{enabled:false}}));
  assert.equal(ui.disabled("execution-apply"),true);
});


test("Training RTC phase display preserves selected switch and reports actual mode", () => {
  const p = page();
  const state = {connected:true, backend:"enactive", supports_stage2:true,
    inference_rtc:{supported:true, training_supported:true, enabled:true, training_enabled:true,
      phase_managed:true, effective_mode:"off", active:false},
    rl_training:{phase:"running", running:true, stage2_active:true, stage2_segment_id:1, source:"actor"},
    capabilities:{stage2:true}};
  p.render(state);
  assert.equal(p.checked("training-rtc-enabled"),true);
  assert.match(p.text("training-rtc-state"),/RTC 已暂停/);
  state.inference_rtc.handoff_pending=true;
  p.render(state);
  assert.equal(p.text("training-rtc-state"),"等待当前动作段完成");
  state.inference_rtc.handoff_pending=false;
  state.inference_rtc.effective_mode="training_prefix";
  p.render(state);
  assert.match(p.text("training-rtc-state"),/VLA.*Training RTC 开启/);
});


test("Training RTC lock explains loaded model instead of RLT incompatibility", () => {
  const ui=page();
  ui.render(ready({inference_rtc:{supported:true,training_supported:true,editable:false,
    switch_blocked_reason:"模型已加载；请先关闭策略，再选择 RTC 模式。"}}));
  assert.equal(ui.disabled("training-rtc-enabled"),true);
  assert.match(ui.text("training-rtc-help"),/模型已加载/);
  assert.match(ui.title("training-rtc-enabled"),/关闭策略/);
});

const replaySchema = 'replay_chunks_critic_updates_v1';
function replayStatus(records=59, updates=2999) {
  return ready({automatic_rlt:true, rlt:{available:true,enabled:true}, rlt_session_active:true,
    stage2_segment_active:true, session_id:'42', capabilities:{stage1:true,stage2:true},
    rlt_warmup:{schema:replaySchema,phase:'collecting',replay_records:records,min_replay_records:60,
      replay_ready:records >= 60,critic_updates:updates,actor_updates:17,actor_enable_after_critic_updates:3000,
      actor_eligible:updates >= 3000,weight_schedule:{step:updates,ramp_updates:8000,warmup_updates:3000,
        bc_weight:7,q_weight:.05,warmup_bc_weight:7,online_bc_weight:2.8,warmup_q_weight:.05,online_q_weight:.5},
      actor_control:{active:false,source:'vla',policy_synced:true,gate:{allowed:false,reason:'actor_not_eligible'}}},
    rl_training:{running:true,source:'vla',stage2_active:true,training_contract:{schema:replaySchema},
      control_actions:['stage2_start','stage2_end','actor_preview_start']}});
}
test('versioned progress tracks use server counts and polling never switches control',()=>{
  const ui=page(),calls=[];ui.bindApi(async(...args)=>{calls.push(args);return {};});
  ui.render(replayStatus());
  assert.equal(ui.text('warmup-replay-count'),'59 / 60');
  assert.equal(ui.text('warmup-critic-count'),'2,999 / 3,000');
  assert.equal(ui.text('warmup-actor-count'),'次 Critic 更新 · Actor 已更新 17 次');
  assert.equal(ui.text('actor-eligibility'),'等待 Replay');
  ui.render(replayStatus(60,2999));
  assert.equal(ui.text('actor-eligibility'),'Actor 训练中');
  ui.render(replayStatus(60,3000));
  assert.equal(ui.text('actor-eligibility'),'Actor 可接管');
  assert.match(ui.text('actor-routing-status'),/gate 未放行/);
  assert.equal(ui.hidden('preview-controls'),true);assert.equal(ui.hidden('warmup-streak'),true);
  assert.doesNotMatch(ui.text('warmup-losses'),/\//);
  for (const [step, done] of [[0,0],[2999,0],[3000,0],[3001,1],[7000,4000],[8000,5000],[11000,8000],[12000,8000]]) {
    ui.render(replayStatus(60,step));
    assert.equal(ui.text('rlt-weight-count'),`${done.toLocaleString('zh-CN')} / 8,000`);
    assert.equal(ui.attr('rlt-weight-progress','aria-valuetext'),`${done} / 8000`);
  }
  const immediate = replayStatus(60,12);
  immediate.rlt_warmup.weight_schedule.warmup_updates = 0;
  ui.render(immediate);
  assert.equal(ui.text('rlt-weight-count'),'12 / 8,000');
  assert.deepEqual(calls,[]);
});
test('versioned unknown values remain unknown and routing reflects actual source',()=>{
  const ui=page(),row=replayStatus(null,null);
  row.rlt_warmup.actor_updates=null;row.rlt_warmup.min_replay_records=null;
  row.rlt_warmup.actor_enable_after_critic_updates=null;row.rlt_warmup.weight_schedule={};
  ui.render(row);
  assert.equal(ui.text('warmup-replay-count'),'— / —');
  assert.equal(ui.text('warmup-critic-count'),'— / —');
  assert.equal(ui.text('warmup-actor-count'),'次 Critic 更新 · Actor 已更新 — 次');
  assert.equal(ui.text('rlt-weights'),'当前权重  BC — · Q —');
  assert.equal(ui.attr('warmup-replay-progress','aria-valuetext'),'—');
  assert.equal(ui.text('rlt-weight-count'),'— / —');
  for (const missing of ['step','warmup_updates','ramp_updates']) {
    const partial = replayStatus(60,4000);
    delete partial.rlt_warmup.weight_schedule[missing];
    ui.render(partial);
    assert.match(ui.text('rlt-weight-count'),/^— \/ /);
    assert.equal(ui.attr('rlt-weight-progress','aria-valuetext'),'—');
  }
  const next=replayStatus(1000,12);next.rlt_warmup.min_replay_records=1000;
  next.rlt_warmup.actor_enable_after_critic_updates=12;next.rlt_warmup.actor_eligible=true;
  next.rlt_warmup.weight_schedule.ramp_updates=50000;
  for (const [control,segment,text] of [
    [{source:'vla'},false,'当前由 VLA 执行：未进入 Stage 2'],
    [{source:'vla',policy_synced:false},true,'等待策略同步'],
    [{source:'actor',active:true},true,'Actor 执行中'],
    [{source:'human'},true,'人工接管中']]) {
    ui.render({...next,stage2_segment_active:segment,rlt_warmup:{...next.rlt_warmup,actor_control:control}});
    assert.equal(ui.text('actor-routing-status'),text);
  }
  assert.match(ui.text('warmup-replay-count'),/1,000 \/ 1,000/);
  assert.match(ui.text('rlt-weight-count'),/50,000/);
});
