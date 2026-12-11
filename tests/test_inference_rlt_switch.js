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
        value: "", maxLength: 2000, addEventListener() {},
        attributes: {}, setAttribute(name, value) {this.attributes[name] = value;},
        classList: {toggle() {}},
      });
      return elements.get(id);
    },
    querySelectorAll() {return [];},
  };
  const context = vm.createContext({
    document, crypto: webcrypto, performance, setTimeout,
    window: {addEventListener() {}, confirm: () => true},
  });
  const source = fs.readFileSync("pipeline/web/client-inference.js", "utf8")
    .replace(
      "return {activate, deactivate,",
      "return {setSources: rows => {sourceOptions = rows;}, renderStatus, bindApi: fn => {api = fn;}, activate, deactivate,",
    );
  vm.runInContext(source, context);
  elements.get("inf-execution-horizon").value = "10";
  return {
    setSources: context.window.ClientInference.setSources,
    render: context.window.ClientInference.renderStatus,
    bindApi: context.window.ClientInference.bindApi,
    disabled: id => !!elements.get("inf-" + id).disabled,
    text: id => elements.get("inf-" + id).textContent,
    check: (id, value) => {elements.get("inf-" + id).checked = value;},
    className: id => elements.get("inf-" + id).className,
    checked: id => !!elements.get("inf-" + id).checked,
    value: (id, value) => {elements.get("inf-" + id).value = value;},
    change: id => elements.get("inf-" + id).onchange(),
    click: id => elements.get("inf-" + id).onclick(),
  };
}

function ready(overrides = {}) {
  return {
    connected: true,
    policy_connected: true,
    execution_horizon: 10,
    execution_horizon_supported: true,
    execution_horizon_max: 50,
    capabilities: {inference: true, stage2: true, dagger: true},
    robot_enable_supported: true,
    robot_enabled: true,
    arm_state: "prepared",
    dagger_controls: ["takeover", "resume", "save", "discard", "finish"],
    rl_training: {phase: "ready", running: false},
    rlt: {available: true, enabled: false, editable: true},
    ...overrides,
  };
}

test("RLT switch persists its state and gates RLT actions", async () => {
  const ui = page();
  const calls = [];
  const disabled = ready({stage2_requires_ready: false});
  ui.render(disabled);
  assert.equal(ui.checked("rlt-enabled"), false);
  assert.equal(ui.disabled("stage2"), true);
  assert.equal(ui.disabled("warmup"), true);

  ui.bindApi(async (path, method, body) => {
    calls.push({path, method, body});
    return ready({rlt: {available: true, enabled: true, editable: true},
      stage2_requires_ready: true, stage2_ready: false});
  });
  ui.check("rlt-enabled", true);
  await ui.change("rlt-enabled");
  assert.equal(calls.length, 1);
  assert.equal(calls[0].path, "/api/inference/rlt");
  assert.equal(calls[0].method, "POST");
  assert.equal(calls[0].body.enabled, true);
  assert.equal(ui.checked("rlt-enabled"), true);
  assert.match(ui.text("rlt-state"), /已启用/);
  assert.equal(ui.text("training-phase"), "已启用 · 待启动");
});

test("RLT switch is locked while the server reports active execution", () => {
  const ui = page();
  ui.render(ready({
    rlt: {available: true, enabled: true, editable: false},
    stage2_requires_ready: true,
    stage2_ready: true,
  }));
  assert.equal(ui.disabled("rlt-enabled"), true);
  assert.equal(ui.checked("rlt-enabled"), true);
});

test("loaded VLA can turn off standby RLT and retain Training RTC without refresh", async () => {
  const ui = page(), calls = [];
  const before = ready({automatic_rlt: true, stage2_ready: true,
    rlt: {available:true, enabled:true, editable:true},
    inference_rtc: {supported:true, training_supported:true, training_enabled:true,
      mode:'training_prefix', editable:false, active:true}});
  ui.render(before);
  assert.equal(ui.disabled('rlt-enabled'), false);
  ui.bindApi(async (path, method, body) => {
    calls.push({path, method, body});
    return {...before, automatic_rlt:false, stage2_ready:false, stage2_requires_ready:false,
      rlt:{available:true, enabled:false, editable:true}, rl_training:{}};
  });
  ui.check('rlt-enabled', false);
  await ui.change('rlt-enabled');
  assert.equal(calls.length, 1);
  assert.equal(calls[0].path, '/api/inference/rlt');
  assert.equal(calls[0].body.enabled, false);
  assert.equal(ui.checked('rlt-enabled'), false);
  assert.equal(ui.text('training-phase'), '已关闭');
  assert.equal(ui.className('training-phase'), 'badge inference-offline');
  assert.equal(ui.disabled('rlt-enabled'), false);
  assert.equal(ui.checked('training-rtc-enabled'), true);
  assert.equal(ui.disabled('stage2'), true);
});

test("measured Critic switch reports the running paper warmup action source", async () => {
  const ui = page(), calls = [];
  const idle = ready({policy_connected: false, strategy_start_supported: true, stage2_requires_ready: true,
    rlt: {available: true, enabled: true, editable: true}});
  ui.setSources([{id: "paper_warmup", kind: "warmup", label: "新建论文式预热"}]);
  ui.value("checkpoint", "/weights");
  ui.value("prompt", "task");
  ui.render(idle);
  ui.value("rlt-source", "paper_warmup");
  ui.change("rlt-source");
  assert.equal(ui.disabled("rlt-measured-critic"), false);
  assert.equal(ui.checked("rlt-measured-critic"), false);
  assert.match(ui.text("rlt-dataset"), /准备论文式预热时自动创建新数据集/);
  ui.check("rlt-measured-critic", true);
  ui.change("rlt-measured-critic");
  ui.bindApi(async (path, method, body) => {
    calls.push({path, method, body});
    return {...idle, automatic_rlt: true, rlt_source: "paper_warmup", policy_connected: true,
      rlt_warmup: {phase: "standby"}, rl_training: {critic_action: "measured_position_normalized_v1"}};
  });
  assert.equal(calls.length, 0);
  await ui.click("strategy");
  assert.equal(calls.length, 1);
  assert.equal(calls[0].path, "/api/inference/strategy");
  assert.equal(calls[0].body.critic_use_measured_positions, true);
  assert.equal(ui.disabled("rlt-measured-critic"), true);
  assert.equal(ui.text("warmup"), "预热已开启");
  assert.match(ui.text("rlt-measured-critic-help"), /当前预热任务使用实测/);
});

test("new paper warmup submits measured Critic actions and uses the server loss policy", async () => {
  const ui = page(), calls = [];
  const idle = ready({policy_connected: false, strategy_start_supported: true, stage2_requires_ready: true,
    rlt: {available: true, enabled: true, editable: true}});
  ui.setSources([{id: "paper_warmup", kind: "warmup", label: "新建论文式预热"}]);
  ui.value("checkpoint", "/weights");
  ui.value("prompt", "task");
  ui.render(idle);
  ui.value("rlt-source", "initial");
  ui.change("rlt-source");
  assert.equal(ui.disabled("rlt-measured-critic"), false);
  assert.equal(ui.checked("rlt-measured-critic"), false);
  ui.check("rlt-measured-critic", true);
  ui.change("rlt-measured-critic");
  ui.bindApi(async (path, method, body) => {calls.push({path, method, body}); return idle;});
  await ui.click("warmup");
  assert.equal(calls.length, 1);
  assert.equal(calls[0].path, "/api/inference/strategy");
  assert.equal(calls[0].body.rlt_source, "paper_warmup");
  assert.equal(calls[0].body.critic_use_measured_positions, true);
  assert.equal(calls[0].body.warmup, undefined);
});

test("warmup explains why the controls are disabled when RLT is off and RTC is on", () => {
  const ui = page();
  ui.render(ready({supports_stage2: true, policy_connected: false, strategy_start_supported: true,
    rlt: {available: true, enabled: false, editable: true}, inference_rtc: {enabled: true}}));
  assert.equal(ui.disabled("warmup"), true);
  assert.equal(ui.disabled("rlt-measured-critic"), true);
  assert.match(ui.text("warmup-help"), /启用 RLT/);
});


test("RLT header follows the switch through closed sessions and polling without refresh", () => {
  const ui = page();
  const state = ready({rlt:{available:true,enabled:true,editable:true},rlt_warmup:{phase:'closed'}});
  ui.render(state);
  assert.equal(ui.checked('rlt-enabled'),true);
  assert.equal(ui.text('training-phase'),'已启用 · 待启动');
  assert.equal(ui.className('training-phase'),'badge busy');
  ui.render({...state,rlt_warmup:{phase:'collecting'}});
  assert.equal(ui.text('training-phase'),'采集中');
  ui.render({...state,rlt:{available:true,enabled:false,editable:true},rlt_warmup:{phase:'failed'}});
  assert.equal(ui.checked('rlt-enabled'),false);
  assert.equal(ui.text('training-phase'),'已关闭');
  assert.equal(ui.className('training-phase'),'badge inference-offline');
  ui.render({...state,rlt:{available:false,enabled:false,editable:false}});
  assert.equal(ui.checked('rlt-enabled'),false);
  assert.equal(ui.text('training-phase'),'未配置');
  assert.equal(ui.className('training-phase'),'badge inference-offline');
});
