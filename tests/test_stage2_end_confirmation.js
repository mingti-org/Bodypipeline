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
  let confirmed = true, now = 0;
  const context = vm.createContext({document, crypto: webcrypto, performance: {now:()=>now}, AbortController, clearTimeout() {}, setTimeout() {}, window: {addEventListener() {}, confirm: () => confirmed}});
  const source = fs.readFileSync("pipeline/web/client-inference.js", "utf8")
    .replace("return {activate, deactivate,", "return {feedback, setSources: rows => {sourceOptions = rows;}, rltControl, pollStatus, command, setVisible: () => {visible = true;}, renderStatus, bindApi: fn => {api = fn;}, activate, deactivate,");
  vm.runInContext(source, context);
  // Existing control tests explicitly supply a valid step count.
  elements.get("inf-execution-horizon").value = "10";
  return {
    poll: () => context.window.ClientInference.pollStatus(0),
    show: context.window.ClientInference.setVisible,
    command: context.window.ClientInference.command,
    context,
    feedback: result => context.window.ClientInference.feedback(result),
    end: () => context.window.ClientInference.rltControl('stage2_end'),
    advance: ms => {now += ms;},
    fetchState: row => {context.fetch = async () => ({ok:true,json:async()=>row});},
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

function segment(extra = {}) {
  const row = warmup();
  return {...row, stage2_segment_active:true, rl_training:{...row.rl_training,
    episode_id:7, stage2_active:true, stage2_segment_id:1, ...extra}};
}
function ended(row) {
  return {...row, stage2_segment_active:false, rl_training:{...row.rl_training,
    stage2_active:false, phase_handoff_pending:false, control_pending:false}};
}

test('one click remains busy until polling confirms completion; duplicate clicks do not write', async () => {
  const ui=page(), state=segment(); let resolve, writes=0;
  ui.render(state);
  ui.bindApi((path,method)=>{if (method !== 'POST') return Promise.resolve({}); writes++;return new Promise(r=>{resolve=r;});});
  const first=ui.end();
  assert.equal(ui.text('stage2-end'),'正在结束…');
  assert.equal(ui.disabled('stage2-end'),true);
  assert.equal(ui.disabled('success'),true);
  await ui.end(); assert.equal(writes,1);
  resolve({...state,rl_training:{...state.rl_training,phase_handoff_pending:true,control_pending:true}});
  await first;
  assert.equal(ui.disabled('stage2-end'),true);
  await ui.end(); assert.equal(writes,1);
  ui.advance(16000);ui.render({...state,rl_training:{...state.rl_training,phase_handoff_pending:true}});
  assert.match(ui.text('message'),/仍待后台确认/);
  ui.fetchState(ended(state));ui.show();await ui.poll();
  assert.equal(ui.text('stage2-end'),'结束 Stage 2');
  assert.equal(ui.attr('stage2-end','aria-busy'),'false');
  assert.equal(ui.disabled('success'),false);
  assert.match(ui.text('message'),/已结束，VLA 继续执行/);
  assert.equal(writes,1);
});

test('lost command response reconciles an accepted request without a second write', async () => {
  const ui=page(),state=segment();let writes=0;
  ui.render(state);ui.fetchState({...state,rl_training:{...state.rl_training,phase_handoff_pending:true}});
  ui.bindApi(async()=>{writes++;throw Error('response lost');});
  await ui.end();assert.equal(ui.disabled('stage2-end'),true);
  assert.match(ui.text('message'),/正在结束/);
  ui.render(ended(state));assert.match(ui.text('message'),/已结束/);
  assert.equal(writes,1);
});

test('lost write and lost reconciliation retain uncertainty until live status recovers', async () => {
  const ui=page(),state=segment();let writes=0;
  ui.render(state);ui.context.fetch=async()=>{throw Error('offline');};
  ui.bindApi(async()=>{writes++;throw Error('timeout');});
  await ui.end();await ui.end();
  assert.equal(writes,1);assert.equal(ui.disabled('stage2-end'),true);
  assert.match(ui.text('message'),/连接中断/);
  ui.render(ended(state));assert.match(ui.text('message'),/已结束/);
  assert.equal(ui.attr('stage2-end','aria-busy'),'false');
});

test('rejected command shows its error and permits retry', async () => {
  const ui=page(),state=segment();ui.render(state);ui.fetchState(state);
  ui.bindApi(async()=>{throw Error('结束人工接管后重试');});
  await ui.end();assert.equal(ui.disabled('stage2-end'),false);
  assert.match(ui.text('message'),/结束人工接管后重试/);
  ui.bindApi(async()=>ended(state));await ui.end();
  assert.equal(ui.disabled('stage2-end'),true);assert.match(ui.text('message'),/已结束/);
});

test('disconnect does not invent completion; recovery and a new episode clear the pending state', async () => {
  const ui=page(),state=segment();ui.render(state);ui.bindApi(async()=>state);
  await ui.end();ui.render({...ended(state),connected:false});
  assert.equal(ui.text('stage2-end'),'正在结束…');
  ui.render(ended(state));assert.equal(ui.attr('stage2-end','aria-busy'),'false');
  ui.render(segment({episode_id:8}));assert.equal(ui.disabled('stage2-end'),false);
  assert.doesNotMatch(ui.text('message'),/Stage 2 已结束/);
});

test('unconfirmed acknowledgement is bounded; a genuine backend handoff remains protected', async () => {
  const ui=page(),state=segment();ui.render(state);ui.bindApi(async()=>state);
  await ui.end();ui.advance(31000);ui.render(state);
  assert.equal(ui.disabled('stage2-end'),false);assert.match(ui.text('message'),/未确认/);
  ui.render(segment({phase_handoff_pending:true,control_pending:true}));
  assert.equal(ui.disabled('stage2-end'),true);assert.equal(ui.text('stage2-end'),'正在结束…');
  ui.advance(60000);ui.render(segment({phase_handoff_pending:true}));
  assert.equal(ui.disabled('stage2-end'),true);
});

test('another browser pending handoff is protected and a closed task cannot leave a local lock', async () => {
  const ui=page();ui.render(segment({phase_handoff_pending:true}));
  assert.equal(ui.disabled('stage2-end'),true);assert.equal(ui.text('stage2-end'),'阶段切换中…');
  ui.render(segment());ui.bindApi(async()=>segment());await ui.end();
  ui.render(ready({session_id:'other',rl_training:{}}));
  ui.render(segment({episode_id:9}));assert.equal(ui.disabled('stage2-end'),false);
});



test('new schema never submits preview mutations even when stale controls advertise them',async()=>{
  const ui=page(),calls=[],state=segment();
  state.rl_training.control_actions.push('actor_preview_start','actor_preview_accept','actor_preview_resume');
  ui.render(state);ui.bindApi(async(...args)=>{calls.push(args);return state;});
  for(const action of ['actor_preview_start','actor_preview_accept','actor_preview_resume'])
    await ui.context.window.ClientInference.rltControl(action);
  assert.deepEqual(calls,[]);assert.equal(ui.hidden('preview-controls'),true);
});


for (const [button, outcome] of [['success', 'success'], ['failed', 'failure']]) {
  test(button + ' waits for matching outcome and live VLA before reporting the switch', async () => {
    const ui = page(), writes = [];
    const state = segment({result_annotation_supported: true, source: 'actor'});
    ui.render(state);
    ui.bindApi(async (path, method, body) => {
      writes.push(body);
      return {...state, last_feedback: button, feedback_recorded: true,
        rl_training: {...state.rl_training, phase_handoff_pending: true, control_pending: true}};
    });
    await ui.feedback(button);
    assert.equal(ui.disabled(button), true);
    assert.doesNotMatch(ui.text('message'), /VLA 继续执行/);
    assert.doesNotMatch(ui.text('feedback'), /已标记|VLA 继续执行/);
    ui.click(button);
    assert.equal(writes.length, 1);
    const closed = ended(state);
    ui.render({...closed, rl_training: {...closed.rl_training, stage2_outcome: outcome}});
    assert.doesNotMatch(ui.text('message'), /VLA 继续执行/);
    ui.render({...closed, rl_training: {...closed.rl_training, stage2_outcome: outcome, source: 'vla'}});
    assert.match(ui.text('message'), /VLA 继续执行/);
  });
}

test('Actor guard fault stops a pending result and allows discarding the stopped episode', async () => {
  const ui = page(), writes = [];
  const state = segment({result_annotation_supported: true, source: 'actor'});
  ui.render(state);
  ui.bindApi(async (path, method, body) => {writes.push(body); return state;});
  await ui.feedback('success');
  ui.render({...state, rl_training: {...state.rl_training, running: false, awaiting_label: true,
    phase: 'awaiting_label', actor_guard_fallback: true, message: 'max_joint_second_diff_rad'}});
  assert.equal(ui.disabled('success'), true);
  assert.equal(ui.disabled('failed'), true);
  assert.equal(ui.disabled('stage2-end'), true);
  assert.equal(ui.disabled('rlt-discard'), false);
  assert.match(ui.text('message'), /未切回 VLA/);
  assert.match(ui.text('actor-routing-status'), /执行保护已停止/);
  assert.equal(ui.title('actor-routing-status'), 'max_joint_second_diff_rad');
  ui.click('failed');
  assert.equal(writes.length, 1);
});
