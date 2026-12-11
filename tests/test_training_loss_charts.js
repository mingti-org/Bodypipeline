const test = require('node:test');
const assert = require('node:assert/strict');
const vm = require('node:vm');
const fs = require('node:fs');
const source = fs.readFileSync('pipeline/web/client-loss.js', 'utf8');
function page(withCard = false) {
  const nodes = new Map(), timers = new Map(); let clock = 0;
  const node = id => {
    if (!nodes.has(id)) nodes.set(id, {style:{},clientHeight:160,querySelector:selector=>node(id+':'+selector),value:'', textContent:'', events:{}, attributes:{}, children:[], clientWidth:500, addEventListener(name,fn) {this.events[name]=fn;}, setAttribute(name,value) {this.attributes[name]=value;}, append(...children) {this.children.push(...children);}, replaceChildren(...options) {this.options=options;this.children=options;}});
    return nodes.get(id);
  };
  const window = {addEventListener() {}, InferenceTabs:{isSelected:()=>true}};
  let svgCount = 0;
  const card = {addEventListener() {},dataset:{loss:'critic'},querySelector:selector=>node('card:'+selector)};
  const document = {hidden:false,getElementById:node,querySelectorAll:()=>withCard?[card]:[],
    createElementNS:()=>node('svg:'+(++svgCount)),addEventListener() {}};
  const context = vm.createContext({window,document,Date,Map,JSON,Number,Option:function(text,value){this.text=text;this.value=value;},setTimeout:fn=>{timers.set(++clock,fn);return clock;},clearTimeout:id=>timers.delete(id)});
  vm.runInContext(source, context);
  return {data:window.TrainingLossData, charts:window.TrainingLossCharts,node,timers};
}
const row = (x, raw, ema, run='a') => ({run,'train/critic_updates':x,'sac/critic_loss':raw,'warmup/critic_ema':ema});
const plain = x => JSON.parse(JSON.stringify(x));
test('deduplicates updates, retains zero, never converts nulls or missing losses into points', () => {
  const p=page();
  assert.deepEqual(plain(p.data.series({rows:[row(1,.2,.2),row(1,.2,.2),row(2,0,0),row(3,null,NaN),row(4,'0.1',false)]},'critic')), [{x:1,raw:.2},{x:2,raw:0}]);
});
test('uses separate actor steps, newest run and reset boundaries', () => {
  const p=page();
  assert.deepEqual(plain(p.data.series({rows:[row(99,.5,.5,'old'),row(8,.3,.3),row(1,.2,.2),row(2,.1,.15)]},'critic')).map(p=>p.x),[1,2]);
  assert.equal(p.data.series({latest_run:'new-empty',rows:[row(1,.1,.1)]},'critic').length,0);
  const rows=[{...row(40,.2,.2),'train/actor_updates':20,'actor/bc_loss':.12,'warmup/actor_bc_ema':.15}];
  assert.deepEqual(plain(p.data.series({rows},'actor')),[{x:20,raw:.12}]);
});
const flush=()=>new Promise(resolve=>setImmediate(resolve));
test('total uses the logged signed objective and Q is its negative weighted contribution',()=>{
  const {data}=page(), rows=[{run:'a','train/actor_updates':224,'sac/actor_loss':-.028703,
    'actor/weighted_q':.110896,'actor/weighted_bc':.082193,'actor/bc_loss':.0164386,
    'actor/q_pi':.110896,'actor/q_weight':1,'actor/bc_weight':5,'actor/actor_warmup_loss_only':0}];
  assert.equal(data.series({rows},'total')[0].raw,-.028703);
  assert.equal(data.series({rows},'q')[0].raw,-.110896);
  assert.equal(data.series({rows},'actor')[0].raw,.0164386);
  assert.equal(data.series({rows},'q')[0].qWeight,1);
});
test('missing Q is not invented; same-row components can reconstruct a missing total',()=>{
  const {data}=page();
  const rows=[{run:'a','train/actor_updates':1,'actor/bc_loss':.1},
    {run:'a','train/actor_updates':2,'actor/weighted_q':.2,'actor/weighted_bc':.1},
    {run:'a','train/actor_updates':3,'actor/q_pi':.4,'actor/q_weight':0,'actor/actor_warmup_loss_only':1}];
  assert.deepEqual(plain(data.series({rows},'total')),[{x:2,raw:-.1}]);
  const q=data.series({rows},'q');assert.equal(q.length,2);assert.ok(q[1].raw===0);
  assert.equal(q[1].warmup,1);
});
test('phase markers and smoothing respect actual objective changes and missing updates',()=>{
  const {data}=page();
  const rows=[1,2,3,4].map(x=>({run:'a','train/actor_updates':x,'train/critic_updates':x*2,
    'actor/actor_warmup_loss_only':x<3?1:0}));
  assert.deepEqual(plain(data.phases({rows},'total')),[{x:3,label:'结束预热'}]);
  assert.deepEqual(plain(data.phases({rows},'critic')),[{x:6,label:'结束预热'}]);
  assert.deepEqual(plain(data.phases({latest_run:'other',rows},'actor')),[]);
  const points=[{x:1,raw:10},{x:2,raw:0},{x:3,raw:-2},{x:7,raw:4}];
  const filtered=data.smooth(points,5,[{x:3}]);
  assert.deepEqual(plain(filtered.map(p=>p.y)),[10,5,-2,4]);assert.equal(points[1].raw,0);
});
test('late previous-job responses and logged-out responses cannot overwrite current charts', async () => {
  const p=page(), pending=new Map();
  p.charts.activate(path=>path.includes('?summary') ? Promise.resolve({jobs:[]}) : new Promise(resolve=>pending.set(path,resolve)));
  p.charts.update({rlt_job_id:'a'}); p.charts.update({rlt_job_id:'b'});
  pending.get('/api/training/jobs/b/metrics?history=true')({rows:[],updated_at:200}); await flush();
  const stamp=p.node('rlt-loss-updated').textContent;
  pending.get('/api/training/jobs/a/metrics?history=true')({rows:[],updated_at:100}); await flush();
  assert.equal(p.node('rlt-loss-updated').textContent,stamp);
  p.charts.update({rlt_job_id:'c'}); p.charts.deactivate();
  pending.get('/api/training/jobs/c/metrics?history=true')({rows:[],updated_at:300}); await flush();
  assert.equal(p.node('rlt-loss-updated').textContent,'等待训练更新');
  assert.equal(p.timers.size,0);
});
test('transient failure keeps prior history and successful retry clears only the polling error', async () => {
  const p=page(); let fail=false;
  p.charts.activate(async path=>{if(path.includes('?summary'))return {jobs:[]};if(fail)throw new Error('offline');return {rows:[],updated_at:200};});
  p.charts.update({rlt_job_id:'a'}); await flush();
  fail=true; const tick=[...p.timers.values()].at(-1); tick(); await flush();
  assert.match(p.node('rlt-loss-note').textContent,/保留上次数据/);
  fail=false; [...p.timers.values()].at(-1)(); await flush();
  assert.equal(p.node('rlt-loss-note').hidden,true);
});


test('chart history updates never overwrite the live RLT header', () => {
  const p=page(), badge=p.node('inf-training-phase');
  badge.textContent='已启用 · 待启动'; badge.className='badge busy';
  p.charts.update({rlt_job_id:'old',rlt_warmup:{phase:'closed'}});
  assert.equal(badge.textContent,'已启用 · 待启动');
  badge.textContent='已关闭'; badge.className='badge inference-offline';
  p.charts.update({rlt_job_id:'old',rlt_warmup:{phase:'ready'}});
  assert.equal(badge.textContent,'已关闭');
  assert.equal(badge.className,'badge inference-offline');
});

test('new milestones use explicit transitions on each optimizer axis, never a truncated-tail guess',()=>{
  const {data}=page(),schema='replay_chunks_critic_updates_v1';
  const rows=[
    {run:'a','train/critic_updates':0,'train/actor_updates':0,'warmup/replay_seeded':0,'warmup/actor_eligible':0,'schedule/progress':0},
    {run:'a','train/critic_updates':1,'train/actor_updates':0,'warmup/replay_seeded':1},
    {run:'a','train/critic_updates':2999,'train/actor_updates':1499,'warmup/actor_eligible':0,'schedule/progress':.374875},
    {run:'a','train/critic_updates':3000,'train/actor_updates':1500,'warmup/actor_eligible':1,'schedule/progress':.375},
    {run:'a','train/critic_updates':8000,'train/actor_updates':4000,'schedule/progress':1}];
  assert.deepEqual(plain(data.phases({schema,rows},'critic')).map(p=>p.x),[1,3000,8000]);
  assert.deepEqual(plain(data.phases({schema,rows},'total')).map(p=>p.x),[0,1500,4000]);
  assert.deepEqual(plain(data.phases({schema,rows:rows.slice(3)},'actor')).map(p=>p.x),[4000]);
  const missing=rows.map(row=>{const copy={...row};delete copy['train/actor_updates'];return copy;});
  assert.deepEqual(plain(data.phases({schema,rows:missing},'actor')),[]);
});
test('new schema uses native total/Q metric names and hides historical threshold footer',async()=>{
  const p=page(),schema='replay_chunks_critic_updates_v1';
  const rows=[{run:'a','train/actor_updates':1,'actor/total_loss':-.4,'actor/q1_mean':10,'actor/q_weight':.05}];
  assert.equal(p.data.series({schema,rows},'total')[0].raw,-.4);
  assert.equal(p.data.series({schema,rows},'q')[0].raw,-.5);
  p.charts.activate(async path=>path.includes('?summary') ? {jobs:[]} : {schema,rows:[{...rows[0],'warmup/consecutive_joint_updates':4}],thresholds:{consecutive_joint_updates:5}});
  p.charts.update({rlt_job_id:'new',rlt_warmup:{schema}});await flush();
  assert.equal(p.node('rlt-loss-streak').textContent,'');assert.equal(p.node('rlt-loss-threshold-legend').hidden,true);
  p.charts.deactivate();
});

test('new Critic chart omits threshold line and placeholder while legacy retains both',async()=>{
  for(const modern of [true,false]) {
    const p=page(true),schema=modern?'replay_chunks_critic_updates_v1':'loss_threshold_warmup_v2';
    p.charts.activate(async path=>path.includes('?summary')?{jobs:[]}:{schema,
      rows:[{run:'a','train/critic_updates':1,'sac/critic_loss':.1}],thresholds:{critic_loss_threshold:.02}});
    p.charts.update({rlt_job_id:'chart'});await flush();
    const label=p.node('card:[data-loss-target]').textContent;
    assert.equal(label,modern?'':'阈值 0.0200');
    const descend=node=>[node,...(node.children||[]).flatMap(descend)];
    const lines=descend(p.node('card:.rlt-loss-plot svg')).filter(child=>child.attributes.class==='loss-threshold');
    assert.equal(lines.length,modern?0:1);
    p.charts.deactivate();
  }
});


test('full history keeps the earliest loss, appends incremental updates and exposes older runs', async () => {
  const p = page(true), base = '/api/training/jobs/a/metrics?history=true';
  const received = [], old = 'runs/20261130/online_100000', latest = 'runs/20261201/online_100000';
  const rows = Array.from({length: 2000}, (_, i) => row(i + 1, .2, .2, latest));
  const meta = {latest_run: latest, runs:[old, latest]};
  p.charts.activate(async path => {
    if (path.includes('?summary')) return {jobs:[]};
    received.push(path);
    if (path === base) return {...meta, rows:[row(5,.1,.1,old), ...rows.slice(0,999)], next_cursor:'a:0:1', has_more:true};
    if (path.endsWith('a%3A0%3A1')) return {...meta, rows:rows.slice(999), next_cursor:'a:1:2', has_more:false};
    return {...meta, rows:[row(2001,.3,.3,latest)], next_cursor:'a:1:3', has_more:false};
  });
  p.charts.update({rlt_job_id:'a'});
  await flush();
  assert.deepEqual(received, [base, base + '&cursor=a%3A0%3A1']);
  const range = p.node('card:input');
  assert.equal(range.max,1999);
  range.value = 0;
  range.events.input();
  assert.match(p.node('card:[data-loss-readout]').textContent, /第 1 次更新/);
  [...p.timers.values()].at(-1)();
  await flush();
  assert.equal(received.at(-1), base + '&cursor=a%3A1%3A2');
  assert.equal(range.max,2000);
  assert.equal(p.node('card:[data-loss-count]').textContent,'2001 次更新');
  const selector = p.node('rlt-loss-run');
  assert.equal(selector.hidden,false);
  selector.value = old;
  selector.events.change();
  assert.equal(p.node('card:[data-loss-count]').textContent,'5 次更新');
  p.charts.deactivate();
});


test('zoom is isolated per run, persists through appends, and zoom-out restores the live extent',async()=>{
  const p=page(true);let step=100,run='a';
  p.charts.activate(async path=>path.includes('?summary')?{jobs:[]}:{latest_run:run,runs:[run],updated_at:step,
    rows:Array.from({length:step},(_,i)=>row(i+1,.01+(i%8)/1000,null,run))});
  p.charts.update({rlt_job_id:'zoom'});await flush();
  const svg=p.node('card:.rlt-loss-plot svg');
  const domain=()=>JSON.parse(svg.attributes['data-view-domain']);
  const whole=domain();
  p.node('card:[data-loss-zoom-in]').events.click();
  const first=domain();assert.ok(first.x0>whole.x0);assert.ok(first.y1<whole.y1);
  p.node('card:[data-loss-zoom-in]').events.click();
  assert.ok(domain().x0>first.x0);
  p.node('card:[data-loss-zoom-out]').events.click();assert.deepEqual(domain(),first);
  step=101;[...p.timers.values()].at(-1)();await flush();assert.deepEqual(domain(),first);
  p.node('card:[data-loss-zoom-out]').events.click();assert.equal(domain().x1,101);
  p.node('card:[data-loss-zoom-in]').events.click();
  run='b';step=102;[...p.timers.values()].at(-1)();await flush();assert.equal(domain().x0,1);
  assert.equal(p.node('card:[data-loss-zoom-out]').disabled,true);
  p.charts.deactivate();
});


test('axis controls pan without changing scale, resize one boundary, and preserve viewport on updates',async()=>{
  const p=page(true);let count=100;
  p.charts.activate(async path=>path.includes('?summary')?{jobs:[]}:{latest_run:'a',runs:['a'],updated_at:count,
    rows:Array.from({length:count},(_,i)=>row(i+1,.01+(i%8)/1000,null))});
  p.charts.update({rlt_job_id:'pan'});await flush();
  const domain=()=>JSON.parse(p.node('card:.rlt-loss-plot svg').attributes['data-view-domain']);
  const key=(axis,part,key)=>p.node(`card:[data-loss-nav="${axis}"]:[data-nav-part="${part}"]`).events.keydown({key,preventDefault(){}});
  p.node('card:[data-loss-zoom-in]').events.click();
  const first=domain();key('x','pan','ArrowRight');const moved=domain();
  assert.ok(moved.x0>first.x0);assert.equal(moved.x1-moved.x0,first.x1-first.x0);
  key('x','low','ArrowRight');assert.ok(domain().x0>moved.x0);assert.equal(domain().x1,moved.x1);
  const resized=domain();count=101;[...p.timers.values()].at(-1)();await flush();assert.deepEqual(domain(),resized);
  key('y','pan','ArrowUp');assert.ok(domain().y0>resized.y0);
  p.node('card:[data-loss-zoom-reset]').events.click();assert.equal(domain().x1,101);
  p.charts.deactivate();
});
