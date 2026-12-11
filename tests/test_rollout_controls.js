const test=require('node:test'), assert=require('node:assert/strict'), fs=require('node:fs'), vm=require('node:vm');
const output={task_name:'装配',date:'20261120',dataset_name:'rollout_装配_20261120',data_path:'/mnt/data0/arx/rollout_装配_20261120'};
async function page(state={}) {
  const elements=new Map(),calls=[];
  const document={getElementById(id){if(!elements.has(id))elements.set(id,{value:'',replaceChildren(){},matches(){return false;}});return elements.get(id);}};
  const window={dispatchEvent(){}};
  const context=vm.createContext({document,window,Event:class{},setTimeout(){},clearTimeout(){},navigator:{}});
  vm.runInContext(fs.readFileSync('pipeline/web/client-rollout.js','utf8'),context);
  let snapshot={enabled:true,auto_record:true,output:null,current:null,episodes:[],...state};
  let failure=null,readFailure=null;
  const api=async(path,method,body)=>{calls.push({path,method,body});if(method==='POST'){if(failure)throw Error(failure);if(path.endsWith('/path'))snapshot={...snapshot,output};else snapshot={...snapshot,auto_record:body.enabled};}else if(readFailure)throw Error(readFailure);return structuredClone(snapshot);};
  const control=window.ClientRollout;
  control.activate(api);await control.refresh();
  const el=id=>elements.get('rollout-'+id);
  return {control,calls,el,api,set(row){snapshot={...snapshot,...row};},fail(error){failure=error;},failRead(error){readFailure=error;},input(value){el('task-name').value=value;el('task-name').oninput();}};
}
test('generate is explicit, sends task only, then enables a real start destination',async()=>{
  const ui=await page();ui.input('装配');
  assert.throws(()=>ui.control.startParameters(),/自动生成/);
  assert.equal(ui.calls.filter(x=>x.method==='POST').length,0);
  await ui.el('generate').onclick();
  assert.deepEqual(JSON.parse(JSON.stringify(ui.calls.find(x=>x.method==='POST').body)),{task_name:'装配'});
  assert.equal(ui.el('output-path').textContent,output.data_path);
  assert.equal(ui.control.startParameters().rollout_path,output.data_path);
  ui.input('新任务');await ui.control.refresh();
  assert.equal(ui.el('task-name').value,'新任务');
  assert.throws(()=>ui.control.startParameters(),/自动生成/);
  assert.equal(ui.el('copy').disabled,true);
});
test('turning off hides naming and does not lose generated task',async()=>{
  const ui=await page({output});
  ui.el('enabled').checked=false;await ui.el('enabled').onchange();
  assert.equal(ui.el('setup').hidden,true);
  assert.equal(ui.el('task-name').value,'装配');
  assert.equal(ui.control.startParameters().record_rollout,false);
  ui.el('enabled').checked=true;await ui.el('enabled').onchange();
  assert.equal(ui.el('setup').hidden,false);
  assert.equal(ui.control.startParameters().rollout_path,output.data_path);
});
test('recording locks naming and retains destination on pause and resume',async()=>{
  const ui=await page({output,current:{id:'a'.repeat(32),operation:'start',state:'RECORDING',output,segments:[],duration_s:12}});
  assert.equal(ui.el('task-name').disabled,true);
  assert.equal(ui.el('generate').disabled,true);
  assert.equal(ui.el('enabled').disabled,true);
  assert.equal(ui.el('end').hidden,false);
  assert.equal(ui.control.startParameters().rollout_path,output.data_path);
  assert.match(ui.el('output-help').textContent,/暂停推理仍继续录制/);
});
test('failed generation never accepts the draft as a valid destination',async()=>{
  const ui=await page({output});ui.input('不同任务');ui.fail('目录无效');
  await ui.el('generate').onclick();
  assert.match(ui.el('control-message').textContent,/目录无效/);
  assert.throws(()=>ui.control.startParameters(),/自动生成/);
  assert.equal(ui.el('generate').disabled,false);
});

test('a successful status refresh clears the preceding authentication error',async()=>{
  const ui=await page();
  ui.failRead('请先登录或提供有效凭据');await ui.control.refresh();
  assert.match(ui.el('control-message').textContent,/请先登录/);
  ui.failRead(null);await ui.control.refresh();
  assert.equal(ui.el('control-message').textContent,'');
  assert.equal(ui.el('message').textContent,'');
  assert.equal(ui.el('enabled').disabled,false);
});

test('leaving the session clears old errors and ignores late failures after a new login',async()=>{
  const ui=await page();
  ui.failRead('请先登录或提供有效凭据');await ui.control.refresh();
  ui.control.deactivate();
  assert.equal(ui.el('control-message').textContent,'');
  let reject;
  ui.control.activate(()=>new Promise((_,failed)=>{reject=failed;}));
  ui.control.deactivate();ui.failRead(null);ui.control.activate(ui.api);await ui.control.refresh();
  reject(Error('旧会话无效'));await new Promise(resolve=>setImmediate(resolve));
  assert.equal(ui.el('control-message').textContent,'');
});

test('healthy polling retains action failures and active recorder errors',async()=>{
  const ui=await page();ui.input('装配');ui.fail('目录不可写');
  await ui.el('generate').onclick();await ui.control.refresh();
  assert.match(ui.el('control-message').textContent,/目录不可写/);
  ui.failRead('短暂网络故障');await ui.control.refresh();
  ui.failRead(null);ui.set({error:'录制器不可用'});await ui.control.refresh();
  assert.match(ui.el('control-message').textContent,/录制器不可用/);
});

test('showing the login page stops inference and Rollout polling',()=>{
  const source=fs.readFileSync('pipeline/web/app.js','utf8'),calls=[];
  const elements=new Map();
  const context=vm.createContext({window:{
    ClientReplay:{deactivate(){}},
    ClientInference:{deactivate(){calls.push('inference');}},
    InferenceTabs:{deactivate(){calls.push('tabs');}},
  },$:id=>{if(!elements.has(id))elements.set(id,{});return elements.get(id);},
  clearTimeout(){},clearInterval(){},timer:0,frameTimer:0,healthTimer:0,clockTimer:0,
  frameController:null,document:{},setSidebarOpen(){}});
  vm.runInContext(source.slice(source.indexOf('function showLogin()'),source.indexOf('async function action(')),context);
  context.showLogin();
  assert.ok(calls.includes('inference'));
  assert.ok(calls.includes('tabs'));
  assert.equal(elements.get('app-view').hidden,true);
});


test('Rollout start guard recovers automatically after polling reconnects',async()=>{
  const ui=await page({output});assert.equal(ui.control.startBlockedReason(),'');
  ui.failRead('offline');await ui.control.refresh();assert.match(ui.control.startBlockedReason(),/连接中/);
  ui.failRead(null);await ui.control.refresh();assert.equal(ui.control.startBlockedReason(),'');
});
test('enabled Rollout names its missing setup while disabled Rollout never blocks',async()=>{
  const ui=await page();assert.match(ui.control.startBlockedReason(),/自动生成/);
  ui.set({auto_record:false});await ui.control.refresh();assert.equal(ui.control.startBlockedReason(),'');
});
