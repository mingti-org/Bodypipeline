const test=require('node:test'),assert=require('node:assert/strict'),fs=require('node:fs'),vm=require('node:vm');
function page(){
 const els=new Map();const el=id=>{if(!els.has(id))els.set(id,{value:'inference',options:[],classList:{toggle(){}},getBoundingClientRect:()=>({height:100})});return els.get(id);};
 const ready={mode:{mode:'inference',supported_modes:['capture','inference']},feedback_ready:true,arm_state:'prepared',actions:{enable:{enabled:true},prepare:{enabled:true},reset:{enabled:true}}};
 let state=ready,error=null;
 const api=async()=>{if(error)throw Error(error);return state;};
 const context=vm.createContext({document:{getElementById:el,documentElement:{style:{setProperty(){}}}},window:{dispatchEvent(){}},Event:class{},CustomEvent:class{},ResizeObserver:class{observe(){}disconnect(){}},setTimeout(){},clearTimeout(){},crypto:require('node:crypto').webcrypto});
 vm.runInContext(fs.readFileSync('pipeline/web/client-robot-controls.js','utf8'),context);
 const control=context.window.RobotControls;control.activate(api);
 return {control,el:id=>el('robot-'+id),api,ready,fail:v=>error=v,set:v=>state=v};
}
test('temporary arm poll failure clears without a page refresh',async()=>{
 const p=page();await p.control.refresh();p.fail('timeout');await p.control.refresh();
 assert.equal(p.el('prepare').disabled,true);assert.match(p.el('message').textContent,/timeout/);
 p.fail(null);await p.control.refresh();assert.equal(p.el('prepare').disabled,false);assert.doesNotMatch(p.el('message').textContent,/timeout/);
});
test('a late previous-page command cannot overwrite a newly activated page',async()=>{
 const p=page();await p.control.refresh();let finish;
 p.control.activate(async(path,method)=>method==='POST'?new Promise(r=>finish=r):p.ready);await p.control.refresh();
 const operation=p.el('prepare').onclick();assert.equal(p.control.isBusy(),true);
 p.control.deactivate();p.control.activate(p.api);await p.control.refresh();
 finish({message:'OLD OPERATION'});await operation;await p.control.refresh();
 assert.equal(p.control.isBusy(),false);assert.doesNotMatch(p.el('message').textContent||'',/OLD OPERATION/);assert.equal(p.el('prepare').disabled,false);
});

test('mode buttons issue a single switch and lock while awaiting handoff', async () => {
 const p=page();let finish,current={...p.ready,mode_switch_enabled:true};
 const calls=[];
 p.control.activate(async(path,method,body)=>{
  if(method==='POST'){
   calls.push([path,method,body.mode]);
   await new Promise(resolve=>finish=resolve);
   current={...current,mode:{...current.mode,mode:body.mode}};
   return current.mode;
  }
  return current;
 });
 await p.control.refresh();
 assert.equal(p.el('mode-inference').disabled,true);
 assert.equal(p.el('mode-capture').disabled,false);
 const pending=p.el('mode-capture').onclick();
 await p.el('mode-capture').onclick();
 assert.deepEqual(calls,[['/api/control-mode','POST','capture']]);
 finish();
 await pending;
 assert.equal(p.el('mode-capture').disabled,true);
 assert.equal(p.el('mode-inference').disabled,false);
 assert.match(p.el('mode-state').textContent,/采集模式/);
});
