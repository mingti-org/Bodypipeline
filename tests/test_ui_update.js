const test=require('node:test'), assert=require('node:assert/strict'), fs=require('node:fs'), vm=require('node:vm');
const source=fs.readFileSync('pipeline/web/app.js','utf8');
function page(overrides={}) {
 const elements=new Map(),storage=new Map(),events={}, calls=[];
 const el=id=>{if(!elements.has(id))elements.set(id,{value:id,textContent:id==='session-user'?'operator':'',after(){},setAttribute(){}});return elements.get(id);};
 let now=100000,reloaded=0,focus=false;
 const states=[{mode:{mode:'inference'}},{connected:true},[],{current:null},{state:'IDLE'}];
 const context=vm.createContext({$:el, config:{role:'client'},busy:false,uiWrites:0,
  Date:{now:()=>now},AbortController,setTimeout(){},clearTimeout(){},setInterval(){},
  document:{hidden:false,activeElement:{matches:()=>focus},querySelector:s=>s.startsWith('meta')?{content:'v1'}:null,createElement:()=>el('client-update-state'),addEventListener:(e,fn)=>events[e]=fn},
  window:{addEventListener:(e,fn)=>events[e]=fn,ClientInference:{isBusy:()=>false,getDraft:()=>({backend:'enactive','execution-horizon':'25',daggerEnabled:true})}},
  sessionStorage:{getItem:k=>storage.get(k),removeItem:k=>storage.delete(k),setItem:(k,v)=>storage.set(k,v)},
  DOMParser:class{parseFromString(){return {querySelector:()=>({content:'v2'})};}},
  fetch:async()=>({ok:true,text:async()=>'<html/>'}),
  api:async p=>{calls.push(p);return states[['/api/arm/status','/api/inference/status','/api/capture-status','/api/inference/rollouts','/api/replay/status'].indexOf(p)];},
  location:{reload(){reloaded++;}},...overrides,
 });
 const code=source.slice(source.indexOf('window.ClientUIUpdate ='),source.lastIndexOf('boot();')).replace('return {takeDraft};','return {takeDraft,check,serverIdle,localIdle};');
 vm.runInContext(code,context);
 return {context,states,storage,events,calls,el,ui:context.window.ClientUIUpdate,advance:()=>now+=30000,focus:v=>focus=v,reloads:()=>reloaded};
}
test('new code applies only after repeated detection, idle checks and draft preservation',async()=>{
 const p=page();p.advance();await p.ui.check();assert.equal(p.reloads(),0);
 await p.ui.check();assert.equal(p.reloads(),1);assert.equal(p.calls.length,5);
 let draft=JSON.parse([...p.storage.values()][0]);assert.equal(draft.build,'v2');assert.equal(draft.inference['execution-horizon'],'25');
 p.events.pagehide();draft=JSON.parse([...p.storage.values()][0]);assert.equal(draft.build,'v2');
});
test('typing, operations and unknown server activity defer updates',async()=>{
 for(const type of ['focus','write','arm','inference','training','capture','rollout','replay','unknown']){
  const p=page();p.advance();
  if(type==='focus')p.focus(true);
  if(type==='write')p.context.uiWrites=1;
  if(type==='arm')p.states[0].operation={phase:'preparing'};
  if(type==='inference')p.states[1].inference_active=true;
  if(type==='training')p.states[1].automatic_rlt=true;
  if(type==='capture')p.states[2]=[{state:'RECORDING'}];
  if(type==='rollout')p.states[3].current={id:'active'};
  if(type==='replay')p.states[4].state='RUNNING';
  if(type==='unknown')p.states[1].activity_uncertain=true;
  await p.ui.check();await p.ui.check();assert.equal(p.reloads(),0,type);
 }
});
test('manual reload also retains drafts without credentials or automatic commands',()=>{
 const p=page();p.events.pagehide();const draft=JSON.parse([...p.storage.values()][0]);
 assert.equal(draft.build,'v1');assert.equal(draft.inference.daggerEnabled,true);assert.equal(draft.capture['dataset-name'],'dataset-name');
 assert.equal(JSON.stringify(draft).includes('password'),false);assert.equal(p.calls.length,0);
});
test('failed status reads never trigger an automatic reload',async()=>{
 const p=page({api:async()=>{throw Error('offline');}});p.advance();await p.ui.check();await p.ui.check();assert.equal(p.reloads(),0);
});
