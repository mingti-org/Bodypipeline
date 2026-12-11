'use strict';
const {test} = require('node:test');
const assert = require('node:assert/strict');
const vm = require('node:vm');
const fs = require('node:fs');
function page() {
  const calls = [], handlers = {}, elements = {};
  const c = {calls, config:{role:'client'},clientTab:'capture',busy:false,
    document:{hidden:false,addEventListener:(key,fn)=>handlers[key]=fn},
    $:id=>elements[id] ||= {hidden:false,inert:false,reportValidity:()=>true},
    window:{RobotControls:{isBusy:()=>false,refresh(){}}},
    notice(){},acceptCaptures(){},currentCapture:()=>({id:'one',state:'RECORDING'}),
    crypto:{randomUUID:()=> 'request-id'},prepareCapture:async()=>calls.push('start'),
    action:async fn=>fn(),
    api:async path=>{calls.push(path);return path.endsWith('/status')?{actions:{reset:{enabled:true}},mode:{mode:'capture'},backend:'enactive'}:{state:path.endsWith('/discard')?'DISCARDED':'SAVED'};},
  };
  vm.createContext(c);
  const source=fs.readFileSync('pipeline/web/app.js','utf8');
  vm.runInContext(source.slice(source.indexOf('async function captureShortcut('),source.indexOf('document.addEventListener("click", (e) => {\n  const copy')),c);
  return {c,calls,keydown:handlers.keydown};
}
test('keys 1 and 3 only discard or save data without arm commands',async()=>{
  for (const [key,op] of [['1','discard'],['3','stop']]) {
    const {c,calls}=page(); await c.captureShortcut(key);
    assert.deepEqual(calls,[`/api/captures/one/${op}`]);
  }
});
test('failed save never commands motion',async()=>{
  const {c,calls}=page();c.api=async path=>{calls.push(path);return {state:'RECOVERY_REQUIRED',error:'failure'};};
  await assert.rejects(c.captureShortcut('3'),/failure/);assert.equal(calls.length,1);
});
test('key 2 starts and editable, repeated, busy and other-tab events are ignored',async()=>{
  const {c,calls,keydown}=page();c.currentCapture=()=>null;
  await c.captureShortcut('2');assert.deepEqual(calls,['start']);calls.length=0;
  const event={key:'2',target:{closest:()=>false},preventDefault(){}};
  for (const extra of [{repeat:true},{ctrlKey:true},{isComposing:true},{target:{closest:()=>true}}]) keydown({...event,...extra});
  c.clientTab='inference';keydown(event);c.clientTab='capture';c.busy=true;keydown(event);
  assert.deepEqual(calls,[]);
});
