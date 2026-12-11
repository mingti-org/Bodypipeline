'use strict';
const assert = require('node:assert/strict');
const fs = require('node:fs');
const vm = require('node:vm');
const test = require('node:test');

function workspace() {
  const elements = new Map(), storage = new Map(), calls = [];
  const document = {getElementById(id) {
    if (!elements.has(id)) elements.set(id, {hidden:false,attributes:{},setAttribute(k,v){this.attributes[k]=v;},focus(){this.focused=true;}});
    return elements.get(id);
  }};
  const window = {dispatchEvent(){}, InferenceTrace:{activate(){calls.push('activate');},deactivate(){calls.push('deactivate');}}};
  vm.runInNewContext(fs.readFileSync('pipeline/web/client-inference-tabs.js','utf8'), {
    document, window, CustomEvent:class{}, sessionStorage:{getItem:k=>storage.get(k),setItem:(k,v)=>storage.set(k,v)},
  });
  return {tabs:window.InferenceTabs,elements,storage,calls};
}

test('tabs show one panel and only activate the visible trace renderer',()=>{
  const {tabs,elements,calls}=workspace();
  tabs.activate(()=>{},{});
  assert.equal(elements.get('inf-pane-control').hidden,false);
  assert.equal(elements.get('inf-pane-trace').hidden,true);
  assert.deepEqual(calls,[]);
  tabs.select('trace'); tabs.select('trace');
  assert.deepEqual(calls,['activate']);
  assert.equal(elements.get('inf-pane-control').hidden,true);
  tabs.select('rollout');
  assert.deepEqual(calls,['activate','deactivate']);
  assert.equal(elements.get('inf-pane-rollout').hidden,false);
  assert.equal(elements.get('inf-pane-dagger').hidden,true);
});

test('tab selection survives activation and supports keyboard navigation',()=>{
  const {tabs,elements,storage}=workspace();
  tabs.activate(()=>{},{}); tabs.select('dagger');tabs.deactivate();tabs.activate(()=>{},{});
  assert.equal(tabs.isSelected('dagger'),true);
  elements.get('inf-tab-dagger').onkeydown({key:'ArrowRight',preventDefault(){}});
  assert.equal(tabs.isSelected('rollout'),true);
  assert.equal(elements.get('inf-tab-rollout').focused,true);
  assert.equal(storage.get('bodypipeline-inference-tab'),'rollout');
  elements.get('inf-tab-rollout').onkeydown({key:'Home',preventDefault(){}});
  assert.equal(tabs.isSelected('control'),true);
});
