const assert = require('node:assert/strict');
const fs = require('node:fs');
const vm = require('node:vm');
const test = require('node:test');
const source = fs.readFileSync('pipeline/web/app.js', 'utf8');
function page() {
  const nodes = new Map();
  const context = vm.createContext({
    $: id => { if (!nodes.has(id)) nodes.set(id, {dataset:{}, innerHTML:''}); return nodes.get(id); },
    captures: [], busy: false, config: {role:'client'},
    hasRecordedEpisode: row => !!row.started_at,
    esc: s => String(s), badge: s => `<span>${s}</span>`, bytes: String,
    capturePath: row => row.published_path || '',
    window: {ClientVideo: {button: () => ''}, addEventListener() {}},
    notice() {}, refresh() {},
  });
  vm.runInContext(source.slice(source.indexOf('let episodePage ='),source.indexOf('function capturePayload()')), context);
  return {context,nodes,render:()=>context.renderClientEpisodes()};
}
function synced(ui) {
 for (const [a,b,key] of [
  ['capture-episode-list','client-episode-list','innerHTML'],
  ['capture-episode-summary','client-episode-summary','textContent'],
  ['capture-episode-page-label','episode-page-label','textContent'],
  ['capture-episode-prev','episode-prev','disabled'],
  ['capture-episode-next','episode-next','disabled'],
 ]) assert.equal(ui.nodes.get(a)[key],ui.nodes.get(b)[key]);
}
const rows=Array.from({length:12},(_,i)=>({id:String(i),started_at:100+i,created_at:100+i,state:'SAVED',upload_state:'NONE'}));
test('records and pagination stay synchronized in either direction',()=>{
 const ui=page(); ui.context.captures=rows.map(r=>({...r}));ui.render();synced(ui);
 ui.nodes.get('capture-episode-next').onclick();synced(ui);
 assert.match(ui.nodes.get('episode-page-label').textContent,/2 \/ 2/);
 ui.nodes.get('episode-prev').onclick();synced(ui);
 assert.match(ui.nodes.get('capture-episode-page-label').textContent,/1 \/ 2/);
 ui.context.captures=[];ui.render();synced(ui);
 assert.match(ui.nodes.get('capture-episode-list').innerHTML,/还没有录制记录/);
});
test('action lock, deletion, upload update and failures are mirrored',async()=>{
 const ui=page();ui.context.captures=[{...rows[0]}];ui.render();
 let finish;const pending=ui.context.episodeAction('0',()=>new Promise(resolve=>{finish=resolve;}));
 synced(ui);assert.match(ui.nodes.get('capture-episode-list').innerHTML,/data-op="delete" disabled/);
 ui.context.captures[0].state='DISCARDED'; finish();await pending;synced(ui);
 assert.doesNotMatch(ui.nodes.get('capture-episode-list').innerHTML,/data-op="delete"/);
 ui.context.captures[0]={...rows[0],upload_state:'ACKED'};ui.render();synced(ui);
 assert.match(ui.nodes.get('capture-episode-summary').textContent,/1 个已上传/);
 ui.context.captures[0].delete_error='delete failed';ui.render();synced(ui);
 assert.match(ui.nodes.get('capture-episode-list').innerHTML,/delete failed/);
});
