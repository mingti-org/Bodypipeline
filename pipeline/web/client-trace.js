'use strict';
function createTracePanel({prefix='trace-',base='/api/inference-traces',stream='/api/inference-trace-stream',replay=false} = {}) {
  const $ = name => document.getElementById(prefix+name);
  const colors = {measured:'#4287e6', command:'#ef9141', policy:'#98a3b3', error:'#dc5266'};
  let active=false, epoch=0, socket=null, reconnect=null, rows=[], frozen=null, metadata=null, state=null;
  let cursor=-1, follow=true, historical=false, selectedRun='', latestSeq=0, scene=null, scenePromise=null;
  let config=null, api=null, animation=null, lastDraw=0, lastPaths=0, play=false, lastPlay=0, drawPending=true;
  let backend='enactive', abort=null, resize=null, exactRevision=0, exactRow=null;
  let reference=null, referenceChoice=null, referenceController=null, referenceRevision=0, referenceLoading=false;
  let referencePinned=false, referenceError='', referenceEpisodes=[], playbackSelection=null;
  const plots=[];
  const fmt = (value, digits=3) => typeof value==='number' && Number.isFinite(value) ? value.toFixed(digits) : '—';
  const displayRows = () => frozen || rows;
  function text(name, value) { $(name).textContent=value; }
  function current() { const list=displayRows(); return exactRow || list[Math.max(0, Math.min(cursor, list.length-1))]; }
  function resetData() {
    rows=[]; frozen=null; metadata=null; latestSeq=0; cursor=-1; exactRow=null; exactRevision++;
    follow=true; play=false; lastPaths=0; drawPending=true; scene?.clearLive();
  }
  function connection(message, good=false) {
    text('connection', message); $('connection').classList.toggle('is-live', good);
  }
  function renderState(value) {
    state=value;
    const prior=$('run').value;
    const options=[['', replay ? '实时跟随 · 当前回放' : '实时跟随 · 当前推理']];
    for (const run of value.runs || []) options.push([run.id, `${new Date(run.created_at*1000).toLocaleString()} · ${run.count} 步 · ${run.state==='RECORDING'?'记录中':run.state==='TRUNCATED'?'记录已截断':run.state==='FAILED'?'执行异常':run.state==='INTERRUPTED'?'已中断':run.state==='STOPPED'?'已停止':'已保存'}`]);
    const signature=JSON.stringify(options);
    if ($('run').dataset.options!==signature) {
      $('run').replaceChildren(...options.map(([value,label]) => {const option=document.createElement('option');option.value=value;option.textContent=label;return option;}));
      $('run').value=prior; $('run').dataset.options=signature;
    }
    const unsupported = (!replay && backend !== 'enactive') || !value.enabled;
    $('empty').hidden=rows.length>0 || Boolean(replay && reference);
    $('empty').textContent=replay ? (unsupported ? '当前回放执行端尚未提供目标与反馈观测。' : '等待下一次回放。开始回放后自动显示实际下发目标与反馈，关闭页面也会保存。') : unsupported ? (backend!=='enactive'?'当前推理后端尚未提供闭环记录；可选择已保存的 Enactive 记录。':'闭环记录源未配置。')
      : '等待下一次开始推理。三路状态将自动记录，关闭页面也会继续保存。';
    const stale = metadata?.state==='RECORDING' && value.last_event_at && Date.now()/1000-value.last_event_at>2;
    const message=value.error || (stale ? '等待新的执行反馈 · 当前显示最后记录' : null) || (unsupported ? '记录源未接入' : metadata?.state==='RECORDING'?'正在记录 · '+(metadata.count||0)+' 步':metadata?(metadata.state==='RECORDING'?'正在记录':metadata.state==='COMPLETED'||metadata.state==='SAVED'?'记录已保存':'记录状态：'+metadata.state):'记录器已就绪');
    text('recording',message);
    if (value.error) connection('记录源暂不可用');
    text('source-note',replay ? '蓝色为实际反馈，橙色为该臂反馈接收时刻之前最近下发的命令，灰色为文件参考值。按接收时间对齐，不代表已到达目标。对齐、播放和收尾阶段分开标注；参考值遵循回放文件的关节与夹爪来源设置。' : '命令为执行器实际下发的插值终点；反馈为执行窗口末尾的实测值。灰色点是送入模型的 state。反馈 age 表示样本新鲜度，不代表到达目标的延迟。');
  }
  function connect() {
    if (!active || document.hidden || historical) return;
    clearTimeout(reconnect);
    if (socket) {socket.onclose=null;socket.close();}
    const query=new URLSearchParams({after:String(latestSeq),cursor_run:metadata?.id||''});
    if (selectedRun) query.set('run_id',selectedRun);
    const ws=new WebSocket((location.protocol==='https:'?'wss:':'ws:')+'//'+location.host+stream+'?'+query);
    socket=ws; const generation=epoch;
    connection('连接记录流…');
    ws.onmessage=event => {
      if (!active || generation!==epoch || socket!==ws) return;
      let batch;
      try {batch=JSON.parse(event.data);} catch {connection('记录流格式异常');return;}
      if (batch.run && metadata?.id!==batch.run.id) resetData();
      if (batch.run) metadata=batch.run;
      const fresh=(batch.samples || []).filter(row => row.seq>latestSeq);
      rows.push(...fresh); if (rows.length>2400) rows.splice(0,rows.length-2400);
      if (fresh.length) latestSeq=fresh.at(-1).seq;
      if (follow && !frozen) cursor=rows.length-1;
      renderState(batch.status);
      connection(batch.status.error?'记录源暂不可用':metadata?.state==='RECORDING'?'实时连接 · 自动保存':'已连接',!batch.status.error);
      $('empty').hidden=!!rows.length || Boolean(replay && reference);
      referenceStatus();drawPending=true;
    };
    ws.onclose=event => {
      if (!active || generation!==epoch || socket!==ws) return;
      connection(event.code===1008?'会话已过期，请重新登录':'连接中断 · 当前显示最后记录');
      if (event.code!==1008) reconnect=setTimeout(connect,1500);
    };
    ws.onerror=() => connection('记录流连接失败');
  }
  async function loadScene(generation) {
    if (scene || scenePromise) return;
    const signal=abort.signal;
    scenePromise=(async () => {
      try {
        const response=await fetch('/api/robot-model', {signal});
        if (!response.ok) throw Error('无法读取机械臂模型');
        const model=await response.json();
        if (!model.available) {text('scene-note',model.reason);return;}
        const {TraceScene}=await import('/assets/trace-scene.js');
        if (!active || signal.aborted) return;
        scene=new TraceScene($('world'),model);scene.activate(true);
        text('scene-note',model.notes.join(' '));
        applyReference();
        drawPending=true;
      } catch (error) {if (generation===epoch) text('scene-note','三维视图不可用：'+error.message);}
      finally {scenePromise=null;if(signal.aborted&&active&&!scene)void loadScene(epoch);}
    })();
    await scenePromise;
  }
  function referenceStatus() {
    if(!replay)return;
    $('reference-use').disabled=!playbackSelection?.supported || referenceLoading;
    $('reference-clear').disabled=!reference && !referenceLoading;
    $('reference-legend').hidden=!reference;
    $('empty').hidden=!!rows.length || !!reference;
    if(referenceLoading){text('reference-note','正在只读加载采集轨迹…');return;}
    if(referenceError){text('reference-note',referenceError);return;}
    if(!reference){text('reference-note','选择采集数据，或在上方选择本地 HDF5；只加载预览，不启动机器人。');return;}
    const source=reference.source;
    const different=metadata?.source_root && (metadata.source_root!==source.root || metadata.source_path!==source.path);
    text('reference-note',`${source.name} · ${reference.frames} 帧 · ${fmt(reference.duration_s,2)} s · 采集实测 state`+
      (reference.decimated?` · 概览保留 ${reference.displayed_frames} 帧（原始数据不变）`:' · 显示全部帧')+
      (reference.break_before?.some(Boolean)?' · 时间断点留空':'')+
      (different?' · 与当前回放不是同一文件，仅作空间对照':'')+
      ' · '+source.path);
  }
  function applyReference() {
    if(!replay || !scene)return;
    try {
      scene.setReference(reference);
      scene.reference.visible=$('reference-visible').checked;
      $('world').dataset.referenceId=reference?.source.id||'';
      $('world').dataset.referencePoints=String(reference?.displayed_frames||0);
      if(reference) {
        const legend=$('reference-legend');legend.replaceChildren();
        scene.model.instances.forEach((spec,i)=>{const span=document.createElement('span');span.className=i%2?'reference-right':'reference-left';span.textContent='采集轨迹 · '+spec.label;legend.append(span);});
        const note=document.createElement('small');note.textContent='圆点：起点 · 菱形：终点 · 实时目标与实测轨迹叠加显示';legend.append(note);
      }
    } catch(error) {reference=null;referenceError='三维参考加载失败：'+error.message;}
    referenceStatus();drawPending=true;
  }
  function clearReference() {
    referenceRevision++;referenceController?.abort();referenceController=null;
    reference=null;referenceChoice=null;referenceLoading=false;referenceError='';referencePinned=true;
    $('reference-select').value='';applyReference();referenceStatus();
  }
  async function loadReference(choice, pinned=true) {
    if(!replay||!choice)return;
    const revision=++referenceRevision;
    referenceController?.abort();const controller=new AbortController();referenceController=controller;
    referencePinned=pinned;referenceChoice={root:choice.root,path:choice.path};
    reference=null;referenceError='';referenceLoading=true;applyReference();referenceStatus();
    const timeout=setTimeout(()=>controller.abort(),30000);
    try {
      const response=await fetch('/api/replay/reference?'+new URLSearchParams(referenceChoice),{signal:controller.signal,cache:'no-store'});
      const data=await response.json();
      if(!response.ok)throw Error(typeof data.detail==='string'?data.detail:'读取采集轨迹失败');
      if(revision!==referenceRevision || controller.signal.aborted)return;
      reference=data;referenceLoading=false;applyReference();referenceStatus();
    } catch(error) {
      if(revision===referenceRevision){referenceLoading=false;referenceError=error.name==='AbortError'?'轨迹加载已取消或超时，请重新选择。':error.message;referenceStatus();}
    } finally {clearTimeout(timeout);if(referenceController===controller)referenceController=null;}
  }
  function setReferenceChoices(episodes) {
    if(!replay)return;
    referenceEpisodes=episodes.filter(row=>row.available).sort((a,b)=>b.created_at-a.created_at);
    const selected=$('reference-select').value;
    const placeholder=document.createElement('option');placeholder.value='';placeholder.textContent='选择已保存的采集 Episode…';
    $('reference-select').replaceChildren(placeholder,...referenceEpisodes.map(row=>{
      const option=document.createElement('option');option.value=row.id;
      option.textContent=`${row.dataset_name||'采集'} · ${new Date(row.created_at*1000).toLocaleString()} · ${row.path.split('/').pop()} · ${row.id.slice(0,8)}`;
      return option;
    }));
    $('reference-select').value=selected;
  }
  function setPlaybackSelection(choice) {
    if(!replay)return;
    playbackSelection=choice;referenceStatus();
    if(choice?.supported && !referencePinned && active) {
      const found=referenceEpisodes.find(row=>row.root===choice.root && row.path===choice.path);
      $('reference-select').value=found?.id||'';
      if(reference?.source.root!==choice.root || reference?.source.path!==choice.path)void loadReference(choice,false);
    }
  }
  function canvasSize(canvas) {
    const width=Math.max(100,canvas.clientWidth),height=Math.max(50,canvas.clientHeight),ratio=Math.min(devicePixelRatio||1,2);
    if(canvas.width!==Math.round(width*ratio)||canvas.height!==Math.round(height*ratio)) {canvas.width=Math.round(width*ratio);canvas.height=Math.round(height*ratio);}
    const ctx=canvas.getContext('2d');ctx.setTransform(ratio,0,0,ratio,0,0);ctx.clearRect(0,0,width,height);
    return {ctx,width,height};
  }
  function createPlots(names,units) {
    if(plots.map(p=>p.name).join('|')===names.join('|'))return;
    plots.length=0; $('plots').replaceChildren();
    names.forEach((name,index)=>{
      const card=document.createElement('div');card.className='trace-plot';
      const title=document.createElement('strong');title.textContent=name+' / '+(units[index]||'');
      const output=document.createElement('output');const canvas=document.createElement('canvas');
      canvas.setAttribute('aria-label',name+' 目标与反馈对比曲线');
      canvas.onpointermove=event=>pickByX(event,canvas);
      canvas.onclick=event=>pickByX(event,canvas,true);
      card.append(title,output,canvas);$('plots').append(card);plots.push({name,index,canvas,output});
    });
  }
  function pickByX(event,canvas,freeze=false) {
    const list=displayRows();if(!list.length)return;
    if(follow && !freeze)return;
    if(freeze){freezeDisplay();}
    const rect=canvas.getBoundingClientRect(),fraction=Math.max(0,Math.min(1,(event.clientX-rect.left-36)/(rect.width-46)));
    const t=list[0].t+fraction*(list.at(-1).t-list[0].t);
    cursor=list.reduce((best,row,i)=>Math.abs(row.t-t)<Math.abs(list[best].t-t)?i:best,0);
    exactRow=null;drawPending=true;
  }
  function freezeDisplay() {
    if(!frozen)frozen=rows.slice();follow=false;play=false;cursor=Math.max(0,cursor);
    $('follow').textContent='恢复实时';
  }
  function drawPlots(list,row,names,units) {
    createPlots(names,units);
    const start=list[0]?.t||0,end=list.at(-1)?.t||start+1,span=Math.max(.001,end-start);
    const policyVisible=$('policy').checked;
    for(const plot of plots) {
      const {ctx,width:w,height:h}=canvasSize(plot.canvas),i=plot.index,left=36,right=w-10,top=8,bottom=h-20;
      let min=Infinity,max=-Infinity;
      for(const item of list) for(const field of ['command_state','measured_state',...(policyVisible?['policy_state']:[])]) {
        const v=item[field]?.[i];if(Number.isFinite(v)){min=Math.min(min,v);max=Math.max(max,v);}
      }
      if(!Number.isFinite(min)){min=-1;max=1;}
      const pad=Math.max(.015,(max-min)*.12);min-=pad;max+=pad;
      const x=t=>left+(t-start)/span*(right-left),y=v=>bottom-(v-min)/(max-min)*(bottom-top);
      ctx.font='10px sans-serif';ctx.fillStyle=window.ClientAppearance?.chartLabel||'#8493a6';ctx.strokeStyle=window.ClientAppearance?.chartGrid||'#e7edf4';ctx.lineWidth=1;
      for(let n=0;n<3;n++) {const yy=top+n*(bottom-top)/2;ctx.beginPath();ctx.moveTo(left,yy);ctx.lineTo(right,yy);ctx.stroke();ctx.fillText((max-n*(max-min)/2).toFixed(2),0,yy+4);}
      for(const [field,color]of [['command_state',colors.command],['measured_state',colors.measured]]) {
        ctx.strokeStyle=color;ctx.lineWidth=1.5;ctx.beginPath();let prior=null;
        for(const item of list){const v=item[field]?.[i];if(v===null||!Number.isFinite(v)){prior=null;continue;}
          if(prior && item.t-prior.t<.6){ctx.lineTo(x(item.t),y(v));}else{ctx.moveTo(x(item.t),y(v));}prior=item;
        }ctx.stroke();
      }
      if(policyVisible){ctx.fillStyle=colors.policy;let prior=null;for(const item of list){const v=item.policy_state?.[i];if(item.prediction_id && item.prediction_id!==prior && Number.isFinite(v)){ctx.fillRect(x(item.t)-2,y(v)-2,4,4);prior=item.prediction_id;}}}
      if(row){ctx.strokeStyle='#6b7789';ctx.setLineDash([3,3]);ctx.beginPath();ctx.moveTo(x(row.t),top);ctx.lineTo(x(row.t),bottom);ctx.stroke();ctx.setLineDash([]);}
      ctx.fillStyle=window.ClientAppearance?.chartLabel||'#8493a6';ctx.fillText('0 s',left,h-3);ctx.fillText(fmt(span,1)+' s',Math.max(left,right-40),h-3);
      plot.output.textContent=`目标 ${fmt(row?.command_state?.[i])}   实测 ${fmt(row?.measured_state?.[i])}   Δ ${fmt(row?.error?.[i])}`;
    }
  }
  function drawHeatmap(list,row,names) {
    const canvas=$('heatmap');canvas.style.height=(names.length*21+26)+'px';
    const {ctx,width:w}=canvasSize(canvas),left=136,usable=Math.max(20,w-left-10),bins=Math.min(180,Math.max(1,list.length));
    ctx.font='10px sans-serif';ctx.textBaseline='middle';
    const start=list[0]?.t||0, span=Math.max(.001,(list.at(-1)?.t||start)-start);
    names.forEach((name,j)=>{
      ctx.fillStyle=window.ClientAppearance?.chartLabel||'#63758d';ctx.fillText(name,4,j*21+10);
      const values=Array(bins).fill(null);
      for(const item of list){const value=item.error?.[j];if(Number.isFinite(value)){const b=Math.min(bins-1,Math.floor((item.t-start)/span*bins));values[b]=Math.max(values[b]||0,Math.abs(value));}}
      const scale=Math.max(.001,...values.filter(Number.isFinite));
      values.forEach((v,b)=>{
        ctx.fillStyle=v===null?(window.ClientAppearance?.chartMissing||'#edf0f5'):`hsl(${215-205*Math.min(1,v/scale)} 75% ${94-44*Math.min(1,v/scale)}%)`;
        ctx.fillRect(left+b*usable/bins,j*21,Math.ceil(usable/bins),19);
      });
    });
    if(row&&list.length){const x=left+(row.t-start)/span*usable;ctx.strokeStyle=window.ClientAppearance?.chartCursor||'#253855';ctx.beginPath();ctx.moveTo(x,0);ctx.lineTo(x,names.length*21);ctx.stroke();}
    ctx.fillStyle=window.ClientAppearance?.chartLabel||'#7c8b9e';ctx.fillText('每行独立色阶：浅色 → 当前窗口内最大偏差；灰色为缺失反馈',left,names.length*21+15);
  }
  function render(now) {
    if(!active)return;
    animation=requestAnimationFrame(render);
    if(document.hidden)return;
    if(play && now-lastPlay>100) {
      lastPlay=now;cursor++;
      if(cursor>=displayRows().length-1){cursor=displayRows().length-1;play=false;$('play').textContent='播放记录';}
      exactRow=null;drawPending=true;
    }
    if(!drawPending || now-lastDraw<180)return;
    lastDraw=now;drawPending=false;
    const list=displayRows(), row=current();
    const names=metadata?.joint_names || config?.profile?.joint_names || [],units=metadata?.joint_units || config?.profile?.joint_units||[];
    $('slider').max=String(Math.max(0,list.length-1));$('slider').value=String(Math.max(0,cursor));$('slider').disabled=!list.length;
    text('position',row?`Step ${row.step} · 样本 ${row.seq} / ${frozen ? frozen.at(-1)?.seq : metadata?.count||rows.length} · ${fmt(row.t-(metadata.started_at||list[0].t),2)} s`:'等待记录');
    const errors=(row?.error||[]).filter(Number.isFinite),unit=new Set(units).size===1?units[0]:'';
    text('max-error',errors.length?fmt(Math.max(...errors.map(Math.abs)))+' '+unit:'—');
    text('mean-error',errors.length?fmt(errors.reduce((s,v)=>s+Math.abs(v),0)/errors.length)+' '+unit:'—');
    text('execution',replay ? ({aligning:'对齐',settling:'等待稳定',replaying:'轨迹播放',finishing:'收尾',idle:'已结束'}[row?.phase]||row?.phase||'—') : fmt(row?.execution_ms,1)+' ms');text('feedback',fmt(row?.feedback_age_ms,1)+' ms');
    text('policy-time',replay ? String((metadata?.source_dropped||0)+(state?.dropped||0))+' 条' : fmt(row?.policy_ms,0)+' ms');text('valid',errors.length+' / '+names.length);
    text('run-info',metadata?`${metadata.prompt||(replay?'回放记录':'推理记录')} · ${metadata.partial?'从中途接入':'完整开始边界'} · ${historical?'历史回放':'实时窗口，最近最多 2,400 步'}`:(replay?'点击现有“开始回放”后自动记录。这里的播放按钮仅查看记录，不控制机械臂。':'点击现有“开始推理”按钮后自动记录，无需额外操作。'));
    $('download').hidden=!metadata;$('download').href=metadata?`${base}/${metadata.id}/download`:'#';
    if(scene&&row){scene.show(row,list,names);if(now-lastPaths>1000){scene.pathsFor(list.filter((r, i) => i % Math.max(1, Math.ceil(list.length/500)) === 0 || i === list.length-1 || r.measured_state.includes(null) || list[i-1]?.measured_state.includes(null)),names);lastPaths=now;}}
    if(!row)scene?.scene.gap();
    drawPlots(list,row,names,units);drawHeatmap(list,row,names);
    $('values').replaceChildren(...names.map((name,i)=>{const tr=document.createElement('tr');for(const value of [name,units[i],fmt(row?.policy_state?.[i]),fmt(row?.command_state?.[i]),fmt(row?.measured_state?.[i]),fmt(row?.error?.[i])]){const td=document.createElement('td');td.textContent=value;tr.append(td);}return tr;}));
  }
  async function selectRun() {
    const selected=$('run').value;selectedRun=selected;historical=!!selected;
    if(socket){socket.onclose=null;socket.close();socket=null;}clearTimeout(reconnect);
    resetData(); const generation=++epoch;
    if(!selected){connect();return;}
    connection('载入历史记录…');
    try {
      const result=await api(`${base}/${encodeURIComponent(selected)}/overview`);
      if(generation!==epoch||!active)return;
      metadata=result.run;rows=result.samples;frozen=rows.slice();follow=false;cursor=0;
      text('follow','恢复实时');text('recording','历史记录 · '+metadata.count+' 步');
      connection(result.decimated?'历史概览 · 保留各时间段最大误差':'历史记录');$('empty').hidden=!!rows.length;drawPending=true;
    } catch(error){connection(error.message);}
  }
  async function exactSample() {
    const row=current();if(!row||!historical||!metadata)return;
    const revision=++exactRevision;
    try{const result=await api(`${base}/${metadata.id}/samples?after=${row.seq-1}&limit=1`);
      if(revision===exactRevision){exactRow=result.samples[0]||null;drawPending=true;}
    }catch(error){connection(error.message);}
  }
  function deactivate() {
    if(replay && referenceLoading){referenceRevision++;referenceController?.abort();referenceController=null;referenceLoading=false;referenceError="轨迹加载已取消，请重新选择。";}
    active=false;epoch++;clearTimeout(reconnect);cancelAnimationFrame(animation);abort?.abort();
    if(socket){socket.onclose=null;socket.close();socket=null;}scene?.activate(false);resize?.disconnect();resize=null;
  }
  function reset() {deactivate();scene?.dispose();scene=null;resetData();selectedRun='';historical=false;reference=null;referenceChoice=null;referencePinned=false;referenceEpisodes=[];playbackSelection=null;referenceError='';if(replay){$('world').dataset.referenceId='';$('world').dataset.referencePoints='0';setReferenceChoices([]);referenceStatus();}}
  function activate(apiFn,settings) {
    deactivate();active=true;api=apiFn;config=settings;abort=new AbortController();
    resize=new ResizeObserver(()=>{drawPending=true;scene?.scene.resize();});resize.observe($('panel'));
    scene?.activate(true);void loadScene(epoch);
    if(historical){void selectRun();}else connect();
    referenceStatus();animation=requestAnimationFrame(render);drawPending=true;
  }
  document.addEventListener('DOMContentLoaded',()=>{
    if(replay) {
      $('reference-select').onchange=()=>{const choice=referenceEpisodes.find(row=>row.id===$('reference-select').value);if(choice)void loadReference(choice);else clearReference();};
      $('reference-use').onclick=()=>{if(playbackSelection?.supported){$('reference-select').value='';void loadReference(playbackSelection);}};
      $('reference-clear').onclick=clearReference;
      $('reference-visible').onchange=()=>{if(scene)scene.reference.visible=$('reference-visible').checked;};
    }
    $('run').onchange=selectRun;
    $('follow').onclick=()=>{if(follow){freezeDisplay();text('follow','恢复实时');}else{if(historical)resetData();historical=false;selectedRun='';$('run').value='';frozen=null;follow=true;play=false;cursor=rows.length-1;exactRow=null;exactRevision++;text('follow','暂停画面');connect();}drawPending=true;};
    $('play').onclick=()=>{if(!displayRows().length)return;const next=!play;freezeDisplay();play=next;if(cursor>=displayRows().length-1)cursor=0;text('play',play?'暂停播放':'播放记录');drawPending=true;};
    $('slider').oninput=()=>{freezeDisplay();cursor=Number($('slider').value);exactRow=null;exactRevision++;drawPending=true;};
    $('slider').onchange=exactSample;
    $('policy').onchange=()=>{drawPending=true;};
    $('fit').onclick=()=>scene?.fit();
    $('heatmap').onclick=event=>{freezeDisplay();const list=displayRows();if(!list.length)return;const rect=$('heatmap').getBoundingClientRect();const fraction=Math.max(0,Math.min(1,(event.clientX-rect.left-136)/(rect.width-146)));const t=list[0].t+fraction*(list.at(-1).t-list[0].t);cursor=list.reduce((best,row,i)=>Math.abs(row.t-t)<Math.abs(list[best].t-t)?i:best,0);exactRow=null;drawPending=true;void exactSample();};
  });
  document.addEventListener('visibilitychange',()=>{
    if(!active)return;
    if(document.hidden){if(socket){socket.onclose=null;socket.close();socket=null;}clearTimeout(reconnect);scene?.activate(false);}
    else{scene?.activate(true);if(!historical)connect();drawPending=true;}
  });
  window.addEventListener('pagehide',reset);
  return {activate,deactivate,reset,setReferenceChoices,setPlaybackSelection,setBackend(value,rlt){backend=rlt?'enactive-rlt':value||'enactive';if(state)renderState(state);}};
}
window.InferenceTrace = createTracePanel();
window.ReplayTrace = createTracePanel({prefix:'replay-trace-',base:'/api/replay-traces',stream:'/api/replay-trace-stream',replay:true});
