"use strict";
window.ClientRollout = (() => {
  const $ = id => document.getElementById('rollout-' + id);
  const escape = value => String(value ?? '').replace(/[&<>"']/g, c => ({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]));
  const states = {PREPARING:'准备录制',RECORDING:'正在录制',STOPPING:'正在封存',SAVED:'已保存',DISCARDED:'已丢弃 · 不上传',FAILED:'录制失败',INTERRUPTED:'中断 · 数据保留',RECOVERY_REQUIRED:'需要恢复'};
  const modes = {policy:'模型执行',human:'人工接管',hold:'暂停',transition:'切换中',unknown:'来源未知'};
  const results = {unknown:'未标注',success:'成功',failed:'失败',aborted:'中止'};
  const activeStates = new Set(['PREPARING','RECORDING','STOPPING','RECOVERY_REQUIRED']);
  let api, active=false, version=0, timer, busy=false, snapshot=null, selected=null;
  let taskDirty=false, mutation=0, refreshError=false, desiredEnabled=null;
  const taskName = () => $('task-name').value.trim().replace(/\s+/g, ' ');
  const seconds = n => {n=Math.max(0,Math.floor(Number(n)||0));return `${String(Math.floor(n/60)).padStart(2,'0')}:${String(n%60).padStart(2,'0')}`;};
  function notify(text, error=false) {refreshError=false;for(const id of ['message','control-message']) {$(id).textContent=text;$(id).className='small '+(error?'rollout-error':'muted');}}
  function changed() {window.dispatchEvent(new Event('rollout-state-changed'));}
  function duration(row) {return row?.duration_s || 0;}
  function render() {
    const row=snapshot?.current;
    $('enabled').checked=desiredEnabled === null ? !!snapshot?.auto_record : desiredEnabled;
    $('enabled').disabled=busy||!snapshot?.enabled||!!row;
    $('end').disabled=busy||!row;
    $('end').hidden=!row||row.operation==='dagger';
    $('result').disabled=busy||!row;
    renderSetup();
    $('state').textContent=busy?'正在处理…':row?(states[row.state]||row.state):snapshot?.enabled?'录制待命':'尚未配置';
    $('state').className='badge'+(row?.state==='RECORDING'?' rollout-live':'');
    $('id').textContent=row?row.id.slice(0,12):'下一次开始推理时创建';
    $('duration').textContent=row?seconds(duration(row)):'00:00';
    $('frames').textContent=row?String(row.frames||0):'0';
    $('takeovers').textContent=row?String(row.takeovers||0):'0';
    $('path').textContent=row?.output?.data_path||row?.path||'整轮保存后自动转换为采集格式 HDF5，再自动上传。';
    const coverage=row?.action_coverage;
    $('coverage').textContent=!row?'模型、人工接管和暂停全程保留在同一个 Episode；HDF5 格式与采集工作台一致。':coverage==='executed_interpolation_endpoints'?'记录原始观测与模型执行日志；人工拖动保留实测状态。':coverage==='partial_rlt'?'记录原始观测；RLT 动作日志覆盖不完整，控制边界来自状态采样。':'记录原始观测；当前后端的完整动作日志尚未接入。';
    const short=document.getElementById('inf-rollout-short');
    if(short)short.textContent=row?`${row.operation==='dagger'?'DAgger':'Rollout'} · ${states[row.state]} · ${seconds(duration(row))}`:snapshot?.enabled&&snapshot.auto_record?'Rollout 已启用 · 开始推理时同步录制':'Rollout 未启用';
    const tabStatus = document.getElementById('inf-tabs-rollout');
    if(tabStatus)tabStatus.textContent=row?`● ${row.operation==='dagger'?'DAgger':'Rollout'} ${states[row.state]} · ${seconds(duration(row))}`:snapshot?.enabled&&snapshot.auto_record?'Rollout 同步录制已开启':'Rollout 未启用';
    if(row?.error||row?.recorder?.journal_error)notify(row.error||('执行日志不完整：'+row.recorder.journal_error),true);
    else if(snapshot?.error)notify(snapshot.error,true);
    const timeline=$('timeline');timeline.replaceChildren();
    for(const s of row?.segments||[]){const button=document.createElement('button');button.type='button';button.className='rollout-segment '+s.mode+(s.training_excluded&&s.mode==='human'?' excluded':'');button.textContent=modes[s.mode]||s.mode;button.style.flex=String(Math.max(.5,(s.ended_monotonic||row.started_monotonic+duration(row))-s.started_monotonic));button.title=`${button.textContent} · ${s.training_excluded?'不用于训练':'原始记录保留'}`;button.onclick=()=>{notify(`${button.textContent}，${seconds(s.started_monotonic-row.started_monotonic)} 起；${s.training_excluded?'已排除训练，原始数据保留。':'原始数据保留。'}${s.boundary_source==='sampled_status_not_exact_boundary'?'控制边界来自状态采样。':''}`)};timeline.append(button)}
    $('total').textContent=`${snapshot?.episodes?.length||0} 条 Rollout`;
    if (!document.activeElement?.matches('[data-result-id]')) $('list').innerHTML=(snapshot?.episodes||[]).map(e=>{
      const recording=activeStates.has(e.state), failed=e.conversion_state==='FAILED';
      const discarded=e.discard_requested||e.state==='DISCARDED';
      const conversion=discarded?'本轮已丢弃 · 不转换':e.publication_cancelled?'转换文件已删除':recording?'结束后自动转换':!e.complete?'原始记录不完整':({QUEUED:'等待转换',RUNNING:'正在转换 HDF5',DONE:'HDF5 已生成',FAILED:'转换失败'}[e.conversion_state]||'等待转换');
      const upload=discarded||e.publication_cancelled?'不上传':!e.complete?'不上传':({NONE:'等待转换',QUEUED:'等待上传',UPLOADING:'正在上传',RETRY:'上传失败 · 自动重试',ACKED:'已上传',CANCELLED:'已取消'}[e.upload_state]||'转换后自动上传');
      const progress=e.upload_state==='UPLOADING'&&e.total_bytes?` · ${Math.min(100,Math.floor(100*(Number(e.uploaded_bytes)||0)/e.total_bytes))}%`:'';
      const error=e.conversion_error||e.upload_error||e.error;
      const retry=!recording&&!discarded&&!e.publication_cancelled&&(failed||e.upload_state==='RETRY')?` <button type="button" class="secondary" data-retry="${escape(e.id)}" ${busy?'disabled':''}>${failed?'重试转换':'重试上传'}</button>`:'';
      return `<tr><td><strong>${escape(e.id.slice(0,12))}</strong><span class="sub">${escape(e.prompt)}</span>${e.operation==='dagger'?'<span class="sub rollout-kind">DAgger 整段</span>':''}<span class="sub">${escape(new Date(e.created_at*1000).toLocaleString())}</span></td><td>${seconds(e.duration_s)} / ${Number(e.frames)||0} 帧</td><td>${e.assisted?'人工辅助':'无接管'}<span class="sub">接管 ${Number(e.takeovers)||0} 次</span></td><td>${escape(conversion)}<span class="sub">${recording?'RAW 持续写入':e.complete?'RAW 已封存 · 全程保留':'RAW 已保留'}</span>${error?`<span class="sub rollout-error">${escape(String(error).trim().split('\n').at(-1).slice(0,220))}</span>`:''}</td><td>${escape(upload+progress)}${e.remote_path?`<span class="sub">H800 已确认接收</span>`:''}</td><td><select aria-label="Rollout 结果" data-result-id="${escape(e.id)}" ${recording||busy?'disabled':''}>${Object.entries(results).map(([value,label])=>`<option value="${value}" ${e.result===value?'selected':''}>${label}</option>`).join('')}</select></td><td><button type="button" class="secondary" data-detail="${escape(e.id)}">详情 / 路径</button>${e.hdf5_available?` <a class="secondary rollout-download" href="/api/inference/rollouts/${encodeURIComponent(e.id)}/hdf5">下载 HDF5</a>`:''}${recording?'':` <a class="secondary rollout-download" href="/api/inference/rollouts/${encodeURIComponent(e.id)}/download">原始包</a>`}${retry}</td></tr>`;
    }).join('')||'<tr><td colspan="7" class="empty">尚无整段记录。开始推理或 DAgger 采集后，整段数据将自动转换为 HDF5 并上传。</td></tr>';
    if(selected){const e=snapshot?.episodes?.find(x=>x.id===selected);if(e){$('detail').hidden=false;$('detail').textContent=`${e.id}\n类型：${e.operation==='dagger'?'DAgger 整段':'Rollout'}\nRAW：${e.path}\nHDF5：${e.published_path || "等待转换"}\nH800：${e.remote_path || "尚未上传"}\n模型：${e.checkpoint_path}\n后端：${e.backend} · 执行步长：${e.execution_horizon ?? '未提供'}\n${(e.segments||[]).map(s=>`${seconds(s.started_monotonic-e.started_monotonic)}  ${modes[s.mode]||s.mode}${s.training_excluded?' · 不用于训练':''}`).join('\n')}\n${e.error||''}`}}
    changed();
  }

  function renderSetup() {
    const row=snapshot?.current, output=row?.operation!=='dagger'&&row?.output||snapshot?.output;
    if(!taskDirty||row) $('task-name').value=output?.task_name||'';
    const ready=!!output&&taskName()===output.task_name;
    $('setup').hidden=!snapshot?.auto_record&&(!row||row.operation==='dagger');
    $('task-name').disabled=busy||!!row||!snapshot?.enabled;
    $('generate').disabled=busy||!!row||!snapshot?.enabled||!taskName();
    $('generate').textContent=busy?'处理中…':'自动生成';
    $('output-path').textContent=ready?output.data_path:taskName()?'请点击“自动生成”确认保存路径':'输入任务名称后点击“自动生成”';
    $('copy').disabled=!ready;
    $('output-help').textContent=row?'本轮保存目录已固定；暂停推理仍继续录制。':
      ready?'RAW 与 HDF5 保存到此目录；每轮使用独立的 Episode 编号。':'按北京时间生成日期，同一目录内的录制依次保存。';
  }

  function startParameters() {
    if(!snapshot||busy) throw new Error('Rollout 设置正在读取或保存，请稍后再开始推理。');
    if(refreshError) throw new Error('Rollout 状态连接中，恢复后可开始推理。');
    if(!snapshot.current&&(!snapshot.enabled||!snapshot.auto_record)) return {record_rollout:false};
    const output=snapshot.current?.output||snapshot.output;
    // Already-running legacy episodes keep their original naming when resumed.
    if(snapshot.current&&!snapshot.current.output) return {dataset_name:snapshot.current.dataset_name||null};
    if(!output||taskName()!==output.task_name) throw new Error('请在 Rollout 录制中输入任务名称并点击“自动生成”。');
    return {record_rollout:true,dataset_name:output.dataset_name,rollout_path:output.data_path};
  }

  $('task-name').oninput=()=>{taskDirty=true;renderSetup();};
  $('generate').onclick=async()=>{
    if(busy||snapshot?.current||!taskName())return;
    const name=taskName(), rev=version;
    busy=true;mutation++;render();
    try{
      const value=await api('/api/inference/rollouts/path','POST',{task_name:name});
      if(!active||rev!==version)return;
      mutation++;snapshot=value;taskDirty=false;
      notify('保存路径已生成，下次开始推理时使用。');
    }catch(error){if(active&&rev===version)notify('生成路径失败：'+error.message,true);}
    finally{busy=false;if(active&&rev===version)render();}
  };
  $('copy').onclick=async()=>{
    const output=snapshot?.current?.output||snapshot?.output;
    if(!output||taskName()!==output.task_name)return;
    try{
      if(navigator.clipboard&&window.isSecureContext)await navigator.clipboard.writeText(output.data_path);
      else{
        const previous=document.activeElement, text=document.createElement('textarea');
        text.value=output.data_path;text.className='rollout-copy-buffer';document.body.append(text);text.select();
        try{if(!document.execCommand('copy'))throw new Error('请选中路径手动复制');}
        finally{text.remove();previous?.focus();}
      }
      notify('保存路径已复制。');
    }catch(error){notify('复制失败：'+error.message,true);}
  };
  async function refresh(rev=version) {
    if(!active)return;
    const stamp=mutation;
    try {
      const value=await api('/api/inference/rollouts');
      if(!active||rev!==version||stamp!==mutation)return;
      snapshot=value;
      const draft=window.ClientUIUpdate?.takeDraft('rollout');
      if(draft && !snapshot.current){$('task-name').value=draft.taskName;taskDirty=true;}
      // Clear only a recovered polling error; action messages remain visible.
      if(refreshError)notify('');
      render();
    } catch(error) {
      if(active&&rev===version&&stamp===mutation) {
        notify('读取 Rollout 状态失败：'+error.message,true);
        refreshError=true;changed();
      }
    }
  }
  async function poll(rev){await refresh(rev);if(active&&rev===version)timer=setTimeout(()=>poll(rev),1000)}
  async function write(path,body,success){
    if(busy)return;
    const rev=version;
    busy=true;mutation++;
    if(path.endsWith('/settings'))desiredEnabled=body.enabled;
    render();
    try{
      await api(path,'POST',body);
      if(!active||rev!==version)return;
      mutation++;await refresh(rev);notify(success);
    }catch(error){if(active&&rev===version)notify(error.message,true);}
    finally{busy=false;desiredEnabled=null;if(active&&rev===version)render();}
  }

  function chooseResult(title = '结束本轮并保存') {
    return new Promise(resolve => {
      const dialog = document.createElement('dialog');
      dialog.className = 'rollout-result-dialog';
      dialog.setAttribute('aria-labelledby', 'rollout-result-title');
      dialog.innerHTML = `<form method="dialog">
        <h3 id="rollout-result-title">${escape(title)}</h3>
        <p class="small muted">请选择本轮结果。结果会写入转换后的数据；结束之后再改只更新本地记录。</p>
        <div class="rollout-result-actions">
          <button type="submit" value="success" class="primary"${$('result').value === 'success' ? ' autofocus' : ''}>成功</button>
          <button type="submit" value="failed" class="danger"${$('result').value === 'failed' ? ' autofocus' : ''}>失败</button>
          <button type="submit" value="aborted" class="secondary"${$('result').value === 'aborted' ? ' autofocus' : ''}>中止</button>
          <button type="submit" value="cancel" class="secondary"${$('result').value === 'unknown' ? ' autofocus' : ''}>取消</button>
        </div>
      </form>`;
      dialog.addEventListener('close', () => {
        const value = dialog.returnValue;
        dialog.remove();
        resolve(value === 'success' || value === 'failed' || value === 'aborted' ? value : null);
      });
      document.body.append(dialog);
      dialog.showModal();
    });
  }
  async function endActive(result) {
    if (busy) return false;
    const id = snapshot?.current?.id;
    if (!id) return true;
    const rev = version;
    busy = true; mutation++; render();
    try {
      await api(`/api/inference/rollouts/${id}/end`, 'POST', {result});
      if (!active || rev !== version) return false;
      mutation++;
      notify(`本轮已标记为“${results[result] || result}”，正在后台转换 HDF5，完成后自动上传。`);
      $('result').value = 'unknown';
      await refresh();
      return true;
    } catch (error) {
      if (active && rev === version) notify('结束本轮失败：' + error.message, true);
      return false;
    } finally {
      busy = false;
      if (active && rev === version) render();
    }
  }

  $('enabled').onchange=()=>write('/api/inference/rollouts/settings',{enabled:$('enabled').checked},'录制设置已保存，下次开始推理时生效。');
  $('end').onclick=async()=>{const id=snapshot?.current?.id;if(!id||busy)return;const result=await chooseResult();if(!result){notify('已取消结束本轮。');return;}if(snapshot?.current?.id!==id){notify('本轮已经结束或已切换。',true);return;}$('result').value=result;void endActive(result)};
  $('list').onchange=event=>{const id=event.target.dataset.resultId;if(id)void write(`/api/inference/rollouts/${id}/result`,{result:event.target.value},'任务结果已更新。')};
  $('list').onclick=event=>{const retry=event.target.closest('[data-retry]');if(retry){void write(`/api/inference/rollouts/${retry.dataset.retry}/retry`,{},'已重新加入转换或上传队列。');return;}const button=event.target.closest('[data-detail]');if(button){selected=button.dataset.detail;render()}};
  function deactivate(){active=false;version++;clearTimeout(timer);snapshot=null;selected=null;taskDirty=false;desiredEnabled=null;notify('');changed()}
  function activate(apiFn){deactivate();api=apiFn;active=true;void poll(version)}
  return {activate,deactivate,refresh,startParameters,startBlockedReason:()=>{try{startParameters();return '';}catch(error){return error.message;}},isRecording:()=>!!snapshot?.current,isBusy:()=>busy,chooseResult,endActive,getDraft:()=>({taskName:$('task-name').value})};
})();
