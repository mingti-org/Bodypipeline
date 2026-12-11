"use strict";
window.RobotControls = (() => {
  const $ = name => document.getElementById('robot-' + name);
  const modes = {capture:'采集模式',replay:'数据回放模式',inference:'推理模式'};
  const phases = {checking:'检查设备状态',starting_sync:'正在启动 Cobot 同步',waiting_sync:'等待同步服务确认',recovering_executor:'恢复执行服务并确认停止',quiescing:'确认执行已暂停',enabling:'恢复设备与机械臂',
    switching_for_prepare:'交接预备控制权',preparing:'机械臂预备中',restoring_mode:'恢复原运行模式',
    restoring_capture_wait:'恢复采集等待',resetting:'正在提交复位',done:'操作已完成'};
  let api, callback, active=false, version=0, timer, busy=false, state=null, stale=true, resize, lastMessageId=null, mutation=0, refreshFailed=false;
  function message(text,error=false){$('message').textContent=text;$('message').classList.toggle('is-error',error);}
  function changed(){window.dispatchEvent(new Event('robot-controls-changed'));}
  function render(){
    const operation=state?.operation;
    const locked=busy||!!operation||stale;
    const sync=$('sync'), syncSpec=state?.actions?.sync;
    sync.hidden=state?.sync_supported===false;
    sync.disabled=locked||!syncSpec?.enabled;
    sync.title=syncSpec?.reason||'启动 Cobot 同步服务并恢复控制模式。';
    sync.textContent=syncSpec?.enabled?'启动同步':'同步已连接';
    for(const action of ['enable','prepare','reset']){
      const button=$(action),spec=state?.actions?.[action];
      if(action==='prepare')button.hidden=state?.prepare_supported===false;
      button.disabled=locked||!spec?.enabled;
      button.title=spec?.reason||({enable:'启动或恢复设备，不起臂，不新建采集。',prepare:'进入同一准备位，完成后恢复原模式。',reset:'回到已保存的合拢参考，结束连续采集。'}[action]);
    }
    const mode=state?.mode;
    $('mode-state').textContent=mode?.switching?'正在切换模式…':'当前：'+(mode?.phase_label||modes[mode?.mode]||'等待连接');
    $('status').textContent=stale?'状态未连接':operation?(phases[operation.phase]||'机械臂操作中'):mode?.error?'同步服务未连接':state?.arm_state==='prepared'?'已在预备位':state?.feedback_ready?'反馈在线':state?.actions?.enable?.enabled?'设备未就绪 · 可使能恢复':'等待关节反馈';
    $('status').className='badge'+(operation||!state?.feedback_ready||mode?.error?' warn':'');
    const supported=mode?.supported_modes||[];
    $('mode-group').hidden=supported.length<2;
    for(const [name,label] of Object.entries(modes)){
      const button=$('mode-'+name);
      const selected=mode?.mode===name&&!mode?.transition_required&&!mode?.switching;
      button.hidden=!supported.includes(name);
      button.disabled=locked||!state?.mode_switch_enabled||!!mode?.switching||selected;
      button.classList.toggle('primary',selected);
      button.classList.toggle('secondary',!selected);
      button.setAttribute?.('aria-pressed',String(selected));
      button.title=mode?.error||mode?.switch_blocked_reason||(selected?'当前模式':'切换到'+label);
    }
    if(operation)message(phases[operation.phase]||'正在执行机械臂操作…');
    else if(busy)$('status').textContent='机械臂操作中';
    else if(!busy && state?.last_operation?.id && state.last_operation.id!==lastMessageId){
      lastMessageId=state.last_operation.id;
      const last=state.last_operation;
      if(last.state==='FAILED'||last.state==='INTERRUPTED')message(last.error||'上次操作未确认完成，请检查设备状态。',true);
      else if(state?.feedback_ready && last.result?.message)message(last.result.message);
    }
    if(!operation && !busy && !stale && mode?.error)
      message('Cobot 同步服务未连接。点击「启动同步」恢复控制模式。',true);
    else if(!operation && !busy && !stale && mode?.switch_blocked_reason && !state?.feedback_ready)
      message(mode.switch_blocked_reason);
    else if(!operation && !busy && !stale && !state?.feedback_ready && !['FAILED','INTERRUPTED'].includes(state?.last_operation?.state))
      message(state?.actions?.enable?.enabled
        ? state.enable_recovery ? '执行服务离线。点击机械臂使能，先恢复控制连接并确认停止，再恢复设备。' : '设备观测尚未就绪，可点击机械臂使能恢复 CAN、相机和双臂反馈。'
        : state?.actions?.enable?.reason || '等待设备状态更新。');
    changed();
  }
  async function refresh(rev=version){
    const stamp=mutation;
    try{
      const row=await api('/api/arm/status');if(!active||rev!==version||stamp!==mutation)return;
      state=row;stale=false;if(refreshFailed){refreshFailed=false;message('');}render();
      window.dispatchEvent(new CustomEvent('control-mode-changed',{detail:row.mode}));
    }catch(error){if(active&&rev===version&&stamp===mutation){refreshFailed=true;stale=true;render();message('读取机械臂状态失败：'+error.message,true);}}
  }
  async function poll(rev){await refresh(rev);if(active&&rev===version)timer=setTimeout(()=>poll(rev),1000);}
  function requestId(){return Array.from(crypto.getRandomValues(new Uint8Array(16)),x=>x.toString(16).padStart(2,'0')).join('');}
  async function run(action){
    if(busy||stale||state?.operation||!state?.actions?.[action]?.enabled)return;
    const body={request_id:requestId(),expected_mode:state.mode.mode,expected_backend:state.backend};
    const rev=version;mutation++;
    busy=true;render();message(action==='prepare'?'正在进入预备位…':action==='reset'?'正在复位，连续采集将结束…':'正在恢复机械臂与观测设备…');
    try{const result=await api('/api/arm/'+action,'POST',body);if(!active||rev!==version)return;mutation++;message(result.message||'机械臂操作已确认。');await callback?.(result);}
    catch(error){if(active&&rev===version)message(error.message,true);}
    finally{busy=false;mutation++;if(active&&rev===version){await refresh(rev);render();}}
  }
  for(const action of ['enable','prepare','reset'])$(action).onclick=()=>run(action);
  async function runSync(){
    if(busy||stale||state?.operation||!state?.actions?.sync?.enabled)return;
    const rev=version;mutation++;
    busy=true;render();message('正在启动 Cobot 同步服务…');
    try{
      const result=await api('/api/arm/sync','POST',{});
      if(!active||rev!==version)return;
      mutation++;
      if(result.mode)state={...state,mode:result.mode};
      message(result.message||'Cobot 同步服务已启动。');
      window.dispatchEvent(new CustomEvent('control-mode-changed',{detail:result.mode}));
      await callback?.(result);
    }catch(error){if(active&&rev===version)message(error.message,true);}
    finally{busy=false;mutation++;if(active&&rev===version){await refresh(rev);render();}}
  }
  $('sync').onclick=runSync;
  async function switchMode(mode){
    if($('mode-'+mode).disabled)return;
    const rev=version;mutation++;
    busy=true;render();message('正在切换到'+modes[mode]+'，等待控制交接完成…');
    try{
      const result=await api('/api/control-mode','POST',{mode});
      if(!active||rev!==version)return;
      mutation++;
      state={...state,mode:result};
      message(result.message||'模式已切换。');
      window.dispatchEvent(new CustomEvent('control-mode-changed',{detail:result}));
      await callback?.(result);
    }catch(error){if(active&&rev===version)message(error.message,true);}
    finally{busy=false;mutation++;if(active&&rev===version){await refresh(rev);render();}}
  }
  for(const mode of Object.keys(modes))$('mode-'+mode).onclick=()=>switchMode(mode);
  function deactivate(){active=false;version++;clearTimeout(timer);resize?.disconnect();state=null;stale=true;$('controls').hidden=true;changed();}
  function activate(apiFn,onChanged){
    deactivate();api=apiFn;callback=onChanged;active=true;$('controls').hidden=false;
    resize=new ResizeObserver(()=>document.documentElement.style.setProperty('--robot-controls-height',$('controls').getBoundingClientRect().height+'px'));
    resize.observe($('controls'));render();void poll(version);
  }
  return {activate,deactivate,refresh,isBusy:()=>busy||!!state?.operation};
})();
