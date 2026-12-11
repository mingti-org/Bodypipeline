/* Durable training history. Polls only while the authenticated inference view is active. */
window.TrainingLossData = (() => {
  const modern = snapshot => snapshot?.schema === 'replay_chunks_critic_updates_v1';
  const finite = value => typeof value === 'number' && Number.isFinite(value);
  const definitions = {
    critic:{key:'sac/critic_loss',step:'critic',caption:'价值估计误差'},
    actor:{key:'actor/bc_loss',step:'actor',caption:'模仿参考动作的误差'},
    total:{key:'sac/actor_loss',step:'actor',caption:'完整优化目标 · wBC × BC − wQ × Q'},
    q:{key:'actor/weighted_q',step:'actor',caption:'−wQ × Q · 对总损失的贡献'},
  };
  function value(row, metric) {
    if (metric === 'total' && finite(row['actor/total_loss'])) return row['actor/total_loss'];
    if (metric === 'q') return finite(row['actor/weighted_q']) ? -row['actor/weighted_q']
      : finite(row['actor/q_weight']) && finite(row['actor/q1_mean'] ?? row['actor/q_pi']) ? -row['actor/q_weight'] * (row['actor/q1_mean'] ?? row['actor/q_pi']) : null;
    if (metric === 'total' && !finite(row['sac/actor_loss'])) return finite(row['actor/weighted_bc']) && finite(row['actor/weighted_q'])
      ? row['actor/weighted_bc'] - row['actor/weighted_q'] : null;
    return row[definitions[metric]?.key];
  }
  function series(snapshot, metric) {
    const rows = Array.isArray(snapshot?.rows) ? snapshot.rows : [];
    const run = snapshot?.latest_run || rows.at(-1)?.run;
    const definition = definitions[metric];
    if (!definition) return [];
    const result = [];
    let previous = -1;
    for (const row of rows) {
      if (row.run !== run) continue;
      const x = row[`train/${definition.step}_updates`] ?? (definition.step === 'critic' ? row['schedule/critic_updates'] ?? row['warmup/critic_updates'] : undefined);
      if (!Number.isInteger(x) || x < 0) continue;
      if (x < previous) result.length = 0;
      previous = x;
      const raw = value(row, metric);
      if (!finite(raw)) continue;
      const last = result.at(-1);
      const point = {x, raw};
      if (metric === 'q' || metric === 'total') {
        for (const [name,key] of Object.entries({q:'actor/q_pi',qWeight:'actor/q_weight',bcWeight:'actor/bc_weight',warmup:'actor/actor_warmup_loss_only'}))
          if (finite(row[key])) point[name] = row[key];
        if (finite(row['actor/q1_mean'])) point.q = row['actor/q1_mean'];
      }
      if (last?.x === x) result[result.length - 1] = point;
      else result.push(point);
    }
    return result;
  }
  function phases(snapshot, metric) {
    if (modern(snapshot)) {
      const rows = snapshot?.rows || [], run = snapshot?.latest_run || rows.at(-1)?.run;
      const milestones = [['warmup/replay_seeded', 'Replay 已启动'],
        ['warmup/actor_eligible', 'Actor 资格开放'], ['schedule/progress', '权重过渡完成']];
      const result = [], previous = new Map(); let lastStep = -1;
      for (const row of rows) {
        if (row.run !== run) continue;
        const critic = row['train/critic_updates'] ?? row['warmup/critic_updates'] ?? row['schedule/critic_updates'];
        const x = definitions[metric]?.step === 'critic' ? critic : row['train/actor_updates'];
        if (Number.isInteger(critic) && critic < lastStep) {result.length = 0; previous.clear();}
        if (Number.isInteger(critic)) lastStep = critic;
        for (const [key, label] of milestones) {
          const value = row[key];
          if (!finite(value)) continue;
          // A bounded tail beginning at 1 is not evidence of when the transition occurred.
          if (previous.has(key) && previous.get(key) < 1 && value >= 1 && Number.isInteger(x) && x >= 0)
            result.push({x, label});
          previous.set(key, value);
        }
      }
      return result;
    }
    const rows = snapshot?.rows || [], run = snapshot?.latest_run || rows.at(-1)?.run;
    let previous, lastStep = -1; const result = [];
    for (const row of rows) {
      if (row.run !== run) continue;
      const x = row[`train/${definitions[metric]?.step}_updates`], warmup = row['actor/actor_warmup_loss_only'];
      if (!Number.isInteger(x) || !finite(warmup)) continue;
      if (x < lastStep) {result.length = 0;previous = undefined;}
      if (previous !== undefined && warmup !== previous) result.push({x,label:warmup ? '恢复预热' : '结束预热'});
      previous = warmup; lastStep = x;
    }
    return result;
  }
  function smooth(data, strength, boundaries = []) {
    const alpha = 1 - strength / 10;
    let smoothValue;
    return data.map((point, i) => {
      const reset = !i || point.x > data[i-1].x + 1 || boundaries.some(p=>p.x > data[i-1].x && p.x <= point.x);
      const y = reset ? point.raw : alpha * point.raw + (1-alpha) * smoothValue;
      smoothValue = y; return {...point, y};
    });
  }
  return {finite, series, definitions, phases, smooth, modern};
})();

window.TrainingLossCharts = (() => {
  const $ = id => document.getElementById(id);
  const {finite, series, definitions, phases, smooth, modern} = window.TrainingLossData;
  const format = value => finite(value) ? value.toFixed(4) : '—';
  const selector = $('rlt-loss-job'), runSelector = $('rlt-loss-run');
  if (!selector) return {activate() {}, deactivate() {}, update() {}};
  const cards = [...document.querySelectorAll('[data-loss]')];
  let api, active = false, epoch = 0, request = 0, timer, currentJob = '', selectedJob = '', status;
  let snapshot = null, cursor = null, selectedRun = '', failure = '', jobsAt = 0, initializedSettings = false;
  let smoothing = false, strength = 6, detail = null, detailSource = null;
  const allCards = () => detail ? [...cards, detail] : cards;
  const points = new Map();
  const ready = () => active && !document.hidden && (!window.InferenceTabs || window.InferenceTabs.isSelected('control'));
  const job = () => selectedJob || currentJob;
  const note = value => { $('rlt-loss-note').textContent = value; $('rlt-loss-note').hidden = !value; };
  const svgNode = (name, attrs = {}, text) => {
    const node = document.createElementNS('http://www.w3.org/2000/svg', name);
    for (const [key, value] of Object.entries(attrs)) node.setAttribute(key, value);
    if (text !== undefined) node.textContent = text;
    return node;
  };
  const replaySchema = () => modern(snapshot) || (!snapshot && job() === currentJob && modern(status?.rlt_warmup));
  function threshold(metric) {
    if (replaySchema()) return null;
    if (!['critic','actor'].includes(metric)) return null;
    const key = metric === 'critic' ? 'critic_loss_threshold' : 'actor_bc_loss_threshold';
    const saved = snapshot?.thresholds?.[key];
    if (finite(saved)) return saved;
    const live = job() === currentJob ? status?.rlt_warmup?.[key] : null;
    return finite(live) ? live : null;
  }
  // Domains use data coordinates, so a live append or a resize cannot move a selected viewport.
  const zooms = new Map(), gestures = new Map(), frames = new Map();
  let clipSequence = 0;
  const clamp = (x, a, b) => Math.max(a, Math.min(b, x));
  const chartSnapshot = () => selectedRun && snapshot ? {...snapshot, latest_run:selectedRun} : snapshot;
  function zoomState(metric) {
    const chart = chartSnapshot(), rows = chart?.rows || [];
    const identity = `${job()}|${chart?.latest_run || rows.at(-1)?.run || ''}`;
    let state = zooms.get(metric);
    if (!state || state.identity !== identity) {
      state = {identity, domain:null, history:[]}; zooms.set(metric, state);
    }
    return state;
  }
  function cancelFrame(card) {
    if (frames.has(card)) window.cancelAnimationFrame(frames.get(card));
    frames.delete(card);
  }
  function zoomControls(card) {
    const state = zoomState(card.dataset.loss), plot = points.get(card);
    const zoomed = !!state.domain;
    if(!plot)renderNavigators(card,null);
    card.querySelector('[data-loss-zoom-out]').disabled = !zoomed;
    card.querySelector('[data-loss-zoom-reset]').disabled = !zoomed;
    card.querySelector('[data-loss-zoom-in]').disabled = !plot || plot.domain.x1 - plot.domain.x0 <= 1;
    card.querySelector('[data-loss-zoom-select]').disabled = !plot;
    const label = card.querySelector('[data-loss-zoom-state]');
    label.textContent = zoomed ? `${Math.ceil(state.domain.x0)}–${Math.floor(state.domain.x1)} 次更新` : '全图';
    label.title = zoomed ? '局部视图已固定；新数据继续接收。双击图表恢复全图。' : '拖框放大；双击恢复全图。触屏请先点框选。';
  }
  const panGestures = new Map();
  function navExtent(p) {
    return {x0:Math.min(p.full.x0,p.domain.x0),x1:Math.max(p.full.x1,p.domain.x1),
      y0:Math.min(p.full.y0,p.domain.y0),y1:Math.max(p.full.y1,p.domain.y1)};
  }
  function renderNavigators(card, domain) {
    const p=points.get(card);
    for(const axis of ['x','y']) {
      const rail=card.querySelector(`[data-loss-nav="${axis}"]`);if(!rail)continue;
      rail.hidden=!p || card!==detail;
      if(rail.hidden)continue;
      const full=panGestures.get(card)?.full || navExtent(p),lo=full[axis+'0'],hi=full[axis+'1'],span=hi-lo;
      const a=domain[axis+'0'],b=domain[axis+'1'];
      const thumb=rail.querySelector('[data-nav-window]');
      const position=axis==='x'?(a-lo)/span:(hi-b)/span;
      const size=(b-a)/span;
      // Keep both handles hittable even when the selected data range is extremely narrow.
      const pixels=axis==='x'?rail.clientWidth:rail.clientHeight;
      const visual=Math.min(1,Math.max(size,28/Math.max(28,pixels)));
      thumb.style[axis==='x'?'left':'top']=`${clamp(position+(size-visual)/2,0,1-visual)*100}%`;
      thumb.style[axis==='x'?'width':'height']=`${visual*100}%`;
      for(const part of ['pan','low','high']) {
        const control=rail.querySelector(`[data-nav-part="${part}"]`);
        control.setAttribute('aria-valuemin',String(lo));control.setAttribute('aria-valuemax',String(hi));
        control.setAttribute('aria-valuenow',String(part==='low'?a:part==='high'?b:(a+b)/2));
        control.setAttribute('aria-valuetext',`${a.toPrecision(5)} 至 ${b.toPrecision(5)}`);
      }
    }
  }
  function axisDomain(domain, full, axis, part, delta) {
    const result={...domain},lo=axis+'0',hi=axis+'1';
    const minSpan=axis==='x'?1:Math.max((full[hi]-full[lo])*1e-8,1e-14);
    if(part==='pan') {
      delta=clamp(delta,full[lo]-domain[lo],full[hi]-domain[hi]);
      result[lo]+=delta;result[hi]+=delta;
    } else if(part==='low') result[lo]=clamp(domain[lo]+delta,full[lo],domain[hi]-minSpan);
    else result[hi]=clamp(domain[hi]+delta,domain[lo]+minSpan,full[hi]);
    return result;
  }
  const sameDomain=(a,b)=>['x0','x1','y0','y1'].every(key=>a[key]===b[key]);
  function rememberView(card) {
    const state=zoomState(card.dataset.loss);
    state.history.push(state.domain && {...state.domain});
    if(state.history.length>40)state.history.shift();
  }
  function moveView(card, domain) {
    zoomState(card.dataset.loss).domain=domain;
    for(const view of allCards().filter(c=>c.dataset.loss===card.dataset.loss)) {
      cancelFrame(view);paintView(view,domain);zoomControls(view);
    }
  }
  function finishPan(card, revert=false) {
    const g=panGestures.get(card);if(!g)return;
    panGestures.delete(card);
    if(g.frame)window.cancelAnimationFrame(g.frame);
    if(g.moved) {
      if(revert) {const state=zoomState(card.dataset.loss);state.domain=state.history.pop() || null;}
      else moveView(card,g.next);
    }
    if(g.target.hasPointerCapture?.(g.id))g.target.releasePointerCapture(g.id);
    allCards().filter(c=>c.dataset.loss===card.dataset.loss).forEach(draw);
  }
  function bindNavigators(card) {
    for(const axis of ['x','y']) {
      const rail=card.querySelector(`[data-loss-nav="${axis}"]`);if(!rail)continue;
      const coordinate=e=>axis==='x'?e.clientX:e.clientY;
      const deltaFor=(pixels,g)=>(axis==='x'?1:-1)*pixels/g.length*(g.full[axis+'1']-g.full[axis+'0']);
      for(const part of ['pan','low','high']) {
        const control=rail.querySelector(`[data-nav-part="${part}"]`);
        control.addEventListener('pointerdown',event=>{
          const p=points.get(card);if(!p||event.button!==0||event.isPrimary===false)return;
          cancelGesture(card);finishPan(card);cancelFrame(card);
          const bounds=rail.getBoundingClientRect();
          panGestures.set(card,{id:event.pointerId,target:control,axis,part,start:coordinate(event),domain:{...p.domain},
            full:navExtent(p),length:axis==='x'?bounds.width:bounds.height,next:{...p.domain},moved:false});
          control.focus({preventScroll:true});control.setPointerCapture(event.pointerId);event.preventDefault();event.stopPropagation();
        });
        control.addEventListener('pointermove',event=>{
          const g=panGestures.get(card);if(!g||g.id!==event.pointerId)return;
          const distance=coordinate(event)-g.start;if(!g.moved&&Math.abs(distance)<2)return;
          g.next=axisDomain(g.domain,g.full,axis,part,deltaFor(distance,g));
          if(!g.moved&&sameDomain(g.next,g.domain))return;
          if(!g.moved){rememberView(card);g.moved=true;}
          if(!g.frame)g.frame=window.requestAnimationFrame(()=>{g.frame=null;if(panGestures.get(card)===g)moveView(card,g.next);});
        });
        control.addEventListener('pointerup',event=>{if(panGestures.get(card)?.id===event.pointerId)finishPan(card);});
        control.addEventListener('pointercancel',()=>finishPan(card,true));
        control.addEventListener('lostpointercapture',()=>finishPan(card));
        control.addEventListener('keydown',event=>{
          if(event.key==='Escape'&&panGestures.has(card)){event.preventDefault();event.stopPropagation();finishPan(card,true);return;}
          const p=points.get(card);if(!p)return;
          const direction={ArrowLeft:-1,ArrowDown:-1,ArrowRight:1,ArrowUp:1}[event.key];
          if(!direction)return;event.preventDefault();
          const d=p.domain,step=(d[axis+'1']-d[axis+'0'])*(event.shiftKey?.01:.1);
          const next=axisDomain(d,navExtent(p),axis,part,direction*step);
          if(!sameDomain(next,d)){rememberView(card);moveView(card,next);}
        });
      }
      rail.addEventListener('wheel',event=>{
        const p=points.get(card);if(!p||panGestures.has(card))return;
        const raw=axis==='x'?(event.deltaX||event.deltaY):event.deltaY;if(!raw)return;
        const d=p.domain,amount=clamp(raw/100,-1,1)*(d[axis+'1']-d[axis+'0'])*.15*(axis==='y'?-1:1);
        const next=axisDomain(d,navExtent(p),axis,'pan',amount);
        if(!sameDomain(next,d)){event.preventDefault();rememberView(card);moveView(card,next);}
      },{passive:false});
    }
  }

  function paintView(card, domain) {
    const p = points.get(card); if (!p) return;
    p.domain = domain;
    const {left,right,top,bottom,full} = p;
    p.sx = x => left + (x-domain.x0)/(domain.x1-domain.x0)*(right-left);
    p.sy = y => bottom - (y-domain.y0)/(domain.y1-domain.y0)*(bottom-top);
    const ax = (full.x1-full.x0)/(domain.x1-domain.x0), ay = (full.y1-full.y0)/(domain.y1-domain.y0);
    p.lines.setAttribute('transform', `matrix(${ax} 0 0 ${ay} ${p.sx(full.x0)-ax*left} ${p.sy(full.y1)-ay*top})`);
    p.axes.replaceChildren();
    for (let i=0;i<=3;i++) {
      const value=domain.y0+(domain.y1-domain.y0)*i/3, y=p.sy(value);
      const span=domain.y1-domain.y0;
      const digits=Math.min(8,Math.max(3,Math.ceil(-Math.log10(span))+1));
      const label=Math.abs(value)<0.001 && value!==0 ? value.toExponential(1) : value.toFixed(digits);
      p.axes.append(svgNode('line',{x1:left,x2:right,y1:y,y2:y,class:'loss-grid'}),
        svgNode('text',{x:left-8,y:y+4,'text-anchor':'end',class:'loss-axis'},label));
    }
    for (const x of [...new Set([Math.ceil(domain.x0),Math.round((domain.x0+domain.x1)/2),Math.floor(domain.x1)])])
      if (x>=domain.x0 && x<=domain.x1) p.axes.append(svgNode('text',{x:p.sx(x),y:p.height-10,'text-anchor':'middle',class:'loss-axis'},x));
    p.markers.replaceChildren();
    if (finite(p.target) && p.target>=domain.y0 && p.target<=domain.y1)
      p.markers.append(svgNode('line',{x1:left,x2:right,y1:p.sy(p.target),y2:p.sy(p.target),class:'loss-threshold'}));
    for (const boundary of p.boundaries) if (boundary.x>=domain.x0 && boundary.x<=domain.x1) {
      const x=p.sx(boundary.x);
      p.markers.append(svgNode('line',{x1:x,x2:x,y1:top,y2:bottom,class:'loss-phase'}),
        svgNode('text',{x:Math.max(left,Math.min(right-70,x+5)),y:top+12,class:'loss-axis'},boundary.label));
    }
    const last=p.data.at(-1), y=smoothing ? p.display.at(-1).y : last.raw;
    if (last.x>=domain.x0 && last.x<=domain.x1 && y>=domain.y0 && y<=domain.y1)
      p.markers.append(svgNode('circle',{cx:p.sx(last.x),cy:p.sy(y),r:3,class:'loss-dot'}));
    p.cursor.setAttribute('visibility','hidden');
    const bound = value => {
      let a=0,b=p.data.length;
      while(a<b){const m=(a+b)>>>1;if(p.data[m].x<value)a=m+1;else b=m;}
      return a;
    };
    const first=bound(domain.x0), after=bound(domain.x1), lastIndex=after<p.data.length&&p.data[after].x===domain.x1?after:after-1;
    const range=card.querySelector('input');range.min=first;range.max=Math.max(first,lastIndex);range.disabled=first>lastIndex;
    range.value=clamp(Number(range.value),first,Math.max(first,lastIndex));
    p.svg.setAttribute('data-view-domain', JSON.stringify(domain));
    renderNavigators(card,domain);
  }
  function animateView(card, target) {
    cancelFrame(card);
    const p=points.get(card); if (!p) return;
    const from={...p.domain};
    if (!window.requestAnimationFrame || window.matchMedia?.('(prefers-reduced-motion: reduce)').matches) {
      paintView(card,target); return;
    }
    let start;
    const tick = time => {
      if (points.get(card)!==p) return;
      start ??= time;
      const t=Math.min(1,(time-start)/220), eased=1-(1-t)**3;
      const next={}; for (const key of ['x0','x1','y0','y1']) next[key]=from[key]+(target[key]-from[key])*eased;
      paintView(card,t===1?target:next);
      if (t<1) frames.set(card,window.requestAnimationFrame(tick)); else frames.delete(card);
    };
    frames.set(card,window.requestAnimationFrame(tick));
  }
  function changeZoom(card, domain, action='in') {
    const state=zoomState(card.dataset.loss), p=points.get(card); if (!p) return;
    if (action==='reset') {state.domain=null;state.history=[];}
    else if (action==='out') state.domain=state.history.pop() || null;
    else {
      if (!domain || domain.x1-domain.x0<1 || !(domain.y1>domain.y0)) return;
      state.history.push(state.domain && {...state.domain});
      if (state.history.length>40) state.history.shift();
      state.domain=domain;
    }
    for (const view of allCards().filter(c=>c.dataset.loss===card.dataset.loss)) {
      const plot=points.get(view); if (!plot) continue;
      animateView(view,state.domain || plot.full); zoomControls(view);
    }
  }
  function cancelGesture(card) {
    const g=gestures.get(card); if (!g) return;
    gestures.delete(card); g.box.remove();
    if (g.svg.hasPointerCapture?.(g.id)) g.svg.releasePointerCapture(g.id);
  }
  function clearZooms() {
    for (const card of allCards()) {finishPan(card,true);cancelGesture(card);cancelFrame(card);}
    zooms.clear();
  }
  function pointerPosition(svg, event, p) {
    // SVG screen matrix accounts for its viewBox, CSS size and modal opening animation.
    const point=new DOMPoint(event.clientX,event.clientY).matrixTransform(svg.getScreenCTM().inverse());
    return {x:clamp(point.x,p.left,p.right),y:clamp(point.y,p.top,p.bottom)};
  }
  function bindZoom(card, svg) {
    const select=card.querySelector('[data-loss-zoom-select]');
    svg.setAttribute('tabindex','-1');
    bindNavigators(card);
    select.addEventListener('click', () => {
      const enabled=select.getAttribute('aria-pressed')!=='true';
      select.setAttribute('aria-pressed',String(enabled)); svg.style.touchAction=enabled?'none':'pan-y';
      if (!enabled) cancelGesture(card);
    });
    card.querySelector('[data-loss-zoom-in]').addEventListener('click', () => {
      const p=points.get(card); if (!p) return;
      const d=zoomState(card.dataset.loss).domain || p.domain, dx=(d.x1-d.x0)/4;
      const x0=d.x0+dx,x1=d.x1-dx;
      let low=Infinity,high=-Infinity;
      for(let i=0;i<p.data.length;i++)if(p.data[i].x>=x0&&p.data[i].x<=x1){
        low=Math.min(low,p.data[i].raw,smoothing?p.display[i].y:p.data[i].raw);
        high=Math.max(high,p.data[i].raw,smoothing?p.display[i].y:p.data[i].raw);
      }
      if(!finite(low))return;
      const pad=Math.max((high-low)*.1,Math.abs(high)*1e-9,1e-12);
      changeZoom(card,{x0,x1,y0:low-pad,y1:high+pad});
    });
    card.querySelector('[data-loss-zoom-out]').addEventListener('click',()=>changeZoom(card,null,'out'));
    card.querySelector('[data-loss-zoom-reset]').addEventListener('click',()=>changeZoom(card,null,'reset'));
    svg.addEventListener('dblclick',event=>{event.preventDefault();cancelGesture(card);changeZoom(card,null,'reset');});
    svg.addEventListener('pointerdown', event => {
      const p=points.get(card);
      if (!p || event.button!==0 || event.isPrimary===false || (event.pointerType==='touch' && select.getAttribute('aria-pressed')!=='true')) return;
      cancelGesture(card); cancelFrame(card);
      const at=pointerPosition(svg,event,p);
      const box=svgNode('rect',{x:at.x,y:at.y,width:0,height:0,class:'loss-selection'});
      svg.append(box); gestures.set(card,{id:event.pointerId,start:at,end:at,domain:{...p.domain},identity:zoomState(card.dataset.loss).identity,box,svg});
      svg.focus({preventScroll:true});
      svg.setPointerCapture(event.pointerId); event.preventDefault();
    });
    svg.addEventListener('pointerup',event=>{
      const g=gestures.get(card),p=points.get(card);if (!g || g.id!==event.pointerId || !p)return;
      const end=pointerPosition(svg,event,p), start=g.start, d=g.domain;
      const x0=Math.min(start.x,end.x),x1=Math.max(start.x,end.x),y0=Math.min(start.y,end.y),y1=Math.max(start.y,end.y);
      cancelGesture(card);
      if(event.pointerType==='touch'){select.setAttribute('aria-pressed','false');svg.style.touchAction='pan-y';}
      // Include data received while dragging before animating the chosen viewport.
      draw(card);
      if (g.identity!==zoomState(card.dataset.loss).identity) return;
      if (x1-x0<8 || y1-y0<8) {draw(card);return;}
      const dx=x=>(x-p.left)/(p.right-p.left)*(d.x1-d.x0)+d.x0;
      const dy=y=>(p.bottom-y)/(p.bottom-p.top)*(d.y1-d.y0)+d.y0;
      changeZoom(card,{x0:dx(x0),x1:dx(x1),y0:dy(y1),y1:dy(y0)});
    });
    const cancelled=()=>{if(gestures.has(card)){cancelGesture(card);draw(card);}};
    svg.addEventListener('pointercancel',cancelled);svg.addEventListener('lostpointercapture',cancelled);
    card.addEventListener('keydown',event=>{
      if(event.key==='Escape' && gestures.has(card)){event.preventDefault();event.stopPropagation();cancelled();}
    });
  }

  function draw(card) {
    if (gestures.has(card) || [...panGestures.keys()].some(c=>c.dataset.loss===card.dataset.loss)) return; // A polling tick must not replace a box being dragged.
    cancelFrame(card);
    const chart=chartSnapshot(), metric=card.dataset.loss, data=series(chart,metric);
    const svg=card.querySelector('.rlt-loss-plot svg'),target=threshold(metric),last=data.at(-1);
    const width=Math.max(220,card.querySelector('.rlt-loss-plot').clientWidth || 500),height=card===detail?340:210;
    const left=58,top=16,right=width-16,bottom=height-30;
    svg.setAttribute('viewBox',`0 0 ${width} ${height}`);svg.replaceChildren();
    card.querySelector('[data-loss-value]').textContent=format(last?.raw);
    card.querySelector('[data-loss-count]').textContent=last?`${last.x} 次更新`:'— 次更新';
    card.querySelector('[data-loss-target]').textContent=finite(target)?`阈值 ${format(target)}`:!replaySchema()&&['critic','actor'].includes(metric)?'阈值 —':(finite(last?.qWeight)?`wQ ${last.qWeight}`:'');
    const caption=card.querySelector('[data-loss-caption]');
    if(caption)caption.textContent=metric==='q'&&last?.warmup===1&&last.qWeight===0?'预热期间 Q 项未参与优化':definitions[metric].caption;
    const empty=card.querySelector('[data-loss-empty]');empty.hidden=!!data.length;
    empty.textContent=failure?'暂时无法读取曲线':job()?'该任务暂无 Loss 记录':'等待训练任务';
    const range=card.querySelector('input');range.disabled=!data.length;range.max=Math.max(0,data.length-1);range.value=range.max;
    card.querySelector('[data-loss-readout]').textContent='';points.set(card,null);
    if(!data.length){zoomControls(card);return;}
    const boundaries=phases(chart,metric),display=smoothing?smooth(data,strength,boundaries):data;
    let low=finite(target)?Math.min(0,target):0,high=finite(target)?target:-Infinity;
    for(const p of data){low=Math.min(low,p.raw);high=Math.max(high,p.raw);}
    high=Math.max(high,low+0.0001);
    const full={x0:data[0].x,x1:Math.max(data[0].x+1,last.x),y0:low,y1:high+(high-low)*.1};
    const state=zoomState(metric),domain=state.domain || full;
    const sx=x=>left+(x-full.x0)/(full.x1-full.x0)*(right-left);
    const sy=y=>bottom-(y-full.y0)/(full.y1-full.y0)*(bottom-top);
    const clipId=`loss-clip-${++clipSequence}`,defs=svgNode('defs'),clip=svgNode('clipPath',{id:clipId});
    clip.append(svgNode('rect',{x:left,y:top,width:right-left,height:bottom-top}));defs.append(clip);
    const axes=svgNode('g'),clipped=svgNode('g',{'clip-path':`url(#${clipId})`});
    const lines=svgNode('g'),markers=svgNode('g'),hover=svgNode('g',{class:'loss-hover',visibility:'hidden'});
    // Build paths once per data update; zoom frames only transform this group and redraw axes.
    const path=(rows,key)=>rows.map((p,i)=>`${i&&p.x<=rows[i-1].x+1?'L':'M'}${sx(p.x)},${sy(p[key])}`).join(' ');
    if(smoothing)lines.append(svgNode('path',{d:path(data,'raw'),class:'loss-line loss-raw','vector-effect':'non-scaling-stroke'}));
    lines.append(svgNode('path',{d:path(display,smoothing?'y':'raw'),class:'loss-line','vector-effect':'non-scaling-stroke'}));
    clipped.append(lines,markers,hover);svg.append(defs,axes,clipped);
    points.set(card,{data,svg,full,domain,left,right,width,height,top,bottom,cursor:hover,display,lines,axes,markers,boundaries,target});
    paintView(card,domain);zoomControls(card);
  }

  const precise = value => finite(value) ? (value !== 0 && Math.abs(value) < .0001 ? value.toExponential(4) : value.toFixed(6)) : '—';
  function inspect(card, index) {
    const plot = points.get(card);
    if (!plot) return;
    const p = plot.data[index];
    if (!p) return;
    if (p.x < plot.domain.x0 || p.x > plot.domain.x1) return;
    const x = plot.sx(p.x);
    plot.cursor.replaceChildren(svgNode('line', {x1:x,x2:x,y1:plot.top,y2:plot.bottom,class:'loss-crosshair'}));
    plot.cursor.append(svgNode('circle', {cx:x,cy:plot.sy(p.raw),r:4,class:'loss-dot'}));
    plot.cursor.setAttribute('visibility', 'visible');
    card.querySelector('input').value = index;
    card.querySelector('[data-loss-readout]').textContent = `第 ${p.x} 次更新 · 原值 ${precise(p.raw)}`
      + (smoothing ? ` · 平滑 ${precise(plot.display[index].y)}` : '')
      + (finite(p.q) ? ` · Q ${format(p.q)}` : '') + (finite(p.qWeight) ? ` · wQ ${p.qWeight}` : '')
      + (finite(p.bcWeight) ? ` · wBC ${p.bcWeight}` : '');
  }
  function bindCard(card) {
    const svg = card.querySelector('.rlt-loss-plot svg'), range = card.querySelector('input');
    bindZoom(card, svg);
    svg.addEventListener('pointermove', event => {
      const plot = points.get(card); if (!plot) return;
      const at = pointerPosition(svg,event,plot), x=at.x;
      const gesture=gestures.get(card);
      if (gesture) {
        if (gesture.id!==event.pointerId) return;
        gesture.end=at;
        for(const [key,value] of Object.entries({x:Math.min(at.x,gesture.start.x),y:Math.min(at.y,gesture.start.y),width:Math.abs(at.x-gesture.start.x),height:Math.abs(at.y-gesture.start.y)}))gesture.box.setAttribute(key,value);
        plot.cursor.setAttribute('visibility','hidden');return;
      }
      let left = 0, right = plot.data.length - 1;
      while (left < right) {
        const middle = Math.floor((left + right) / 2);
        if (plot.sx(plot.data[middle].x) < x) left = middle + 1;
        else right = middle;
      }
      if (left && Math.abs(plot.sx(plot.data[left - 1].x) - x) <= Math.abs(plot.sx(plot.data[left].x) - x)) left--;
      if (!range.disabled) inspect(card,clamp(left,Number(range.min),Number(range.max)));
    });
    svg.addEventListener('pointerleave', () => { points.get(card)?.cursor.setAttribute('visibility','hidden'); card.querySelector('[data-loss-readout]').textContent = ''; });
    range.addEventListener('input', () => inspect(card, Number(range.value)));
    range.addEventListener('focus', () => inspect(card, Number(range.value)));
    card.querySelector('[data-loss-expand]')?.addEventListener('click', () => openDetail(card));
  }
  cards.forEach(bindCard);
  function openDetail(card) {
    const dialog = $('rlt-loss-dialog');
    if (!dialog || detail) return;
    detailSource = card; detail = card.cloneNode(true);
    detail.querySelector('[data-loss-expand]').remove();
    $('rlt-loss-detail').replaceChildren(detail);
    $('rlt-detail-smooth').checked = smoothing;
    $('rlt-detail-strength').value = strength;
    $('rlt-detail-strength').hidden = !smoothing;
    bindCard(detail); dialog.showModal(); draw(detail);
    const rect = card.getBoundingClientRect(), target = detail.getBoundingClientRect();
    if (!window.matchMedia?.('(prefers-reduced-motion: reduce)').matches && detail.animate)
      detail.animate([{transform:`translate(${rect.left-target.left}px,${rect.top-target.top}px) scale(${rect.width/target.width},${rect.height/target.height})`,opacity:.5},{transform:'none',opacity:1}],{duration:260,easing:'cubic-bezier(.2,.7,.2,1)'});
  }
  $('rlt-loss-close')?.addEventListener('click', () => $('rlt-loss-dialog').close());
  $('rlt-loss-dialog')?.addEventListener('close', () => {
    finishPan(detail); cancelGesture(detail); cancelFrame(detail); points.delete(detail); detail = null; $('rlt-loss-detail').replaceChildren();
    detailSource?.querySelector('[data-loss-expand]')?.focus(); detailSource = null;
  });
  $('rlt-loss-smooth')?.addEventListener('change', () => {
    smoothing = $('rlt-loss-smooth').checked; $('rlt-loss-smooth-setting').hidden = !smoothing; allCards().forEach(draw);
  });
  $('rlt-loss-smooth-strength')?.addEventListener('input', () => {strength = Number($('rlt-loss-smooth-strength').value); allCards().forEach(draw);});
  $('rlt-detail-smooth')?.addEventListener('change', () => {
    smoothing = $('rlt-detail-smooth').checked;
    $('rlt-loss-smooth').checked = smoothing; $('rlt-loss-smooth-setting').hidden = !smoothing;
    $('rlt-detail-strength').hidden = !smoothing; allCards().forEach(draw);
  });
  $('rlt-detail-strength')?.addEventListener('input', () => {
    strength = Number($('rlt-detail-strength').value); $('rlt-loss-smooth-strength').value = strength; allCards().forEach(draw);
  });
  window.addEventListener('resize', () => {if (detail) draw(detail);});
  function render() {
    allCards().forEach(draw);
    const stamp = snapshot?.updated_at;
    $('rlt-loss-updated').textContent = failure ? '更新暂不可用' : finite(stamp)
      ? `最近更新 ${new Date(stamp * 1000).toLocaleString('zh-CN', {month:'2-digit',day:'2-digit',hour:'2-digit',minute:'2-digit',second:'2-digit',hour12:false})}`
      : '等待训练更新';
    const rows = snapshot?.rows || [], run = selectedRun || snapshot?.latest_run || rows.at(-1)?.run;
    const last = rows.findLast(row => row.run === run && finite(row['warmup/consecutive_joint_updates']));
    const count = last?.['warmup/consecutive_joint_updates'];
    const target = snapshot?.thresholds?.consecutive_joint_updates;
    const legend = $('rlt-loss-threshold-legend');
    if (legend) legend.hidden = replaySchema();
    $('rlt-loss-streak').textContent = !replaySchema() && finite(count) && finite(target) ? `连续达标 ${count} / ${target}` : '';
    note(failure || (snapshot?.truncated ? `显示最近 ${snapshot.row_limit} 条训练记录；完整日志保留在服务器。` : ''));
  }
  async function loadJobs(rev) {
    if (Date.now() - jobsAt < 15000) return;
    jobsAt = Date.now();
    try {
      const response = await api('/api/training/jobs?summary=true');
      if (!active || rev !== epoch) return;
      const options = [new Option('跟随当前训练', '')];
      for (const item of response.jobs || []) {
        const date = new Date(item.created_at * 1000).toLocaleString('zh-CN', {month:'2-digit',day:'2-digit',hour:'2-digit',minute:'2-digit',hour12:false});
        options.push(new Option(`${date} · ${item.instruction || item.profile || '训练任务'} · ${item.id.slice(0,6)}`, item.id));
      }
      if (selectedJob && !options.some(o => o.value === selectedJob)) options.push(new Option('已选择的历史训练', selectedJob));
      selector.replaceChildren(...options); selector.value = selectedJob;
    } catch { /* Current history can remain usable if job discovery is unavailable. */ }
  }
  function renderRuns() {
    if (!runSelector) return;
    const runs = snapshot?.runs || [];
    if (!runs.includes(selectedRun)) selectedRun = '';
    runSelector.hidden = runs.length < 2;
    runSelector.replaceChildren(new Option('最新运行', ''),
      ...runs.map(run => new Option(run.replace('runs/', ''), run)));
    runSelector.value = selectedRun;
  }

  async function poll() {
    clearTimeout(timer);
    if (!ready()) { if (active) timer = setTimeout(poll, 2000); return; }
    const rev = epoch, token = ++request, identity = job();
    void loadJobs(rev);
    try {
      if (identity) {
        const path = '/api/training/jobs/' + encodeURIComponent(identity) + '/metrics?history=true';
        let nextCursor = cursor, response, replace = !cursor;
        const incoming = [];
        if (!snapshot) note('正在读取完整训练历史…');
        do {
          const query = nextCursor ? '&cursor=' + encodeURIComponent(nextCursor) : '';
          response = await api(path + query);
          if (!active || rev !== epoch || token !== request || identity !== job()) return;
          if (response.reset) { replace = true; incoming.length = 0; }
          for (const row of response.rows || []) incoming.push(row);
          const previous = nextCursor;
          nextCursor = response.next_cursor || null;
          if (response.has_more && nextCursor === previous)
            throw new Error('训练日志正在更新');
        } while (response.has_more);
        const legacyUnchanged = !nextCursor && snapshot && !failure
          && snapshot.updated_at === response.updated_at && snapshot.latest_run === response.latest_run;
        if (!legacyUnchanged && (replace || incoming.length || failure || snapshot?.updated_at !== response.updated_at)) {
          const changedRuns = snapshot?.latest_run !== response.latest_run;
          snapshot = {...response, rows: replace ? incoming : snapshot.rows.concat(incoming)};
          failure = '';
          if (replace || changedRuns) renderRuns();
          render();
        }
        cursor = nextCursor;
      } else if (snapshot || failure) {
        snapshot = null; cursor = null; failure = ''; renderRuns(); render();
      }
    } catch (error) {
      if (!active || rev !== epoch || token !== request || identity !== job()) return;
      failure = `曲线更新失败：${error.message || '连接暂时中断'}。${snapshot ? '保留上次数据，正在重试。' : '正在重试。'}`;
      render();
    } finally { if (active && rev === epoch && token === request) timer = setTimeout(poll, 2000); }
  }
  function resetHistory() { clearZooms(); ++request; snapshot = null; cursor = null; selectedRun = ''; failure = ''; renderRuns(); render(); void poll(); }
  runSelector?.addEventListener('change', () => { selectedRun = runSelector.value; clearZooms(); render(); });
  selector.addEventListener('change', () => { selectedJob = selector.value; resetHistory(); });
  selector.addEventListener('focus', () => { if (active) void loadJobs(epoch); });
  function update(row) {
    status = row;
    const next = row?.rlt_job_id || row?.rlt_warmup?.job_id || '';
    if (next !== currentJob) { currentJob = next; if (!selectedJob) resetHistory(); }
    const settings = $('inf-settings');
    const checkpoint = row?.checkpoint_path || $('inf-checkpoint')?.value || '';
    const prompt = $('inf-prompt')?.value?.trim();
    $('inf-settings-summary').textContent = checkpoint
      ? `${checkpoint.split(/[\\/]/).filter(Boolean).at(-1)} · ${row?.execution_horizon || '—'} 步 · ${row?.inference_rtc?.training_enabled ? 'Training RTC' : row?.inference_rtc?.enabled ? 'Inference RTC' : 'RTC 关闭'}`
      : '选择模型并填写任务指令';
    if (!initializedSettings && row?.connected !== undefined) {
      const horizon = Number($('inf-execution-horizon')?.value);
      settings.open = !($('inf-checkpoint')?.value?.trim() && prompt && Number.isInteger(horizon) && horizon > 0);
      initializedSettings = true;
    }
  }
  function deactivate() {
    clearZooms();
    if ($('rlt-loss-dialog')?.open) $('rlt-loss-dialog').close();
    active = false; ++epoch; ++request; clearTimeout(timer);
    currentJob = ''; selectedJob = ''; status = null; snapshot = null; cursor = null; selectedRun = ''; failure = ''; jobsAt = 0; initializedSettings = false;
    selector.replaceChildren(new Option('跟随当前训练','')); renderRuns(); render();
  }
  function activate(apiFn) { deactivate(); api = apiFn; active = true; void poll(); }
  document.addEventListener('visibilitychange', () => { if (ready()) { cards.forEach(draw); void poll(); } });
  window.addEventListener('inference-panel-changed', () => { if (ready()) { cards.forEach(draw); void poll(); } });
  if (window.ResizeObserver) {
    const widths = new WeakMap();
    const observer = new ResizeObserver(entries => {
      for (const entry of entries) {
        const width = entry.contentRect.width;
        if (widths.get(entry.target) !== width) { widths.set(entry.target, width); if (active) draw(entry.target); }
      }
    });
    cards.forEach(card => observer.observe(card));
  }
  return {activate, deactivate, update};
})();
