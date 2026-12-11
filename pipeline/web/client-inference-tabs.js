"use strict";
window.InferenceTabs = (() => {
  const names = ['control', 'dagger', 'rollout', 'trace'];
  let selected = 'control', active = false, api, config;
  function select(name, focus = false) {
    if (!names.includes(name)) name = 'control';
    const wasTrace = active && selected === 'trace';
    selected = name;
    try { sessionStorage.setItem('bodypipeline-inference-tab', name); } catch {}
    for (const value of names) {
      const button = document.getElementById('inf-tab-' + value);
      const panel = document.getElementById('inf-pane-' + value);
      button.setAttribute('aria-selected', String(value === name));
      button.tabIndex = value === name ? 0 : -1;
      panel.hidden = value !== name;
    }
    if (active && name === 'trace' && !wasTrace) window.InferenceTrace?.activate(api, config);
    if (wasTrace && name !== 'trace') window.InferenceTrace?.deactivate();
    if (focus) document.getElementById('inf-tab-' + name).focus();
    window.dispatchEvent(new CustomEvent('inference-panel-changed', {detail: {name}}));
  }
  for (const name of names) {
    const button = document.getElementById('inf-tab-' + name);
    button.onclick = () => select(name);
    button.onkeydown = event => {
      let next = names.indexOf(selected);
      if (event.key === 'ArrowRight') next = (next + 1) % names.length;
      else if (event.key === 'ArrowLeft') next = (next + names.length - 1) % names.length;
      else if (event.key === 'Home') next = 0;
      else if (event.key === 'End') next = names.length - 1;
      else return;
      event.preventDefault(); select(names[next], true);
    };
  }
  function deactivate() {if (active && selected === 'trace') window.InferenceTrace?.deactivate(); active = false;}
  function activate(apiFn, settings) {
    deactivate(); api = apiFn; config = settings;
    let saved = 'control';
    try { saved = sessionStorage.getItem('bodypipeline-inference-tab') || saved; } catch {}
    select(saved); active = true;
    if (selected === 'trace') window.InferenceTrace?.activate(api, config);
  }
  return {activate, deactivate, select, isSelected: name => selected === name};
})();
