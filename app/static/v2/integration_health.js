(() => {
  const rows = document.getElementById('qdCheckRows');
  const all = document.getElementById('qdTestAll');
  const note = document.getElementById('qdCheckNote');
  const names = {jellyfin:'Jellyfin', sonarr:'Sonarr', radarr:'Radarr', seerr:'Seerr', guidance:'Does the Dog Die?'};
  const states = {ready:'Not tested', unset:'Not configured', incomplete:'Setup incomplete',
    online:'Reachable', failed:'Check failed', pending:'Checking…', error:'No result'};
  const entries = [];
  let loaded = false;
  function add(parent, tag, text) {
    const node = document.createElement(tag);
    node.textContent = text;
    parent.append(node);
    return node;
  }
  async function request(service) {
    if (service === 'guidance') {
      const start = performance.now();
      const result = await fetch('/api/admin/guidance-key', {
        method:'POST', headers:{'Content-Type':'application/json'}, body:JSON.stringify({action:'test'}),
        redirect:'error', cache:'no-store', signal:AbortSignal.timeout(16000)
      });
      if (!result.ok) throw Error();
      const {check} = await result.json();
      const hint = {accepted:'Key accepted', rejected:'Check the saved key', limited:'Rate limited'};
      return {state:check === 'accepted' ? 'online' : 'failed',
        hint:hint[check] || 'Service unavailable', ms:Math.round(performance.now()-start)};
    }
    const response = await fetch('/api/admin/integration-health', {
      method:'POST', headers:{'Content-Type':'application/json'}, body:JSON.stringify({service}),
      redirect:'error', cache:'no-store', signal:AbortSignal.timeout(16000)
    });
    if (!response.ok) throw Error();
    return response.json();
  }
  function show(entry, state, info='') {
    entry.state = state;
    entry.status.textContent = states[state];
    entry.status.dataset.state = state;
    entry.info.textContent = info;
    entry.button.disabled = ['pending','unset','incomplete'].includes(state);
    entry.button.textContent = state === 'failed' || state === 'error' ? 'Retry' : 'Test';
    all.disabled = entries.some(e => e.state === 'pending') || !entries.some(e => !e.button.disabled);
    const issues = entries.filter(e => ['failed','error','incomplete'].includes(e.state));
    note.textContent = entries.some(e => e.state === 'pending') ? 'Checking saved connections…' :
      issues.length ? 'Needs attention • '+issues.map(e => names[e.key]).join(', ') :
      entries.filter(e => e.state === 'online').length+' reachable · Results last until you reload.';
  }
  async function test(entry) {
    show(entry,'pending');
    try {
      const data = await request(entry.key);
      const detail = [data.calendar, data.version && 'v'+data.version, data.ms != null && data.ms+' ms',
        new Date().toLocaleTimeString(), data.hint].filter(Boolean).join(' · ');
      show(entry,data.state,detail);
    } catch {
      show(entry,'error','Could not complete the check. Retry or reload to sign in.');
    }
  }
  async function load() {
    if (loaded || document.getElementById('system').hidden) return;
    loaded = true;
    all.disabled = true;
    note.textContent = 'Reading saved settings…';
    try {
      const data = await request('summary');
      data.services.guidance = data.guidance || 'unset';
      for (const [key,name] of Object.entries(names)) {
        const row = add(rows,'div','');
        add(row,'strong',name);
        const detail = add(row,'div','');
        const status = add(detail,'span','');
        const info = add(detail,'div','');
        info.className = 'adminHint';
        const button = add(row,'button','Test');
        button.type = 'button';
        button.className = 'btn secondary';
        button.setAttribute('aria-label','Test '+name);
        const entry = {key, status, info, button};
        entries.push(entry);
        button.onclick = () => test(entry);
        show(entry,data.services[key]);
      }
      for (const [name,configured] of Object.entries(data.sources)) {
        add(document.getElementById('qdSources'),'div',name+' · '+(configured?'Configured':'Not configured'));
      }
      all.onclick = () => entries.filter(e => !e.button.disabled).forEach(test);
    } catch {
      note.textContent = 'Unable to read saved settings. Reload and try again.';
    }
  }
  new MutationObserver(load).observe(document.getElementById('system'),{attributes:true,attributeFilter:['hidden']});
  load();
})();

(() => {
  const panel = document.getElementById('system');
  const field = id => document.getElementById('qh'+id);
  const run = field('Run');
  const result = field('Result');
  let started;
  function bytes(n) {
    const units = ['B','KiB','MiB','GiB','TiB'];
    let i = 0;
    while (n >= 1024 && i < units.length-1) { n /= 1024; i++; }
    return Number(n.toFixed(1))+' '+units[i];
  }
  function tick() {
    if (started == null || panel.hidden || document.hidden) return;
    const s = Math.floor((performance.now()-started)/1000);
    field('Age').textContent = s < 60 ? s+'s' :
      (s >= 86400 ? Math.floor(s/86400)+'d ' : '')+Math.floor(s/3600)%24+'h '+Math.floor(s/60)%60+'m';
  }
  async function fetchHealth(action) {
    const response = await fetch('/api/admin/storage-health', {
      method:'POST', headers:{'Content-Type':'application/json'}, body:JSON.stringify({action}),
      redirect:'error', cache:'no-store', signal:AbortSignal.timeout(16000)
    });
    if (!response.ok) throw Error();
    const data = await response.json();
    if (!data.ok) throw Error();
    return data;
  }
  async function overview() {
    if (panel.hidden) return;
    try {
      const data = await fetchHealth('overview');
      started = performance.now()-data.uptime*1000;
      tick();
      field('Size').textContent = bytes(data.size);
      field('Disk').textContent = data.path+' · '+bytes(data.free)+' free on database volume';
    } catch {
      started = null;
      field('Age').textContent = field('Size').textContent = '—';
      field('Disk').textContent = 'Storage details unavailable. Reopen System health to retry.';
    }
  }
  run.onclick = async () => {
    run.disabled = true;
    delete result.dataset.ok;
    result.textContent = 'Checking…';
    try {
      const data = await fetchHealth('check');
      if (typeof data.clean !== 'boolean') throw Error();
      result.dataset.ok = String(data.clean);
      result.textContent = data.clean ? 'Healthy' : 'Issues found';
      run.textContent = 'Check again';
      overview();
    } catch {
      result.textContent = 'Check unavailable';
      run.textContent = 'Retry check';
    } finally {
      run.disabled = false;
    }
  };
  new MutationObserver(overview).observe(panel,{attributes:true,attributeFilter:['hidden']});
  setInterval(tick,1000);
  overview();
})();
