(() => {
  const el = name => document.getElementById('qb'+name);
  const panel = document.getElementById('backups');
  const system = document.getElementById('system');
  const fields = ['At','Zone','Keep','Enabled'];
  const stamp = seconds => new Date(seconds*1000).toLocaleString();
  let busy = false, dirty = false, ready = false;
  for (const field of fields) {
    el(field).oninput = () => {
      dirty = true;
      el('Saved').textContent = ' Unsaved changes';
    };
  }
  window.addEventListener('beforeunload', e => {
    if (dirty) { e.preventDefault(); e.returnValue = ''; }
  });
  async function update(action='status') {
    if (busy) return;
    const body = {action};
    if (action === 'save') {
      for (const key of fields) if (!el(key).reportValidity()) return;
      body.config = {enabled:el('Enabled').checked, at:el('At').value,
        zone:el('Zone').value.trim(), keep:Number(el('Keep').value)};
    }
    busy = true;
    const controls = [...fields,'Now','Save','Refresh'];
    for (const key of controls) el(key).disabled = true;
    el('Message').textContent = action === 'manual' ? 'Creating and verifying snapshot…' : '';
    try {
      const response = await fetch('/api/admin/backups', {method:'POST', redirect:'error',
        headers:{'Content-Type':'application/json'},body:JSON.stringify(body),signal:AbortSignal.timeout(90000)});
      if (!response.ok) throw Error(String(response.status));
      const data = await response.json();
      if (action === 'save') {
        dirty = false;
        el('Saved').textContent = ' Schedule saved';
      }
      if (!dirty) {
        el('Enabled').checked = data.config.enabled;
        el('At').value = data.config.at;
        el('Zone').value = data.config.zone;
        el('Keep').value = data.config.keep;
      }
      ready = true;
      const latest = data.history.length ? 'Last backup · '+stamp(data.history[0].timestamp) : 'No backups available';
      el('Latest').textContent = latest;
      el('Health').textContent = (data.failed || data.missing ? 'Check backups · ' : '')+latest;
      el('Path').textContent = data.directory+' · '+data.history.length+' saved · Daily schedule '+(data.config.enabled?'on':'off');
      el('Message').textContent = [action==='manual'?'Backup verified.':'',
        data.failed?'Backup or retention failed at '+stamp(data.failed)+'. Check disk space and permissions.':'',
        data.missing?data.missing+' recorded copies missing. Check the backup mount.':''].filter(Boolean).join(' ');
      el('History').replaceChildren();
      for (const file of data.history) {
        const row = document.createElement('details');
        const title = document.createElement('summary');
        title.textContent = [stamp(file.timestamp),file.name.startsWith('qd-daily-')?'Scheduled':'Manual',
          Math.ceil(file.size/1024)+' KiB'].join(' · ');
        row.append(title,document.createTextNode(file.name));
        el('History').append(row);
      }
    } catch (err) {
      el('Message').textContent = err.message==='400'?'Check the time, time zone and retention (1–90).':
        err.message==='409'?'Another backup is running. Refresh shortly.':'Could not confirm backup status. Refresh and check storage access.';
      el('Health').textContent = 'Backup status unavailable';
      if (!ready) el('Latest').textContent = 'History unavailable';
    } finally {
      busy = false;
      for (const key of controls) el(key).disabled = !ready && key!=='Refresh';
    }
  }
  el('Now').onclick = () => update('manual');
  el('Save').onclick = () => update('save');
  el('Refresh').onclick = () => update();
  function visit() { if (!panel.hidden || !system.hidden) update(); }
  const observer = new MutationObserver(visit);
  for (const page of [system,panel]) observer.observe(page,{attributes:true,attributeFilter:['hidden']});
  visit();
})();
