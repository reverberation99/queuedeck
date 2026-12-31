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
  const browserZone = Intl.DateTimeFormat().resolvedOptions().timeZone || 'UTC';
  for (const zone of new Set(['UTC',browserZone,...(Intl.supportedValuesOf?.('timeZone') || [])])) {
    el('Zones').append(new Option(zone,zone));
  }
  el('Browser').onclick = () => {
    if (!ready || busy) return;
    el('Zone').value = browserZone;
    el('Zone').oninput();
  };
  async function update(action='status', name='', output=null) {
    if (busy) return;
    const body = {action};
    if (name) body.name = name;
    if (action === 'delete') {
      if (!confirm('Permanently delete this backup?\n'+name+'\nThis cannot be undone.')) return;
      body.confirm = name;
    }
    if (action === 'download' && !confirm('This file contains private credentials. Download to a trusted device?')) return;
    if (output) output.textContent = 'Working…';
    if (action === 'save') {
      for (const key of fields) if (!el(key).reportValidity()) return;
      body.config = {enabled:el('Enabled').checked, at:el('At').value,
        zone:el('Zone').value.trim(), keep:Number(el('Keep').value)};
    }
    busy = true;
    const controls = [...fields,'Browser','Now','Save','Refresh'];
    for (const key of controls) el(key).disabled = true;
    el('Message').textContent = action === 'manual' ? 'Creating and verifying snapshot…' : '';
    try {
      const response = await fetch('/api/admin/backups', {method:'POST', redirect:'error',
        headers:{'Content-Type':'application/json'},body:JSON.stringify(body),signal:AbortSignal.timeout(90000)});
      if (!response.ok) throw Error(String(response.status));
      if (action === 'download') {
        if (!response.headers.get('content-type')?.startsWith('application/octet-stream')) throw Error();
        const href = URL.createObjectURL(await response.blob());
        const link = document.createElement('a');
        link.href = href;
        link.download = name;
        document.body.append(link);
        link.click();
        link.remove();
        setTimeout(() => URL.revokeObjectURL(href),60000);
        output.textContent = 'Download requested';
        return;
      }
      const data = await response.json();
      if (!data.ok) throw Error();
      if (action === 'verify') {
        output.textContent = 'Integrity verified · '+new Date().toLocaleTimeString();
        return;
      }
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
      const total = data.history.reduce((n,f) => n+f.size,0);
      el('Path').textContent += ' · '+(total<1048576 ? Math.ceil(total/1024)+' KiB' : (total/1048576).toFixed(1)+' MiB');
      el('Next').textContent = data.next_run ? 'Next scheduled backup · '+
        (data.next_run <= Date.now()/1000 ? 'Due now' : stamp(data.next_run)+' (browser time)') : '';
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
        const tools = document.createElement('div');
        tools.className = 'qbActions';
        const output = document.createElement('div');
        output.setAttribute('role','status');
        for (const [key,label] of Object.entries({verify:'Verify',download:'Download',delete:'Delete',restore:'Restore instructions'})) {
          const button = document.createElement('button');
          button.type = 'button';
          button.className = 'btn secondary';
          button.textContent = label;
          button.onclick = () => {
            if (key === 'restore') {
              output.textContent = 'Stop all QueueDeck workers. Run python -m app.recovery '+file.name+
                ' in a one-off container with the same data volume. Confirm the target and enter your current admin password. Restart after verification. Sign in using the credentials saved in the snapshot.';
            } else update(key,file.name,output);
          };
          tools.append(button);
        }
        row.append(tools,output);
        el('History').append(row);
      }
    } catch (err) {
      if (output) {
        output.textContent = err.message==='409' ? 'Another operation is running. Retry shortly.' :
          'Could not complete this action. Refresh history and check the file.';
        return;
      }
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
