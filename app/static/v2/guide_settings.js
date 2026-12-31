(() => {
  const field = name => document.getElementById('guide'+name);
  const input = field('Secret');
  const status = field('State');
  const save = field('Save'), test = field('Test'), remove = field('Remove');
  const panel = document.getElementById('sources');
  let loaded = false;
  input.oninput = () => {
    save.disabled = !input.value.trim();
    test.disabled = remove.disabled = !!input.value || input.dataset.source === 'none';
  };
  async function action(name) {
    const body = {action:name};
    if (name === 'save') body.key = input.value.trim();
    if (name === 'remove') {
      if (!confirm('Remove the community guidance key for all users? TMDb ratings will remain available.')) return;
      body.confirm = true;
    }
    input.disabled = save.disabled = test.disabled = remove.disabled = true;
    status.textContent = name==='test'?'Testing saved key…':'Checking configuration…';
    try {
      const r = await fetch('/api/admin/guidance-key', {method:'POST',headers:{'Content-Type':'application/json'},
        body:JSON.stringify(body),redirect:'error',signal:AbortSignal.timeout(12000)});
      if (!r.ok) throw Error();
      const data = await r.json();
      const managed = data.source === 'environment';
      input.value = '';
      input.dataset.source = data.source;
      input.placeholder = managed?'Managed by environment':data.source==='file'?'Configured · enter a replacement key':'Optional API key';
      input.disabled = managed;
      test.disabled = data.source === 'none';
      remove.disabled = data.source !== 'file';
      status.textContent = ({accepted:'Saved key accepted.',rejected:'Provider rejected the saved key.',
        limited:'Provider rate limit reached.',unavailable:'Provider unavailable. Retry later.'})[data.check] ||
        (managed?'Managed by QD_DTDD_API_KEY.':data.source==='file'?'Key saved on this server.':'Community reports off. TMDb ratings remain available.');
    } catch {
      loaded = false;
      status.textContent = 'Could not confirm key status. Reopen Integrations to retry.';
    }
  }
  save.onclick = () => action('save');
  test.onclick = () => action('test');
  remove.onclick = () => action('remove');
  function show() {
    if (!panel.hidden && !loaded) { loaded = true; action('status'); }
  }
  new MutationObserver(show).observe(panel,{attributes:true,attributeFilter:['hidden']});
  show();
})();
