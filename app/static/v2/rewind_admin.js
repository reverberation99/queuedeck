(() => {
  const buttons = document.querySelectorAll('[data-rw]');
  const el = id => document.getElementById(id);
  buttons.forEach(button => button.onclick = async () => {
    const action = button.dataset.rw;
    buttons.forEach(b => b.disabled = true);
    el('rwResult').textContent = 'Checking…';
    try {
      const response = await fetch('/admin/rewind', {
        method:'POST', headers:{'Content-Type':'application/json','X-QueueDeck':'rewind'},
        body: JSON.stringify({action,start:+el('start').value,end:+el('end').value})
      });
      el('rwResult').textContent = (await response.json()).message;
      if(response.ok && action!=='test') {
        el('rwState').textContent = action==='enable' ? 'Enabled' : 'Disabled';
        el('rwPreview').hidden = action!=='enable';
      }
    } catch {
      el('rwResult').textContent = 'Check the dates (1–31) and your session, then retry.';
    } finally { buttons.forEach(b => b.disabled = false); }
  });
})();
