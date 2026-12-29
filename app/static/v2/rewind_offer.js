(() => {
  const offer = document.getElementById('rwOffer');
  if (!offer) return;
  const key = 'qd.rewind.' + offer.dataset.viewer + '.' + offer.dataset.year;
  function sync() {
    try { offer.hidden = localStorage.getItem(key) === 'seen'; } catch {}
  }
  document.getElementById('rwHide').onclick = () => {
    offer.hidden = true;
    try { localStorage.setItem(key, 'seen'); } catch {}
  };
  sync();
  window.addEventListener('pageshow', sync);
  window.addEventListener('storage', sync);
})();
