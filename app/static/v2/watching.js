(() => {
  const badge = document.getElementById('watchBadge');
  if (!badge) return;
  const link = badge.closest('a');
  const list = document.getElementById('sessions');
  const info = document.getElementById('watchInfo');
  const refresh = document.getElementById('watchRefresh');
  let timer, busy = false, previous;
  function node(tag, text = '') {
    const el = document.createElement(tag);
    el.textContent = text;
    return el;
  }
  function remaining(seconds) {
    if (!Number.isFinite(seconds)) return 'Time unavailable';
    if (seconds <= 0) return '0 min left';
    if (seconds < 60) return '<1 min left';
    const minutes = Math.ceil(seconds / 60);
    const hours = Math.floor(minutes / 60);
    return [hours && hours + 'h', minutes % 60 && minutes % 60 + ' min', 'left'].filter(Boolean).join(' ');
  }
  function card(item) {
    const paused = item.state === 'Paused';
    const article = node('article');
    article.className = paused ? 'session paused' : 'session';
    const header = node('header');
    header.append(node('strong', item.user), node('span', paused ? 'Ⅱ  Paused' : '▶  Playing'));
    const percent = Math.max(0, Math.min(100, Number(item.progress_pct) || 0));
    const footer = node('footer'), track = node('div'), fill = node('i');
    fill.style.width = percent + '%';
    track.append(fill);
    footer.append(track, node('span', remaining(item.remaining_seconds)));
    const cover = node('div', '▶');
    cover.className = 'sessionPoster';
    cover.setAttribute('aria-hidden', 'true');
    if (item.poster_id && /^[a-zA-Z0-9_-]+$/.test(item.poster_id)) {
      const img = new Image();
      img.alt = '';
      img.onerror = () => img.remove();
      img.src = '/img/jellyfin/primary/' + item.poster_id;
      cover.append(img);
    }
    const details = node('div');
    details.className = 'sessionDetails';
    details.append(header, node('h2', item.title), node('p', item.subtitle), footer);
    article.append(cover, details);
    return article;
  }
  function display(rows) {
    const paused = rows.filter(row => row.state === 'Paused').length;
    const summary = rows.length ? (rows.length - paused) + ' playing · ' + paused + ' paused' : 'Nobody is watching right now.';
    badge.hidden = !rows.length;
    badge.textContent = rows.length || '';
    badge.classList.toggle('paused', paused > 0);
    link.title = 'Now Watching — ' + summary;
    link.setAttribute('aria-label', link.title);
    if (list) {
      info.textContent = summary;
      list.replaceChildren(...rows.map(card));
    }
  }
  async function update() {
    clearTimeout(timer);
    if (busy || document.hidden) return;
    busy = true;
    if (refresh) refresh.disabled = true;
    try {
      const r = await fetch('/api/jellyfin/active-sessions?all=1', {cache:'no-store', signal:AbortSignal.timeout(22000)});
      const data = await r.json();
      if (!r.ok || !data.ok || !Array.isArray(data.items)) throw Error();
      const key = JSON.stringify(data.items);
      if (key !== previous) display(data.items);
      previous = key;
    } catch {
      previous = undefined;
      badge.hidden = true;
      link.title = 'Now Watching — Sessions unavailable';
      link.setAttribute('aria-label', link.title);
      if (list) {
        list.replaceChildren();
        info.textContent = 'Unable to load Jellyfin sessions. Retrying automatically…';
      }
    } finally {
      busy = false;
      if (refresh) refresh.disabled = false;
      if (!document.hidden) timer = setTimeout(update, list ? 5000 : 15000);
    }
  }
  refresh?.addEventListener('click', update);
  document.addEventListener('visibilitychange', update);
  update();
})();
