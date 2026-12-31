(() => {
  const dialog = document.getElementById('qdGuide');
  const body = document.getElementById('guideBody');
  window.qdGuideButton = (media, id, title, year, style='miniBtn') => {
    if (!['movie','tv'].includes(media) || !/^[1-9][0-9]*$/.test(String(id))) return '';
    const button = document.createElement('button');
    button.type = 'button';
    button.className = style;
    button.textContent = 'Guidance';
    button.setAttribute('aria-haspopup','dialog');
    Object.assign(button.dataset, {guide:'', mediaType:media, tmdbId:id,
      title:title || 'Parental guidance', year:year || ''});
    return button.outerHTML;
  };
  let current;
  function add(parent, type, value) {
    const el = document.createElement(type);
    el.textContent = value;
    parent.append(el);
    return el;
  }
  function credit(label,url) {
    const a = add(body,'a',label);
    a.href = url;
    a.target = '_blank';
    a.rel = 'noopener noreferrer';
  }
  dialog.querySelector('button').onclick = () => dialog.close();
  dialog.onclose = () => { current?.abort(); body.replaceChildren(); };
  document.addEventListener('click', async event => {
    const card = event.target.closest('[data-guide]')?.closest('[data-media-type][data-tmdb-id]');
    if (!card) return;
    const {mediaType:media,tmdbId:id,title,year} = card.dataset;
    if (!['movie','tv'].includes(media) || !/^[1-9][0-9]*$/.test(id)) return;
    current?.abort();
    const ctrl = current = new AbortController();
    document.getElementById('guideTitle').textContent = title+(year?' ('+year+')':'');
    body.textContent = 'Checking guidance…';
    dialog.showModal();
    dialog.scrollTop = 0;
    try {
      const response = await fetch('/api/discover/guidance/'+media+'/'+id,{signal:ctrl.signal, redirect:'error'});
      if (!response.ok) throw Error();
      const data = await response.json();
      if (ctrl.signal.aborted) return;
      body.replaceChildren();
      add(body,'p',media==='movie'?'US movie ratings · releases can differ':'US series rating · individual episodes may vary');
      for (const [rating,tags] of Object.entries(data.ratings)) {
        add(body,'b',rating);
        if (tags.length) add(body,'p',tags.join(' · '));
      }
      if (!Object.keys(data.ratings).length) add(body,'p',data.tmdb==='unavailable'?'TMDb could not be reached.':'No US rating available.');
      credit('View on TMDb','https://www.themoviedb.org/'+media+'/'+id);
      if (data.community==='off') return;
      add(body,'p','Community reports may be incomplete. Missing reports do not mean a title is suitable for children.');
      credit('Powered by DoesTheDogDie.com','https://www.doesthedogdie.com');
      if (!data.topics.length) {
        add(body,'p',data.community==='unavailable'?'Community guidance unavailable.':'No confirmed match with reported topics.');
        return;
      }
      const details = add(body,'details','');
      add(details,'summary','Reveal reported topics · possible spoilers');
      const input = add(details,'input','');
      input.type = 'search';
      input.placeholder = 'Filter topics by keyword';
      input.setAttribute('aria-label',input.placeholder);
      const articles = data.topics.map(topic => {
        const row = add(details,'article','');
        add(row,'strong',topic.name);
        add(row,'p',topic.yes+' yes · '+topic.no+' no');
        if (topic.votes.length) add(row,'small','Severity votes · '+topic.votes.map(([label,count])=>label+' ('+count+')').join(' · '));
        return row;
      });
      const empty = add(details,'p','No matching reports. Try another keyword.');
      empty.hidden = true;
      input.oninput = () => {
        articles.forEach(row => row.hidden = !row.querySelector('strong').textContent.toLowerCase().includes(input.value.trim().toLowerCase()));
        empty.hidden = articles.some(row=>!row.hidden);
      };
    } catch {
      if (!ctrl.signal.aborted) body.textContent = 'Guidance unavailable. Close and retry.';
    }
  });
})();
