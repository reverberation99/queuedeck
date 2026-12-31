(() => {
  const dialog = document.getElementById('qdGuide');
  const body = document.getElementById('guideBody');
  window.qdGuideButton = (media, id, title, year, style='miniBtn') => {
    if (!['movie','tv'].includes(media) || !/^[1-9][0-9]*$/.test(String(id))) return '';
    const button = document.createElement('button');
    button.type = 'button';
    button.className = style;
    button.textContent = 'Guidance';
    button.setAttribute('aria-label', 'Guidance for '+(title || 'this title'));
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
  window.qdPosterGuide = item => {
    if (item.series_tmdb) return window.qdGuideButton('tv',item.series_tmdb,item.series || item.title,null,'guideBadge');
    return window.qdGuideButton('movie',item.movie_tmdb,item.title,item.year,'guideBadge');
  };
  document.addEventListener('click', event => {
    const card = event.target.closest('[data-guide]')?.closest('[data-media-type][data-tmdb-id]');
    if (!card) return;
    const {mediaType:media,tmdbId:id,title,year} = card.dataset;
    if (!['movie','tv'].includes(media) || !/^[1-9][0-9]*$/.test(id)) return;
    load(media,id,title,year);
  });
  async function load(media,id,title,year) {
    const retry = () => {
      const button = add(body,'button','Try again');
      button.type = 'button';
      button.className = 'btn secondary';
      button.onclick = () => load(media,id,title,year);
    };
    current?.abort();
    const ctrl = current = new AbortController();
    document.getElementById('guideTitle').textContent = title+(year?' ('+year+')':'');
    body.textContent = 'Checking guidance…';
    if (!dialog.open) dialog.showModal();
    dialog.scrollTop = 0;
    try {
      const response = await fetch('/api/discover/guidance/'+media+'/'+id,{signal:ctrl.signal, redirect:'error',cache:'no-store'});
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
        const limited = data.community === 'limited';
        const failed = data.community === 'unavailable';
        add(body,'p',limited ? 'Community request limit reached. Wait a minute before retrying.' :
          failed ? 'Could not load community reports.' : 'No confirmed match with reported topics.');
        if (limited || failed) retry();
        return;
      }
      const details = add(body,'details','');
      add(details,'summary','Reveal reported topics · possible spoilers');
      const input = add(details,'input','');
      input.type = 'search';
      input.placeholder = 'Filter topics by keyword';
      input.setAttribute('aria-label',input.placeholder);
      const grouped = new Map();
      for (const topic of data.topics) {
        const key = topic.name.trim().replace(/\s+/g,' ').toLowerCase();
        if (!grouped.has(key)) grouped.set(key,[]);
        grouped.get(key).push(topic);
      }
      const articles = Array.from(grouped.values(), reports => {
        const row = add(details,'article','');
        let target = row;
        if (reports.length > 1) {
          target = add(row,'details','');
          add(target,'summary',reports[0].name+' · '+reports.length+' reports');
        } else add(row,'strong',reports[0].name);
        for (const topic of reports) {
          add(target,'p',topic.yes+' yes · '+topic.no+' no');
          if (topic.votes.length) add(target,'small','Severity votes · '+topic.votes.map(([label,count])=>label+' ('+count+')').join(' · '));
        }
        return row;
      });
      const empty = add(details,'p','No matching reports. Try another keyword.');
      empty.hidden = true;
      input.oninput = () => {
        articles.forEach(row => row.hidden = !row.querySelector('strong,summary').textContent.toLowerCase().includes(input.value.trim().toLowerCase()));
        empty.hidden = articles.some(row=>!row.hidden);
      };
    } catch {
      if (!ctrl.signal.aborted) {
        body.textContent = 'Guidance unavailable. ';
        retry();
      }
    }
  }
})();
