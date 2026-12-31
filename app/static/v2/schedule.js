function scheduleBadge(item){
  if(item.kind !== 'tv') return '';
  const season=Number(item.season);
  if(season>0 && Number(item.episode)===1) return season===1?'Series Premiere':'Season Premiere';
  switch(String(item.finale||'').toLowerCase()){
    case 'season': return 'Season Finale';
    case 'series': return 'Series Finale';
    case 'midseason': return season>0?'Midseason Finale':'';
    default: return '';
  }
}
const renderSchedule = (() => {
  const key='qd.calendar.'+document.getElementById('deck').dataset.user;
  let mode=matchMedia('(max-width:760px)').matches?'agenda':'month';
  try{
    const saved=localStorage.getItem(key);
    if(['agenda','month'].includes(saved)) mode=saved;
  }catch{}
  let cursor=new Date(), kind='all';
  cursor.setDate(1);
  const fmt=(day,opts)=>day.toLocaleDateString(undefined,opts);
  const dialog=document.getElementById('scheduleDay');
  return function draw(host,items,count){
    const now=new Date();
    const y=cursor.getFullYear(),m=cursor.getMonth();
    const filtered=items.filter(item=>kind==='all'||item.kind===kind);
    const days=new Map();
    let total=0;
    for(const item of filtered){
      const date=parseDate(item.date);
      if(!date || date.getMonth()!==m || date.getFullYear()!==y)continue;
      const day=date.getDate();
      if(!days.has(day)) days.set(day,[]);
      days.get(day).push(item);
      total++;
    }
    const n=mode==='month'?total:filtered.length;
    count.textContent=n+' upcoming '+(n===1?'release':'releases');
    host.innerHTML='<div class="scheduleTools"><div class="switchMode"><button data-mode="month">Month</button><button data-mode="agenda">Agenda</button></div>'+
      '<select aria-label="Release type"><option value="all">TV &amp; movies</option><option value="tv">TV only</option><option value="movie">Movies only</option></select>'+
      '<span class="keyTV">TV</span><span class="keyMovie">Movies</span></div>';
    const select=host.querySelector('select');
    select.value=kind;
    select.onchange=()=>{kind=select.value;draw(host,items,count);host.querySelector('select').focus()};
    host.querySelectorAll('[data-mode]').forEach(b=>{
      b.setAttribute('aria-pressed',String(b.dataset.mode===mode));
      b.onclick=()=>{
        mode=b.dataset.mode;
        try{localStorage.setItem(key,mode)}catch{}
        draw(host,items,count);
        host.querySelector('[aria-pressed=true]').focus();
      };
    });
    if(mode==='agenda'){
      host.insertAdjacentHTML('beforeend',renderCalendarGroups(filtered));
      return;
    }
    const title=fmt(cursor,{month:'long',year:'numeric'});
    host.insertAdjacentHTML('beforeend','<div class="monthNav"><h2 aria-live="polite">'+escapeHTML(title)+'</h2>'+
      '<button data-step="-1" aria-label="Previous month">‹</button><button data-step="0">Today</button><button data-step="1" aria-label="Next month">›</button></div>'+
      '<div class="monthGrid"></div>');
    host.querySelectorAll('[data-step]').forEach(btn=>btn.onclick=()=>{
      const step=Number(btn.dataset.step);
      cursor=step?new Date(y,m+step,1):new Date(now.getFullYear(),now.getMonth(),1);
      draw(host,items,count);
      host.querySelector('[data-step="'+step+'"]').focus();
    });
    const grid=host.querySelector('.monthGrid');
    for(let i=0;i<7;i++){
      const label=document.createElement('strong');
      label.textContent=fmt(new Date(2023,0,1+i),{weekday:'short'});
      grid.append(label);
    }
    for(let i=0;i<cursor.getDay();i++)grid.append(document.createElement('div'));
    for(let d=1;d<=new Date(y,m+1,0).getDate();d++){
      const date=new Date(y,m,d), rows=days.get(d)||[];
      const name=fmt(date,{weekday:'long',month:'long',day:'numeric',year:'numeric'});
      const cell=document.createElement(rows.length?'button':'div');
      cell.className='dayCell';
      cell.innerHTML='<b>'+d+'</b>';
      if(date.toDateString()===now.toDateString())cell.setAttribute('aria-current','date');
      if(rows.length){
        cell.setAttribute('aria-label',name+', '+rows.length+' releases');
        cell.setAttribute('aria-haspopup','dialog');
        const tv=rows.some(r=>r.kind==='tv'), movies=rows.some(r=>r.kind==='movie');
        cell.innerHTML+='<span class="dayDots">'+(tv?'<i class="keyTV"></i>':'')+(movies?'<i class="keyMovie"></i>':'')+'</span>';
        for(const item of rows.slice(0,2)){
          const line=document.createElement('span');
          line.className='release '+(item.kind==='movie'?'movie':'tv');
          const label=item.title||'Untitled', badge=scheduleBadge(item);
          line.title=[label,item.subtitle,badge].filter(Boolean).join(' · ');
          if(item.poster_url){
            const img=new Image();
            img.alt='';img.loading='lazy';img.src=item.poster_url;
            img.onerror=()=>img.remove();
            line.append(img);
          }
          const text=document.createElement('span');
          text.textContent=label;
          if(badge){
            const tag=document.createElement('small');
            tag.textContent=badge;text.append(tag);
          }
          line.append(text);cell.append(line);
        }
        if(rows.length>2)cell.insertAdjacentHTML('beforeend','<span class="moreDays">+'+(rows.length-2)+' more</span>');
        cell.onclick=()=>{
          document.getElementById('dayHeading').textContent=name;
          document.getElementById('dayItems').innerHTML=rows.map(renderCalendarItem).join('');
          dialog.showModal(); dialog.scrollTop=0;
        };
      }
      grid.append(cell);
    }
    if(!total)host.insertAdjacentHTML('beforeend','<div class="empty">No matching upcoming releases this month.</div>');
  };
})();
