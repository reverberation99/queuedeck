(() => {
  const byId = id => document.getElementById(id);
  const badge = byId("queueBadge"), page = byId("queuePage");
  if (!badge || (!page && badge.dataset.enabled !== "1")) return;
  const link = badge.closest("a");
  const limit = Number(page?.dataset.limit || 12);
  let visible = limit, filter = "all", rows = [], busy = false, timer;
  let errors = [], configured = false;

  function element(tag, text, className){
    const el = document.createElement(tag);
    if (className) el.className = className;
    if (text) el.textContent = text;
    return el;
  }
  function card(row){
    const box = element("article","","transfer");
    const img = element("img");
    img.alt = "";
    img.loading = "lazy";
    img.onerror = () => {img.onerror=null; img.src="/static/icons/icon-192.png";};
    img.src = row.poster_url || "/static/icons/icon-192.png";
    const content = element("div");
    const movie = row.kind === "movie";
    const name = row.series || row.title;
    const details = movie ? ["Radarr",row.year] :
      ["Sonarr",row.display_code,row.title !== name ? row.title : ""];
    content.append(element("h2",name),element("p",details.filter(Boolean).join(" · ")));
    const line = element("div","","transferLine");
    const raw = String(row.status || "Queued").replace(/([a-z])([A-Z])/g,"$1 $2");
    const value = row.progress;
    const known = Number.isFinite(value);
    line.append(element("span",raw[0].toUpperCase()+raw.slice(1)),
      element("span",known ? value+"%" : "Waiting for progress"));
    const track = element("div","",known ? "transferTrack" : "transferTrack unknown");
    if (known){
      const fill = element("div");
      fill.style.width = value+"%";
      track.append(fill);
      track.setAttribute("role","progressbar");
      track.setAttribute("aria-label",name);
      track.setAttribute("aria-valuenow",value);
    }
    content.append(line,track);
    box.append(img,content);
    return box;
  }
  function render(){
    const list = byId("queueList");
    const matches = rows.filter(row=>filter==="all" || row.kind===filter);
    const shown = matches.slice(0,visible);
    const key = JSON.stringify([shown,errors,configured,filter]);
    if (key !== list.dataset.renderKey){
      list.dataset.renderKey=key;
      list.replaceChildren(...shown.map(card));
      if (!shown.length){
        const empty = element("p",errors.length ? "No confirmed downloads for this view." :
          !configured ? "Connect Sonarr or Radarr to see downloads." :
          filter==="all" ? "Your download queue is empty." : "No downloads in this category.");
        empty.id = "queueEmpty";
        list.append(empty);
      }
    }
    byId("queueMore").hidden = matches.length <= visible;
    byId("queueWarning").hidden = !errors.length;
    byId("queueWarning").textContent = errors.join(" · ");
    byId("queueInfo").textContent = matches.length + (errors.length ? "+" : "") +
      " in queue · Checked " + new Date().toLocaleTimeString([], {hour:"2-digit",minute:"2-digit"});
  }
  async function read(provider){
    const response = await fetch("/api/"+provider+"/queue-summary?all=1",{
      cache:"no-store",signal:AbortSignal.timeout(20000)
    });
    if (!response.ok) throw new Error();
    const data = await response.json();
    if (!Array.isArray(data.items)) throw new Error();
    return data;
  }
  async function refresh(){
    if (busy || document.hidden) return;
    busy = true;
    clearTimeout(timer);
    if (page) byId("queueRefresh").disabled=true;
    try {
      const sources=["Sonarr","Radarr"];
      const results=await Promise.allSettled(sources.map(s=>read(s.toLowerCase())));
      rows=[]; errors=[]; configured=false;
      results.forEach((result,i)=>{
        if (result.status==="rejected"){errors.push(sources[i]+" unavailable");return;}
        const data=result.value;
        if (data.partial) errors.push(sources[i]+" queue incomplete");
        if (data.configured!==false) configured=true;
        rows.push(...data.items);
      });
      const count=rows.length+(errors.length?"+":"");
      badge.hidden = badge.dataset.enabled!=="1" || !rows.length;
      badge.textContent = count;
      link.setAttribute("aria-label",badge.hidden ? "Downloads" : "Downloads, "+count+" in queue");
      if (page) render();
    } finally {
      busy=false;
      if (page) byId("queueRefresh").disabled=false;
      timer=setTimeout(refresh,page ? 10000 : 30000);
    }
  }
  if (page){
    byId("queueRefresh").onclick=refresh;
    byId("queueMore").onclick=()=>{visible+=limit;render();};
    const tabs=[...byId("queueTabs").querySelectorAll("button")];
    for (const tab of tabs) tab.onclick=()=>{
      filter=tab.dataset.kind; visible=limit;
      tabs.forEach(t=>t.setAttribute("aria-pressed",String(t===tab)));
      render();
    };
  }
  document.addEventListener("visibilitychange",()=>{if(!document.hidden) refresh();});
  refresh();
})();
