(() => {
  const $ = s => document.querySelector(s);
  const all = s => [...document.querySelectorAll(s)];
  const root = document.body;
  const prefix = "qd2." + $("#deck").dataset.user + ".";
  function get(key) { try {return localStorage.getItem(prefix+key)} catch {return null} }
  function save(key,val) { try {localStorage.setItem(prefix+key,val)} catch {} }
  const mobile = matchMedia("(max-width:900px)");
  function rail(open=false) {
    root.classList.toggle("drawer",mobile.matches && open);
    root.classList.toggle("fold",!mobile.matches && get("fold")==="1");
    $("#toggleRail").setAttribute("aria-expanded",mobile.matches ? open : !root.classList.contains("fold"));
  }
  rail();
  if($("#filterDrawer")){
    $("#filterDrawer").open=!mobile.matches;
    $("#discoverReloadBtn").addEventListener("click",()=>{if(mobile.matches)$("#filterDrawer").open=false});
  }
  mobile.addEventListener("change",()=>rail());
  $("#toggleRail").onclick=()=>{
    if(!mobile.matches) save("fold",get("fold")==="1"?"0":"1");
    rail(!root.classList.contains("drawer"));
    if(mobile.matches) $("#rail a").focus();
  };
  $("#veil").onclick=()=>rail();
  document.addEventListener("click",e=>{
    for(const d of all("#deck details")) if(!d.contains(e.target)) d.open=false;
    if(!e.target.closest("#finder")) closeSearch();
  });
  document.addEventListener("keydown",e=>{
    if(e.key==="Escape"){
      for(const d of all("#deck details")) d.open=false;
      if(root.classList.contains("drawer")) {rail(); $("#toggleRail").focus()}
      closeSearch();
    }
  });
  if($("#views")){
    const scale=$("#scale"), key="layout"+location.pathname;
    const modes=all("#views button");
    function layout(mode){
      root.classList.toggle("gridMode",mode==="grid");
      root.classList.toggle("listMode",mode==="list");
      for(const b of modes) b.setAttribute("aria-pressed",b.dataset.layout===mode);
      save(key,mode);
      window.dispatchEvent(new Event("resize"));
    }
    for(const b of modes) b.onclick=()=>layout(b.dataset.layout);
    scale.value=get("size") || (mobile.matches?156:188);
    function resize(){root.style.setProperty("--tile",scale.value+"px")}
    scale.oninput=()=>{resize();save("size",scale.value)};
    resize();
    layout(get(key)||modes[0].dataset.layout);
  }
  const input=$("#findTitle"), hits=$("#hits");
  let timer, request, version=0;
  function closeSearch(){
    if(!hits)return;
    clearTimeout(timer); request?.abort(); version++;
    hits.hidden=true; hits.replaceChildren();input.setAttribute("aria-expanded","false");
  }
  function choose(title){
    closeSearch();
    $("#qdSeerrQuery").value=title;
    qdOpenSeerrSearch();
  }
  if(input){
    input.oninput=()=>{
      closeSearch();
      const q=input.value.trim(),id=version;
      if(q.length<2)return;
      timer=setTimeout(async()=>{
        request=new AbortController();
        hits.hidden=false; input.setAttribute("aria-expanded","true");hits.textContent="Searching…";
        try{
          const r=await fetch("/api/seerr/search?q="+encodeURIComponent(q),{signal:request.signal,cache:"no-store"});
          const data=await r.json();
          if(id!==version)return;
          if(!r.ok || data.ok===false) throw Error();
          hits.textContent=data.configured===false?"Connect Seerr in Preferences to search.":"No results";
          for(const item of (data.results||[]).slice(0,7)){
            if(!hits.children.length)hits.replaceChildren();
            const b=document.createElement("button");
            b.role="option"; b.textContent=[item.title,item.year,item.media_type?.toUpperCase()].filter(Boolean).join(" · ");
            b.onclick=()=>choose(item.title);
            const guide=window.qdGuideButton?.(item.media_type,item.tmdb_id,item.title,item.year,'btn secondary');
            if(guide){
              const row=document.createElement('div');
              row.className='guideHit';
              row.append(b);
              row.insertAdjacentHTML('beforeend',guide);
              hits.append(row);
            }else hits.append(b);
          }
        }catch{if(id===version)hits.textContent="Search unavailable. Check Seerr settings."}
      },280);
    };
    $("#finder").onkeydown=e=>{
      if(e.key==="Enter" && e.target===input && input.value.trim().length>=2)choose(input.value.trim());
      if(["ArrowDown","ArrowUp"].includes(e.key)){
        e.preventDefault();
        const options=[input,...hits.querySelectorAll('button')];
        options[(options.indexOf(e.target)+(e.key==="ArrowDown"?1:-1)+options.length)%options.length].focus();
      }
    };
  }
  let notices=[], recs={items:[],count:0};
  async function markRecommendations(){
    const r=await fetch("/api/watchlist/notifications/mark-seen",{method:"POST",headers:{"Content-Type":"application/json"},body:"{}"});
    if(!r.ok || !(await r.json()).ok)throw Error();
    recs={items:[],count:0};
    notify();
  }
  async function viewRecommendations(){

    location.href="/watchlist?tab=recommended";
  }
  function notify(){
    let read=[];
    try {read=JSON.parse(get("read")||"[]")} catch {}
    const badge=$("#recommendBadge");
    if (badge){
      badge.hidden=!recs.count;
      badge.textContent=recs.count>99?"99+":String(recs.count);
      badge.parentElement.setAttribute("aria-label","Rate & Recommend"+(recs.count?", "+recs.count+" unread":""));
    }
    const readButton=$("#readRecommendations");
    if (readButton) readButton.hidden=!recs.count;
    const count=recs.count+notices.filter(n=>!read.includes(n.key)).length;
    $("#unread").hidden=!count; $("#unread").textContent=count;
    $("#updates").textContent=notices.length||recs.count?"":"No recent updates.";
    const banner=$("#dashRecHost");
    banner?.replaceChildren();
    if(recs.count){
      const title=recs.count+" new recommendation"+(recs.count===1?"":"s");
      const first=recs.items[0];
      if(banner && first){
        const row=document.createElement("div"),btn=document.createElement("button");
        row.className="dashRecBanner";
        row.textContent=title+" · "+first.from_username+" recommended "+first.title;
        btn.className="dashRecBtn";btn.textContent="View";btn.onclick=viewRecommendations;
        row.append(btn);banner.append(row);
      }
      const link=document.createElement("a");
      link.href="/watchlist?tab=recommended"; link.textContent=title+" →";
      link.onclick=e=>{e.preventDefault();viewRecommendations()};
      $("#updates").append(link);
      for(const item of recs.items){
        const p=document.createElement("p");
        p.textContent=item.from_username+" recommended "+item.title;
        $("#updates").append(p);
      }
    }
    for(const n of notices){
      const p=document.createElement("p");
      p.textContent=n.text;
      if(!read.includes(n.key))p.style.color="var(--mint)";
      $("#updates").append(p);
    }
    $("#markRead").disabled=!count;
  }
  $("#markRead").onclick=async()=>{
    try{
      if(recs.count)await markRecommendations();
      save("read",JSON.stringify(notices.map(n=>n.key)));notify();
    }catch{$("#updates").prepend("Could not mark recommendations read. ")}
  };
  async function refreshRecs(){
    try{
      const r=await fetch("/api/watchlist/notifications",{cache:"no-store"});
      const data=await r.json();
      if(!r.ok || !data.ok)throw Error();
      recs={items:data.items||[],count:data.count||0};notify();
    }catch{$("#updates").textContent="Recommendations unavailable."}
  }
  $("#readRecommendations")?.addEventListener("click",async e=>{
    const btn=e.currentTarget;
    btn.disabled=true;
    try{await markRecommendations()}
    catch{btn.textContent="Could not mark read · Retry"}
    finally{btn.disabled=false}
  });
  window.addEventListener("pageshow",e=>{if(e.persisted)refreshRecs()});
  notify(); refreshRecs();
  $("#bell").ontoggle=()=>{if($("#bell").open)refreshRecs()};
  if(!$("#feature"))return;
  let cards=[],index=0;
  function show(step=0){
    $("#feature").hidden=!cards.length;
    if(!cards.length)return;
    index=(index+step+cards.length)%cards.length;
    const card=cards[index], img=card.querySelector(".poster img");
    $("#art").src=$("#cover").src=img.src;
    $("#headline").textContent=card.querySelector(".title").textContent.trim();
    $("#origin").textContent="Featured  /  "+card.closest("section").querySelector("h2 span").textContent;
    $("#subtitle").textContent=card.querySelector(".meta")?.textContent||"";
    $("#steps span").textContent=(index+1)+" / "+cards.length;
    $("#steps").hidden=cards.length<2;
    $("#jump").onclick=()=>{
      card.tabIndex=-1;card.focus({preventScroll:true});
      card.scrollIntoView({block:"center",inline:"center",behavior:matchMedia("(prefers-reduced-motion: reduce)").matches?"instant":"smooth"});
    };
  }
  $("#steps button").onclick=()=>show(-1);
  $("#steps button:last-child").onclick=()=>show(1);
  let start;
  $("#feature").ontouchstart=e=>start=e.touches[0].clientX;
  $("#feature").ontouchend=e=>{
    const dx=e.changedTouches[0].clientX-start;
    if(Math.abs(dx)>48)show(dx<0?1:-1);
  };
  function sync(){
    const seen=new Set();
    cards=[];
    for(const section of all("#grid section")){
      if(!section.getClientRects().length)continue;
      for(const card of section.querySelectorAll(".carousel>.card")){
        const title=card.querySelector(".title")?.textContent.trim();
        if(!title||seen.has(title)||!card.querySelector(".poster img[src]")||!card.getClientRects().length)continue;
        seen.add(title);cards.push(card);
        if(cards.length===8)break;
      }
      if(cards.length===8)break;
    }
    show();
    notices=all("#sec-my-requests .card").filter(c=>c.getClientRects().length).map(c=>{
      const status=c.querySelector(".reqPill")?.textContent;
      return {key:c.dataset.sid+"-"+status,text:c.querySelector(".title").textContent+" · "+status};
    });
    for(const c of all("#approvalStrip .approvalCard"))notices.unshift({key:"approval"+c.dataset.approvalId,text:"Approval needed · "+c.querySelector(".approvalTitle").textContent});
    notify();
  }
  document.addEventListener("deck:loaded",sync);
  new MutationObserver(sync).observe($("#approvalStripBody"),{childList:true});
  sync();
})();
