      document.querySelectorAll("[data-reveal-target]").forEach(btn => {
        btn.addEventListener("click", () => {
          const targetId = btn.getAttribute("data-reveal-target");
          const input = targetId ? document.getElementById(targetId) : null;
          if (!input) return;

          const showing = input.type === "text";
          input.type = showing ? "password" : "text";
          btn.textContent = showing ? "Show" : "Hide";
        });
      });
document.addEventListener("DOMContentLoaded", () => {
  const seerrField = document.getElementById("seerr_tv_destinations");
  const seerrEditor = document.getElementById("seerrTvDestinationsEditor");
  const addSeerrBtn = document.getElementById("addSeerrTvDestination");

  if (!seerrField || !seerrEditor) return;

  function escAttr(v){
    return String(v ?? "")
      .replace(/&/g, "&amp;")
      .replace(/"/g, "&quot;")
      .replace(/</g, "&lt;")
      .replace(/>/g, "&gt;");
  }

  function parseSeerr(raw){
    raw = String(raw || "").replace(/\r\n/g, "\n").trim();
    if (!raw) return [];

    return raw
      .split("\n")
      .map(line => String(line || "").trim())
      .filter(Boolean)
      .map(line => {
        const parts = line.split("|").map(x => String(x || "").trim());
        return {
          label: parts[0] || "",
          root: parts[1] || "",
          profile: parts[2] || "",
          server: parts[3] || "",
        };
      });
  }

  function serializeSeerr(rows){
    return (rows || [])
      .map(r => ({
        label: String(r.label || "").trim(),
        root: String(r.root || "").trim(),
        profile: String(r.profile || "").trim(),
        server: String(r.server || "").trim(),
      }))
      .filter(r => r.label || r.root || r.profile || r.server)
      .map(r => `${r.label} | ${r.root} | ${r.profile} | ${r.server}`)
      .join("\n");
  }

  function collectRows(){
    return [...seerrEditor.querySelectorAll(".destRow")].map(row => ({
      label: row.querySelector('[data-f="label"]')?.value || "",
      root: row.querySelector('[data-f="root"]')?.value || "",
      profile: row.querySelector('[data-f="profile"]')?.value || "",
      server: row.querySelector('[data-f="server"]')?.value || "",
    }));
  }

  function syncSeerr(){
    seerrField.value = serializeSeerr(collectRows());
  }

  function renderEmpty(){
    const rows = seerrEditor.querySelectorAll(".destRow");
    const existing = seerrEditor.querySelector(".destEmpty");

    if (!rows.length){
      if (!existing){
        const empty = document.createElement("div");
        empty.className = "destEmpty";
        empty.textContent = "No TV destinations added yet.";
        seerrEditor.appendChild(empty);
      }
    } else if (existing){
      existing.remove();
    }
  }

  function buildRow(d = {}){
    const row = document.createElement("div");
    row.className = "destRow";
    row.innerHTML = `
      <div class="destCell"><input aria-label="Destination name" data-f="label" type="text" placeholder="MyTv" value="${escAttr(d.label || "")}"></div>
      <div class="destCell"><input aria-label="Root folder" data-f="root" type="text" placeholder="/tv" value="${escAttr(d.root || "")}"></div>
      <div class="destCell"><input aria-label="Quality profile ID" data-f="profile" type="number" placeholder="4" value="${escAttr(d.profile || "")}"></div>
      <div class="destCell"><input aria-label="Server ID" data-f="server" type="number" placeholder="0" value="${escAttr(d.server || "")}"></div>
      <div class="destCell"><button type="button" class="destDelete" title="Remove destination">×</button></div>
    `;

    row.querySelectorAll("input").forEach(input => {
      input.addEventListener("input", syncSeerr);
    });

    row.querySelector(".destDelete").addEventListener("click", () => {
      row.remove();
      renderEmpty();
      syncSeerr();
      seerrField.dispatchEvent(new Event("input",{bubbles:true}));
    });

    return row;
  }

  function renderSeerr(){
    const rows = parseSeerr(seerrField.value || "");

    seerrEditor.innerHTML = `
      <div class="destHeader">
        <div>Label</div>
        <div>Root Folder</div>
        <div>Profile</div>
        <div>Server</div>
        <div></div>
      </div>
    `;

    rows.forEach(r => {
      seerrEditor.appendChild(buildRow(r));
    });

    renderEmpty();
    syncSeerr();
  }

  if (addSeerrBtn){
    addSeerrBtn.addEventListener("click", () => {
      const empty = seerrEditor.querySelector(".destEmpty");
      if (empty) empty.remove();
      seerrEditor.appendChild(buildRow({}));
      syncSeerr();
    });
  }

  const form = seerrField.closest("form");
  if (form){
    form.addEventListener("submit", syncSeerr);
  }

  renderSeerr();
});
document.querySelectorAll('[data-open]').forEach(b => b.onclick = () => document.getElementById(b.dataset.open).showModal());
document.querySelectorAll('[data-close]').forEach(b => b.onclick = () => b.closest('dialog').close());
document.querySelectorAll('[data-confirm]').forEach(f => f.onsubmit = () => confirm(f.dataset.confirm));
const searchPeople = document.querySelector('.people input[type=search]');
if (searchPeople) searchPeople.oninput = () => {
  document.querySelectorAll('.directory article').forEach(row => {
    row.hidden = !row.querySelector('.name').textContent.toLowerCase().includes(searchPeople.value.trim().toLowerCase());
  });
  document.getElementById('noResults').hidden = !!document.querySelector('.directory article:not([hidden])');
};
document.addEventListener('DOMContentLoaded', () => {
  const form = document.getElementById('services');
  if (!form) return;
  const byId = id => document.getElementById(id);
  const cards = [...form.querySelectorAll('.service')];
  const test = byId('test'), feedback = byId('feedback');
  const snapshot = () => JSON.stringify([...new FormData(form)]);
  const initial = snapshot();
  let dirty = false, busy = false;
  const value = id => byId(id).value.trim();
  function update(){
    dirty = initial !== snapshot();
    test.disabled = busy || dirty;
    byId("save").disabled = busy;
    feedback.textContent = dirty ? 'Save before testing.' : '';
    for (const card of cards){
      const key = card.dataset.service;
      const fields = [value(key+'_url'),value(key+'_api_key')];
      if (key === 'jellyfin') fields.push(value('jellyfin_user'));
      const badge = card.querySelector('.badge');
      badge.className = 'badge';
      badge.textContent = fields.every(Boolean) ? 'Configured' : fields.some(Boolean) ? 'Incomplete' : 'Set up';
    }
  }
  update();
  form.oninput = form.onchange = update;
  form.onsubmit = () => {if(busy) return false; dirty = false;};
  window.addEventListener('beforeunload', e => {if(dirty){e.preventDefault();e.returnValue='';}});
  async function post(path,body){
    const r = await fetch(form.action+'/'+path,{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify(body)});
    const data = await r.json();
    if(!r.ok || !data.ok) throw Error();
    return data;
  }
  function lock(on){
    busy = on;
    form.querySelectorAll('button').forEach(b => b.disabled = on);
    test.disabled = on || dirty;
  }
  test.onclick = async () => {
    update();
    if(dirty) return;
    lock(true);
    feedback.textContent = 'Testing…';
    try {
      const data = await post('test',{});
      if(dirty) return;
      let failures = 0;
      for(const result of data.results){
        const card = cards.find(c => c.dataset.service === result.service);
        if(!card) continue;
        const badge = card.querySelector('.badge');
        badge.textContent = result.ok ? 'Connected' + (result.version ? ' · v'+result.version : '') : 'Check settings';
        badge.classList.add(result.ok ? 'yes' : 'no');
        if(!result.ok) failures++;
      }
      feedback.textContent = failures ? 'Review highlighted services.' : 'Saved connections verified.';
    } catch {feedback.textContent = 'Could not verify. Check saved services.';}
    finally {lock(false);}
  };
  function loader(button,id,path){
    const sel = byId(id), provider = path.split('/')[0];
    const hint = sel.closest('.field').querySelector('.hint');
    const original = hint.textContent;
    byId(button).onclick = async () => {
      if(busy) return;
      const keys = [provider+'_url',provider+'_api_key'];
      if(id==='mytv_view_id') keys.push('jellyfin_user');
      const body = Object.fromEntries(keys.map(k=>[k,value(k)]));
      if(!keys.every(k=>body[k])) {hint.textContent='Enter the server URL and API key'+(keys.length===3?' and select a viewer':'')+' first.';return;}
      lock(true);
      hint.textContent='Loading…';
      try {
        const result = await post(path,body);
        if(keys.some(k=>value(k)!==body[k])) {hint.textContent='Settings changed. Refresh again.';return;}
        const items = result.views || result.users;
        const previous = sel.value;
        const options = items.map(u => new Option(u.displayName || u.name || String(u.id),id==='jellyfin_user'?u.name:u.id));
        const blank = [...sel.options].find(o=>!o.value);
        if(previous && !options.some(o=>o.value===previous)) options.push(new Option(previous+' (saved)',previous));
        sel.replaceChildren(blank,...options);
        sel.value=previous;
        hint.textContent=items.length ? original : 'No choices returned. Check this account’s access.';
      } catch {hint.textContent='Unable to refresh. Check the URL and API key. Your selection is unchanged.';}
      finally {lock(false);}
    };
  }
  loader('refreshJellyfinUsersBtn','jellyfin_user','jellyfin/users');
  loader('refreshJellyfinViewsBtn','mytv_view_id','jellyfin/views');
  loader('refreshSeerrUsersBtn','seerr_user_id','seerr/users');
  byId('jellyfin_user').onchange=()=>byId('refreshJellyfinViewsBtn').click();
});

// Do not carry a prefilled credential to a different connection.
for (const name of ["jellyfin","sonarr","radarr","seerr"]) {
  const url = document.getElementById(name + "_url");
  const key = document.getElementById(name + "_api_key");
  if (!url || !key || !key.defaultValue) continue;
  const clean = value => value.trim().replace(/\/+$/, "");
  let cleared = false;
  url.addEventListener("input", () => {
    if (clean(url.value) !== clean(url.defaultValue)) {
      if (key.value === key.defaultValue) {
        key.value = "";
        key.placeholder = "Enter the key for the new server";
        cleared = true;
      }
    } else if (cleared && !key.value) {
      key.value = key.defaultValue;
      key.placeholder = "";
      cleared = false;
    }
  });
}
