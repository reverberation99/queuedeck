
    const $ = (sel, root=document) => root.querySelector(sel);

    let DATA = { now: 0, hidden: [], snoozed: [], stats_hidden: [] };
    let MODE = "hidden"; // hidden | discover | stats | snoozed

    function esc(s){
      return String(s).replace(/[&<>"']/g, (c) => ({
        "&":"&amp;","<":"&lt;",">":"&gt;",'"':"&quot;","'":"&#039;"
      }[c]));
    }

    function setStatus(text, kind){
      const el = $("#status");
      el.className = "status" + (kind ? (" " + kind) : "");
      el.textContent = text;
    }

    function fmtWhen(ts){
      if (!ts) return "";
      const d = new Date(ts * 1000);
      if (isNaN(d.getTime())) return "";
      return d.toLocaleString();
    }

    async function fetchJSON(url, opts={}){
      const res = await fetch(url, { credentials:"same-origin", ...opts });
      const ct = (res.headers.get("content-type") || "").toLowerCase();
      if (!ct.includes("application/json")){
        const t = await res.text();
        throw new Error(`Not JSON. status=${res.status}. First bytes: ${t.slice(0,80)}`);
      }
      const j = await res.json().catch(()=> ({}));
      if (!res.ok || j.ok === false){
        throw new Error(j.error || ("HTTP " + res.status));
      }
      return j;
    }

    async function load(){
      setStatus("Loading…");
      try{
        const [j, sj] = await Promise.all([
          fetchJSON("/api/state/hidden?enrich=1", { cache: "no-store" }),
          fetchJSON("/api/hidden/stats", { cache: "no-store" }).catch(() => ({ ok:true, items:[] }))
        ]);

        DATA = {
          ...j,
          stats_hidden: Array.isArray(sj.items) ? sj.items : []
        };

        const hiddenRows = (j.hidden || []);
        const discoverRows = hiddenRows.filter(r => String(r.kind || "") === "discover_item");
        const normalHiddenRows = hiddenRows.filter(r => {
          const kind = String(r.kind || "");
          return kind !== "discover_item" && !kind.startsWith("stats_");
        });

        $("#countHidden").textContent = String(normalHiddenRows.length);
        $("#countDiscover").textContent = String(discoverRows.length);
        $("#countStats").textContent = String((DATA.stats_hidden || []).length);
        $("#countSnoozed").textContent = String((j.snoozed || []).length);
        render();
        setStatus("Ready.", "ok");
      }catch(e){
        console.error(e);
        setStatus("Failed to load: " + e.message, "bad");
      }
    }

    function libraryBadge(row){
      const provider = row.kind === "radarr_movie" ? "Radarr" :
        ["sonarr_episode","sonarr_series"].includes(row.kind) ? "Sonarr" : "";
      if (!provider) return "";
      if (row.availability === "missing")
        return `<span class="pill library-missing">No longer in ${provider}</span>`;
      if (row.availability === "unknown")
        return `<span class="pill library-unknown">Couldn’t verify with ${provider}</span>`;
      return "";
    }

    function formatUpdated(raw){
      const date = new Date(raw);
      return Number.isNaN(date.getTime()) ? raw : date.toLocaleString(undefined, {
        month:"short", day:"numeric", year:"numeric", hour:"numeric", minute:"2-digit"
      });
    }

    function matchesSearch(row, q){
      if (!q) return true;
      q = q.toLowerCase();
      return (
        String(row.title || "").toLowerCase().includes(q) ||
        String(row.subtitle || "").toLowerCase().includes(q) ||
        String(row.kind || "").toLowerCase().includes(q) ||
        String(row.item_id || "").toLowerCase().includes(q)
      );
    }

    function render(){
      const q = ($("#search").value || "").trim();
      const list = $("#list");
      const hiddenRows = (DATA.hidden || []);
      const rows = (
        MODE === "hidden"
          ? hiddenRows.filter(r => {
              const kind = String(r.kind || "");
              return kind !== "discover_item" && !kind.startsWith("stats_");
            })
          : MODE === "discover"
            ? hiddenRows.filter(r => String(r.kind || "") === "discover_item")
            : MODE === "stats"
              ? (DATA.stats_hidden || [])
              : (DATA.snoozed || [])
      ).filter(r => matchesSearch(r, q));

      if (!rows.length){
        list.innerHTML = `<div class="row"><div class="left"><div class="title1">Nothing here</div><div class="subtitle"
>Try switching tabs or clearing the search.</div></div></div>`;
        return;
      }

      list.innerHTML = rows.map(r => {
        const until = Number(r.snooze_until || 0);
        const isSnoozed = MODE === "snoozed";
        const isStats = MODE === "stats";

        const t = (r.title || r.label || "").trim() || `${r.kind} • ${r.item_id}`;
        const sub = (r.subtitle || "").trim();

        const when = isSnoozed ? `Returns: ${esc(fmtWhen(until))}` : (r.updated_at ? `Updated: ${esc(formatUpdated(r.updated_at))}` : "" );
        const link = (r.link || "").trim();

        return `
          <div class="row" data-kind="${esc(r.kind)}" data-id="${esc(r.item_id)}">
            <div class="left">
              <div class="title1">${esc(t)}</div>
              ${sub ? `<div class="subtitle">${esc(sub)}</div>` : ``}
              <div class="meta">
                <span class="pill">${isSnoozed ? "Snoozed" : "Hidden"}</span>
                ${libraryBadge(r)}
                <span class="mono">${
                  isStats ? `${esc(r.kind)} • ${esc(r.item_id)}` :
                  r.kind === "radarr_movie" ? "Radarr movie" :
                  r.kind === "sonarr_series" ? "Sonarr series" :
                  r.kind === "sonarr_episode" ? "Sonarr episode" :
                  r.kind === "discover_item" ? "Discover item" :
                  `${esc(r.kind)} • ${esc(r.item_id)}`
                }</span>
                ${when ? `<span>${when}</span>` : ``}
                ${link ? `<a class="btn secondary" href="${esc(link)}" target="_blank" rel="noopener">Open</a>` : ``}
              </div>
            </div>
            <div class="right">
              ${isSnoozed
                ? `<button class="btn primary" type="button" data-act="unsnooze">Unsnooze</button>`
                : `<button class="btn primary" type="button" data-act="${isStats ? "stats_unhide" : "unhide"}">Unhide</button>`
              }
            </div>
          </div>
        `;
      }).join("");

      list.querySelectorAll("button[data-act]").forEach(btn => {
        btn.addEventListener("click", async () => {
          const row = btn.closest(".row");
          const kind = row.getAttribute("data-kind");
          const item_id = row.getAttribute("data-id");
          const act = btn.getAttribute("data-act");

          try{
            btn.disabled = true;
            setStatus("Working…");

            if (act === "unhide"){
              await fetchJSON("/api/state/unhide", {
                method:"POST",
                headers: {"Content-Type":"application/json"},
                body: JSON.stringify({kind, item_id})
              });
            } else if (act === "stats_unhide"){
              await fetchJSON("/api/action/stats_unhide", {
                method:"POST",
                headers: {"Content-Type":"application/json"},
                body: JSON.stringify({kind, item_id})
              });
            } else if (act === "unsnooze"){
              await fetchJSON("/api/state/unsnooze", {
                method:"POST",
                headers: {"Content-Type":"application/json"},
                body: JSON.stringify({kind, item_id})
              });
            }

            await load();
            setStatus("Done ✅", "ok");
          }catch(e){
            console.error(e);
            setStatus("Action failed: " + e.message, "bad");
          }finally{
            btn.disabled = false;
          }
        });
      });
    }

    function setTab(mode){
      MODE = mode;
      $("#tabHidden").classList.toggle("active", MODE === "hidden");
      $("#tabDiscover").classList.toggle("active", MODE === "discover");
      $("#tabStats").classList.toggle("active", MODE === "stats");
      $("#tabSnoozed").classList.toggle("active", MODE === "snoozed");
      render();
    }

    $("#tabHidden").addEventListener("click", ()=> setTab("hidden"));
    $("#tabDiscover").addEventListener("click", ()=> setTab("discover"));
    $("#tabStats").addEventListener("click", ()=> setTab("stats"));
    $("#tabSnoozed").addEventListener("click", ()=> setTab("snoozed"));
    $("#search").addEventListener("input", render);
    $("#reloadBtn").addEventListener("click", load);

    $("#unhideAllBtn").addEventListener("click", async ()=>{
      if (!confirm("Unhide ALL hidden items?")) return;
      try{
        setStatus("Unhiding all…");
        await fetchJSON("/api/state/unhide_all", { method:"POST" });
        await load();
        setStatus("All hidden items restored ✅", "ok");
      }catch(e){
        console.error(e);
        setStatus("Failed: " + e.message, "bad");
      }
    });

    $("#clearSnoozesBtn").addEventListener("click", async ()=>{
      if (!confirm("Clear ALL snoozes? (Everything returns immediately)")) return;
      try{
        setStatus("Clearing snoozes…");
        await fetchJSON("/api/state/clear_snoozes", { method:"POST" });
        await load();
        setStatus("All snoozes cleared ✅", "ok");
      }catch(e){
        console.error(e);
        setStatus("Failed: " + e.message, "bad");
      }
    });

    load();
  