
    const $ = (sel, root=document) => root.querySelector(sel);

    function iconChevron(dir="right"){
      return dir==="left"
        ? `<svg viewBox="0 0 24 24" aria-hidden="true"><path d="M15.5 5.5a1 1 0 0 1 0 1.4L10.4 12l5.1 5.1a1 1 0 1 1-1.4
1.4l-5.8-5.8a1.2 1.2 0 0 1 0-1.7l5.8-5.8a1 1 0 0 1 1.4 0Z"/></svg>`
        : `<svg viewBox="0 0 24 24" aria-hidden="true"><path d="M8.5 18.5a1 1 0 0 1 0-1.4l5.1-5.1-5.1-5.1a1 1 0 1 1 1.4-1.4l5.8 5.8a1.2 1.2 0 0 1 0 1.7l-5.8 5.8a1 1 0 0 1-1.4 0Z"/></svg>`;
    }

    function updateDownloadNav(){
      const strip = document.getElementById("downloadStrip");
      const body = document.getElementById("downloadStripBody");
      const nav = document.getElementById("downloadNav");
      const prev = document.getElementById("downloadPrevBtn");
      const next = document.getElementById("downloadNextBtn");
      if (!strip || !body || !nav || !prev || !next) return;

      const hasOverflow = (body.scrollWidth - body.clientWidth) > 8 && strip.classList.contains("show");
      nav.style.display = hasOverflow ? "inline-flex" : "none";

      if (!hasOverflow){
        prev.style.display = "none";
        next.style.display = "none";
        return;
      }

      const maxScroll = Math.max(0, body.scrollWidth - body.clientWidth);
      const left = body.scrollLeft || 0;

      prev.style.display = left > 8 ? "inline-flex" : "none";
      next.style.display = left < (maxScroll - 8) ? "inline-flex" : "none";
    }

    function bindDownloadNav(){
      const body = document.getElementById("downloadStripBody");
      const prev = document.getElementById("downloadPrevBtn");
      const next = document.getElementById("downloadNextBtn");
      if (!body || !prev || !next) return;

      const step = () => Math.max(260, Math.floor(body.clientWidth * 0.9));

      prev.onclick = () => body.scrollBy({ left: -step(), behavior: "smooth" });
      next.onclick = () => body.scrollBy({ left: step(), behavior: "smooth" });

      body.addEventListener("scroll", updateDownloadNav, { passive: true });
      window.addEventListener("resize", updateDownloadNav);
      window.addEventListener("load", updateDownloadNav);

      if (typeof ResizeObserver !== "undefined"){
        const ro = new ResizeObserver(() => updateDownloadNav());
        ro.observe(body);
      }

      if (typeof MutationObserver !== "undefined"){
        const mo = new MutationObserver(() => updateDownloadNav());
        mo.observe(body, { childList: true, subtree: true, attributes: true });
      }

      setTimeout(updateDownloadNav, 0);
      setTimeout(updateDownloadNav, 150);
      setTimeout(updateDownloadNav, 400);
    }

    async function fetchJSON(url, opts = {}){
      const controller = new AbortController();
      const timeoutMs = Number(opts.timeoutMs || 15000);
      const timer = setTimeout(() => controller.abort(), timeoutMs);

      try {
        const res = await fetch(url, {
          credentials: "same-origin",
          ...opts,
          signal: controller.signal,
        });

        const ct = (res.headers.get("content-type") || "").toLowerCase();

        if (!ct.includes("application/json")) {
          const text = await res.text();
          throw new Error(`Not JSON (maybe logged out). URL=${url} status=${res.status}. First bytes: ${text.slice(0,80)}`);
        }

        if (!res.ok) {
          const j = await res.json().catch(() => ({}));
          throw new Error(`HTTP ${res.status} for ${url}: ${JSON.stringify(j)}`);
        }

        return res.json();
      } catch (e) {
        if (e.name === "AbortError") {
          throw new Error(`Request timed out for ${url} after ${timeoutMs}ms`);
        }
        throw e;
      } finally {
        clearTimeout(timer);
      }
    }

    function setStatus(ok, msg){
      const dot = document.getElementById("statusDot");
      const pill = document.getElementById("pill-status");
      const userBtn = document.getElementById("deckProfile");

      if (dot){
        dot.classList.remove("ok", "loading", "bad");

        if (ok === null){
          dot.classList.add("loading");
        } else if (ok) {
          dot.classList.add("ok");
        } else {
          dot.classList.add("bad");
        }
      }

      // NEW: update user pill border
      if (userBtn){
        userBtn.classList.remove("status-ok","status-bad","status-loading");

        if (ok === null){
          userBtn.classList.add("status-loading");
        } else if (ok){
          userBtn.classList.add("status-ok");
        } else {
          userBtn.classList.add("status-bad");
        }

        userBtn.title = msg || (ok ? "All systems go" : "Error");
      }

      if (pill) pill.title = msg || (ok ? "OK" : "Error");
    }

    function sectionTemplate({title, subtitle, countText, id}){
      return `
        <section class="section" id="${id}">
          <div class="section-head">
            <div class="section-title">
              <h2><span>${title}</span><button class="helpbtn" type="button" aria-label="Help" data-help="${subtitle ||
""}">?</button></h2>
              <p>${subtitle || ""}</p>
            </div>
            <div class="section-meta">
              ${countText ? `<span class="chip">${countText}</span>` : ``}
            </div>
          </div>
          <div class="carousel-wrap">
            <div class="navbtn left" data-dir="left" title="Scroll left">${iconChevron("left")}</div>
            <div class="navbtn right" data-dir="right" title="Scroll right">${iconChevron("right")}</div>
            <div class="carousel" role="list"></div>
            <div class="empty" style="display:none;"></div>
            <div class="error" style="display:none;"></div>
          </div>
        </section>
      `;
    }

    function qdHelpText(lines){
      return (lines || []).filter(Boolean).join("\n");
    }

    function qdSetSectionHelp(sectionId, lines){
      const sec = document.getElementById(sectionId);
      if (!sec) return;
      const btn = sec.querySelector(".helpbtn");
      const p = sec.querySelector(".section-title p");
      const text = qdHelpText(lines);
      if (btn) btn.setAttribute("data-help", text);
      if (p) p.textContent = text;
    }

    function qdApplySectionHelp(settings){
      const hasAdditionalTv = !!String(settings?.mytv_view_id || settings?.jellyfin_view_id || "").trim();
      const hasAnimePaths = !!String(settings?.anime_path || settings?.anime_paths || settings?.animePath || "").trim();

      qdSetSectionHelp("sec-cw", [
        "Source: Jellyfin",
        "Shows movies and episodes you already started but have not finished yet.",
        "Cards may offer quick resume actions when available.",
        "If this section is empty, there is nothing currently in progress for this Jellyfin user."
      ]);

      qdSetSectionHelp("sec-nextup-tv", [
        "Source: Jellyfin Next Up",
        hasAnimePaths ? "Scope: TV only, excluding Anime paths configured for this user." : "Scope: TV from your main Jellyfin libraries.",
        hasAdditionalTv ? "Includes your Additional TV library for this user." : null,
        "Shows the next episode QueueDeck thinks you are most likely to watch next.",
        "If this section is empty, there may be nothing queued in Jellyfin Next Up yet."
      ]);

      qdSetSectionHelp("sec-sonarr", [
        "Source: Sonarr",
        "Upcoming: episodes airing soon.",
        "Missing: recently aired episodes not fully downloaded yet.",
        "Cards may show status styling for upcoming vs missing items."
      ]);

      qdSetSectionHelp("sec-nextup-anime", [
        "Source: Jellyfin Next Up",
        hasAnimePaths ? "Scope: only content matched by this user's Anime Path(s)." : "Anime Path(s) are not configured for this user, so Anime-specific filtering is not available.",
        "Shows the next anime episode QueueDeck thinks you are most likely to watch next."
      ]);

      qdSetSectionHelp("sec-rem", [
        "Source: Jellyfin",
        "Shows the next episode in a series and how many episodes remain after it.",
        "Useful for seeing what is left before you finish a show.",
        "If this section is empty, QueueDeck could not find remaining unwatched episodes for in-progress series."
      ]);

      qdSetSectionHelp("sec-latest-tv", [
        "Source: Jellyfin",
        "Recently added TV series with unwatched episodes.",
        "Good for spotting newly added shows you have not started or finished yet."
      ]);

      qdSetSectionHelp("sec-latest-anime", [
        "Source: Jellyfin",
        hasAnimePaths ? "Limited to Anime Path(s) configured for this user." : "Anime Path(s) are not configured for this user, so Anime-specific filtering is not available.",
        "Shows recently added anime series that are still unwatched."
      ]);

      qdSetSectionHelp("sec-radarr-recent", [
        "Source: Jellyfin",
        "Recently added movies that are still marked unplayed for this user.",
        "Great for finding new movies you meant to watch."
      ]);

      qdSetSectionHelp("sec-radarr-missing", [
        "Source: Radarr",
        "Upcoming: movies releasing soon.",
        "Missing: movies monitored by Radarr that are not downloaded yet."
      ]);

      qdSetSectionHelp("sec-my-requests", [
        "Source: Seerr",
        "Shows your most recent Seerr requests.",
        "Useful for checking whether something you asked for is still pending or already available."
      ]);
    }

    // --------------------------
    // Section "?" help popovers
    // --------------------------
    function closeAllHelp(){
      document.querySelectorAll(".help-pop.open").forEach(p => p.classList.remove("open"));
    }

    function wireHelpPopovers(){
      document.querySelectorAll(".section").forEach(sec => {
        const btn = sec.querySelector(".helpbtn");
        if (!btn) return;

        let pop = sec.querySelector(".help-pop");
        if (!pop){
          pop = document.createElement("div");
          pop.className = "help-pop";
          sec.querySelector(".section-head")?.appendChild(pop);
        }

        btn.addEventListener("click", (e) => {
          e.preventDefault();
          e.stopPropagation();

          const title = (sec.querySelector(".section-title h2 span")?.textContent || "Help").trim();
          const body = (btn.getAttribute("data-help") || "").trim();
          const bodyHtml = escapeHTML(body || "No help text.").replace(/\n/g, "<br>");
          pop.innerHTML = `<div class="t">${escapeHTML(title)}</div><div class="b">${bodyHtml}</div>`;

          const isOpen = pop.classList.contains("open");
          closeAllHelp();
          if (!isOpen) pop.classList.add("open");
        });
      });
    }

    const qdDefaultSectionOrder = [
      "sec-cw",
      "sec-nextup-tv",
      "sec-sonarr",
      "sec-nextup-anime",
      "sec-rem",
      "sec-latest-tv",
      "sec-latest-anime",
      "sec-radarr-recent",
      "sec-radarr-missing",
      "sec-downloads",
      "sec-my-requests",
    ];

    function qdNormalizeSectionOrder(rawOrder){
      const valid = new Set(qdDefaultSectionOrder);
      const out = [];
      (Array.isArray(rawOrder) ? rawOrder : []).forEach(v => {
        const s = String(v || "").trim();
        if (valid.has(s) && !out.includes(s)) out.push(s);
      });
      qdDefaultSectionOrder.forEach(v => {
        if (!out.includes(v)) out.push(v);
      });
      return out;
    }

    function qdApplySectionOrder(settings){
      const grid = $("#grid");
      if (!grid) return;

      let savedOrder = [];
      try{
        savedOrder = JSON.parse(String(settings?.homepage_section_order || "[]"));
      }catch(_){
        savedOrder = [];
      }

      const normalized = qdNormalizeSectionOrder(savedOrder);
      const byId = {};
      Array.from(grid.children).forEach(el => {
        if (el && el.id) byId[el.id] = el;
      });

      normalized.forEach(id => {
        if (byId[id]) grid.appendChild(byId[id]);
      });
    }

    function mountSections(){
      const grid = $("#grid");
      grid.innerHTML = [
        sectionTemplate({
          id:"sec-cw",
          title:"Continue Watching",
          subtitle:"Source: Jellyfin • Resume where you left off",
          countText:`<span id="chip-cw">–</span> item(s)`
        }),
        sectionTemplate({
          id:"sec-nextup-tv",
          title:"Next Up — Television",
          subtitle:"Scope: TV (non-Anime) • Includes your Additional TV library",
          countText:`<span id="chip-nextup-tv">–</span> item(s)`
        }),
        sectionTemplate({
          id:"sec-sonarr",
          title:"Sonarr — Upcoming • Missing",
          subtitle:"Upcoming: next 14 days • Missing: aired (last 14 days) and not downloaded",
          countText:`<span id="chip-sonarr">–</span> item(s)`
        }),
        sectionTemplate({
          id:"sec-nextup-anime",
          title:"Next Up — Anime",
          subtitle:"Scope: Anime paths only",
          countText:`<span id="chip-nextup-anime">–</span> item(s)`
        }),
        sectionTemplate({
          id:"sec-rem",
          title:"Series Remaining",
          subtitle:"Source: Jellyfin • Shows you the next episode and what’s left",
          countText:`<span id="chip-rem">–</span> item(s)`
        }),
        sectionTemplate({
          id:"sec-latest-tv",
          title:"Latest Unwatched Series",
          subtitle:"Source: Jellyfin • Recent series with unwatched episodes",
          countText:`<span id="chip-latest-tv">–</span> item(s)`
        }),
        sectionTemplate({
          id:"sec-latest-anime",
          title:"Latest Unwatched Anime",
          subtitle:"Source: Jellyfin • Latest added Anime series filtered to never-started shows",
          countText:`<span id="chip-latest-anime">–</span> item(s)`
        }),
        sectionTemplate({
          id:"sec-radarr-recent",
          title:"Latest Unwatched Movies",
          subtitle:"Source: Jellyfin • Latest added movies filtered to Unplayed",
          countText:`<span id="chip-radarr-recent">–</span> item(s)`
        }),
        sectionTemplate({
          id:"sec-radarr-missing",
          title:"Radarr — Upcoming • Missing",
          subtitle:"Movies releasing soon that are not downloaded yet",
          countText:`<span id="chip-radarr-missing">–</span> item(s)`
        }),
        sectionTemplate({
          id:"sec-my-requests",
          title:"Your Recent Requests",
          subtitle:"Your most recent Seerr requests",
          countText:`<span id="chip-my-requests">–</span> item(s)`
        }),
      ].join("");

      // Keep Continue Watching hidden until real data says otherwise.
      const qdCW = document.getElementById("sec-cw");
      if (qdCW) qdCW.style.display = "none";

      document.querySelectorAll(".section").forEach(sec => {
        const car = sec.querySelector(".carousel");
        const left = sec.querySelector(".navbtn.left");
        const right = sec.querySelector(".navbtn.right");

        function scrollByAmount(dir){
          const amount = Math.max(320, Math.floor(car.clientWidth * 0.88));
          car.scrollBy({ left: dir === "left" ? -amount : amount, behavior: "smooth" });
        }
        left.addEventListener("click", () => scrollByAmount("left"));
        right.addEventListener("click", () => scrollByAmount("right"));

        function updateArrows(){
          const maxScroll = car.scrollWidth - car.clientWidth;
          const x = car.scrollLeft;
          left.style.opacity = (x <= 4) ? "0" : "0.85";
          right.style.opacity = (x >= maxScroll - 4) ? "0" : "0.85";
          left.style.pointerEvents = (x <= 4) ? "none" : "auto";
          right.style.pointerEvents = (x >= maxScroll - 4) ? "none" : "auto";
        }
        let _qdRAF = 0;
          car.addEventListener("scroll", () => {
            updateArrows();
            if (_qdRAF) return;
            _qdRAF = requestAnimationFrame(() => {
              _qdRAF = 0;
              qdRepositionOpenMenus();
            });
          }, { passive:true });
        window.addEventListener("resize", updateArrows);
        setTimeout(updateArrows, 350);
      });
    }

    function showEmpty(secId, text){
      const sec = document.getElementById(secId);
      const car = sec.querySelector(".carousel");
      const emp = sec.querySelector(".empty");
      const err = sec.querySelector(".error");
      car.style.display = "none";
      err.style.display = "none";
      emp.style.display = "block";
      emp.textContent = text || "Nothing here.";
    }

    function showError(secId, text){
      const sec = document.getElementById(secId);
      const car = sec.querySelector(".carousel");
      const emp = sec.querySelector(".empty");
      const err = sec.querySelector(".error");
      car.style.display = "none";
      emp.style.display = "none";
      err.style.display = "block";
      err.innerHTML = `<strong>Problem:</strong> ${text}`;
    }

    function setCount(sel, n){
      const el = document.querySelector(sel);
      if (el) el.textContent = (typeof n === "number" ? String(n) : "0");
    }

    function escapeHTML(s){
        // No regex literals on purpose (avoids accidental patch mangling)
        let out = String(s ?? "");
        out = out.split("&").join("&amp;");
        out = out.split("<").join("&lt;");
        out = out.split(">").join("&gt;");
        out = out.split("\"").join("&quot;");
        out = out.split("'").join("&#039;");
        return out;
      }

function airsTonight(dateStr){
      if (!dateStr) return false;
      const d = new Date(dateStr);
      if (!Number.isFinite(d.getTime())) return false;

      const now = new Date();
      return (
        d.getFullYear() === now.getFullYear() &&
        d.getMonth() === now.getMonth() &&
        d.getDate() === now.getDate()
      );
    }

    function formatEpisodeTag(item){
      if (item.display_code) return String(item.display_code);
      const s = item.season_number ?? item.seasonNumber;
      const e = item.episode_number ?? item.episodeNumber;
      if (s === undefined || s === null || e === undefined || e === null || s === "" || e === "") return "";
      return `S${String(s).padStart(2,"0")}E${String(e).padStart(2,"0")}`;
    }

    let qdWatchingLastPayload = "";
    const qdIsAdmin = document.getElementById("deck").dataset.admin === "1";
    const qdDashboardIsAdmin = qdIsAdmin;

    function renderWatchingStrip(items){
      const strip = document.getElementById("watchingStrip");
      const body = document.getElementById("watchingStripBody");
      if (!strip || !body) return;

      const qdWatchEsc = (value) => String(value || "").replace(/[&<>"']/g, ch => ({
        "&": "&amp;",
        "<": "&lt;",
        ">": "&gt;",
        '"': "&quot;",
        "'": "&#39;"
      }[ch] || ch));

      const rows = Array.isArray(items) ? items : [];
      // Always re-render (state like pause/play may not change payload shape)
      qdWatchingLastPayload = JSON.stringify(rows);

      if (!rows.length){
        strip.classList.remove("show");
        body.innerHTML = "";
        return;
      }

      body.innerHTML = rows.map(item => {
        const user = qdWatchEsc(item.user || "Unknown user");
        const title = qdWatchEsc(item.title || "Unknown title");
        const subtitle = qdWatchEsc(item.subtitle || "");
        const rawState = String(item.state || "Playing");
        const state = qdWatchEsc(rawState);
        const progress = Math.max(0, Math.min(100, Number(item.progress_pct || 0)));
        const stateClass = rawState.toLowerCase() === "paused" ? "isPaused" : "isPlaying";

        return `
          <div class="watchingCard ${stateClass}">
            <div class="watchingUser">${user}</div>
            <div class="watchingTitle">${title}</div>
            <div class="watchingMeta">${subtitle || "&nbsp;"}</div>
            <div class="watchingProgressRow">
              <div class="watchingState">${state}</div>
              <div class="watchingProgress">
                <div class="watchingProgressBar" style="width:${progress > 0 ? progress : 0}%; min-width:${progress > 0 ? 10 : 0}px;"></div>
              </div>
              <div class="watchingProgressText">${progress}%</div>
            </div>
          </div>
        `;
      }).join("");

      strip.classList.add("show");
      updateDownloadNav();
      requestAnimationFrame(() => {
        updateDownloadNav();
        requestAnimationFrame(() => updateDownloadNav());
      });
      setTimeout(updateDownloadNav, 80);
      setTimeout(updateDownloadNav, 220);
    }

    async function refreshWatchingStrip(){
      if (!qdIsAdmin){
        renderWatchingStrip([]);
        return;
      }

      try{
        const watchingResp = await fetch("/api/jellyfin/active-sessions?limit=20", { cache: "no-store" });
        const watchingJson = await watchingResp.json().catch(() => ({ ok:false, items:[] }));
        if (watchingResp.ok && watchingJson.ok){
          renderWatchingStrip(watchingJson.items || []);
        } else {
          renderWatchingStrip([]);
        }
      }catch(_){
        renderWatchingStrip([]);
      }
    }

    function renderDownloadStrip(items){
      const strip = document.getElementById("downloadStrip");
      const body = document.getElementById("downloadStripBody");
      const count = document.getElementById("downloadCount");
      if (!strip || !body || !count) return;

      const arr = (Array.isArray(items) ? items : []).filter(Boolean);
      count.textContent = String(arr.length);

      if (!arr.length){
        body.innerHTML = "";
        strip.classList.remove("show");
        updateDownloadNav();
        requestAnimationFrame(() => updateDownloadNav());
        return;
      }

      body.innerHTML = arr.map(it => {
        const pct = (typeof it.progress === "number" && Number.isFinite(it.progress))
          ? Math.max(0, Math.min(100, it.progress))
          : null;

        const isMovie = String(it.kind || "").toLowerCase() === "movie";
        const kindLabel = isMovie ? "🎬 Movie" : "📺 TV";
        const title = isMovie ? (it.title || it.series || "Unknown") : (it.series || "Unknown");

        let code = "";
        if (isMovie){
          code = [it.year].filter(Boolean).join(" • ");
        } else {
          const epTag = formatEpisodeTag(it);
          const epTitle = String(it.title || "").trim();
          code = [epTag, epTitle].filter(Boolean).join(" • ");
        }

        const footLeft = it.status || "queued";
        const footRight = (pct !== null) ? `${pct}%` : "—";

        return `
          <div class="downloadMini ${isMovie ? "movie" : "tv"}">
            <div class="downloadMiniKind">${escapeHTML(kindLabel)}</div>
            <div class="downloadMiniTitle">${escapeHTML(title)}</div>
            <div class="downloadMiniMeta">${escapeHTML(code)}</div>
            <div class="downloadMiniBar">
              <div class="downloadMiniBarFill" style="width:${pct !== null ? pct : 0}%"></div>
            </div>
            <div class="downloadMiniFoot">
              <span>${escapeHTML(footLeft)}</span>
              <span>${escapeHTML(footRight)}</span>
            </div>
          </div>
        `;
      }).join("");

      strip.classList.add("show");
    }

    window.qdPreviewDownloadStrip = function(mode="mixed"){
      const samples = {
        single: [
          {
            kind: "tv",
            series: "JUJUTSU KAISEN",
            season_number: 3,
            episode_number: 10,
            display_code: "S03E10",
            title: "Tokyo Colony No. 1, Part 4",
            status: "downloading",
            progress: 42,
            poster_url: "/img/sonarr/series/401234.jpg"
          }
        ],
        seasonpacks: [
          {
            kind: "tv",
            series: "Stranger Things",
            season_number: 2,
            display_code: "Season 2",
            title: "9 episodes",
            status: "downloading",
            progress: 17,
            poster_url: "/img/sonarr/series/305288.jpg"
          },
          {
            kind: "tv",
            series: "Stranger Things",
            season_number: 3,
            display_code: "Season 3",
            title: "8 episodes",
            status: "downloading",
            progress: 63,
            poster_url: "/img/sonarr/series/305288.jpg"
          },
          {
            kind: "tv",
            series: "Stranger Things",
            season_number: 4,
            display_code: "Season 4",
            title: "9 episodes",
            status: "downloading",
            progress: 88,
            poster_url: "/img/sonarr/series/305288.jpg"
          }
        ],
        mixed: [
          {
            kind: "movie",
            title: "The Batman",
            year: 2022,
            status: "downloading",
            progress: 51,
            poster_url: "/img/radarr/tmdb/414906.jpg"
          },
          {
            kind: "tv",
            series: "JUJUTSU KAISEN",
            season_number: 3,
            episode_number: 10,
            display_code: "S03E10",
            title: "Tokyo Colony No. 1, Part 4",
            status: "queued",
            progress: 0,
            poster_url: "/img/sonarr/series/401234.jpg"
          },
          {
            kind: "tv",
            series: "Stranger Things",
            season_number: 2,
            display_code: "Season 2",
            title: "9 episodes",
            status: "downloading",
            progress: 17,
            poster_url: "/img/sonarr/series/305288.jpg"
          }
        ]
      };

      renderDownloadStrip(samples[mode] || samples.mixed);
    };

    window.qdClearPreviewDownloadStrip = function(){
      const strip = document.getElementById("downloadStrip");
      const body = document.getElementById("downloadStripBody");
      const count = document.getElementById("downloadCount");
      if (body) body.innerHTML = "";
      if (count) count.textContent = "0";
      if (strip) strip.classList.remove("show");
    };


    function reqStatusClass(v){
      const s = String(v || "").toLowerCase();
      if (s.includes("available")) return "available";
      if (s.includes("process")) return "processing";
      if (s.includes("pending")) return "pending";
      return "";
    }

    function prettyWhen(iso){
      if (!iso) return "";
      const d = new Date(iso);
      if (!Number.isFinite(d.getTime())) return "";
      return d.toLocaleString([], {
        month: "short",
        day: "numeric",
        hour: "numeric",
        minute: "2-digit"
      });
    }

    function requestCardHTML(it){
      const isMovie = String(it.type || "").toLowerCase() === "movie";
      const img = it.poster_url || "";
      const title = escapeHTML(it.title || "Unknown");
      const meta1 = escapeHTML(isMovie ? "Movie Request" : "TV Request");
      const meta2 = escapeHTML([
        it.season_text || "",
        prettyWhen(it.created_at) ? ("Requested " + prettyWhen(it.created_at)) : ""
      ].filter(Boolean).join(" • "));
      const pillCls = reqStatusClass(it.status);

      return `
        <div class="card" role="listitem" data-kind="seerr_request" data-sid="${escapeHTML(String(it.id || ""))}" data-mode="seerr_request">
          <div class="poster">
            ${img ? `<img loading="lazy" decoding="async" src="${escapeHTML(img)}" alt="">` : ``}
          </div>
          <div class="card-body">
            <div class="title">${title}</div>
            ${meta1 ? `<div class="meta">${meta1}</div>` : ``}
            ${meta2 ? `<div class="meta">${meta2}</div>` : ``}
            <div class="meta" style="margin-top:8px;">
              <span class="reqPill ${pillCls}">${escapeHTML(it.status || "Unknown")}</span>
            </div>
          </div>
          <div class="card-actions">
            <button class="btn ghost" type="button" data-action="menu">☰</button>
          </div>
          ${menuHTML("seerr_request", it)}
        </div>
      `;
    }

    function renderMyRequests(items){
      // Defensive dedupe: prevent duplicate Seerr request cards from rendering.
      try {
        const seen = new Set();
        items = (items || []).filter((it) => {
          const key = [
            String(it.type || "").toLowerCase(),
            String(it.tmdb_id || it.tmdbId || ""),
            String(it.tvdb_id || it.tvdbId || ""),
            String(it.title || "").trim().toLowerCase().replace(/\s+/g, " "),
            String(it.season_text || "")
          ].join("|");
          if (seen.has(key)) return false;
          seen.add(key);
          return true;
        });
      } catch (_) {
        items = items || [];
      }
      const sec = document.getElementById("sec-my-requests");
      if (!sec) return 0;

      const car = sec.querySelector(".carousel");
      const emp = sec.querySelector(".empty");
      const err = sec.querySelector(".error");

      if (!car || !emp || !err) return 0;

      car.style.display = "flex";
      emp.style.display = "none";
      err.style.display = "none";

      const arr = Array.isArray(items) ? items : [];

      if (!arr.length){
        showEmpty("sec-my-requests", "No recent Seerr requests yet.");
        return 0;
      }

      car.innerHTML = arr.map(requestCardHTML).join("");

      // Final DOM-level dedupe for My Requests carousel
      const seenCards = new Set();
      car.querySelectorAll("[data-kind='seerr_request']").forEach(card => {
        const title = card.querySelector(".title")?.textContent || "";
        const key = title.trim().toLowerCase().replace(/\s+/g, " ");
        if (seenCards.has(key)) {
          card.remove();
        } else {
          seenCards.add(key);
        }
      });

      wireMenus(car);

      setTimeout(()=> car.dispatchEvent(new Event("scroll")), 50);
      return arr.length;
    }

    // --------------------------
    // State filtering (hide/snooze)
    // --------------------------
    let STATE = { now: 0, map: {} };

    function stateKey(kind, id){ return `${kind}:${id}`; }

    function isSuppressed(kind, id){
      const k = stateKey(kind, id);
      const row = STATE.map[k];
      if (!row) return false;
      if (row.hidden) return true;
      const until = Number(row.snooze_until || 0);
      return until > (STATE.now || 0);
    }

    async function loadState(){
      const j = await fetchJSON("/api/state/list");
      STATE.now = j.now || Math.floor(Date.now()/1000);
      STATE.map = j.state || {};
    }

    async function doHide(kind, id){
      await fetchJSON("/api/state/hide", {
        method:"POST",
        headers: {"Content-Type":"application/json"},
        body: JSON.stringify({kind: kind, item_id: id})
      });
      STATE.map[stateKey(kind,id)] = {kind, item_id:id, hidden:true, snooze_until:0};
    }

    async function doSnooze(kind, id, seconds){
      const j = await fetchJSON("/api/state/snooze", {
        method:"POST",
        headers: {"Content-Type":"application/json"},
        body: JSON.stringify({kind: kind, item_id: id, seconds: seconds})
      });
      STATE.map[stateKey(kind,id)] = {kind, item_id:id, hidden:false, snooze_until: j.snooze_until || 0};
    }

    // --------------------------
    // Menu positioning helpers
    // --------------------------
    function closeAllMenus(){
      document.querySelectorAll(".menu.open").forEach(m => {
        m.classList.remove("open");
        m.style.left = "";
        m.style.top = "";
        m.style.right = "";
        m.style.bottom = "";
        m.style.width = "";
        m.style.maxWidth = "";
        m.style.maxHeight = "";
        m.style.overflowY = "";
        m.style.position = "";
        m.style.zIndex = "";

        // Restore detached mobile menu back to its original parent
        if (m._qdDetachedParent){
          const parent = m._qdDetachedParent;
          const next = m._qdDetachedNextSibling || null;
          try{
            if (next && next.parentNode === parent){
              parent.insertBefore(m, next);
            } else {
              parent.appendChild(m);
            }
          }catch(_){}
          m._qdDetachedParent = null;
          m._qdDetachedNextSibling = null;
        }

        m._qdAnchorBtn = null;
        m._qdAnchorCard = null;
        m._qdAnchor = null;
      });
    }

    function showMenuNearButton(menuEl, btnEl){
      menuEl.classList.add("open");
      menuEl._qdAnchorBtn = btnEl;
      menuEl._qdAnchorCard = btnEl ? btnEl.closest(".card") : null;

      // Mobile: detach to body and use a bottom-sheet style menu
      if (window.innerWidth <= 768){
        if (!menuEl._qdDetachedParent){
          menuEl._qdDetachedParent = menuEl.parentNode;
          menuEl._qdDetachedNextSibling = menuEl.nextSibling;
          document.body.appendChild(menuEl);
        }

        menuEl.style.position = "fixed";
        menuEl.style.zIndex = "10100";
        menuEl.style.left = "12px";
        menuEl.style.right = "12px";
        menuEl.style.top = "auto";
        menuEl.style.bottom = "calc(env(safe-area-inset-bottom, 0px) + 12px)";
        menuEl.style.width = "auto";
        menuEl.style.maxWidth = "none";
        menuEl.style.maxHeight = "min(60vh, 420px)";
        menuEl.style.overflowY = "auto";
        return;
      }

      // Desktop: anchor near the button
      menuEl.style.position = "fixed";
      menuEl.style.zIndex = "9999";

      const rect = btnEl.getBoundingClientRect();
      const pad = 10;

      let left = rect.left;
      let top = rect.bottom + 8;

      const mw = menuEl.offsetWidth || 220;
      const mh = menuEl.offsetHeight || 220;

      left = Math.max(pad, Math.min(left, window.innerWidth - mw - pad));
      top  = Math.max(pad, Math.min(top,  window.innerHeight - mh - pad));

      menuEl.style.left = `${left}px`;
      menuEl.style.top  = `${top}px`;
      menuEl.style.right = "";
      menuEl.style.bottom = "";
      menuEl.style.width = "";
      menuEl.style.maxWidth = "";
      menuEl.style.maxHeight = "";
      menuEl.style.overflowY = "";
    }

      // ---- QD: keep context menus attached on scroll/resize ----
      function qdRepositionOpenMenus(){
        document.querySelectorAll(".menu.open").forEach(m => {
          // Mobile: keep detached bottom-sheet placement stable
          if (window.innerWidth <= 768){
            if (!m._qdDetachedParent){
              m._qdDetachedParent = m.parentNode;
              m._qdDetachedNextSibling = m.nextSibling;
              document.body.appendChild(m);
            }

            m.style.position = "fixed";
            m.style.zIndex = "10100";
            m.style.left = "12px";
            m.style.right = "12px";
            m.style.top = "auto";
            m.style.bottom = "calc(env(safe-area-inset-bottom, 0px) + 12px)";
            m.style.width = "auto";
            m.style.maxWidth = "none";
            m.style.maxHeight = "min(60vh, 420px)";
            m.style.overflowY = "auto";
            return;
          }

          const a = m._qdAnchorBtn;
          if (!a || !document.contains(a)) return;
          try { showMenuNearButton(m, a); } catch(e) {}
        });
      }


    // --------------------------
    // Card + menu
    // --------------------------
    function menuHTML(kind, item){
      const id = item.item_id || item.episode_id || item.series_id || item.id || item._key || "";
      const canJellyfin = kind.startsWith("jellyfin_");
      const canSeries = canJellyfin && (item.item_id);
      const canSonarr = (kind === "sonarr_episode" && item.series_id);
      const canRadarr = ((kind === "radarr_movie") && (item.tmdb_id || item.tmdbId || item.tmdb));
      const canSeerrService = (kind === "seerr_request" && item.service_url);
      const seerrIsMovie = String(item.type || "").toLowerCase() === "movie";
      const seerrOpenLabel = seerrIsMovie ? "Open in Radarr" : "Open in Sonarr";

      const isEpisodeHideMenu = (kind === "sonarr_episode" || kind === "jellyfin_episode");
      const seriesHideKind =
        kind === "sonarr_episode" ? "sonarr_series" :
        kind === "jellyfin_episode" ? "jellyfin_series" : "";

      const seriesHideId = String(
        item.series_id ||
        item.seriesId ||
        item.series_item_id ||
        item.seriesItemId ||
        item.series_item ||
        ""
      );

      return `
        <div class="menu"
             data-menu-for="${escapeHTML(id)}"
             data-sonarr-series-id="${canSonarr ? escapeHTML(item.series_id) : ""}"
             data-sonarr-series-slug="${canSonarr ? escapeHTML(item.series_slug || "") : ""}"
             data-series-hide-kind="${seriesHideKind ? escapeHTML(seriesHideKind) : ""}"
             data-series-hide-id="${seriesHideId ? escapeHTML(seriesHideId) : ""}"
             data-radarr-tmdb-id="${canRadarr ? escapeHTML(String(item.tmdb_id || item.tmdbId || item.tmdb)) : ""}"
             data-service-url="${canSeerrService ? escapeHTML(item.service_url || "") : ""}">
          ${canSeries ? `<button data-act="open-series"><span>Open Series</span><span class="muted">↗</span></button>` : ``}
          ${canJellyfin ? `<button data-act="mark-played"><span>Mark Played</span><span class="muted">✓</span></button>` : ``}
          <button data-act="snooze" data-seconds="86400"><span>Snooze 24h</span><span class="muted">⏱</span></button>
          <button data-act="snooze" data-seconds="604800"><span>Snooze 7d</span><span class="muted">⏱</span></button>
          <button data-act="snooze" data-seconds="2592000"><span>Snooze 30d</span><span class="muted">⏱</span></button>
          ${(isEpisodeHideMenu && seriesHideKind && seriesHideId) ? `<button data-act="hide-series"><span>Hide Series</span><span class="muted">✕</span></button>` : ``}
          ${isEpisodeHideMenu ? `<button data-act="hide-episode"><span>Hide Episode</span><span class="muted">✕</span></button>` : `<button data-act="hide"><span>Hide</span><span class="muted">✕</span></button>`}
          ${canSonarr ? `<button data-act="open-sonarr"><span>Open in Sonarr</span><span class="muted">↗</span></button>` : ``}
          ${canRadarr ? `<button data-act="open-radarr"><span>Open in Radarr</span><span class="muted">↗</span></button>` : ``}
          ${canSeerrService ? `<button data-act="open-service"><span>${escapeHTML(seerrOpenLabel)}</span><span class="muted">↗</span></button>` : ``}
        </div>
      `;
    }

  // --- NEW: Sonarr "newly arrived" glow ---
  // We define "new" as: aired within the last NEW_EP_HOURS and not marked as missing.
  const NEW_EP_HOURS = 48;

  function isRecentlyAired(airRaw, hours){
    if (!airRaw) return false;
    const t = new Date(airRaw).getTime();
    if (!Number.isFinite(t)) return false;
    const ageMs = Date.now() - t;
    return ageMs >= 0 && ageMs <= (hours * 60 * 60 * 1000);
  }

  function qdGroupSonarrCards(items){
    const src = Array.isArray(items) ? items : [];
    const groups = new Map();
    const ordered = [];

    const toDayKey = (v) => {
      const s = String(v || "").trim();
      return s ? s.slice(0, 10) : "";
    };

    const toNum = (v) => {
      const n = Number(v);
      return Number.isFinite(n) ? n : null;
    };

    const uniqSorted = (arr) =>
      [...new Set((arr || []).filter(v => Number.isFinite(v)))].sort((a, b) => a - b);

    src.forEach((raw, idx) => {
      const item = { ...(raw || {}) };
      const seriesKey = String(item.series_id || item.series || item.series_slug || "").trim();
      const dayKey = toDayKey(item.air_date_utc || item.airDateUtc || item.airDate);

      if (!seriesKey){
        item._episode_count = 1;
        item._grouped = false;
        item._group_key = `single::${idx}`;
        groups.set(item._group_key, item);
        ordered.push(item._group_key);
        return;
      }

      // Group same-series same-day episodes together regardless of current missing/upcoming state.
      // Then keep the grouped card "missing" if ANY child episode is still missing.
      const key = `${seriesKey}::${dayKey || "nodate"}`;

      if (!groups.has(key)){
        const seasonNum = toNum(item.season_number ?? item.seasonNumber);
        const episodeNum = toNum(item.episode_number ?? item.episodeNumber);

        groups.set(key, {
          ...item,
          _group_key: key,
          _grouped: false,
          _episode_count: 1,
          _season_numbers: seasonNum !== null ? [seasonNum] : [],
          _episode_numbers: episodeNum !== null ? [episodeNum] : [],
          _missing: !!item._missing,
        });
        ordered.push(key);
        return;
      }

      const g = groups.get(key);

      // Preserve explicit finale metadata across stacked episodes.
      const currentFinale = String(g.finale_type || "").trim().toLowerCase();
      const incomingFinale = String(item.finale_type || "").trim().toLowerCase();

      if (incomingFinale === "series"){
        g.finale_type = "series";
      } else if (incomingFinale === "season" && currentFinale !== "series"){
        g.finale_type = "season";
      }

      g._episode_count = Number(g._episode_count || 1) + 1;

      const seasonNum = toNum(item.season_number ?? item.seasonNumber);
      const episodeNum = toNum(item.episode_number ?? item.episodeNumber);

      if (seasonNum !== null) g._season_numbers.push(seasonNum);
      if (episodeNum !== null) g._episode_numbers.push(episodeNum);

      if (!g.poster_url && item.poster_url) g.poster_url = item.poster_url;
      if (!g.series && item.series) g.series = item.series;
      if (!g.series_id && item.series_id) g.series_id = item.series_id;
      if (!g.series_slug && item.series_slug) g.series_slug = item.series_slug;

      // Keep grouped card missing if any child episode is missing.
      g._missing = !!g._missing || !!item._missing;

      const gAir = String(g.air_date_utc || g.airDateUtc || g.airDate || "");
      const iAir = String(item.air_date_utc || item.airDateUtc || item.airDate || "");

      if (g._missing){
        if (iAir && (!gAir || iAir > gAir)){
          g.air_date_utc = item.air_date_utc || item.airDateUtc || item.airDate;
        }
      } else {
        if (iAir && (!gAir || iAir < gAir)){
          g.air_date_utc = item.air_date_utc || item.airDateUtc || item.airDate;
        }
      }
    });

    return ordered.map((key) => {
      const g = groups.get(key);
      const count = Number(g._episode_count || 1);
      const seasons = uniqSorted(g._season_numbers || []);
      const episodes = uniqSorted(g._episode_numbers || []);

      if (count > 1){
        g._grouped = true;
        g.title = `${count} episodes`;

        if (seasons.length === 1 && episodes.length >= 2){
          g._episode_label = `S${seasons[0]}E${episodes[0]}–E${episodes[episodes.length - 1]}`;
        } else if (seasons.length === 1 && episodes.length === 1){
          g._episode_label = `S${seasons[0]}E${episodes[0]}`;
        } else if (seasons.length > 1){
          g._episode_label = `${seasons.length} seasons • ${count} episodes`;
        } else {
          g._episode_label = `${count} episodes`;
        }
      }

      delete g._season_numbers;
      delete g._episode_numbers;
      return g;
    });
  }

  function cardHTML(item, mode){
      const img = item.primary_image_url || item.poster_url || item.poster || item.image_url || "";
      const rawTitle = item.title || item.series || item.movie_title || "Untitled";
      const title = (mode === "sonarr" && !item._missing && airsTonight(item.air_date_utc || item.airDateUtc || item.airDate))
        ? `<span class="airsTonightDot" title="Airs tonight"></span>${escapeHTML(rawTitle)}`
        : escapeHTML(rawTitle);

      const isRemaining = (mode === "rem");
      const isSonarrMissing = (mode === "sonarr" && !!item._missing);
      const isRadarrMissing = (mode === "radarr_missing" && !!item._released_missing);

      
      // Sonarr: just aired (last 48h) soft glow (but not if Missing)
      const airRaw = item.air_date_utc || item.airDateUtc || item.airDate || item.premiere_date;
      const isJustAired = (mode === "sonarr" || mode === "nextup_tv" || mode === "nextup_anime") && isRecentlyAired(airRaw, 48);
// Glow for newly arrived Sonarr episodes (recently aired)
      const isNewEp = (mode === "sonarr" || mode === "nextup_tv" || mode === "nextup_anime") && isRecentlyAired(item.air_date_utc || item.airDateUtc || item.airDate || item.premiere_date, NEW_EP_HOURS);

      let sonarrBadge = "";
      if (mode === "sonarr"){
        const seasonNum = Number(item.season_number ?? item.seasonNumber);
        const episodeNum = Number(item.episode_number ?? item.episodeNumber);
        const finaleType = String(item.finale_type || "").toLowerCase();

        // Premiere wins over finale.
        // Finale badges require explicit Sonarr metadata.
        if (seasonNum === 1 && episodeNum === 1){
          sonarrBadge = "Series Premiere";
        } else if (episodeNum === 1){
          sonarrBadge = "Season Premiere";
        } else if (finaleType === "series"){
          sonarrBadge = "Series Finale";
        } else if (finaleType === "season"){
          sonarrBadge = "Season Finale";
        }
      }

      const sonarrBadgeKind = sonarrBadge.includes("Premiere") ? "premiere" : "finale";
      const sonarrBadgeHtml = sonarrBadge
        ? `<div class="eventBadge ${sonarrBadgeKind}">${escapeHTML(sonarrBadge)}</div>`
        : "";

      let cardClass = (isSonarrMissing || isRadarrMissing)
        ? (isRemaining ? "card small missing" : "card missing")
        : (isRemaining ? "card small" : "card");

      
      if (isJustAired && !isSonarrMissing){ cardClass += " justAired"; }

      if (sonarrBadge === "Season Finale") cardClass += " eventFinale";
      if (sonarrBadge === "Series Finale") cardClass += " eventSeriesFinale";

if (isNewEp && !isSonarrMissing) cardClass += " newEp";
const meta1 =
        mode === "radarr_recent"
          ? (item.year ? String(item.year) : "")
          : mode === "radarr_missing"
            ? (() => {
                const raw = item.release_date || item.physicalRelease || item.digitalRelease || item.inCinemas || "";
                if (!raw) return item.year ? String(item.year) : "";
                try {
                  return new Date(raw).toLocaleDateString(undefined, { month:"short", day:"numeric", year:"numeric" });
                } catch {
                  return item.year ? String(item.year) : "";
                }
              })()
          : (item.series && item.title ? item.series : (item.series || ""));

      // Remaining count (lots of possible field names, so we try a bunch)
      const remCount =
        (typeof item.remaining_episodes === "number" ? item.remaining_episodes :
        typeof item.remaining === "number" ? item.remaining :
        typeof item.remaining_eps === "number" ? item.remaining_eps :
        typeof item.episodes_remaining === "number" ? item.episodes_remaining :
        typeof item.remaining_count === "number" ? item.remaining_count :
        typeof item.count_remaining === "number" ? item.count_remaining :
        typeof item.unwatched_count === "number" ? item.unwatched_count :
        null);

      // ✅ FIX 1: Sonarr meta line should include Air date again
      const meta2 =
        mode === "rem"
          ? (remCount !== null ? `${remCount} episode${remCount===1?"":"s"} left • ${item.season_watched_episodes ?? 0}/
${item.season_total_episodes ?? "?"} watched` : "")
        : mode === "radarr_missing"
          ? (() => {
              const raw = item.release_date || item.physicalRelease || item.digitalRelease || item.inCinemas || "";
              let label = item._released_missing ? "Missing" : "Upcoming";
              if (!raw) return label;
              try {
                const d = new Date(raw);
                if (!Number.isFinite(d.getTime())) return label;
                const when = d.toLocaleDateString(undefined, { month:"short", day:"numeric" });
                return `${label} • ${when}`;
              } catch {
                return label;
              }
            })()
        : mode === "sonarr"
          ? (() => {
              const s = item.season_number ?? "?";
              const e = item.episode_number ?? "?";
              const t = (item.title || "").trim();
              const airRaw = item.air_date_utc || item.airDateUtc || item.airDate;
              const epCount = Number(item._episode_count || 0);
              const grouped = epCount > 1 || !!item._grouped;

              let air = "";
              try {
                if (airRaw) {
                  air = new Date(airRaw).toLocaleDateString(undefined, { month:"short", day:"numeric" });
                }
              } catch {}

              const kind = item._missing ? "Missing" : "Upcoming";
              const left = air ? `${kind} • ${air}` : kind;

              let right = "";
              if (grouped){
                right = String(item._episode_label || `${epCount} episodes`).trim();
              } else {
                right = `S${s}E${e}${t ? " • " + t : ""}`;
              }

              return [left, right].filter(Boolean).join(" • ").trim();
            })()
        : (item.season && item.episode ? `${item.season} • E${item.episode}` :
           item.premiere_date ? `Air: ${new Date(item.premiere_date).toLocaleDateString()}` :
           item.air_date_utc ? `Air: ${new Date(item.air_date_utc).toLocaleString()}` :
           item.date_added ? `Added: ${new Date(item.date_added).toLocaleDateString()}` :
           "");

      // Next episode line for Series Remaining
      const meta3 = (() => {
        if (mode !== "rem") return "";
        const seasonStr = (item.season ?? "").toString();
        const mm = seasonStr.match(/(\d+)/);
        const sNum = mm ? parseInt(mm[1], 10) : null;
        const eNum = (typeof item.episode === "number") ? item.episode : null;
        const nTitle = (item.next_title ? String(item.next_title) : "").trim();

        const pad2 = (n) => String(n).padStart(2,"0");
        if (sNum !== null && eNum !== null){
          return `Next: S${pad2(sNum)}E${pad2(eNum)}${nTitle ? " " + nTitle : ""}`.trim();
        }
        if (nTitle) return `Next: ${nTitle}`;
        return "";
      })();

      let qdMeta2 = meta2;
      let qdMeta3 = meta3;

      if (mode === "rem" && typeof item.unwatched_count === "number") {
        const s = item.latest_season_number;
        const e = item.latest_episode_number;
        const newest = (s !== undefined && s !== null && e !== undefined && e !== null)
          ? `Newest: S${String(s).padStart(2,"0")}E${String(e).padStart(2,"0")}`
          : "";

        qdMeta2 = `${item.unwatched_count} unwatched episode${item.unwatched_count===1?"":"s"}${newest ? " • " + newest : ""}`;

        const d = item.latest_added ? new Date(item.latest_added) : null;
        qdMeta3 = (d && Number.isFinite(d.getTime()))
          ? ("Latest added: " + d.toLocaleDateString())
          : "";
      }

      let progress = null;
      if (typeof item.progress_percent === "number") {
        progress = item.progress_percent;
      } else if (typeof (item.series_progress_pct ?? item.season_progress_pct) === "number") {
        progress = (item.series_progress_pct ?? item.season_progress_pct);
      }

      const showProgress = (mode === "cw" || mode === "rem");



      const primaryLink = item.jellyfin_web_url || "";
      const playLink = (item.item_id && primaryLink && primaryLink.includes("/web/index.html#/details?id="))
        ? primaryLink.replace("/web/index.html#/details?id=", "/web/index.html#!/video.html?id=")
        : primaryLink;

      const hideOpen = (mode === "sonarr" || mode === "radarr_missing");
      const openBtn = hideOpen ? `` : (playLink ? `<a class="btn primary" href="${playLink}" target="_blank" rel="
noopener">Play</a>` : `<span class="btn primary" style="opacity:.55;cursor:default;">Play</span>`);

      let kind = "misc";
      let sid = "";

      if (mode === "sonarr"){
        kind = "sonarr_episode";
        sid = String(item.episode_id || "");
      } else if (mode.startsWith("radarr")){
        kind = "radarr_movie";
        sid = String(item.item_id || item.id || item.tmdb_id || item.tmdbId || "");
      } else if (mode === "rem"){
        kind = "remaining_series";
        sid = String(item.series_id || item.series || item.item_id || "");
      } else {
        kind = "jellyfin_episode";
        sid = String(item.item_id || "");
      }

      const sonarrUrl = (mode === "sonarr" && item.series_id) ? `__SONARR__${item.series_id}` : "";
      const radarrUrl = (mode === "radarr_missing" && item.tmdb_id) ? `__RADARR__${item.tmdb_id}` : "";

      return `
        <div class="${cardClass}" role="listitem" data-kind="${escapeHTML(kind)}" data-sid="${escapeHTML(sid)}" data-mode="${escapeHTML(mode)}">
          <div class="poster">
            ${img ? `<img loading="lazy" decoding="async" src="${escapeHTML(img)}" alt="">` : ``}
          </div>
          <div class="card-body">
            <div class="title">${title}</div>
            ${sonarrBadgeHtml}
            ${meta1 ? `<div class="meta">${escapeHTML(meta1)}</div>` : ``}
            ${qdMeta2 ? `<div class="meta">${escapeHTML(qdMeta2)}</div>` : ``}
            ${qdMeta3 ? `<div class="meta">${escapeHTML(qdMeta3)}</div>` : ``}
            ${(showProgress && progress !== null) ? `
              <div class="bar" title="${Number(progress).toFixed(1)}%">
                <span style="width:${Math.max(0, Math.min(100, progress))}%"></span>
              </div>
            ` : ``}
          </div>
          <div class="card-actions">
            <button class="btn ghost" type="button" data-action="menu">☰</button>
            ${openBtn}
          </div>
          ${menuHTML(kind, {...item, _menu_id: sid, _sonarr: sonarrUrl, _radarr: radarrUrl})}
        </div>
      `;
    }

    function renderCards(secId, items, mode){
      const sec = document.getElementById(secId);
      const car = sec.querySelector(".carousel");
      const emp = sec.querySelector(".empty");
      const err = sec.querySelector(".error");

      car.style.display = "flex";
      emp.style.display = "none";
      err.style.display = "none";

      if (!items || !items.length){
        showEmpty(secId, "Nothing here right now.");
        return 0;
      }

      const filtered = items.filter(it => {
        let kind = "misc";
        let sid = "";
        let seriesKind = "";
        let seriesSid = "";

        if (mode === "sonarr"){
          kind = "sonarr_episode";
          sid = String(it.episode_id || "");
          seriesKind = "sonarr_series";
          seriesSid = String(it.series_id || "");
        } else if (mode.startsWith("radarr")){
          kind = "radarr_movie";
          sid = String(it.item_id || it.id || it.tmdb_id || it.tmdbId || "");
        } else if (mode === "rem"){
          kind = "remaining_series";
          // ✅ FIX 2: use series_id so hide/snooze matches DB keying
          sid = String(it.series_id || it.series || it.item_id || "");
        } else {
          kind = "jellyfin_episode";
          sid = String(it.item_id || "");
          seriesKind = "jellyfin_series";
          seriesSid = String(it.series_id || it.seriesId || it.series_item_id || it.seriesItemId || "");
        }

        if (sid && isSuppressed(kind, sid)) return false;
        if (seriesKind && seriesSid && isSuppressed(seriesKind, seriesSid)) return false;
        return true;
      });

      if (!filtered.length){
        showEmpty(secId, "Everything here is hidden / snoozed for now.");
        return 0;
      }

      car.innerHTML = filtered.map(it => cardHTML(it, mode)).join("");

      wireMenus(car);

      setTimeout(()=> car.dispatchEvent(new Event("scroll")), 50);
      return filtered.length;
    }

    function wireMenus(root){
      root.querySelectorAll('button[data-action="menu"]').forEach(btn=>{
        btn.addEventListener("click", (e)=>{
          e.preventDefault();
          e.stopPropagation();

          const card = btn.closest(".card");
          const menu = card.querySelector(".menu");
          const wasOpen = menu.classList.contains("open");

          closeAllMenus();
          if (!wasOpen) showMenuNearButton(menu, btn);
        });
      });

      root.querySelectorAll(".menu button[data-act]").forEach(mbtn=>{
        mbtn.addEventListener("click", async (e)=>{
          e.preventDefault();
          e.stopPropagation();

          const menu = mbtn.closest(".menu");
          const card = mbtn.closest(".card") || (menu && menu._qdAnchorCard) || null;
          if (!card) {
            console.warn("Menu action lost card context", { act: mbtn.getAttribute("data-act") });
            return;
          }

          const kind = card.getAttribute("data-kind");
          const sid = card.getAttribute("data-sid");

          const act = mbtn.getAttribute("data-act");

          try{
            if (act === "hide"){
              await doHide(kind, sid);
              card.remove();
              closeAllMenus();
              return;
            }

            if (act === "hide-episode"){
              await doHide(kind, sid);
              card.remove();
              closeAllMenus();
              return;
            }

            if (act === "hide-series"){
              const seriesKind = (menu && menu.getAttribute("data-series-hide-kind")) || "";
              const seriesId = (menu && menu.getAttribute("data-series-hide-id")) || "";

              if (seriesKind && seriesId){
                await doHide(seriesKind, seriesId);

                document.querySelectorAll(".card").forEach(c => {
                  const sid =
                    c.getAttribute("data-series-id") ||
                    c.getAttribute("data-sonarr-series-id") ||
                    c.getAttribute("data-jellyfin-series-id") ||
                    "";

                  if (sid && sid === seriesId){
                    c.remove();
                  }
                });

                card.remove();
              }

              closeAllMenus();
              return;
            }

            if (act === "snooze"){
              const seconds = Number(mbtn.getAttribute("data-seconds") || "0");
              await doSnooze(kind, sid, seconds);
              card.remove();
              closeAllMenus();
              return;
            }

            if (act === "mark-played"){
              await fetchJSON("/api/jellyfin/mark-played", {
                method:"POST",
                headers: {"Content-Type":"application/json"},
                body: JSON.stringify({item_id: sid})
              });
              card.remove();
              closeAllMenus();

              // Invalidate any stale in-flight dashboard refresh and force a fresh one
              qdLoadAllGeneration++;
              setTimeout(() => { try { loadAll(); } catch(_) {} }, 120);
              setTimeout(() => { try { loadAll(); } catch(_) {} }, 1400);

              return;
            }

            if (act === "open-series"){
              const qdWin = qdOpenDeferredWindow();
              const j = await fetchJSON(`/api/jellyfin/open-series?item_id=${encodeURIComponent(sid)}`);
              if (j && j.url) qdNavigateDeferredWindow(qdWin, j.url);
              else if (qdWin && !qdWin.closed) qdWin.close();
              closeAllMenus();
              return;
            }

            if (act === "open-sonarr"){
              const seriesId = (menu && menu.getAttribute("data-sonarr-series-id")) || "";
              if (seriesId){
                const qdWin = qdOpenDeferredWindow();
                const s = await fetchJSON("/settings/api");
                const base = String((s.sonarr_url || "")).replace(/\/+$/,"");
                const seriesSlug = (menu && menu.getAttribute("data-sonarr-series-slug")) || "";
                const target = String((seriesSlug || seriesId) || "").trim();
                if (base && target) qdNavigateDeferredWindow(qdWin, `${base}/series/${target}`);
                else if (qdWin && !qdWin.closed) qdWin.close();
              }
              closeAllMenus();
              return;
            }

          
              if (act === "open-radarr"){
                const tmdbId = (menu && menu.getAttribute("data-radarr-tmdb-id")) || "";
                if (tmdbId){
                  const qdWin = qdOpenDeferredWindow();
                  const s = await fetchJSON("/settings/api");
                  const base = String((s.radarr_url || "")).replace(/\/+$/,"");
                  if (base) qdNavigateDeferredWindow(qdWin, `${base}/movie/${tmdbId}`);
                  else if (qdWin && !qdWin.closed) qdWin.close();
                }
                closeAllMenus();
                return;
              }

              if (act === "open-service"){
                const serviceUrl = (menu && menu.getAttribute("data-service-url")) || "";
                if (serviceUrl) window.open(serviceUrl, "_blank", "noopener");
                closeAllMenus();
                return;
              }
} catch(err){
            console.error(err);
            closeAllMenus();
            alert("Action failed. Check container logs.");
          }
        });
      });
    }
      document.addEventListener("click", () => { closeAllMenus(); closeAllHelp(); });

      // Mobile Safari helper:
      // if a detached bottom-sheet menu button gets touchend, explicitly trigger click()
      let qdLastMenuTouchTs = 0;

      document.addEventListener("touchend", (e) => {
        if (window.innerWidth > 768) return;

        const btn = e.target && e.target.closest ? e.target.closest(".menu button[data-act]") : null;
        if (!btn) return;

        // prevent the touch from turning into weird outside-click behavior
        e.preventDefault();
        e.stopPropagation();

        const now = Date.now();
        if (now - qdLastMenuTouchTs < 350) return;
        qdLastMenuTouchTs = now;

        // trigger the existing click handler path
        setTimeout(() => {
          try { btn.click(); } catch(_) {}
        }, 0);
      }, { passive: false });


      // QD: keep menus attached on ANY scroll (scroll events don't bubble)
      const qdOnAnyScroll = (e) => {
        try{
          if (window.innerWidth <= 768){
            closeAllMenus();
          } else {
            qdRepositionOpenMenus();
          }
        }catch(_){}

        // Only close help on "page-ish" scroll; avoid closing it because a carousel moved
        const t = e && e.target;
        if (t === document || t === document.documentElement || t === document.body || t === window) {
          closeAllHelp();
        }
      };

      window.addEventListener("resize", qdOnAnyScroll, { passive:true });
      window.addEventListener("scroll", qdOnAnyScroll, { passive:true });

      // capture:true is the key: we see scrolls from any overflow container (carousels, etc.)
      document.addEventListener("scroll", qdOnAnyScroll, { passive:true, capture:true });
window.addEventListener("scroll", () => {
      if (window.innerWidth <= 768){
        closeAllMenus();
      } else {
        qdRepositionOpenMenus();
      }
    }, { passive:true });

    document.addEventListener("scroll", () => {
      if (window.innerWidth <= 768){
        closeAllMenus();
      } else {
        qdRepositionOpenMenus();
      }
      closeAllHelp();
    }, { passive:true });

    let qdLoadAllGeneration = 0;

    async function qdTimedFetch(label, fn){
      const t0 = performance.now();
      try{
        const out = await fn();
        const ms = Math.round(performance.now() - t0);
        console.log(`[qd-load] ${label}: ${ms}ms`);
        return out;
      }catch(e){
        const ms = Math.round(performance.now() - t0);
        console.warn(`[qd-load] ${label} FAILED after ${ms}ms`, e);
        throw e;
      }
    }

    function getJellyfinPlayBase(){
      try{
        const s = window.__qdSettings || {};
        let base = String(s.jellyfin_play_base_url || "").trim();
        if (!base) base = String(s.jellyfin_url || "").trim();
        return base.replace(/\/+$/, "");
      }catch(_){
        return "";
      }
    }

    async function loadAll(){
      const qdGen = ++qdLoadAllGeneration;
      try{
        setStatus(null, "Ready");
        await loadState();
        if (qdGen !== qdLoadAllGeneration) return;

          
          // ---- QD_LIMITS: pull carousel limits from settings ----
          const cfg = await qdTimedFetch("settings", () => fetchJSON("/settings/api"));
const L = {
            cw: Number(cfg.limit_continue_watching ?? 12),
            tv: Number(cfg.limit_nextup_tv ?? 60),
            an: Number(cfg.limit_nextup_anime ?? 60),
            rem: Number(cfg.limit_series_remaining ?? 30),
            ltv: Number(cfg.limit_latest_unwatched_tv ?? 10),
            lta: Number(cfg.limit_latest_unwatched_anime ?? 10),
            rr: Number(cfg.limit_radarr_recent ?? 10),
            ru: Number(cfg.limit_radarr_upcoming ?? 15),
            rm: Number(cfg.limit_radarr_missing ?? 15),
            su: Number(cfg.limit_sonarr_upcoming ?? 60),
            sm: Number(cfg.limit_sonarr_missing ?? 60),
            dl: Number(cfg.limit_download_activity ?? 12),
            sr: Number(cfg.limit_seerr_requests ?? 10),
          };
          const clamp = (n, d) => (Number.isFinite(n) && n >= 1 && n <= 120) ? n : d;
          L.cw = clamp(L.cw, 12); L.tv = clamp(L.tv, 60); L.an = clamp(L.an, 60); L.rem = clamp(L.rem, 30); L.ltv = clamp(L.ltv, 10); L.lta = clamp(L.lta, 10);
          L.rr = clamp(L.rr, 10); L.ru = clamp(L.ru, 15); L.rm = clamp(L.rm, 15); L.su = clamp(L.su, 60); L.sm = clamp(L.sm, 60); L.dl = clamp(L.dl, 12); L.sr = (Number.isFinite(L.sr) && L.sr >= 1 && L.sr <= 40) ? L.sr : 10;
          const hideDownloadActivity = String(cfg.hide_download_activity ?? "").trim().toLowerCase() === "1";

          if (qdGen !== qdLoadAllGeneration) return;
          qdApplySectionHelp(cfg);
          const flags = qdApplyProviderVisibility(cfg);

          if (!flags.hasJellyfin && !flags.hasSonarr && !flags.hasRadarr && !flags.hasSeerr){
            qdShowWelcomeSetupCard();
            setStatus(true, "Waiting for services to be configured");
            document.dispatchEvent(new Event("deck:loaded"));
            return;
          }

const [
          cw,
          nextupSplit,
          remaining,
          latestSplit,
          radarrRecent,
          radarrMissing,
          sonarrUpcoming,
          sonarrMissing,
          sonarrQueue,
          radarrQueue,
          myRequests
        ] = await Promise.all([
          flags.hasJellyfin && flags.prefs.show_sec_cw
            ? qdTimedFetch("jellyfin/continue-watching", () => fetchJSON(`/api/jellyfin/continue-watching?limit=${L.cw}`))
            : Promise.resolve({ items: [] }),

          flags.hasJellyfin
            ? qdTimedFetch("jellyfin/nextup/split", () => fetchJSON(`/api/jellyfin/nextup/split?limit=${Math.max(L.tv, L.an)}`))
            : Promise.resolve({ tv_items: [], anime_items: [] }),

          flags.hasJellyfin
            ? qdTimedFetch("jellyfin/series-remaining", () => fetchJSON(`/api/jellyfin/series-remaining?limit=${L.rem}`)).catch(e => { console.warn("series-remaining failed", e); return { items: [] }; })
            : Promise.resolve({ items: [] }),

          flags.hasJellyfin
            ? qdTimedFetch("jellyfin/latest-unwatched-split", () => fetchJSON(`/api/jellyfin/latest-unwatched-split?tv_limit=${L.ltv}&anime_limit=${L.lta}`)).catch(e => { console.warn("latest-unwatched failed", e); return { tv_items: [], anime_items: [] }; })
            : Promise.resolve({ tv_items: [], anime_items: [] }),

          flags.hasRadarr
            ? qdTimedFetch("radarr/recent-unwatched", () => fetchJSON(`/api/radarr/recent-unwatched?limit=${L.rr}`))
            : Promise.resolve({ items: [] }),

          flags.hasRadarr
            ? qdTimedFetch("radarr/upcoming-missing", () => fetchJSON(`/api/radarr/upcoming-missing?days=365&limit=120`))
            : Promise.resolve({ items: [] }),

          flags.hasSonarr
            ? qdTimedFetch("sonarr/upcoming", () => fetchJSON(`/api/sonarr/upcoming?days=14&limit=${L.su}`))
            : Promise.resolve({ items: [] }),

          flags.hasSonarr
            ? qdTimedFetch("sonarr/missing", () => fetchJSON(`/api/sonarr/missing?days=14&limit=${L.sm}`))
            : Promise.resolve({ items: [] }),

          (!hideDownloadActivity && flags.hasSonarr)
            ? qdTimedFetch("sonarr/queue-summary", () => fetchJSON(`/api/sonarr/queue-summary?page_size=${L.dl}`)).catch(() => ({ items: [] }))
            : Promise.resolve({ items: [] }),

          (!hideDownloadActivity && flags.hasRadarr)
            ? qdTimedFetch("radarr/queue-summary", () => fetchJSON(`/api/radarr/queue-summary?page_size=${L.dl}`)).catch(() => ({ items: [] }))
            : Promise.resolve({ items: [] }),

          flags.hasSeerr
            ? qdTimedFetch("seerr/my-requests", () => fetchJSON(`/api/seerr/my-requests?take=${L.sr}`)).catch(() => ({ items: [] }))
            : Promise.resolve({ items: [] }),
        ]);
        if (qdGen !== qdLoadAllGeneration) return;

        const cwItems = cw.items || cw.Items || [];
        const remItems = remaining.items || remaining.Items || [];
        const ltvItems = latestSplit.tv_items || latestSplit.tv || latestSplit.items || latestSplit.Items || [];
        const tvItems = nextupSplit.tv_items || nextupSplit.tv || nextupSplit.television || [];
        const animeItems = nextupSplit.anime_items || nextupSplit.anime || [];
        const ltaItems = latestSplit.anime_items || latestSplit.anime || [];
        const rrItems = radarrRecent.items || radarrRecent.Items || [];
        const allRadarrItems = radarrMissing.items || radarrMissing.Items || [];

        const _nowMs = Date.now();

        const ruItemsAll = allRadarrItems.filter((m) => {
          const raw = m.release_date || m.releaseDate || m.digitalRelease || m.physicalRelease || m.inCinemas;
          if (!raw) return false;
          const ms = new Date(raw).getTime();
          return Number.isFinite(ms) && ms > _nowMs;
        });

        const rmItemsAll = allRadarrItems.filter((m) => {
          const raw = m.release_date || m.releaseDate || m.digitalRelease || m.physicalRelease || m.inCinemas;
          if (!raw) return false;
          const ms = new Date(raw).getTime();
          return Number.isFinite(ms) && ms <= _nowMs;
        });

        const ruLimit = Number.isFinite(Number(L.ru)) ? Number(L.ru) : 15;
        const rmLimit = Number.isFinite(Number(L.rm)) ? Number(L.rm) : 15;

        const ruItems = ruItemsAll.slice(0, ruLimit).map(x => ({ ...x, _released_missing: false }));
        const rmItems = rmItemsAll.slice(0, rmLimit).map(x => ({ ...x, _released_missing: true }));
        const combinedRadarrItems = [...rmItems, ...ruItems];
        const suItems = sonarrUpcoming.items || sonarrUpcoming.Items || [];
        const smItems = sonarrMissing.items || sonarrMissing.Items || [];
        const qItems = sonarrQueue.items || sonarrQueue.Items || [];
        const qMovieItems = radarrQueue.items || radarrQueue.Items || [];
        const reqItems = myRequests.items || myRequests.Items || [];
        const qMerged = [...qItems, ...qMovieItems].sort((a, b) => {
          const ap = (typeof a.progress === "number") ? a.progress : -1;
          const bp = (typeof b.progress === "number") ? b.progress : -1;
          return bp - ap;
        }).slice(0, L.dl);

        try {
          await refreshWatchingStrip();

          const strip = document.getElementById("downloadStrip");
          const body = document.getElementById("downloadStripBody");
          const count = document.getElementById("downloadCount");

          if (!qdDashboardIsAdmin){
            if (body) body.innerHTML = "";
            if (count) count.textContent = "0";
            if (strip) strip.classList.remove("show");
          } else if (hideDownloadActivity){
            if (body) body.innerHTML = "";
            if (count) count.textContent = "0";
            if (strip) strip.classList.remove("show");
          } else {
            renderDownloadStrip(qMerged);
          }
        } catch (e) {
          console.warn("download strip failed", e);
        }

        try {
          await loadApprovalStrip();
        } catch (e) {
          console.warn("approval strip failed", e);
        }

        const combinedSonarr = qdGroupSonarrCards([
          ...smItems.map(x => ({...x, _missing:true})),
          ...suItems.map(x => ({...x, _missing:false})),
        ]);

        const nCW = renderCards("sec-cw", cwItems, "cw");
        {
          const sec = document.getElementById("sec-cw");
          if (sec) sec.style.display = flags.prefs.show_sec_cw && nCW > 0 ? "" : "none";
        }

        const nTV = renderCards("sec-nextup-tv", tvItems, "nextup_tv");
        const nSO = renderCards("sec-sonarr", combinedSonarr, "sonarr");
        const nAN = flags.hasAnime ? renderCards("sec-nextup-anime", animeItems, "nextup_anime") : 0;
const nREM = renderCards("sec-rem", remItems, "rem");
        const nLTV = renderCards("sec-latest-tv", ltvItems, "rem");
        const nLTA = flags.hasAnime ? renderCards("sec-latest-anime", ltaItems, "rem") : 0;
        const nRR = renderCards("sec-radarr-recent", rrItems, "radarr_recent");
        const nRM = renderCards("sec-radarr-missing", combinedRadarrItems, "radarr_missing");
        console.log("QD reqItems", reqItems);
        const nREQ = renderMyRequests(reqItems);

        setCount("#chip-cw", nCW);
        setCount("#chip-nextup-tv", nTV);
        setCount("#chip-sonarr", nSO);
        if (flags.hasAnime) setCount("#chip-nextup-anime", nAN);
setCount("#chip-rem", nREM);
        setCount("#chip-latest-tv", nLTV);
        if (flags.hasAnime) setCount("#chip-latest-anime", nLTA);
        setCount("#chip-radarr-recent", nRR);
        setCount("#chip-radarr-missing", nRM);
        setCount("#chip-my-requests", nREQ);

        if (qdGen !== qdLoadAllGeneration) return;
        
        setStatus(true, "All systems go");
        document.dispatchEvent(new Event("deck:loaded"));
      } catch (e){
        
        console.error(e);
        setStatus(false, "Session expired / API error");
        showError("sec-cw", `${escapeHTML(e.message)} <br><br>If you were logged out, refresh and log back in.`);
      }
    }

    // Boot
    mountSections();
    bindDownloadNav();
    wireHelpPopovers();
    let discoverWarmStarted = false;

    async function warmDiscoverInBackground(){
      if (discoverWarmStarted) return;

      try{
        const warmKey = "qd_discover_warm_started_v1";
        if (sessionStorage.getItem(warmKey) === "1") return;

        const runWarm = async () => {
          if (discoverWarmStarted) return;
          discoverWarmStarted = true;
          sessionStorage.setItem(warmKey, "1");

          try{
            await fetch("/api/discover/warm", {
              method: "POST",
              headers: { "Content-Type": "application/json" },
              cache: "no-store"
            });
          }catch(e){
            console.warn("discover warm failed", e);
          }
        };

        const scheduleWarm = () => {
          if ("requestIdleCallback" in window){
            requestIdleCallback(() => {
              setTimeout(runWarm, 0);
            }, { timeout: 12000 });
          } else {
            setTimeout(runWarm, 8000);
          }
        };

        // Give dashboard time to finish its own initial fetch/render first
        setTimeout(scheduleWarm, 4000);
      }catch(e){
        console.warn("discover warm scheduling failed", e);
      }
    }

    loadAll();
    if (qdIsAdmin){
      refreshWatchingStrip();
      setInterval(() => { if(!document.hidden) refreshWatchingStrip() }, 5000);
    } else {
      renderWatchingStrip([]);
    }
    warmDiscoverInBackground();
      // ---- QD_AUTO_REFRESH: refresh feeds every 60s (no full page reload) ----
      const QD_REFRESH_MS = 60_000;
      let qdRefreshTimer = null;
      let qdRefreshInFlight = false;

      async function qdRefreshTick(){
        if (document.hidden || qdRefreshInFlight) return;
        qdRefreshInFlight = true;
        try{
          // Don't fight with an open menu; keep UX stable
          closeAllMenus();
          closeAllHelp();
          await loadAll();
        }catch(e){
          console.warn("Auto-refresh failed:", e);
        }finally{
          qdRefreshInFlight = false;
        }
      }

      qdRefreshTimer = setInterval(qdRefreshTick, QD_REFRESH_MS);

      // Refresh when tab becomes visible again (nice when you come back to it)
      document.addEventListener("visibilitychange", () => {
        if (!document.hidden) qdRefreshTick();
      });
      // ----------------------------------------------------------------------

  

// ---- QD: Legend popover ----
function wireLegend(){
  const btn = document.getElementById("legendBtn");
  const pop = document.getElementById("legendPop");
  if (!btn || !pop) return;

  function close(){
    pop.classList.remove("open");
    pop.setAttribute("aria-hidden","true");
  }
  function open(){
    pop.classList.add("open");
    pop.setAttribute("aria-hidden","false");
  }

  btn.addEventListener("click", (e) => {
    e.preventDefault();
    e.stopPropagation();
    pop.classList.contains("open") ? close() : open();
  });

  document.addEventListener("click", close);
  window.addEventListener("keydown", (e) => { if (e.key === "Escape") close(); });
}


// ---- QD: right-click opens the same menu ----
function showMenuAtPoint(menuEl, x, y){
  if (!menuEl) return;
  menuEl.classList.add("open");
  menuEl.style.position = "fixed";
  menuEl.style.zIndex = "9999";

  const pad = 10;
  const mw = menuEl.offsetWidth || 220;
  const mh = menuEl.offsetHeight || 220;

  const left = Math.max(pad, Math.min(x, window.innerWidth - mw - pad));
  const top  = Math.max(pad, Math.min(y, window.innerHeight - mh - pad));

  menuEl.style.left = `${left}px`;
  menuEl.style.top  = `${top}px`;
}

(function wireRightClickMenus(){
  document.addEventListener("contextmenu", (e) => {
    const card = e.target.closest(".card");
    if (!card) return;

    const menu = card.querySelector(".menu");
    if (!menu) return;

    e.preventDefault();
    e.stopPropagation();

    try { closeAllMenus(); } catch(_e) {}
    showMenuAtPoint(menu, e.clientX, e.clientY);
  });
})();



// ---- QD: boot (legend) ----

    function qdGetProviderFlags(settings){
      const hasJellyfin = !!(
        (settings?.jellyfin_url || "").trim() &&
        settings?.jellyfin_configured_key &&
        (settings?.jellyfin_user || "").trim()
      );

      const hasSonarr = !!(
        (settings?.sonarr_url || "").trim() &&
        settings?.sonarr_configured_key
      );

      const hasRadarr = !!(
        (settings?.radarr_url || "").trim() &&
        settings?.radarr_configured_key
      );

      const hasSeerr = !!(
        (settings?.seerr_url || "").trim() &&
        settings?.seerr_configured_key
      );

      const hasAnime = hasJellyfin && !!(
        (settings?.anime_path || settings?.anime_paths || settings?.animePath || "").trim()
      );

      return { hasJellyfin, hasSonarr, hasRadarr, hasSeerr, hasAnime };
    }

    function qdApplyProviderVisibility(settings){
      const flags = qdGetProviderFlags(settings);
      const byId = (id) => document.getElementById(id);

      const toggle = (id, on) => {
        const el = byId(id);
        if (el) el.style.display = on ? "" : "none";
      };

      
      qdApplySectionOrder(settings);

      const isOn = (v, defaultOn = true) => {
        const raw = String(v ?? (defaultOn ? "1" : "")).trim().toLowerCase();
        return ["1","true","yes","on"].includes(raw);
      };

      const prefs = {
        show_sec_cw: isOn(settings.show_sec_cw),
        show_sec_nextup_tv: isOn(settings.show_sec_nextup_tv),
        show_sec_sonarr: isOn(settings.show_sec_sonarr),
        show_sec_nextup_anime: isOn(settings.show_sec_nextup_anime),
        show_sec_rem: isOn(settings.show_sec_rem),
        show_sec_latest_tv: isOn(settings.show_sec_latest_tv),
        show_sec_latest_anime: isOn(settings.show_sec_latest_anime),
        show_sec_radarr_recent: isOn(settings.show_sec_radarr_recent),
        show_sec_radarr_missing: isOn(settings.show_sec_radarr_missing),
        show_sec_downloads: isOn(settings.show_sec_downloads),
        show_sec_my_requests: isOn(settings.show_sec_my_requests),
      };

      // Continue Watching is special:
      // do not auto-show it here, because loadAll() decides based on real item count.
      // We only force-hide it when Jellyfin/prefs disable it.
      if (!(flags.hasJellyfin && prefs.show_sec_cw)){
        toggle("sec-cw", false);
      }

      toggle("sec-nextup-tv", flags.hasJellyfin && prefs.show_sec_nextup_tv);
      toggle("sec-rem", flags.hasJellyfin && prefs.show_sec_rem);
      toggle("sec-latest-tv", flags.hasJellyfin && prefs.show_sec_latest_tv);

      toggle("sec-nextup-anime", flags.hasAnime && prefs.show_sec_nextup_anime);
      toggle("sec-latest-anime", flags.hasAnime && prefs.show_sec_latest_anime);

      toggle("sec-sonarr", flags.hasSonarr && prefs.show_sec_sonarr);

      toggle("sec-radarr-recent", flags.hasRadarr && prefs.show_sec_radarr_recent);
      toggle("sec-radarr-missing", flags.hasRadarr && prefs.show_sec_radarr_missing);

      toggle("sec-downloads", (flags.hasSonarr || flags.hasRadarr) && prefs.show_sec_downloads);
      toggle("sec-my-requests", flags.hasSeerr && prefs.show_sec_my_requests);

      return {...flags, prefs};
    }

    function qdShowWelcomeSetupCard(){
      const grid = document.getElementById("grid");
      if (!grid) return;

      grid.innerHTML = `
        <section class="section">
          <div class="section-head">
            <div class="section-title">
              <h2><span>Welcome to QueueDeck</span></h2>
              <div class="sub">Your dashboard has not been configured yet.</div>
            </div>
          </div>

          <div class="empty" style="display:block;">
            <div style="max-width:720px; line-height:1.6;">
              <div style="font-size:16px; margin-bottom:10px;">
                An administrator needs to configure your media services before QueueDeck can build your dashboard.
              </div>
              <div style="opacity:.82; margin-bottom:14px;">
                Once services are connected, QueueDeck will automatically show sections such as:
              </div>
              <div style="display:grid; gap:8px; opacity:.9;">
                <div>• Jellyfin → Continue Watching, Next Up, Series Remaining, Latest Unwatched</div>
                <div>• Sonarr → Upcoming / Missing TV</div>
                <div>• Radarr → Upcoming / Missing Movies</div>
                <div>• Seerr → Search / Request + Recent Requests</div>
              </div>
              <div style="margin-top:16px;">
                <a class="btn primary" href="/settings">Open Settings</a>
              </div>
            </div>
          </div>
        </section>
      `;
    }


function qdSeerrEscape(s){
  return String(s || "").replace(/[&<>"']/g, m => ({
    "&":"&amp;","<":"&lt;",">":"&gt;",'"':"&quot;","'":"&#39;"
  }[m]));
}

function qdOpenDeferredWindow(){
  try{
    const w = window.open("", "_blank");
    return w || null;
  }catch(_){
    return null;
  }
}

function qdNavigateDeferredWindow(w, url){
  try{
    if (w && !w.closed){
      try{ w.opener = null; }catch(_){}
      w.location.replace(url);
      return true;
    }
  }catch(_){}
  try{
    const w2 = window.open(url, "_blank");
    if (w2){
      try{ w2.opener = null; }catch(_){}
      return true;
    }
  }catch(_){}
  return false;
}

function qdApprovalEscape(s){
  return String(s || "").replace(/[&<>"']/g, m => ({
    "&":"&amp;","<":"&lt;",">":"&gt;",'"':"&quot;","'":"&#39;"
  }[m]));
}

async function qdActOnApproval(reqId, action){
  const url = action === "approve"
    ? `/api/seerr/request/${reqId}/approve`
    : `/api/seerr/request/${reqId}/decline`;

  const r = await fetch(url, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
  });

  const j = await r.json().catch(() => ({}));
  if (!r.ok || !j.ok){
    throw new Error(j.error || ("HTTP " + r.status));
  }
  return j;
}

function renderApprovalStrip(items){
  const strip = document.getElementById("approvalStrip");
  const body = document.getElementById("approvalStripBody");
  const count = document.getElementById("approvalCount");
  if (!strip || !body || !count) return;

  const rows = Array.isArray(items) ? items : [];
  count.textContent = `${rows.length} pending`;

  if (!rows.length){
    body.innerHTML = "";
    strip.classList.remove("show");
    return;
  }

  body.innerHTML = rows.map(item => {
    const poster = item.poster_url
      ? `<img class="approvalPoster" src="${qdApprovalEscape(item.poster_url)}" alt="">`
      : `<div class="approvalPoster"></div>`;

    const media = String(item.media_type || "").toLowerCase() === "tv" ? "TV" : "Movie";

    return `
      <div class="approvalCard" data-approval-id="${qdApprovalEscape(item.id)}">
        ${poster}
        <div class="approvalMain">
          <div class="approvalTitle">${qdApprovalEscape(item.title || "Untitled")}</div>
          <div class="approvalMeta">${media} • Requested by ${qdApprovalEscape(item.requested_by || "Unknown")}</div>
          <div class="approvalActions">
            <button class="btn secondary" type="button" data-approve-request="${qdApprovalEscape(item.id)}">Approve</button>
            <button class="btn secondary" type="button" data-decline-request="${qdApprovalEscape(item.id)}">Deny</button>
          </div>
        </div>
      </div>
    `;
  }).join("");

  strip.classList.add("show");

  body.querySelectorAll("[data-approve-request]").forEach(btn => {
    btn.addEventListener("click", async () => {
      const reqId = String(btn.getAttribute("data-approve-request") || "").trim();
      if (!reqId) return;
      btn.disabled = true;
      const card = btn.closest(".approvalCard");
      try{
        await qdActOnApproval(reqId, "approve");
        if (card) card.remove();
        const remaining = body.querySelectorAll(".approvalCard").length;
        count.textContent = `${remaining} pending`;
        if (!remaining) strip.classList.remove("show");
      }catch(e){
        console.error(e);
        btn.disabled = false;
        alert("Approve failed: " + (e.message || e));
      }
    });
  });

  body.querySelectorAll("[data-decline-request]").forEach(btn => {
    btn.addEventListener("click", async () => {
      const reqId = String(btn.getAttribute("data-decline-request") || "").trim();
      if (!reqId) return;
      btn.disabled = true;
      const card = btn.closest(".approvalCard");
      try{
        await qdActOnApproval(reqId, "decline");
        if (card) card.remove();
        const remaining = body.querySelectorAll(".approvalCard").length;
        count.textContent = `${remaining} pending`;
        if (!remaining) strip.classList.remove("show");
      }catch(e){
        console.error(e);
        btn.disabled = false;
        alert("Decline failed: " + (e.message || e));
      }
    });
  });
}

async function loadApprovalStrip(){
  const strip = document.getElementById("approvalStrip");
  const body = document.getElementById("approvalStripBody");
  const count = document.getElementById("approvalCount");
  if (!strip || !body || !count) return;

  try{
    const r = await fetch("/api/seerr/pending-requests?take=12", { cache: "no-store" });
    const j = await r.json().catch(() => ({}));

    if (!r.ok || !j.ok || !j.admin){
      body.innerHTML = "";
      count.textContent = "0";
      strip.classList.remove("show");
      return;
    }

    renderApprovalStrip(j.requests || []);
  }catch(e){
    console.warn("approval strip failed", e);
    body.innerHTML = "";
    count.textContent = "0";
    strip.classList.remove("show");
  }
}

function qdSeerrStatusLabel(v){
  const n = Number(v);
  if (Number.isNaN(n)) return v ? String(v) : "";
  if (n === 1) return "Unknown";
  if (n === 2) return "Pending";
  if (n === 3) return "Processing";
  if (n === 4) return "Partially Available";
  if (n === 5) return "Available";
  return "Status " + String(v);
}

function qdOpenSeerrSearch(){
  const modal = document.getElementById("qdSeerrSearchModal");
  if (modal) {
    modal.style.display = "flex";
    const input = document.getElementById("qdSeerrQuery");
    if (input) {
      input.focus();
      const q = String(input.value || "").trim();
      if (q.length >= 2) {
        qdSeerrSearch(q);
      }
    }
  }
}

function qdCloseSeerrSearch(){
  const modal = document.getElementById("qdSeerrSearchModal");
  if (modal) modal.style.display = "none";
}

let qdSeerrTvDestinations = [];
let qdSeerrPendingTvItem = null;

async function qdSeerrLoadTvDestinations(){
  try {
    const r = await fetch("/api/seerr/tv-destinations", { cache: "no-store" });
    const j = await r.json().catch(() => ({}));
    if (r.ok && j.ok && Array.isArray(j.destinations)) {
      qdSeerrTvDestinations = j.destinations;
    } else {
      qdSeerrTvDestinations = [];
    }
  } catch (e) {
    qdSeerrTvDestinations = [];
  }
}

function qdSeerrOpenTvChoice(item){
  qdSeerrPendingTvItem = item;

  const modal = document.getElementById("qdSeerrTvChoiceModal");
  const title = document.getElementById("qdSeerrTvChoiceTitle");
  const list = document.getElementById("qdSeerrTvChoiceList");

  if (!modal || !title || !list) return;

  title.textContent = "Choose TV destination for " + (item.title || "show");
  list.innerHTML = "";

  const dests = Array.isArray(qdSeerrTvDestinations) ? qdSeerrTvDestinations : [];
  for (const d of dests) {
    const btn = document.createElement("button");
    btn.type = "button";
    btn.className = "btn";
    btn.style.textAlign = "left";
    btn.style.padding = "12px 14px";
    btn.innerHTML = `
      <div style="font-weight:700;">${qdSeerrEscape(d.label || d.key || "Destination")}</div>
      <div style="font-size:12px; opacity:.72; margin-top:4px;">
        Root: ${qdSeerrEscape(d.rootFolder || "")}
        • Profile ID: ${qdSeerrEscape(d.profileId || "")}
        • Server ID: ${qdSeerrEscape(d.serverId || "")}
      </div>
    `;
    btn.addEventListener("click", () => qdSeerrSendRequest(item, d.key || "tv"));
    list.appendChild(btn);
  }

  modal.style.display = "flex";
}

function qdSeerrCloseTvChoice(){
  const modal = document.getElementById("qdSeerrTvChoiceModal");
  if (modal) modal.style.display = "none";
  qdSeerrPendingTvItem = null;
}

async function qdSeerrSendRequest(item, forcedDestination=null){
  const status = document.getElementById("qdSeerrStatus");
  try {
    const body = {
      mediaType: item.media_type,
      mediaId: item.tmdb_id
    };

    if (item.media_type === "tv") {
      body.destination = forcedDestination || "tv";
      if (item.tvdb_id) body.tvdbId = item.tvdb_id;
    }

    const r = await fetch("/api/seerr/request", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(body)
    });

    const j = await r.json().catch(() => ({}));

    if (!r.ok || !j.ok) {
      const errText = String(j.error || j.message || ("HTTP " + r.status));
      const bodyText = String(j.body || "");
      const combined = (errText + " " + bodyText).toLowerCase();

      if (combined.includes("already exists") || combined.includes("already requested")) {
        status.textContent = "Already requested.";
        return;
      }

      const extra = j.body ? (" — " + j.body) : "";
      status.textContent = "Request failed: " + errText + extra;
      return;
    }

    if (item.media_type === "tv") {
      qdSeerrCloseTvChoice();
    }

    status.textContent = "Request sent for " + (item.title || "item") + ".";
    await qdSeerrSearch(document.getElementById("qdSeerrQuery")?.value || "");
  } catch (e) {
    status.textContent = "Request failed: " + (e.message || e);
  }
}

function qdSeerrDedupeResults(items){
  const seen = new Set();
  return (Array.isArray(items) ? items : []).filter((item) => {
    const key = [
      String(item.media_type || "").toLowerCase(),
      String(item.tmdb_id || ""),
      String(item.tvdb_id || ""),
      String(item.title || "").trim().toLowerCase().replace(/\s+/g, " "),
      String(item.year || "")
    ].join("|");
    if (seen.has(key)) return false;
    seen.add(key);
    return true;
  });
}

function qdSeerrResultCard(item){
  const poster = item.poster_url || "";
  const year = item.year || "";
  const mediaType = item.media_type === "tv" ? "TV" : "Movie";
  const requested = !!(item.request && item.request.id);
  const status = qdSeerrStatusLabel(item.status || item.status4k || "");
  const title = qdSeerrEscape(item.title || "");
  const resultKey = `${item.media_type || ""}:${item.tmdb_id || item.title || ""}:${item.year || ""}`;

  let badge = "";
  if (requested) {
    badge = '<div data-seerr-badge="1" style="margin-top:6px; font-size:12px; color:#9fe3a7;">Already Requested</div>';
  } else if (status) {
    badge = '<div data-seerr-badge="1" style="margin-top:6px; font-size:12px; color:#9ecbff;">' + qdSeerrEscape(status) + '</div>';
  } else {
    badge = '<div data-seerr-badge="1" style="margin-top:6px; font-size:12px; color:#9ecbff;">&nbsp;</div>';
  }

  const btnStyle = requested
    ? 'margin-top:10px; width:100%; min-height:46px; border-radius:16px; border:1px solid rgba(255,255,255,.10); background:rgba(255,255,255,.06); color:rgba(255,255,255,.72); font-weight:800; font-size:14px; cursor:not-allowed; box-shadow:inset 0 1px 0 rgba(255,255,255,.04), 0 8px 22px rgba(0,0,0,.18);'
    : 'margin-top:10px; width:100%; min-height:46px; border-radius:16px; border:1px solid rgba(255,255,255,.10); background:linear-gradient(135deg, #7c5cff, #4ea1ff); color:#fff; font-weight:800; font-size:14px; cursor:pointer; box-shadow:inset 0 1px 0 rgba(255,255,255,.08), 0 10px 26px rgba(0,0,0,.22);';

  return `
    <div data-seerr-card="1" data-seerr-key="${qdSeerrEscape(resultKey)}" data-title="${title}" data-year="${qdSeerrEscape(year)}" data-media-type="${qdSeerrEscape(item.media_type || "")}" data-tmdb-id="${qdSeerrEscape(item.tmdb_id || "")}" data-imdb-id="${qdSeerrEscape(item.imdb_id || "")}" data-tvdb-id="${qdSeerrEscape(item.tvdb_id || "")}" style="background:rgba(255,255,255,.04); border:1px solid rgba(255,255,255,.10); border-radius:16px; padding:10px;">
      <div style="aspect-ratio:2/3; overflow:hidden; border-radius:12px; background:rgba(255,255,255,.03); display:flex; align-items:center; justify-content:center;">
        ${poster ? `<img src="${poster}" alt="${title}" style="width:100%; height:100%; object-fit:cover;">` : `<div style="opacity:.45; font-size:12px;">No Poster</div>`}
      </div>
      <div style="margin-top:10px; font-size:15px; font-weight:800; line-height:1.25;">${title}</div>
      <div style="margin-top:4px; font-size:12px; opacity:.78;">${qdSeerrEscape(mediaType)}${year ? " • " + qdSeerrEscape(year) : ""}</div>
      ${badge}
      <button type="button" data-seerr-request="${item.tmdb_id}" data-seerr-type="${item.media_type}" style="${btnStyle}" ${requested ? "disabled" : ""}>
        ${requested ? "Already Requested" : (item.media_type === "tv" ? "Request TV" : "Request")}
      </button>
    </div>
  `;
}


function qdSeerrRemoveDuplicateCards(){
  const seen = new Set();
  document.querySelectorAll("[data-seerr-card='1']").forEach(card => {
    const key = [
      String(card.getAttribute("data-media-type") || "").toLowerCase(),
      String(card.getAttribute("data-tmdb-id") || ""),
      String(card.getAttribute("data-tvdb-id") || ""),
      String(card.getAttribute("data-title") || "").trim().toLowerCase().replace(/\s+/g, " "),
      String(card.getAttribute("data-year") || "")
    ].join("|");

    if (seen.has(key)) {
      card.remove();
    } else {
      seen.add(key);
    }
  });
}

async function qdSeerrHydrateSearchState(){
  const box = document.getElementById("qdSeerrResults");
  if (!box) return;

  const cards = [...box.querySelectorAll("[data-seerr-card='1']")];
  if (!cards.length) return;

  const items = cards.map(card => ({
    key: String(card.getAttribute("data-seerr-key") || ""),
    title: String(card.getAttribute("data-title") || ""),
    year: String(card.getAttribute("data-year") || ""),
    media_type: String(card.getAttribute("data-media-type") || "").toLowerCase(),
    tmdb_id: String(card.getAttribute("data-tmdb-id") || ""),
    imdb_id: String(card.getAttribute("data-imdb-id") || ""),
    tvdb_id: String(card.getAttribute("data-tvdb-id") || "")
  }));

  try{
    const r = await fetch("/api/discover/library-state", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ items })
    });

    const j = await r.json().catch(() => ({}));
    if (!r.ok || !j.ok || !j.items) return;

    cards.forEach(card => {
      const key = String(card.getAttribute("data-seerr-key") || "");
      const hit = j.items[key] || {};
      const btn = card.querySelector("[data-seerr-request]");
      const badge = card.querySelector("[data-seerr-badge='1']");
      if (!btn || !badge) return;

      if (hit.in_library){
        btn.disabled = true;
        btn.textContent = "In Library";
        btn.style.background = "rgba(80,200,120,.16)";
        btn.style.borderColor = "rgba(120,220,150,.28)";
        btn.style.color = "#dff7e7";
        btn.style.cursor = "not-allowed";
        badge.textContent = "In Library";
        badge.style.color = "#9fe3a7";
      } else if (hit.in_sonarr || hit.in_radarr){
        btn.disabled = true;
        btn.textContent = "Already Requested";
        btn.style.background = "rgba(255,255,255,.06)";
        btn.style.borderColor = "rgba(255,255,255,.10)";
        btn.style.color = "rgba(255,255,255,.72)";
        btn.style.cursor = "not-allowed";
        badge.textContent = "Already Requested";
        badge.style.color = "#9fe3a7";
      }
    });
  }catch(_){
  }
}

async function qdSeerrSearch(q){
  const status = document.getElementById("qdSeerrStatus");
  const box = document.getElementById("qdSeerrResults");
  if (!status || !box) return;

  q = String(q || "").trim();

  if (q.length < 2) {
    box.innerHTML = "";
    status.textContent = "Type 2+ characters to search.";
    return;
  }

  status.textContent = "Searching...";
  box.innerHTML = "";

  try {
    const r = await fetch("/api/seerr/search?q=" + encodeURIComponent(q), { cache: "no-store" });
    const j = await r.json().catch(() => ({}));

    if (!r.ok || j.ok === false) {
      status.textContent = "Search failed: " + (j.error || ("HTTP " + r.status));
      return;
    }

    if (j.configured === false) {
      status.textContent = "Seerr is not configured for this user.";
      return;
    }

    const items = Array.isArray(j.results) ? j.results : [];
    if (!items.length) {
      status.textContent = "No results.";
      return;
    }

    status.textContent = "Found " + items.length + " result" + (items.length === 1 ? "" : "s") + ".";
    box.innerHTML = qdSeerrDedupeResults(items).map(qdSeerrResultCard).join("");
    qdSeerrRemoveDuplicateCards();
    await qdSeerrHydrateSearchState();

    box.querySelectorAll("[data-seerr-request]").forEach(btn => {
      const id = String(btn.getAttribute("data-seerr-request") || "");
      const item = items.find(x => String(x.tmdb_id) === id);
      if (!item || btn.disabled) return;
      btn.addEventListener("click", () => {
        if (item.media_type === "tv") {
          qdSeerrOpenTvChoice(item);
        } else {
          qdSeerrSendRequest(item);
        }
      });
    });

  } catch (e) {
    status.textContent = "Search failed: " + (e.message || e);
  }
}


document.addEventListener("DOMContentLoaded", () => {
  // Legend removed for now; help will move to per-section tooltips.

  qdSeerrLoadTvDestinations();

  const qdSearchInputReset = document.getElementById("qdSeerrQuery");
  const qdSearchResultsReset = document.getElementById("qdSeerrResults");
  const qdSearchStatusReset = document.getElementById("qdSeerrStatus");
  if (qdSearchInputReset) qdSearchInputReset.value = "";
  if (qdSearchResultsReset) qdSearchResultsReset.innerHTML = "";
  if (qdSearchStatusReset) qdSearchStatusReset.textContent = "Type 2+ characters to search.";

  const qdOpenBtn = document.getElementById("qdOpenSeerrSearch");
  const qdCloseBtn = document.getElementById("qdCloseSeerrSearch");
  const qdModal = document.getElementById("qdSeerrSearchModal");
  const qdInput = document.getElementById("qdSeerrQuery");
  const qdTvChoiceModal = document.getElementById("qdSeerrTvChoiceModal");
  const qdTvChoiceClose = document.getElementById("qdSeerrTvChoiceClose");

  if (qdOpenBtn) qdOpenBtn.addEventListener("click", qdOpenSeerrSearch);
  if (qdCloseBtn) qdCloseBtn.addEventListener("click", qdCloseSeerrSearch);
  if (qdTvChoiceClose) qdTvChoiceClose.addEventListener("click", qdSeerrCloseTvChoice);

  if (qdModal) {
    qdModal.addEventListener("click", (e) => {
      if (e.target === qdModal) qdCloseSeerrSearch();
    });
  }

  if (qdTvChoiceModal) {
    qdTvChoiceModal.addEventListener("click", (e) => {
      if (e.target === qdTvChoiceModal) qdSeerrCloseTvChoice();
    });
  }

  if (qdInput) {
    let qdTimer;
    qdInput.addEventListener("input", () => {
      clearTimeout(qdTimer);
      qdTimer = setTimeout(() => qdSeerrSearch(qdInput.value), 350);
    });
  }
});

