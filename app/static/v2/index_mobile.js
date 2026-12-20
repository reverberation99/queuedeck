
function qdArray(obj, ...keys){
  for (const k of keys){
    const v = obj?.[k];
    if (Array.isArray(v)) return v;
  }
  return [];
}

function qdImageForItem(it){
  return (
    it.primary_image_url ||
    it.poster_url ||
    it.poster ||
    it.image ||
    it.image_url ||
    it.thumb ||
    it.thumbnail ||
    ""
  );
}

function qdSeriesForItem(it){
  return it.series || it.series_title || "";
}

function qdTitleForItem(it){
  return it.title || it.Name || "";
}

function qdMetaForItem(it){
  const parts = [];
  if (it.season) parts.push(it.season);
  if (it.episode) parts.push("E" + it.episode);
  if (it.episode_tag && !parts.length) parts.push(it.episode_tag);
  if (it.countdown) parts.push(it.countdown);
  if (it.year && !parts.length) parts.push(String(it.year));
  if (it.status && !parts.length) parts.push(String(it.status));
  return parts.join(" • ");
}

function qdLinkForItem(it){
  return it.jellyfin_web_url || it.open_url || it.radarr_url || it.sonarr_url || "#";
}

function toggle(id, arr){
  const el = document.getElementById(id);
  if (!el) return;
  const show = Array.isArray(arr) && arr.length > 0;
  el.style.display = show ? "" : "none";
}

function render(id, items, opts={}){
  const el = document.getElementById(id);
  if (!el) return;

  const arr = Array.isArray(items) ? items : [];
  const showProgress = !!opts.showProgress;

  if (!arr.length){
    el.innerHTML = "";
    return;
  }

  el.innerHTML = arr.map(it => {
    const img = qdImageForItem(it);
    const series = qdSeriesForItem(it);
    const title = qdTitleForItem(it);
    const meta = qdMetaForItem(it);
    const href = qdLinkForItem(it);
    const pct = Number(it.progress_percent || it.progress || 0);

    return `
      <a class="card" href="${href}">
        <img class="poster" src="${img}" alt="">
        <div class="cardOverlay">
          ${series ? `<div class="cardSeries">${series}</div>` : ``}
          <div class="cardTitle">${title}</div>
          ${meta ? `<div class="cardMeta">${meta}</div>` : ``}
          ${showProgress ? `
            <div class="cardProgress">
              <div class="cardProgressFill" style="width:${Math.max(0, Math.min(100, pct))}%"></div>
            </div>
          ` : ``}
        </div>
      </a>
    `;
  }).join("");
}

function renderDownloads(id, items){
  const el = document.getElementById(id);
  if (!el) return;

  const arr = Array.isArray(items) ? items : [];
  if (!arr.length){
    el.innerHTML = "";
    return;
  }

  el.innerHTML = arr.map(it => `
    <div class="downloadCard">
      <div class="downloadKind">${it._kind || "Download"}</div>
      <div class="downloadTitle">${it.series || it.title || "Item"}</div>
      ${it.status ? `<div class="downloadMeta">${it.status}</div>` : ``}
      <div class="downloadBar">
        <div class="downloadFill" style="width:${Math.max(0, Math.min(100, Number(it.progress || 0)))}%"></div>
      </div>
    </div>
  `).join("");
}

function renderNowPlaying(id, items){
  const el = document.getElementById(id);
  if (!el) return;

  const arr = Array.isArray(items) ? items : [];
  if (!arr.length){
    el.innerHTML = "";
    return;
  }

  function qdNowProgress(it){
    const raw = (
      it.progress ??
      it.progress_percent ??
      it.position_percent ??
      it.playback_percent ??
      it.percent ??
      it.percent_complete ??
      it.Progress ??
      it.ProgressPercent ??
      0
    );
    const n = Number(raw);
    return Math.max(0, Math.min(100, Number.isFinite(n) ? n : 0));
  }

  function qdNowPaused(it){
    const s = String(
      it.state ??
      it.play_state ??
      it.playState ??
      it.player_state ??
      it.playerState ??
      ""
    ).trim().toLowerCase();

    return (
      s === "paused" ||
      s === "pause" ||
      s === "stopped" ||
      it.is_paused === true ||
      it.paused === true ||
      it.IsPaused === true
    );
  }

  el.innerHTML = arr.map(it => {
    const title =
      it.title ||
      it.NowPlayingItem?.Name ||
      it.series ||
      "Playing";

    const user =
      it.user ||
      it.username ||
      it.UserName ||
      it.device ||
      it.DeviceName ||
      "";

    const meta = [
      it.series || it.SeriesName || "",
      it.season || it.SeasonName || "",
      it.episode || it.EpisodeName || ""
    ].filter(Boolean).join(" • ");

    const progress = qdNowProgress(it);
    const paused = qdNowPaused(it);
    const stateClass = paused ? "paused" : "playing";
    const href = it.jellyfin_web_url || it.open_url || "#";

    return `
      <a class="nowCard ${stateClass}" href="${href}">
        <div class="nowBody">
          ${user ? `<div class="nowUser">${user}</div>` : ``}
          <div class="nowTitle">${title}</div>
          ${meta ? `<div class="nowMeta">${meta}</div>` : ``}
          <div class="nowProgress">
            <div class="nowProgressFill" style="width:${progress}%"></div>
          </div>
        </div>
      </a>
    `;
  }).join("");
}

async function fetchJson(url, fallback={}){
  try{
    const r = await fetch(url, {
      credentials: "same-origin",
      cache: "no-store"
    });
    return await r.json();
  }catch(_){
    return fallback;
  }
}

async function load(){
  try{
    const [
      cw,
      next,
      remaining,
      latestSplit,
      sonarrUpcoming,
      sonarrMissing,
      latestMovies,
      upcomingMissingMovies,
      latestAnime,
      requested,
      nowPlaying,
      sonarrQ,
      radarrQ
    ] = await Promise.all([
      fetchJson("/api/jellyfin/continue-watching", {}),
      fetchJson("/api/jellyfin/nextup/split", {}),
      fetchJson("/api/jellyfin/series-remaining", {}),
      fetchJson("/api/jellyfin/latest-unwatched-split?tv_limit=20&anime_limit=20", {}),
      fetchJson("/api/sonarr/upcoming?limit=20", {}),
      fetchJson("/api/sonarr/missing?limit=20", {}),
      fetchJson("/api/radarr/recent-unwatched?limit=20", {}),
      fetchJson("/api/radarr/upcoming-missing?limit=20", {}),
      fetchJson("/api/jellyfin/latest-anime?limit=20", {}),
      fetchJson("/api/seerr/my-requests?take=20", {}),
      fetchJson("/api/jellyfin/active-sessions?limit=6", {items:[]}),
      fetchJson("/api/sonarr/queue-summary?page_size=6", {items:[]}),
      fetchJson("/api/radarr/queue-summary?page_size=6", {items:[]})
    ]);

    const cwItems = qdArray(cw, "items", "Items");
    const nextTvItems = qdArray(next, "tv_items", "tv", "television");
    const nextAnimeItems = qdArray(next, "anime_items", "anime");
    const remainingItems = qdArray(remaining, "items", "Items");
    const latestUnwatchedSeriesItems =
      latestSplit?.tv_items ||
      latestSplit?.tv ||
      latestSplit?.items ||
      latestSplit?.Items ||
      [];
    const upcomingTv = qdArray(sonarrUpcoming, "items", "Items");
    const missingTv = qdArray(sonarrMissing, "items", "Items");
    const upcomingMissingTv = [...missingTv, ...upcomingTv];
    const latestMovieItems = qdArray(latestMovies, "items", "Items");
    
const upcomingMissingMovieItems =
  upcomingMissingMovies?.items ||
  upcomingMissingMovies?.movies ||
  upcomingMissingMovies?.results ||
  [];

    const latestAnimeItems = qdArray(latestAnime, "items", "Items");
    
const requestedItems =
  requested?.results ||
  requested?.requests ||
  requested?.items ||
  [];


    const nowPlayingItems = qdArray(nowPlaying, "items", "Items");
    const downloads = [
      ...qdArray(sonarrQ, "items", "Items").map(x => ({...x, _kind:"TV"})),
      ...qdArray(radarrQ, "items", "Items").map(x => ({...x, _kind:"Movie"}))
    ];

    renderNowPlaying("nowPlayingRow", nowPlayingItems);
    render("cwRow", cwItems, { showProgress: true });
    render("nextTvRow", nextTvItems);
    render("nextAnimeRow", nextAnimeItems);
    render("remainingRow", remainingItems);
    render("latestUnwatchedSeriesRow", latestUnwatchedSeriesItems);
    render("upcomingMissingTvRow", upcomingMissingTv);
    render("latestMoviesRow", latestMovieItems);
    render("latestAnimeRow", latestAnimeItems);
    render("upcomingMissingMoviesRow", upcomingMissingMovieItems);
    render("requestedRow", requestedItems);
    renderDownloads("downloadsList", downloads);

    toggle("nowPlayingSection", nowPlayingItems);
    toggle("cwSection", cwItems);
    toggle("nextTvSection", nextTvItems);
    toggle("nextAnimeSection", nextAnimeItems);
    toggle("remainingSection", remainingItems);
    toggle("latestUnwatchedSeriesSection", latestUnwatchedSeriesItems);
    toggle("upcomingMissingTvSection", upcomingMissingTv);
    toggle("latestMoviesSection", latestMovieItems);
    toggle("latestAnimeSection", latestAnimeItems);
    toggle("upcomingMissingMoviesSection", upcomingMissingMovieItems);
    toggle("requestedSection", requestedItems);
    toggle("downloadsSection", downloads);
  }catch(e){
    console.error(e);
  }
}

load();


function openSearchModal(e){
  e.preventDefault();
  document.getElementById("searchModal").style.display = "block";
  document.getElementById("searchInput").focus();
}

function closeSearchModal(){
  document.getElementById("searchModal").style.display = "none";
}

async function performSearch(q){
  const grid = document.getElementById("searchGrid");
  const status = document.getElementById("searchStatus");
  if (!grid) return;

  const query = String(q || "").trim();
  if (status) status.textContent = "";

  if (query.length < 2){
    grid.innerHTML = "";
    return;
  }

  grid.innerHTML = '<div class="emptyNote">Searching…</div>';

  try{
    const r = await fetch(`/api/seerr/search?q=${encodeURIComponent(query)}`, {
      credentials:"same-origin",
      cache:"no-store"
    });

    const data = await r.json().catch(() => ({}));

    const items =
      (Array.isArray(data.items) && data.items) ||
      (Array.isArray(data.results) && data.results) ||
      (Array.isArray(data.media) && data.media) ||
      [];

    if (status){
      const errText = String(data.error || data.message || "").trim();
      if (errText){
        status.textContent = errText;
      } else {
        status.textContent = `Found ${items.length} result${items.length === 1 ? "" : "s"}.`;
      }
    }

    if (!items.length){
      grid.innerHTML = '<div class="emptyNote">No results.</div>';
      return;
    }

    grid.innerHTML = items.map(it => {
      const title = it.title || it.name || "";
      const year = it.year || it.releaseYear || "";
      const yearText = year ? ` (${year})` : "";
      const type = String(it.media_type || it.mediaType || it.type || "").toLowerCase();
      const typeLabel = type === "tv" ? "TV" : (type === "movie" ? "Movie" : "");
      const posterUrl = String(it.poster_url || "").trim();
      const tmdbId = String(it.tmdb_id || it.tmdbId || "");
      const requestLabel = type === "tv" ? "Request Show" : "Request Movie";
      const posterHtml = posterUrl
        ? `<img class="searchPoster" src="${posterUrl}" alt="">`
        : `<div class="searchPoster placeholder">No Poster</div>`;

      return `
        <div class="searchCard">
          ${posterHtml}
          <div class="searchBody">
            <div class="searchName">${title}${yearText}</div>
            <div class="searchMeta">${typeLabel || "Title"}</div>
            <div class="searchActions">
              <button
                class="searchRequestBtn"
                type="button"
                data-search-request="1"
                data-tmdb-id="${tmdbId}"
                data-media-type="${type}"
                data-title="${String(title).replace(/"/g, '&quot;')}"
                ${tmdbId ? "" : "disabled"}
              >${requestLabel}</button>
            </div>
          </div>
        </div>
      `;
    }).join("");

  }catch(e){
    console.error(e);
    if (status) status.textContent = String(e && e.message ? e.message : e);
    grid.innerHTML = '<div class="emptyNote">Search failed.</div>';
  }
}

document.addEventListener("DOMContentLoaded", () => {
  const input = document.getElementById("searchInput");
  if (!input) return;

  let t;
  input.addEventListener("input", () => {
    clearTimeout(t);
    t = setTimeout(() => performSearch(input.value), 250);
  });

  input.addEventListener("keydown", (e) => {
    if (e.key === "Enter"){
      e.preventDefault();
      clearTimeout(t);
      performSearch(input.value);
    }
  });
});



document.addEventListener("click", async (e) => {
  const btn = e.target.closest("[data-search-request='1']");
  if (!btn) return;

  const tmdbId = String(btn.getAttribute("data-tmdb-id") || "").trim();
  const mediaType = String(btn.getAttribute("data-media-type") || "").trim();
  const title = String(btn.getAttribute("data-title") || "").trim();

  if (!tmdbId || !mediaType) return;

  const original = btn.textContent;
  btn.disabled = true;
  btn.textContent = "Requesting...";

  try{
    const r = await fetch("/api/seerr/request", {
      method: "POST",
      credentials: "same-origin",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({
        tmdb_id: tmdbId,
        media_type: mediaType
      })
    });

    const data = await r.json().catch(() => ({}));

    if (!r.ok || data.ok === false){
      throw new Error(data.error || data.message || ("HTTP " + r.status));
    }

    btn.textContent = "Requested";
  }catch(err){
    console.error(err);
    btn.disabled = false;
    btn.textContent = original;
    const status = document.getElementById("searchStatus");
    if (status){
      status.textContent = "Request failed: " + (err.message || err);
    }
  }
});

