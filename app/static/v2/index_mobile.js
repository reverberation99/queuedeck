function qdMarkup(value) {
  const node = document.createElement("span");
  node.textContent = String(value ?? "");
  return node.innerHTML.replaceAll('"', "&quot;").replaceAll("'", "&#39;");
}

function qdWebUrl(value, fallback = "") {
  if (!value) return fallback;
  try {
    const url = new URL(value, location.href);
    if (["https:", "http:"].includes(url.protocol) && !url.username && !url.password) {
      return qdMarkup(url.href);
    }
  } catch {}
  return fallback;
}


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
    const img = qdWebUrl(qdImageForItem(it));
    const series = qdSeriesForItem(it);
    const title = id === "remainingRow" ? (it.next_title || "Next episode") : qdTitleForItem(it);
    const meta = id === "remainingRow" && typeof it.series_progress_pct === "number" ? `${it.remaining_episodes}/${it.series_total_episodes} left • ${+it.series_progress_pct.toFixed(1)}% watched • ${qdMetaForItem(it)}` : qdMetaForItem(it);
    const href = qdWebUrl(qdLinkForItem(it), "#");
    const pct = Number((id === "remainingRow" ? it.series_progress_pct : it.progress_percent) ?? it.progress ?? 0);

    const guide = id === 'upcomingMissingTvRow'
      ? window.qdGuideButton?.('tv',it.series_tmdb,it.series,null,'btn secondary')
      : ['latestMoviesRow','upcomingMissingMoviesRow'].includes(id)
        ? window.qdGuideButton?.('movie',it.tmdb_id,it.title,it.year,'btn secondary') : '';
    return `
      ${guide ? '<div class="guideMobile">' : ''}
      <a class="card"  href="${href}">
        <img class="poster" src="${img}" alt="">
        <div class="cardOverlay">
          ${series ? `<div class="cardSeries">${qdMarkup(series)}</div>` : ``}
          <div class="cardTitle">${qdMarkup(title)}</div>
          ${id === "upcomingMissingTvRow" && it.finale_type === "midseason"
            && Number(it.season_number) > 0 && Number(it.episode_number) !== 1
            ? '<span class="eventBadge midseason">Midseason Finale</span>' : ''}
          ${meta ? `<div class="cardMeta">${qdMarkup(meta)}</div>` : ``}
          ${showProgress ? `
            <div class="cardProgress">
              <div class="cardProgressFill" style="width:${Math.max(0, Math.min(100, pct))}%"></div>
            </div>
          ` : ``}
        </div>
      </a>
      ${guide ? guide+'</div>' : ''}
    `;
  }).join("");
}

let retryTimer;
let loadingRows = false;
async function load(){
  if (loadingRows) return;
  loadingRows = true;
  clearTimeout(retryTimer);
  const failed = new Set();
  async function fetchJson(url, fallback={}){
    const controller = new AbortController();
    const timer = setTimeout(() => controller.abort(), 15000);
    try {
      const r = await fetch(url, {credentials:"same-origin", cache:"no-store", signal:controller.signal});
      if (!r.ok) throw new Error("Unavailable");
      const data = await r.json();
      if (!data || data.error || data.ok === false) throw new Error("Unavailable");
      return data;
    } catch (_) {
      failed.add(url.split("?")[0].replace(/^\/api\//, ""));
      return fallback;
    } finally {
      clearTimeout(timer);
    }
  }
  try{
    const cfg = await fetchJson("/settings/api", {});
    const cap = (name, fallback, max=120) => Math.max(1, Math.min(max, Math.trunc(Number(cfg?.["limit_"+name])) || fallback));
    const [
      cw,
      next,
      remaining,
      latestSplit,
      sonarrUpcoming,
      sonarrMissing,
      latestMovies,
      upcomingMissingMovies,
      requested,
    ] = await Promise.all([
      fetchJson(`/api/jellyfin/continue-watching?limit=${cap("continue_watching",12)}`, {}),
      fetchJson(`/api/jellyfin/nextup/split?tv_limit=${cap("nextup_tv",60)}&anime_limit=${cap("nextup_anime",60)}`, {}),
      fetchJson(`/api/jellyfin/series-remaining?limit=${cap("series_remaining",30)}`, {}),
      fetchJson(`/api/jellyfin/latest-unwatched-split?tv_limit=${cap("latest_unwatched_tv",10)}&anime_limit=${cap("latest_unwatched_anime",10)}`, {}),
      fetchJson(`/api/sonarr/upcoming?days=14&limit=${cap("sonarr_upcoming",60)}`, {}),
      fetchJson(`/api/sonarr/missing?days=14&limit=${cap("sonarr_missing",60)}`, {}),
      fetchJson(`/api/radarr/recent-unwatched?limit=${cap("radarr_recent",10)}`, {}),
      fetchJson("/api/radarr/upcoming-missing?days=365&limit=120", {}),
      fetchJson(`/api/seerr/my-requests?take=${cap("seerr_requests",10,40)}`, {}),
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
    
    const movies = qdArray(upcomingMissingMovies, "items", "movies", "results");
    const now = Date.now();
    const date = m => Date.parse(m.release_date || m.releaseDate || m.digitalRelease || m.physicalRelease || m.inCinemas);
    const upcomingMissingMovieItems = [
      ...movies.filter(m => date(m) <= now).slice(0,cap("radarr_missing",15)),
      ...movies.filter(m => date(m) > now).slice(0,cap("radarr_upcoming",15))
    ];

    const latestAnimeItems = qdArray(latestSplit, "anime_items", "anime");
    
const requestedItems =
  requested?.results ||
  requested?.requests ||
  requested?.items ||
  [];


    render("cwRow", cwItems, { showProgress: true });
    render("nextTvRow", nextTvItems);
    render("nextAnimeRow", nextAnimeItems);
    render("remainingRow", remainingItems, { showProgress: true });
    render("latestUnwatchedSeriesRow", latestUnwatchedSeriesItems);
    render("upcomingMissingTvRow", upcomingMissingTv);
    render("latestMoviesRow", latestMovieItems);
    render("latestAnimeRow", latestAnimeItems);
    render("upcomingMissingMoviesRow", upcomingMissingMovieItems);
    render("requestedRow", requestedItems);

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
    if (qdProviderStatus(failed, cfg, load, true) || failed.has("/settings/api")) {
      const retryVisible = () => {
        if (document.hidden) retryTimer = setTimeout(retryVisible, 60000);
        else load();
      };
      retryTimer = setTimeout(retryVisible, 60000);
    }
  }catch(e){
    console.warn("Dashboard refresh failed");
  } finally {
    loadingRows = false;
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

let qdSearchSequence = 0;
async function performSearch(q){
  const sequence = ++qdSearchSequence;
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

    if (sequence !== qdSearchSequence) return;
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
      const posterUrl = qdWebUrl(it.poster_url);
      const tmdbId = String(it.tmdb_id || it.tmdbId || "");
      const requestLabel = type === "tv" ? "Request Show" : "Request Movie";
      const posterHtml = posterUrl
        ? `<img class="searchPoster" src="${posterUrl}" alt="">`
        : `<div class="searchPoster placeholder">No Poster</div>`;

      return `
        <div class="searchCard">
          ${posterHtml}
          <div class="searchBody">
            <div class="searchName">${qdMarkup(title)}${qdMarkup(yearText)}</div>
            <div class="searchMeta">${typeLabel || "Title"}</div>
            <div class="searchActions">
              ${window.qdGuideButton?.(type,tmdbId,title,it.year,'btn secondary') || ''}
              <button
                class="searchRequestBtn"
                type="button"
                data-search-request="1"
                data-tmdb-id="${qdMarkup(tmdbId)}"
                data-media-type="${qdMarkup(type)}"
                ${tmdbId ? "" : "disabled"}
              >${requestLabel}</button>
            </div>
          </div>
        </div>
      `;
    }).join("");

  }catch(e){
    if (sequence !== qdSearchSequence) return;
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

