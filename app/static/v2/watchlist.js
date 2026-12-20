
    const initialTab = new URLSearchParams(window.location.search).get("tab") || "tv";

    const state = {
      activeTab: initialTab,
      tv: [],
      movies: [],
      calendar: [],
      seen: { movies: [], episodes: [] },
      seenRange: (() => {
        try { return localStorage.getItem("qdSeenRange") || "3m"; }
        catch(_) { return "3m"; }
      })(),
      seenTypeFilter: (() => {
        try { return localStorage.getItem("qdSeenTypeFilter") || "all"; }
        catch(_) { return "all"; }
      })(),
      recommended: { direct: [], community: [] },
      communityRatings: [],
      seenLoaded: false,
      seenLoading: false,
      recommendedLoaded: false,
      recFilters: {
        minStars: 0,
        type: "all",
        sort: "newest"
      },
      feedback: {},
      directRecommend: { openKey: "", users: [], sent: {} },
      query: "",
      movieSort: "smart_date",
    };

    function escapeHTML(s){
      let out = String(s ?? "");
      out = out.split("&").join("&amp;");
      out = out.split("<").join("&lt;");
      out = out.split(">").join("&gt;");
      out = out.split('"').join("&quot;");
      out = out.split("'").join("&#039;");
      return out;
    }

    function parseDate(raw){
      const s = String(raw || "").trim();
      if (!s) return null;
      const d = new Date(s);
      return Number.isFinite(d.getTime()) ? d : null;
    }

    function formatDate(raw){
      const d = parseDate(raw);
      if (!d) return String(raw || "");
      return d.toLocaleString(undefined, {
        month:"short",
        day:"numeric",
        year:"numeric",
        hour:"numeric",
        minute:"2-digit"
      });
    }

    function formatDayHeading(raw){
      const d = parseDate(raw);
      if (!d) return "Unknown Date";

      const today = new Date();
      const t0 = new Date(today.getFullYear(), today.getMonth(), today.getDate());
      const d0 = new Date(d.getFullYear(), d.getMonth(), d.getDate());
      const diffDays = Math.round((d0 - t0) / 86400000);

      if (diffDays === 0) return "Today";
      if (diffDays === 1) return "Tomorrow";

      return d.toLocaleDateString(undefined, {
        weekday: "long",
        month: "short",
        day: "numeric",
        year: "numeric"
      });
    }

    function badgeHTML(text, klass=""){
      return `<span class="badge ${klass}">${escapeHTML(text)}</span>`;
    }

    function rowPosterHTML(url, title){
      if (url){
        return `<div class="rowPoster"><img src="${escapeHTML(url)}" alt="${escapeHTML(title)}"></div>`;
      }
      return `<div class="rowPoster">No<br>Poster</div>`;
    }

    function calendarPosterHTML(url, title){
      if (url){
        return `<div class="calendarPoster"><img src="${escapeHTML(url)}" alt="${escapeHTML(title)}"></div>`;
      }
      return `<div class="calendarPoster">No<br>Poster</div>`;
    }

    function renderTVRow(item){
      const poster = rowPosterHTML(item.poster_url, item.title);
      const air = item.air_date ? formatDate(item.air_date) : "";
      const countdown = String(item.countdown || "").trim();

      const badges = [
        badgeHTML("TV", "tv"),
        item.status ? badgeHTML(item.status, "pending") : "",
        item.is_airing_soon ? badgeHTML("Airing Soon", "tv") : "",
        item.is_missing ? badgeHTML("Missing", "pending") : ""
      ].filter(Boolean).join("");

      const actions = [
        item.sonarr_url ? `<a class="miniBtn" href="${escapeHTML(item.sonarr_url)}" target="_blank" rel="noopener">Open Sonarr</a>` : ""
      ].filter(Boolean).join("");

      const rowClass = [
        "row",
        item.is_airing_soon ? "airingSoon" : "",
        item.is_missing ? "missing" : ""
      ].filter(Boolean).join(" ");

      return `
        <div class="${rowClass}">
          ${poster}
          <div class="rowMain">
            <div class="rowTitle">${escapeHTML(item.title || "Untitled")}</div>
            ${(item.episode_tag || item.episode_title) ? `
              <div class="rowSub">
                ${item.episode_tag ? `<span class="badge tv">${escapeHTML(item.episode_tag)}</span>` : ``}
                ${item.episode_title ? escapeHTML(item.episode_title) : ``}
              </div>
            ` : ``}
            ${air
              ? `<div class="rowDate"><span class="countdownAccent">${escapeHTML(countdown || "Upcoming")}</span> • ${escapeHTML(air)}</div>`
              : `<div class="rowDate"><span class="countdownAccent">${escapeHTML(countdown || "Upcoming")}</span></div>`}
            <div class="rowBadges">${badges}</div>
          </div>
          <div class="rowActions">${actions}</div>
        </div>
      `;
    }

    function renderMovieRow(item){
      const poster = rowPosterHTML(item.poster_url, item.title);
      const release = item.release_date ? formatDate(item.release_date) : "";
      const digitalRelease = item.digital_release ? formatDate(item.digital_release) : "";
      const theatricalRelease = item.in_cinemas ? formatDate(item.in_cinemas) : "";
      const movieState = String(item.status || "").trim();

      const sub = [
        item.year ? String(item.year) : "",
        movieState || ""
      ].filter(Boolean).join(" • ");

      let primaryLabel = "Release Date";
      let primaryValue = "";

      if (movieState === "Digital Soon" && digitalRelease){
        primaryLabel = "Digital Release";
        primaryValue = digitalRelease;
      } else if (movieState === "In Theaters" && theatricalRelease){
        primaryLabel = "Theatrical Release";
        primaryValue = theatricalRelease;
      } else if (digitalRelease){
        primaryLabel = "Digital Release";
        primaryValue = digitalRelease;
      } else if (release){
        primaryLabel = "Release Date";
        primaryValue = release;
      }

      const movieStateBadge =
        movieState === "In Theaters" ? badgeHTML("🎬 In Theaters", "pending") :
        movieState === "Digital Soon" ? badgeHTML("📀 Digital Soon", "pending") :
        badgeHTML("⏳ Announced", "pending");

      const badges = [
        badgeHTML("Movie", "movie"),
        movieStateBadge
      ].filter(Boolean).join("");

      const actions = [
        item.radarr_url ? `<a class="miniBtn" href="${escapeHTML(item.radarr_url)}" target="_blank" rel="noopener">Radarr</a>` : "",
        item.tmdb_id ? `<a class="miniBtn tmdbBtn" href="https://www.themoviedb.org/movie/${escapeHTML(item.tmdb_id)}" target="_blank" rel="noopener">TMDB</a>` : ""
      ].filter(Boolean).join("");

      return `
        <div class="row">
          ${poster}
          <div class="rowMain">
            <div class="rowTitle">${escapeHTML(item.title || "Untitled")}</div>
            ${sub ? `<div class="rowSub">${escapeHTML(sub)}</div>` : ``}
            ${primaryValue
              ? `<div class="rowDate">${escapeHTML(primaryLabel)}: ${escapeHTML(primaryValue)}</div>`
              : `<div class="rowDate">Release date unknown</div>`}
            <div class="rowBadges">${badges}</div>
          </div>
          <div class="rowActions">${actions}</div>
        </div>
      `;
    }

    function renderCalendarItem(item){
      const poster = calendarPosterHTML(item.poster_url, item.title);
      const sourceClass = item.source === "radarr" ? "radarr" : "sonarr";
      const sourceLabel = item.source === "radarr" ? "Radarr" : "Sonarr";
      const when = formatDate(item.date);
      const action = item.open_url
        ? `<a class="miniBtn" href="${escapeHTML(item.open_url)}" target="_blank" rel="noopener">Open ${escapeHTML(sourceLabel)}</a>`
        : "";

      return `
        <div class="calendarItem ${sourceClass}">
          ${poster}
          <div class="calendarMain">
            <div class="calendarTitle">${escapeHTML(item.title || "Untitled")}</div>
            ${item.subtitle ? `<div class="calendarSub">${escapeHTML(item.subtitle)}</div>` : ``}
            <div class="calendarMeta">
              <span class="calendarPill ${sourceClass}">${escapeHTML(sourceLabel)}</span>
              <span>${escapeHTML(when)}</span>
            </div>
          </div>
          <div class="rowActions">${action}</div>
        </div>
      `;
    }

    function itemMatchesQuery(item){
      const q = String(state.query || "").trim().toLowerCase();
      if (!q) return true;

      const hay = [
        item.title,
        item.year,
        item.status,
        item.air_date,
        item.release_date,
        item.episode_title,
        item.episode_tag,
        item.subtitle,
        item.source,
        formatDate(item.air_date || item.release_date || item.date || "")
      ].filter(Boolean).join(" ").toLowerCase();

      return hay.includes(q);
    }

    function filteredTV(){ return state.tv.filter(itemMatchesQuery); }

    function sortedMovies(items){
      const rows = [...items];
      const mode = String(state.movieSort || "smart_date");

      function smartDate(item){
        const movieState = String(item.status || "").trim();

        if (movieState === "Digital Soon") return parseDate(item.digital_release || item.release_date || item.in_cinemas);
        if (movieState === "In Theaters") return parseDate(item.in_cinemas || item.digital_release || item.release_date);
        return parseDate(item.digital_release || item.release_date || item.in_cinemas);
      }

      if (mode === "digital_release"){
        rows.sort((a, b) => {
          const ad = parseDate(a.digital_release);
          const bd = parseDate(b.digital_release);

          const aHas = !!ad;
          const bHas = !!bd;

          if (aHas && !bHas) return -1;
          if (!aHas && bHas) return 1;

          const at = ad ? ad.getTime() : Number.MAX_SAFE_INTEGER;
          const bt = bd ? bd.getTime() : Number.MAX_SAFE_INTEGER;

          if (at !== bt) return at - bt;
          return String(a.title || "").localeCompare(String(b.title || ""));
        });
        return rows;
      }

      if (mode === "title"){
        rows.sort((a, b) => String(a.title || "").localeCompare(String(b.title || "")));
        return rows;
      }

      rows.sort((a, b) => {
        const ad = smartDate(a);
        const bd = smartDate(b);
        const at = ad ? ad.getTime() : Number.MAX_SAFE_INTEGER;
        const bt = bd ? bd.getTime() : Number.MAX_SAFE_INTEGER;
        return at - bt;
      });
      return rows;
    }

    function filteredMovies(){
      return sortedMovies(state.movies.filter(itemMatchesQuery));
    }

    function filteredCalendar(){ return state.calendar.filter(itemMatchesQuery); }

    function renderCalendarGroups(items){
      if (!items.length){
        return `<div class="empty">${state.query ? "No calendar results match your search." : "No upcoming calendar items found."}</div>`;
      }

      const groups = new Map();
      for (const item of items){
        const key = formatDayHeading(item.date);
        if (!groups.has(key)) groups.set(key, []);
        groups.get(key).push(item);
      }

      let html = "";
      for (const [heading, rows] of groups.entries()){
        html += `<section class="calendarGroup">`;
        html += `<h3 class="calendarHeading">${escapeHTML(heading)}</h3>`;
        html += rows.map(renderCalendarItem).join("");
        html += `</section>`;
      }
      return html;
    }

    
    function feedbackCacheKey(mediaKind, mediaKey){
      return `${String(mediaKind || "").trim().toLowerCase()}::${String(mediaKey || "").trim()}`;
    }

    function getFeedbackForItem(item){
      const key = feedbackCacheKey(item.media_kind, item.media_key);
      return state.feedback[key] || { rating: null, recommended: false };
    }

    function feedbackStarsHTML(item){
      const fb = getFeedbackForItem(item);
      const rating = Number(fb.rating || 0);

      let html = `<div class="starBar">`;
      for (let i = 1; i <= 5; i++){
        const active = i <= rating;
        html += `
          <button
            class="starBtn ${active ? "active" : ""}"
            type="button"
            data-feedback-action="rate"
            data-media-kind="${escapeHTML(item.media_kind || "")}"
            data-media-key="${escapeHTML(item.media_key || "")}"
            data-rating="${i}"
            title="Rate ${i} star${i === 1 ? "" : "s"}"
            aria-label="Rate ${i} star${i === 1 ? "" : "s"}"
          >★</button>
        `;
      }
      html += `</div>`;
      return html;
    }

    function feedbackRecommendHTML(item){
      const fb = getFeedbackForItem(item);
      return `
        <button
          class="miniBtn"
          type="button"
          data-feedback-action="recommend"
          data-media-kind="${escapeHTML(item.media_kind || "")}"
          data-media-key="${escapeHTML(item.media_key || "")}"
          style="${fb.recommended ? "border-color:rgba(34,197,94,.42);background:rgba(34,197,94,.14);" : ""}"
        >${fb.recommended ? "Recommended" : "Recommend"}</button>
      `;
    }

    async function saveFeedbackForItem(item, patch = {}){
      const key = feedbackCacheKey(item.media_kind, item.media_key);
      const current = state.feedback[key] || { rating: null, recommended: false };

      const payload = {
        media_kind: item.media_kind,
        media_key: item.media_key,
        source: item.source || "jellyfin",
        title: item.title || "",
        poster_url: item.poster_url || "",
        rating: Object.prototype.hasOwnProperty.call(patch, "rating") ? patch.rating : current.rating,
        recommended: Object.prototype.hasOwnProperty.call(patch, "recommended") ? !!patch.recommended : !!current.recommended,
      };

      const r = await fetch("/api/watchlist/feedback", {
        method: "POST",
        credentials: "same-origin",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify(payload),
      });

      const j = await r.json().catch(() => ({}));
      if (!r.ok || !j.ok){
        throw new Error(j.error || ("HTTP " + r.status));
      }

      state.feedback[key] = j.feedback || payload;
      renderSeen();
      // renderRecommendedFeed removed

      wireSeenFeedbackActions();
      wireSeenFeedbackActions();
    }

    async function loadSeenFeedback(){
      const items = [
        ...(Array.isArray(state.seen?.movies) ? state.seen.movies : []),
        ...(Array.isArray(state.seen?.series) ? state.seen.series : []),
      ].filter(item => item && item.media_kind && item.media_key);

      const unique = new Map();
      for (const item of items){
        unique.set(feedbackCacheKey(item.media_kind, item.media_key), item);
      }

      const jobs = [];
      for (const item of unique.values()){
        jobs.push(
          fetch(`/api/watchlist/feedback?media_kind=${encodeURIComponent(item.media_kind)}&media_key=${encodeURIComponent(item.media_key)}`, {
            credentials: "same-origin",
            cache: "no-store",
          })
          .then(r => r.json().catch(() => ({})).then(j => ({ ok: r.ok, j })))
          .then(({ ok, j }) => {
            if (ok && j.ok && j.feedback){
              state.feedback[feedbackCacheKey(item.media_kind, item.media_key)] = j.feedback;
            }
          })
          .catch(() => {})
        );
      }

      await Promise.all(jobs);
    }


    async function loadRecommendUsers(){
      if (Array.isArray(state.directRecommend?.users) && state.directRecommend.users.length) return;

      const r = await fetch("/api/watchlist/users", {
        credentials: "same-origin",
        cache: "no-store",
      });
      const j = await r.json().catch(() => ({}));
      if (!r.ok || !j.ok){
        throw new Error(j.error || ("HTTP " + r.status));
      }

      state.directRecommend.users = Array.isArray(j.users) ? j.users : [];
    }

    function directRecommendPanelHTML(item){
      const openKey = String(state.directRecommend?.openKey || "");
      const myKey = feedbackCacheKey(item.media_kind, item.media_key);
      if (openKey !== myKey) return "";

      const users = Array.isArray(state.directRecommend?.users) ? state.directRecommend.users : [];
      const sent = state.directRecommend?.sent?.[myKey] || { recipients: [], everyone: false };
      const recipients = Array.isArray(sent.recipients) ? sent.recipients : [];

      const options = [
        `<option value="">Choose destination...</option>`,
        `<option value="__everyone__">${sent.everyone ? "Everyone ✓ already sent" : "Everyone"}</option>`,
        ...users.map(u => {
          const already = recipients.includes(u.username);
          const label = already ? `${u.username} ✓ already sent` : u.username;
          return `<option value="${escapeHTML(u.username)}">${escapeHTML(label)}</option>`;
        })
      ].join("");

      return `
        <div class="directRecPanel" data-direct-panel="${escapeHTML(myKey)}">
          <select data-direct-user="${escapeHTML(myKey)}">
            ${options}
          </select>
          <textarea data-direct-note="${escapeHTML(myKey)}" placeholder="Optional note..."></textarea>
          <div class="directRecActions">
            <button class="miniBtn" type="button" data-feedback-action="recommend-direct-send" data-media-kind="${escapeHTML(item.media_kind || "")}" data-media-key="${escapeHTML(item.media_key || "")}">Send</button>
            <button class="miniBtn" type="button" data-feedback-action="recommend-direct-cancel" data-media-kind="${escapeHTML(item.media_kind || "")}" data-media-key="${escapeHTML(item.media_key || "")}">Cancel</button>
          </div>
        </div>
      `;
    }


    async function loadSentRecommendations(){
      const r = await fetch("/api/watchlist/recommendations_sent", {
        credentials: "same-origin",
        cache: "no-store",
      });
      const j = await r.json().catch(() => ({}));
      if (!r.ok || !j.ok){
        throw new Error(j.error || ("HTTP " + r.status));
      }

      const out = {};
      for (const item of (Array.isArray(j.items) ? j.items : [])){
        const key = feedbackCacheKey(item.media_kind, item.media_key);
        out[key] = {
          recipients: Array.isArray(item.recipients) ? item.recipients : [],
          everyone: !!item.everyone,
        };
      }
      state.directRecommend.sent = out;
    }

    function sentRecommendationState(item){
      const key = feedbackCacheKey(item.media_kind, item.media_key);
      const sent = state.directRecommend?.sent?.[key] || { recipients: [], everyone: false };
      const recipients = Array.isArray(sent.recipients) ? sent.recipients : [];
      const totalUsers = Array.isArray(state.directRecommend?.users) ? state.directRecommend.users.length : 0;
      const full = !!sent.everyone || (totalUsers > 0 && recipients.length >= totalUsers);
      const partial = !full && recipients.length > 0;

      let label = "Recommend to User";
      if (full) label = "Recommended";
      else if (partial) label = recipients.length === 1 ? "Recommended to 1 User" : `Recommended to ${recipients.length} Users`;

      return { full, partial, label, recipients };
    }

    function directRecommendButtonHTML(item){
      const st = sentRecommendationState(item);
      return `<button class="miniBtn recommendDirectBtn ${st.full ? "active" : ""} ${st.partial ? "partial" : ""}" type="button" data-feedback-action="recommend-direct" data-media-kind="${escapeHTML(item.media_kind || "")}" data-media-key="${escapeHTML(item.media_key || "")}">${escapeHTML(st.label)}</button>`;
    }


    function ensureToastHost(){
      let host = document.getElementById("toastHost");
      if (host) return host;

      host = document.createElement("div");
      host.id = "toastHost";
      host.className = "toastHost";
      document.body.appendChild(host);
      return host;
    }

    function showToast(message, variant="success"){
      const host = ensureToastHost();
      const el = document.createElement("div");
      el.className = `toast ${variant}`;
      el.textContent = message;
      host.appendChild(el);

      requestAnimationFrame(() => el.classList.add("show"));

      setTimeout(() => {
        el.classList.remove("show");
        setTimeout(() => el.remove(), 220);
      }, 2200);
    }

    function wireSeenFeedbackActions(){
      document.querySelectorAll("[data-feedback-action='rate']").forEach(btn => {
        if (btn.dataset.boundFeedback === "1") return;
        btn.dataset.boundFeedback = "1";
        btn.addEventListener("click", async () => {
          const mediaKind = btn.getAttribute("data-media-kind") || "";
          const mediaKey = btn.getAttribute("data-media-key") || "";
          const rating = Number(btn.getAttribute("data-rating") || 0);

          const item = [
            ...(Array.isArray(state.seen?.movies) ? state.seen.movies : []),
            ...(Array.isArray(state.seen?.series) ? state.seen.series : []),
          ].find(x => String(x.media_kind || "") === mediaKind && String(x.media_key || "") === mediaKey);

          if (!item) return;

          try{
            const current = Number((getFeedbackForItem(item).rating || 0));
            const nextRating = (current === rating) ? null : rating;
            await saveFeedbackForItem(item, { rating: nextRating });
          }catch(e){
            console.error(e);
            alert("Rating save failed.");
          }
        });
      });

      document.querySelectorAll("[data-feedback-action='recommend']").forEach(btn => {
        if (btn.dataset.boundFeedback === "1") return;
        btn.dataset.boundFeedback = "1";
        btn.addEventListener("click", async () => {
          const mediaKind = btn.getAttribute("data-media-kind") || "";
          const mediaKey = btn.getAttribute("data-media-key") || "";

          const item = [
            ...(Array.isArray(state.seen?.movies) ? state.seen.movies : []),
            ...(Array.isArray(state.seen?.series) ? state.seen.series : []),
          ].find(x => String(x.media_kind || "") === mediaKind && String(x.media_key || "") === mediaKey);

          if (!item) return;

          const fb = getFeedbackForItem(item);

          try{
            await saveFeedbackForItem(item, { recommended: !fb.recommended });
          }catch(e){
            console.error(e);
            alert("Recommend save failed.");
          }
        });
      });

      document.querySelectorAll("[data-feedback-action='recommend-direct']").forEach(btn => {
        if (btn.dataset.boundFeedback === "1") return;
        btn.dataset.boundFeedback = "1";
        btn.addEventListener("click", async () => {
          const mediaKind = btn.getAttribute("data-media-kind") || "";
          const mediaKey = btn.getAttribute("data-media-key") || "";

          const item = [
            ...(Array.isArray(state.seen?.movies) ? state.seen.movies : []),
            ...(Array.isArray(state.seen?.series) ? state.seen.series : []),
          ].find(x => String(x.media_kind || "") === mediaKind && String(x.media_key || "") === mediaKey);

          if (!item) return;

          try{
            await loadRecommendUsers();
            state.directRecommend.openKey = feedbackCacheKey(item.media_kind, item.media_key);
            renderSeen();
            wireSeenFeedbackActions();
          }catch(e){
            console.error(e);
            alert("Could not load users.");
          }
        });
      });

      document.querySelectorAll("[data-feedback-action='recommend-direct-cancel']").forEach(btn => {
        if (btn.dataset.boundFeedback === "1") return;
        btn.dataset.boundFeedback = "1";
        btn.addEventListener("click", async () => {
          state.directRecommend.openKey = "";
          renderSeen();
          wireSeenFeedbackActions();
        });
      });

      document.querySelectorAll("[data-feedback-action='recommend-direct-send']").forEach(btn => {
        if (btn.dataset.boundFeedback === "1") return;
        btn.dataset.boundFeedback = "1";
        btn.addEventListener("click", async () => {
          const mediaKind = btn.getAttribute("data-media-kind") || "";
          const mediaKey = btn.getAttribute("data-media-key") || "";

          const item = [
            ...(Array.isArray(state.seen?.movies) ? state.seen.movies : []),
            ...(Array.isArray(state.seen?.series) ? state.seen.series : []),
          ].find(x => String(x.media_kind || "") === mediaKind && String(x.media_key || "") === mediaKey);

          if (!item) return;

          const key = feedbackCacheKey(item.media_kind, item.media_key);
          const userEl = document.querySelector(`[data-direct-user="${key}"]`);
          const noteEl = document.querySelector(`[data-direct-note="${key}"]`);

          const choice = (userEl?.value || "").trim();
          const note = (noteEl?.value || "").trim();

          if (!choice){
            alert("Choose a destination first.");
            return;
          }

          try{
            if (choice === "__everyone__"){
              await saveFeedbackForItem(item, { recommended: true });
            } else {
              const r = await fetch("/api/watchlist/recommend/direct", {
                method: "POST",
                credentials: "same-origin",
                headers: { "Content-Type": "application/json" },
                body: JSON.stringify({
                  media_kind: item.media_kind,
                  media_key: item.media_key,
                  source: item.source || "jellyfin",
                  title: item.title || "",
                  poster_url: item.poster_url || "",
                  to_username: choice,
                  note: note,
                }),
              });

              const j = await r.json().catch(() => ({}));
              if (!r.ok || !j.ok){
                throw new Error(j.error || ("HTTP " + r.status));
              }
            }

            state.directRecommend.openKey = "";
            // loadRecommendedFeed removed

            renderSeen();
            // renderRecommendedFeed removed

            wireSeenFeedbackActions();
            showToast(choice === "__everyone__" ? "Recommended to everyone." : `Sent to ${choice}.`);
          }catch(e){
            console.error(e);
            alert("Recommendation failed: " + (e && e.message ? e.message : e));
          }
        });
      });
    }

    function renderSeen(){
  if (!state.seenLoaded){
    const el = document.getElementById("watchlistSeen");
    if (el){
      el.innerHTML = state.seenLoading
        ? '<div class="empty">Loading ratings...</div>'
        : '<div class="empty">No ratings loaded yet.</div>';
    }
    return;
  }

      const container = document.getElementById("watchlistSeen");
      if (!container) return;

      let movies = Array.isArray(state.seen?.movies) ? state.seen.movies.filter(itemMatchesQuery) : [];
      let series = Array.isArray(state.seen?.series) ? state.seen.series.filter(itemMatchesQuery) : [];

      if (state.seenTypeFilter === "movies"){
        series = [];
      } else if (state.seenTypeFilter === "tv"){
        movies = [];
      }

      function row(item, kind){
        const poster = rowPosterHTML(item.poster_url, item.title);
        const watched = item.date ? formatDate(item.date) : "";

        let subtitle = "";
        let badges = "";
        const sentState = sentRecommendationState(item);
        const rowClasses = [
          "row",
          "seenRow",
          kind === "series" ? "series" : "movie",
          (sentState.full || sentState.partial) ? "recommended" : ""
        ].join(" ");

        if (kind === "series"){
          const count = Number(item.episode_count || 0);
          subtitle = [
            count ? `${count} episode${count === 1 ? "" : "s"} watched` : "",
            watched ? `Last watched ${watched}` : ""
          ].filter(Boolean).join(" • ");
          badges = badgeHTML("Series", "tv") + badgeHTML("Seen", "pending");
        } else {
          subtitle = watched ? `Watched ${watched}` : "";
          badges = badgeHTML("Movie", "movie") + badgeHTML("Seen", "pending");
        }

        return `
          <div class="${rowClasses}">
            ${poster}
            <div class="rowMain seenMain">
              <div class="rowTitle">${escapeHTML(item.title || "Untitled")}</div>
              ${subtitle ? `<div class="rowSub">${escapeHTML(subtitle)}</div>` : ``}
              <div class="rowBadges">${badges}</div>
            </div>
            <div class="rowActions seenActions">
              <div class="feedbackBar">
                ${feedbackStarsHTML(item)}
                ${directRecommendButtonHTML(item)}
              </div>
            </div>
          </div>
          ${directRecommendPanelHTML(item)}
        `;
      }

      let html = "";

      if (series.length){
        html += `
          <section class="calendarGroup">
            <h3 class="calendarHeading">Recently Watched Series (${series.length})</h3>
            ${series.map(item => row(item, "series")).join("")}
          </section>
        `;
      }

      if (movies.length){
        html += `
          <section class="calendarGroup">
            <h3 class="calendarHeading">Recently Watched Movies (${movies.length})</h3>
            ${movies.map(item => row(item, "movies")).join("")}
          </section>
        `;
      }

      if (!html){
        html = `<div class="empty">${state.query ? "No seen items match your search." : "No seen items found."}</div>`;
      }

      container.innerHTML = html;
    }


function renderLists(){
      const tvEl = document.getElementById("watchlistTV");
      const movieEl = document.getElementById("watchlistMovies");
      const calEl = document.getElementById("watchlistCalendar");

      const tvRows = filteredTV();
      const movieRows = filteredMovies();
      const calRows = filteredCalendar();

      tvEl.innerHTML = tvRows.length
        ? tvRows.map(renderTVRow).join("")
        : `<div class="empty">${state.query ? "No TV results match your search." : "No TV items found."}</div>`;

      movieEl.innerHTML = movieRows.length
        ? movieRows.map(renderMovieRow).join("")
        : `<div class="empty">${state.query ? "No movie results match your search." : "No movie items found."}</div>`;

      calEl.innerHTML = renderCalendarGroups(calRows);

      if (state.activeTab === "seen"){
        renderSeen();
        wireSeenFeedbackActions();
      } else if (state.activeTab === "recommended"){
        renderRecommendedFeed();
      }
    }

    function ensureSeenLoaded(){
      if (state.seenLoaded || state.seenLoading) return;

      state.seenLoading = true;

      const seenEl = document.getElementById("watchlistSeen");
      if (seenEl){
        seenEl.innerHTML = '<div class="empty">Loading ratings...</div>';
      }

      loadSeenFeedback()
        .then(() => {
          state.seenLoaded = true;
          state.seenLoading = false;
          renderSeen();
          wireSeenFeedbackActions();
        })
        .catch((err) => {
          console.error(err);
          state.seenLoading = false;
          const el = document.getElementById("watchlistSeen");
          if (el){
            el.innerHTML = '<div class="empty">Could not load ratings.</div>';
          }
        });
    }

    function renderCurrentTab(){
      const tvEl = document.getElementById("watchlistTV");
      const movieEl = document.getElementById("watchlistMovies");
      const calEl = document.getElementById("watchlistCalendar");
      const seenEl = document.getElementById("watchlistSeen");
      const recEl = document.getElementById("watchlistRecommended");
      const countEl = document.getElementById("watchlistCount");
      const movieSortEl = document.getElementById("movieSortSelect");
      const recControls = document.getElementById("recControls");
      const seenRangeWrap = document.querySelector(".seenRangeField");
      const seenTypeWrap = document.querySelector(".seenTypeField");

      const showingTV = state.activeTab === "tv";
      const showingMovies = state.activeTab === "movies";
      const showingCal = state.activeTab === "calendar";
      const showingSeen = state.activeTab === "seen";
      const showingRec = state.activeTab === "recommended";

      const tvRows = filteredTV();
      const movieRows = filteredMovies();
      const calRows = filteredCalendar();
      let seenMovies = Array.isArray(state.seen?.movies) ? state.seen.movies.filter(itemMatchesQuery) : [];
      let seenSeries = Array.isArray(state.seen?.series) ? state.seen.series.filter(itemMatchesQuery) : [];

      if (state.seenTypeFilter === "movies"){
        seenSeries = [];
      } else if (state.seenTypeFilter === "tv"){
        seenMovies = [];
      }

      const seenCount = seenMovies.length + seenSeries.length;
      const directRecs = Array.isArray(state.recommended?.direct) ? state.recommended.direct.filter(itemMatchesQuery) : [];
      const communityRecs = Array.isArray(state.recommended?.community) ? state.recommended.community.filter(itemMatchesQuery) : [];
      let communityRatings = Array.isArray(state.communityRatings) ? state.communityRatings.filter(itemMatchesQuery) : [];

      // ---- FILTERS ----
      const f = state.recFilters || {};

      if (f.minStars){
        communityRatings = communityRatings.filter(x => Number(x.avg_rating || 0) >= f.minStars);
      }

      if (f.type === "movies"){
        communityRatings = communityRatings.filter(x => x.media_kind !== "series");
      } else if (f.type === "tv"){
        communityRatings = communityRatings.filter(x => x.media_kind === "series");
      }

      // ---- SORT ----
      if (f.sort === "rating"){
        communityRatings.sort((a,b)=> (b.avg_rating||0)-(a.avg_rating||0));
      } else if (f.sort === "count"){
        communityRatings.sort((a,b)=> (b.rating_count||0)-(a.rating_count||0));
      } else {
        communityRatings.sort((a,b)=> new Date(b.updated_at||0)-new Date(a.updated_at||0));
      }
      const recommendedCount = directRecs.length + communityRecs.length + communityRatings.length;

      if (showingSeen){
        ensureSeenLoaded();
      }

      tvEl.classList.toggle("hidden", !showingTV);
      movieEl.classList.toggle("hidden", !showingMovies);
      calEl.classList.toggle("hidden", !showingCal);
      if (seenEl){
        seenEl.classList.toggle("hidden", !showingSeen);
        seenEl.style.display = showingSeen ? "" : "none";
      }
      if (recEl){
        recEl.classList.toggle("hidden", !showingRec);
        recEl.style.display = showingRec ? "" : "none";
      }

      if (recControls){
        recControls.style.display = showingRec ? "" : "none";
      }

      if (seenRangeWrap){
        seenRangeWrap.style.display = showingSeen ? "" : "none";
      }
      if (seenTypeWrap){
        seenTypeWrap.style.display = showingSeen ? "" : "none";
      }

      document.querySelectorAll(".tab").forEach(btn => {
        btn.classList.toggle("active", btn.getAttribute("data-tab") === state.activeTab);
      });

      if (showingTV) countEl.textContent = `${tvRows.length} TV item(s)`;
      else if (showingMovies) countEl.textContent = `${movieRows.length} movie item(s)`;
      else if (showingCal) countEl.textContent = `${calRows.length} calendar item(s)`;
      else if (showingSeen) countEl.textContent = `${seenCount} seen item(s)`;
      else {
        countEl.textContent = `${recommendedCount} recommendation(s)`;
        renderRecommendedFeed();
      }

      if (movieSortEl){
        movieSortEl.classList.toggle("hidden", !showingMovies);
        movieSortEl.value = state.movieSort || "smart_date";
      }
    }

    function refreshSearchUI(){
      const clearBtn = document.getElementById("watchlistSearchClear");
      clearBtn.classList.toggle("show", !!String(state.query || "").trim());
    }

    function applyFilter(){
      renderLists();
      renderCurrentTab();
      refreshSearchUI();
    }


    async function loadRecommendedFeed(){
      const r = await fetch("/api/watchlist/recommended_to_you", {
        credentials: "same-origin",
        cache: "no-store",
      });
      const j = await r.json().catch(() => ({}));
      if (!r.ok || !j.ok){
        throw new Error(j.error || ("HTTP " + r.status));
      }

      state.recommended = {
        direct: Array.isArray(j.direct) ? j.direct : [],
        community: Array.isArray(j.community) ? j.community : [],
      };
    }


    async function loadCommunityRatings(){
      try{
        const r = await fetch("/api/watchlist/community-ratings", {
          credentials: "same-origin",
          cache: "no-store",
        });
        const j = await r.json().catch(() => ({}));
        if (!r.ok || !j.ok){
          throw new Error(j.error || ("HTTP " + r.status));
        }
        state.communityRatings = Array.isArray(j.items) ? j.items : [];
      }catch(err){
        console.error(err);
        state.communityRatings = [];
      }
    }

    function communityRatingsSectionHTML(){
      const items = Array.isArray(state.communityRatings) ? state.communityRatings.filter(itemMatchesQuery) : [];
      if (!items.length){
        return "";
      }

      const row = (item) => {
        const poster = rowPosterHTML(item.poster_url, item.title);
        const avg = Number(item.avg_rating || 0).toFixed(1);
        const count = Number(item.rating_count || 0);
        const breakdownText = (Array.isArray(item.ratings) ? item.ratings : [])
          .map(r => `${r.user} — ${"★".repeat(Number(r.rating || 0))}`)
          .join(" | ");

        const breakdownHtml = (Array.isArray(item.ratings) ? item.ratings : []).map(r => `
          <span class="communityRatingChip">${escapeHTML(r.user || "")} — ${escapeHTML("★".repeat(Number(r.rating || 0)))}</span>
        `).join("");

        return `
          <div class="row">
            ${poster}
            <div class="rowMain">
              <div class="rowTitle">${escapeHTML(item.title || "Untitled")}</div>
              <div class="rowSub">
                <span class="communityRatingBadge" title="${escapeHTML(breakdownText)}">★ ${escapeHTML(avg)} · ${escapeHTML(String(count))} ratings</span>
              </div>
              <div class="rowBadges">
                ${item.media_kind === "series" ? badgeHTML("Series", "tv") : badgeHTML("Movie", "movie")}
                ${badgeHTML("Community", "pending")}
              </div>
              <div class="communityRatingBreakdown">
                ${breakdownHtml}
              </div>
            </div>
          </div>
        `;
      };

      return `
        <section class="calendarGroup">
          <h3 class="calendarHeading">Community Ratings (${items.length})</h3>
          ${items.map(row).join("")}
        </section>
      `;
    }

    
function ensureRecommendedControls(){
  if (document.getElementById("recControls")) return;

  const toolbarLeft = document.querySelector(".toolbarLeft");
  if (!toolbarLeft) return;

  const wrap = document.createElement("div");
  wrap.className = "seenRangeField";
  wrap.id = "recControls";

  wrap.innerHTML = `
    <label>Filter</label>
    <div class="seenControl" id="recStarsControl">
      <button class="seenControlBtn"><span data-seen-control-value></span><span class="seenControlCaret">▾</span></button>
      <div class="seenControlMenu">
        <button class="seenControlOption" data-value="0" data-label="All">All</button>
        <button class="seenControlOption" data-value="2" data-label="2★+">2★+</button>
        <button class="seenControlOption" data-value="3" data-label="3★+">3★+</button>
        <button class="seenControlOption" data-value="4" data-label="4★+">4★+</button>
        <button class="seenControlOption" data-value="5" data-label="5★">5★</button>
      </div>
    </div>

    <div class="seenControl" id="recTypeControl">
      <button class="seenControlBtn"><span data-seen-control-value></span><span class="seenControlCaret">▾</span></button>
      <div class="seenControlMenu">
        <button class="seenControlOption" data-value="all" data-label="All">All</button>
        <button class="seenControlOption" data-value="movies" data-label="Movies">Movies</button>
        <button class="seenControlOption" data-value="tv" data-label="TV">TV</button>
      </div>
    </div>

    <div class="seenControl" id="recSortControl">
      <button class="seenControlBtn"><span data-seen-control-value></span><span class="seenControlCaret">▾</span></button>
      <div class="seenControlMenu">
        <button class="seenControlOption" data-value="newest" data-label="Newest">Newest</button>
        <button class="seenControlOption" data-value="rating" data-label="Highest Rated">Highest Rated</button>
        <button class="seenControlOption" data-value="count" data-label="Most Rated">Most Rated</button>
      </div>
    </div>
  `;

  toolbarLeft.appendChild(wrap);

  qdInitSeenControl(document.getElementById("recStarsControl"), "0", async (val)=>{
    state.recFilters.minStars = Number(val||0);
    renderRecommendedFeed();
  });

  qdInitSeenControl(document.getElementById("recTypeControl"), "all", async (val)=>{
    state.recFilters.type = val || "all";
    renderRecommendedFeed();
  });

  qdInitSeenControl(document.getElementById("recSortControl"), "newest", async (val)=>{
    state.recFilters.sort = val || "newest";
    renderRecommendedFeed();
  });
}
function renderRecommendedFeed(){
      const el = document.getElementById("watchlistRecommended");
      if (!el) return;

      const direct = Array.isArray(state.recommended?.direct) ? state.recommended.direct.filter(itemMatchesQuery) : [];
      const community = Array.isArray(state.recommended?.community) ? state.recommended.community.filter(itemMatchesQuery) : [];
      let communityRatings = Array.isArray(state.communityRatings) ? state.communityRatings.filter(itemMatchesQuery) : [];

      const f = state.recFilters || { minStars: 0, type: "all", sort: "newest" };

      if (Number(f.minStars || 0) > 0){
        communityRatings = communityRatings.filter(x => Number(x.avg_rating || 0) >= Number(f.minStars || 0));
      }

      if (f.type === "movies"){
        communityRatings = communityRatings.filter(x => String(x.media_kind || "") !== "series");
      } else if (f.type === "tv"){
        communityRatings = communityRatings.filter(x => String(x.media_kind || "") === "series");
      }

      if (f.sort === "rating"){
        communityRatings.sort((a, b) => {
          const diff = Number(b.avg_rating || 0) - Number(a.avg_rating || 0);
          if (diff !== 0) return diff;
          return Number(b.rating_count || 0) - Number(a.rating_count || 0);
        });
      } else if (f.sort === "count"){
        communityRatings.sort((a, b) => {
          const diff = Number(b.rating_count || 0) - Number(a.rating_count || 0);
          if (diff !== 0) return diff;
          return Number(b.avg_rating || 0) - Number(a.avg_rating || 0);
        });
      } else {
        communityRatings.sort((a, b) => {
          const ad = new Date(a.updated_at || 0).getTime();
          const bd = new Date(b.updated_at || 0).getTime();
          return bd - ad;
        });
      }

      function row(item, kind){
        const poster = rowPosterHTML(item.poster_url, item.title);
        const subtitle = kind === "direct"
          ? [item.created_at ? formatDate(item.created_at) : ""].filter(Boolean).join(" • ")
          : [item.recommend_count ? `${item.recommend_count} recommendation${item.recommend_count === 1 ? "" : "s"}` : "", item.avg_rating ? `Avg ${item.avg_rating}★` : "", item.updated_at ? formatDate(item.updated_at) : ""].filter(Boolean).join(" • ");

        return `
          <div class="row">
            ${poster}
            <div class="rowMain">
              <div class="rowTitle">${escapeHTML(item.title || "Untitled")}</div>
              ${kind === "direct" && item.from_username ? `<div class="rowSub"><span class="recFrom">From ${escapeHTML(item.from_username)}</span></div>` : ``}
              ${subtitle ? `<div class="rowSub">${escapeHTML(subtitle)}</div>` : ``}
              ${kind === "direct" && item.note ? `<div class="recNote">${escapeHTML(item.note)}</div>` : ``}
              <div class="rowBadges">
                ${item.media_kind === "series" ? badgeHTML("Series", "tv") : badgeHTML("Movie", "movie")}
                ${kind === "direct" ? badgeHTML("For You", "pending") : badgeHTML("Community", "pending")}
              </div>
              <div class="rowActions" style="justify-content:flex-start;margin-top:8px;">
                ${item.open_url ? `<a class="miniBtn" href="${escapeHTML(item.open_url)}" target="_blank" rel="noopener noreferrer">Play</a>` : ``}
                <button class="miniBtn" type="button" data-rec-action="watched" data-media-kind="${escapeHTML(item.media_kind || "")}" data-media-key="${escapeHTML(item.media_key || "")}">Watched</button>
                <button class="miniBtn" type="button" data-rec-action="dismiss" data-media-kind="${escapeHTML(item.media_kind || "")}" data-media-key="${escapeHTML(item.media_key || "")}">Dismiss</button>
              </div>
            </div>
          </div>
        `;
      }

      function communityRatingRow(item){
        const poster = rowPosterHTML(item.poster_url, item.title);
        const avg = Number(item.avg_rating || 0).toFixed(1);
        const count = Number(item.rating_count || 0);

        const overview = String(item.overview || "").trim();

        const breakdownText = (Array.isArray(item.ratings) ? item.ratings : [])
          .map(r => `${r.user} — ${"★".repeat(Number(r.rating || 0))}`)
          .join(" | ");

        const typeLabel = item.media_kind === "series" ? "TV" : "Movie";
        const ratingLabel = `${avg} · ${count} rating${count === 1 ? "" : "s"} · ${typeLabel}`;

        const breakdownHtml = (Array.isArray(item.ratings) ? item.ratings : []).map(r => `
          <span class="communityRatingChip">${escapeHTML(r.user || "")} ${escapeHTML("★".repeat(Number(r.rating || 0)))}</span>
        `).join("");

        return `
          <div class="row communityRow">
            ${poster}
            <div class="rowMain">
              <div class="rowTitle">${escapeHTML(item.title || "Untitled")}</div>
              <div class="rowSub">
                <span class="communityRatingBadge" title="${escapeHTML(breakdownText)}">★ ${escapeHTML(ratingLabel)}</span>
              </div>
              <div class="communityRatingBreakdown compact">
                ${breakdownHtml}
              </div>

              ${overview ? `
                <div class="communityExtra">
                  <div class="communityOverviewLabel">Synopsis:</div>
                  <div class="communityOverview">${escapeHTML(overview)}</div>
                </div>
              ` : ``}
            </div>

            ${item.open_url ? `<a class="miniBtn communityPlayBtn" href="${escapeHTML(item.open_url)}" target="_blank" rel="noopener noreferrer">▶ Play</a>` : ``}
          </div>
        `;
      }

      let html = "";

      if (direct.length){
        html += `
          <section class="calendarGroup">
            <h3 class="calendarHeading">Directly Recommended to You (${direct.length})</h3>
            ${direct.map(item => row(item, "direct")).join("")}
          </section>
        `;
      }

      if (community.length){
        html += `
          <section class="calendarGroup">
            <h3 class="calendarHeading">Recommended by QueueDeck Users (${community.length})</h3>
            ${community.map(item => row(item, "community")).join("")}
          </section>
        `;
      }

      if (communityRatings.length){
        html += `
          <section class="calendarGroup">
            <h3 class="calendarHeading">Community Ratings (${communityRatings.length})</h3>
            ${communityRatings.map(item => communityRatingRow(item)).join("")}
          </section>
        `;
      }

      if (!html){
        html = `<div class="empty">${state.query ? "No recommendations match your search." : "No recommendations yet."}</div>`;
      }

      el.innerHTML = html;
    }


    function qdCloseSeenControls(){
      document.querySelectorAll(".seenControl.open").forEach(el => el.classList.remove("open"));
    }

    function qdInitSeenControl(root, currentValue, onSelect){
      if (!root) return;

      const btn = root.querySelector(".seenControlBtn");
      const menu = root.querySelector(".seenControlMenu");
      const valueEl = root.querySelector("[data-seen-control-value]");

      if (!btn || !menu || !valueEl) return;

      const options = Array.from(menu.querySelectorAll(".seenControlOption"));

      function syncActive(val){
        options.forEach(opt => {
          opt.classList.toggle("active", String(opt.getAttribute("data-value") || "") === String(val || ""));
        });
        const active = options.find(opt => opt.classList.contains("active"));
        valueEl.textContent = active ? String(active.getAttribute("data-label") || active.textContent || "").trim() : "";
      }

      syncActive(currentValue);

      btn.addEventListener("click", (e) => {
        e.preventDefault();
        e.stopPropagation();
        const willOpen = !root.classList.contains("open");
        qdCloseSeenControls();
        if (willOpen) root.classList.add("open");
      });

      options.forEach(opt => {
        opt.addEventListener("click", async (e) => {
          e.preventDefault();
          e.stopPropagation();
          const val = String(opt.getAttribute("data-value") || "");
          syncActive(val);
          root.classList.remove("open");
          await onSelect(val);
        });
      });
    }

    document.addEventListener("click", (e) => {
      if (!e.target.closest(".seenControl")) qdCloseSeenControls();
    });

    window.addEventListener("keydown", (e) => {
      if (e.key === "Escape") qdCloseSeenControls();
    });

    function ensureSeenRangeControl(){
      if (document.getElementById("seenRangeControl")) return;

      const toolbarLeft = document.querySelector(".toolbarLeft");
      if (!toolbarLeft) return;

      const wrap = document.createElement("div");
      wrap.className = "seenRangeField";
      wrap.innerHTML = `
        <label>Seen range</label>
        <div class="seenControl" id="seenRangeControl">
          <button class="seenControlBtn" type="button">
            <span data-seen-control-value></span>
            <span class="seenControlCaret">▾</span>
          </button>
          <div class="seenControlMenu">
            <button class="seenControlOption" type="button" data-value="1m" data-label="Last month">Last month</button>
            <button class="seenControlOption" type="button" data-value="3m" data-label="Last 3 months">Last 3 months</button>
            <button class="seenControlOption" type="button" data-value="6m" data-label="Last 6 months">Last 6 months</button>
            <button class="seenControlOption" type="button" data-value="1y" data-label="Last year">Last year</button>
            <button class="seenControlOption" type="button" data-value="all" data-label="All time">All time</button>
          </div>
        </div>
      `;

      toolbarLeft.appendChild(wrap);

      qdInitSeenControl(
        document.getElementById("seenRangeControl"),
        state.seenRange || "3m",
        async (val) => {
          state.seenRange = val || "3m";
          try{
            localStorage.setItem("qdSeenRange", state.seenRange);
          }catch(_){}
          await loadWatchlist();
        }
      );
    }


    function ensureSeenTypeControl(){
      if (document.getElementById("seenTypeControl")) return;

      const toolbarLeft = document.querySelector(".toolbarLeft");
      if (!toolbarLeft) return;

      const wrap = document.createElement("div");
      wrap.className = "seenTypeField";
      wrap.innerHTML = `
        <label>Seen type</label>
        <div class="seenControl" id="seenTypeControl">
          <button class="seenControlBtn" type="button">
            <span data-seen-control-value></span>
            <span class="seenControlCaret">▾</span>
          </button>
          <div class="seenControlMenu">
            <button class="seenControlOption" type="button" data-value="all" data-label="All">All</button>
            <button class="seenControlOption" type="button" data-value="movies" data-label="Movies">Movies</button>
            <button class="seenControlOption" type="button" data-value="tv" data-label="TV">TV</button>
          </div>
        </div>
      `;

      toolbarLeft.appendChild(wrap);

      qdInitSeenControl(
        document.getElementById("seenTypeControl"),
        state.seenTypeFilter || "all",
        async (val) => {
          state.seenTypeFilter = val || "all";
          try{
            localStorage.setItem("qdSeenTypeFilter", state.seenTypeFilter);
          }catch(_){}
          applyFilter();
        }
      );
    }

    async function loadWatchlist(){
      const loading = document.getElementById("watchlistLoading");
      const err = document.getElementById("watchlistError");

      loading.style.display = "block";
      err.style.display = "none";
      err.textContent = "";

      try{
        const r = await fetch(`/api/watchlist?seen_range=${encodeURIComponent(state.seenRange || "3m")}`, {
          credentials: "same-origin",
          cache: "no-store",
        });

        const j = await r.json().catch(() => ({}));
        if (!r.ok || !j.ok){
          throw new Error(j.error || ("HTTP " + r.status));
        }

        state.tv = Array.isArray(j.tv) ? j.tv : [];
        state.movies = Array.isArray(j.movies) ? j.movies : [];
        state.calendar = Array.isArray(j.calendar) ? j.calendar : [];
      state.seen = j.seen || { movies: [], series: [] };

        // defer heavy loads until tabs are opened
        applyFilter();
      }catch(e){
        console.error(e);
        err.style.display = "block";
        err.textContent = "Watchlist failed to load: " + (e.message || e);
        document.getElementById("watchlistCount").textContent = "0 item(s)";
      }finally{
        loading.style.display = "none";
      }
    }

    document.querySelectorAll(".tab").forEach(btn => {
      btn.addEventListener("click", () => {
        state.activeTab = btn.getAttribute("data-tab") || "tv";

        if (state.activeTab === "seen"){
          ensureSeenLoaded();
        }

        if (state.activeTab === "recommended" && !state.recommendedLoaded){
          state.recommendedLoaded = true;
          Promise.all([
            loadRecommendUsers(),
            loadSentRecommendations(),
            loadRecommendedFeed(),
            loadCommunityRatings()
          ]).then(()=>{
            renderRecommendedFeed();
          });
        }
        renderCurrentTab();
      });
    });

    const searchEl = document.getElementById("watchlistSearch");
    const clearEl = document.getElementById("watchlistSearchClear");
    const movieSortEl = document.getElementById("movieSortSelect");

    searchEl.addEventListener("input", () => {
      state.query = searchEl.value || "";
      applyFilter();
    });

    clearEl.addEventListener("click", () => {
      state.query = "";
      searchEl.value = "";
      applyFilter();
      searchEl.focus();
    });

    if (movieSortEl){
      movieSortEl.addEventListener("change", () => {
        state.movieSort = movieSortEl.value || "smart_date";
        applyFilter();
      });
    }


    (function wireWatchlistHelp(){
      const btn = document.getElementById("watchlistHelpBtn");
      const pop = document.getElementById("watchlistHelpPop");
      if (!btn || !pop) return;

      function close(){
        pop.classList.remove("open");
        pop.setAttribute("aria-hidden", "true");
        btn.setAttribute("aria-expanded", "false");
      }

      function open(){
        pop.classList.add("open");
        pop.setAttribute("aria-hidden", "false");
        btn.setAttribute("aria-expanded", "true");
      }

      btn.addEventListener("click", (e) => {
        e.preventDefault();
        e.stopPropagation();
        if (pop.classList.contains("open")) close();
        else open();
      });

      document.addEventListener("click", (e) => {
        if (!pop.contains(e.target) && !btn.contains(e.target)) close();
      });

      window.addEventListener("keydown", (e) => {
        if (e.key === "Escape") close();
      });
    })();

    function wireRecommendedActionsDelegated(){
      if (document.body.dataset.recommendedDelegated === "1") return;
      document.body.dataset.recommendedDelegated = "1";

      document.addEventListener("click", async (e) => {
        const btn = e.target.closest("[data-rec-action]");
        if (!btn) return;

        const action = btn.getAttribute("data-rec-action") || "";
        const mediaKind = btn.getAttribute("data-media-kind") || "";
        const mediaKey = btn.getAttribute("data-media-key") || "";

        if (!mediaKind || !mediaKey) return;

        const state = action === "watched" ? "watched" : "dismissed";

        try{
          const r = await fetch("/api/watchlist/recommendation_state", {
            method: "POST",
            credentials: "same-origin",
            headers: { "Content-Type": "application/json" },
            body: JSON.stringify({
              media_kind: mediaKind,
              media_key: mediaKey,
              state: state,
            }),
          });

          const j = await r.json().catch(() => ({}));
          if (!r.ok || !j.ok){
            throw new Error(j.error || ("HTTP " + r.status));
          }

          await loadRecommendedFeed();
          renderRecommendedFeed();
          renderCurrentTab();
        }catch(err){
          console.error(err);
          alert("Could not update recommendation.");
        }
      });
    }

    wireRecommendedActionsDelegated();
    ensureSeenRangeControl();
    ensureSeenTypeControl();
    ensureRecommendedControls();
    loadWatchlist();
  