
    let STATS_WINDOW = "lifetime";

    function setActiveStatsWindow(windowKey){
      STATS_WINDOW = windowKey || "lifetime";
      document.querySelectorAll('#statsWindowFilters .filterPill').forEach(btn => {
        btn.classList.toggle("active", String(btn.getAttribute("data-window") || "") === STATS_WINDOW);
      });
    }

    function renderHeatmap(cells){
      const weekdaysEl = document.getElementById("heatmapWeekdays");
      const bodyEl = document.getElementById("heatmapBody");
      if (!weekdaysEl || !bodyEl) return;

      const cols = 18;
      const rowNames = ["Mon", "Tue", "Wed", "Thu", "Fri", "Sat", "Sun"];
      const mapped = {
        "Monday": 0, "Tuesday": 1, "Wednesday": 2, "Thursday": 3,
        "Friday": 4, "Saturday": 5, "Sunday": 6,
      };

      weekdaysEl.innerHTML = ['<div></div>']
        .concat(Array.from({length: cols}, () => `<div></div>`))
        .join("");

      const grid = Array.from({length: 7}, () => Array.from({length: cols}, () => null));

      (cells || []).forEach((cell, idx) => {
        const week = Math.floor(idx / 7);
        const dayIdx = mapped[String(cell.weekday || "")];
        if (week >= 0 && week < cols && dayIdx >= 0 && dayIdx < 7){
          grid[dayIdx][week] = cell;
        }
      });

      const out = [];
      rowNames.forEach((name, rowIdx) => {
        out.push(`<div class="heatmapDayLabel">${name}</div>`);
        for (let col = 0; col < cols; col++){
          const cell = grid[rowIdx][col];
          const level = cell ? Number(cell.level || 0) : 0;
          const count = cell ? Number(cell.count || 0) : 0;
          const date = cell ? String(cell.date || "") : "";
          const title = date ? `${date} • ${count} plays` : "";
          out.push(`<div class="heatCell l${level}" title="${title.replace(/"/g, '&quot;')}"></div>`);
        }
      });

      bodyEl.innerHTML = out.join("");
    }

    function renderWeekdayBreakdown(counts){
      const list = document.getElementById("weekdayList");
      const donut = document.getElementById("weekdayDonut");
      const bestValue = document.getElementById("weekdayBestValue");
      const bestSub = document.getElementById("weekdayBestSub");
      if (!list || !donut || !bestValue || !bestSub) return;

      const order = ["Monday","Tuesday","Wednesday","Thursday","Friday","Saturday","Sunday"];
      const values = order.map(day => ({ name: day, value: Number((counts || {})[day] || 0) }));
      const total = values.reduce((s, x) => s + x.value, 0);

      const palette = [
        "rgba(124,92,255,.95)",
        "rgba(98,109,255,.95)",
        "rgba(78,161,255,.95)",
        "rgba(71,208,214,.95)",
        "rgba(64,208,160,.95)",
        "rgba(255,170,70,.95)",
        "rgba(255,92,122,.95)",
      ];

      if (!total){
        donut.style.background = "conic-gradient(rgba(255,255,255,.08) 0deg 360deg)";
        bestValue.textContent = "No data";
        bestSub.textContent = "No activity in this watch window.";
        list.innerHTML = '<div class="empty">No weekday activity yet.</div>';
        return;
      }

      let deg = 0;
      const segs = values.map((row, idx) => {
        const part = (row.value / total) * 360;
        const start = deg;
        deg += part;
        return `${palette[idx]} ${start}deg ${deg}deg`;
      });
      donut.style.background = `conic-gradient(${segs.join(", ")})`;

      const ranked = values.slice().sort((a,b) => b.value - a.value);
      const best = ranked[0];
      bestValue.textContent = best.name;
      bestSub.textContent = `${best.value} plays`;

      renderBarList(
        list,
        ranked.map(v => ({ name: v.name, value: v.value, item_key: "" })),
        row => `${row.value}`,
        "",
        ""
      );
    }

    function renderList(el, rows, valueFormatter){
      if (!el) return;
      if (!Array.isArray(rows) || !rows.length){
        el.innerHTML = '<div class="empty">Nothing to show yet.</div>';
        return;
      }

      el.innerHTML = rows.map(row => {
        const name = String(row.name || row.title || "Unknown");
        const meta = valueFormatter ? valueFormatter(row) : "";
        return `
          <div class="listRow">
            <div class="listName">${name}</div>
            <div class="listMeta">${meta}</div>
          </div>
        `;
      }).join("");
    }

    function ensureStatsToastWrap(){
      let wrap = document.getElementById("statsToastWrap");
      if (!wrap){
        wrap = document.createElement("div");
        wrap.id = "statsToastWrap";
        wrap.className = "statsToastWrap";
        document.body.appendChild(wrap);
      }
      return wrap;
    }

    async function unhideStatsItem(kind, itemId){
      const r = await fetch("/api/action/stats_unhide", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({
          kind: kind,
          item_id: itemId
        })
      });
      const j = await r.json().catch(() => ({}));
      if (!r.ok || !j.ok){
        throw new Error(j.error || ("HTTP " + r.status));
      }
    }

    function showStatsUndoToast({ label, kind, itemId }){
      const wrap = ensureStatsToastWrap();
      const toast = document.createElement("div");
      toast.className = "statsToast";
      toast.innerHTML = `
        <div class="statsToastTitle">Hidden from stats</div>
        <div class="statsToastRow">
          <div style="font-size:12px; color:rgba(255,255,255,.74); overflow:hidden; text-overflow:ellipsis; white-space:nowrap;">${String(label || "Item")}</div>
          <button class="statsToastBtn" type="button">Undo</button>
        </div>
      `;
      wrap.appendChild(toast);

      requestAnimationFrame(() => toast.classList.add("show"));

      let closed = false;
      const close = () => {
        if (closed) return;
        closed = true;
        toast.classList.remove("show");
        setTimeout(() => toast.remove(), 220);
      };

      const timer = setTimeout(close, 6000);

      toast.querySelector(".statsToastBtn").addEventListener("click", async () => {
        try{
          clearTimeout(timer);
          await unhideStatsItem(kind, itemId);
          close();
          await loadStats();
        }catch(err){
          console.error(err);
          alert("Failed to undo hidden stats item.");
        }
      });
    }

    async function hideStatsItem(section, itemKey, label, btn=null){
      console.log("stats hide request", { section, itemKey, label });

      const row = btn ? btn.closest(".barRow, .listRow") : null;
      if (btn){
        btn.disabled = true;
        btn.classList.add("isPending");
        btn.textContent = "Hiding…";
      }
      if (row){
        row.classList.add("rowPendingHide");
      }

      const r = await fetch("/api/action/stats_hide", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({
          section: section,
          item_key: itemKey,
          label: label
        })
      });
      const j = await r.json().catch(() => ({}));
      if (!r.ok || !j.ok){
        if (btn){
          btn.disabled = false;
          btn.classList.remove("isPending");
          btn.textContent = "Hide";
        }
        if (row){
          row.classList.remove("rowPendingHide");
        }
        throw new Error(j.error || ("HTTP " + r.status));
      }

      if (row){
        row.classList.add("rowHidingOut");
      }

      const kind = String(j.kind || "");
      const itemId = String(j.item_id || itemKey || "");

      showStatsUndoToast({
        label: label,
        kind: kind,
        itemId: itemId
      });

      await new Promise(resolve => setTimeout(resolve, 260));
      await loadStats();
    }

    function renderBarList(el, rows, valueFormatter, fillClass="", sectionKey=""){
      if (!el) return;
      if (!Array.isArray(rows) || !rows.length){
        el.innerHTML = '<div class="empty">Nothing to show yet.</div>';
        return;
      }

      const values = rows.map(r => Number(r.count ?? r.value ?? 0));
      const maxVal = Math.max(...values, 1);

      const rankClass = (idx) => {
        if (idx === 0) return "gold";
        if (idx === 1) return "silver";
        if (idx === 2) return "bronze";
        return "";
      };

      el.innerHTML = `<div class="barList">` + rows.map((row, idx) => {
        const name = String(row.name || row.title || "Unknown");
        const value = Number(row.count ?? row.value ?? 0);
        const pct = maxVal > 0 ? (value / maxVal) * 100 : 0;
        const meta = valueFormatter ? valueFormatter(row) : String(value);
        const itemKey = String(row.item_key || "");
        return `
          <div class="barRow">
            ${sectionKey && itemKey ? `<button class="rowHideBtn" data-stats-hide="1" data-section="${sectionKey}" data-item-key="${itemKey}" data-label="${name}">Hide</button>` : ""}
            <div class="barTop">
              <div class="barTopLeft">
                <div class="rankBadge ${rankClass(idx)}">#${idx + 1}</div>
                <div class="barName">${name}</div>
              </div>
              <div class="barMeta">${meta}</div>
            </div>
            <div class="barTrack">
              <div class="barFill ${fillClass}" data-target-width="${pct}" style="width:0%"></div>
            </div>
          </div>
        `;
      }).join("") + `</div>`;

      const fills = Array.from(el.querySelectorAll(".barFill"));

      fills.forEach(fill => {
        fill.style.width = "0%";
      });

      requestAnimationFrame(() => {
        fills.forEach(fill => void fill.offsetWidth);

        requestAnimationFrame(() => {
          fills.forEach(fill => {
            const target = fill.getAttribute("data-target-width") || "0";
            fill.style.width = `${target}%`;
          });
        });
      });

      el.querySelectorAll('[data-stats-hide="1"]').forEach(btn => {
        btn.addEventListener("click", async (e) => {
          e.preventDefault();
          e.stopPropagation();
          try{
            await hideStatsItem(
              btn.getAttribute("data-section") || "",
              btn.getAttribute("data-item-key") || "",
              btn.getAttribute("data-label") || "",
              btn
            );
          }catch(err){
            console.error(err);
            alert("Failed to hide stats item.");
          }
        });
      });
    }

    function renderQueueHealth(el, rows){
      if (!el) return;
      renderBarList(el, rows || [], row => `${row.value}`, "queue", "queue_health");
    }

    function renderCurrentActivity(el, current){
      if (!el) return;

      const rows = [];

      (current.continue_watching || []).forEach(x => {
        rows.push({
          title: `Continue Watching: ${x.title || "Item"}`,
          item_key: x.item_key || "",
        });
      });

      (current.nextup_tv || []).forEach(x => {
        rows.push({
          title: `Next Up TV: ${x.title || "Show"}${x.episode ? " • " + x.episode : ""}`,
          item_key: x.item_key || "",
        });
      });

      (current.nextup_anime || []).forEach(x => {
        rows.push({
          title: `Next Up Anime: ${x.title || "Anime"}${x.episode ? " • " + x.episode : ""}`,
          item_key: x.item_key || "",
        });
      });

      (current.latest_unwatched_movies || []).forEach(x => {
        rows.push({
          title: `Movie: ${x.title || "Movie"}${x.year ? " (" + x.year + ")" : ""}`,
          item_key: x.item_key || "",
        });
      });

      if (!rows.length){
        el.innerHTML = '<div class="empty">Nothing to show yet.</div>';
        return;
      }

      el.innerHTML = rows.slice(0, 12).map(row => `
        <div class="listRow">
          ${row.item_key ? `<button class="rowHideBtn" data-stats-hide="1" data-section="current_activity" data-item-key="${row.item_key}" data-label="${row.title.replace(/"/g, '&quot;')}">Hide</button>` : ""}
          <div class="listName">${row.title}</div>
        </div>
      `).join("");

      el.querySelectorAll('[data-stats-hide="1"]').forEach(btn => {
        btn.addEventListener("click", async (e) => {
          e.preventDefault();
          e.stopPropagation();
          try{
            await hideStatsItem(
              btn.getAttribute("data-section") || "",
              btn.getAttribute("data-item-key") || "",
              btn.getAttribute("data-label") || "",
              btn
            );
          }catch(err){
            console.error(err);
            alert("Failed to hide stats item.");
          }
        });
      });
    }

    function animateValue(id, endValue, duration=700){
      const el = document.getElementById(id);
      if (!el) return;

      const end = Number(endValue ?? 0);
      if (!Number.isFinite(end)){
        el.textContent = String(endValue ?? 0);
        return;
      }

      const startTime = performance.now();
      el.classList.add("animating");

      function step(now){
        const t = Math.min((now - startTime) / duration, 1);
        const eased = 1 - Math.pow(1 - t, 3);
        const value = Math.round(end * eased);
        el.textContent = String(value);
        if (t < 1){
          requestAnimationFrame(step);
        } else {
          el.textContent = String(end);
          el.classList.remove("animating");
        }
      }

      requestAnimationFrame(step);
    }

    function animateDonut(el, moviesDeg, tvDeg, duration=850){
      if (!el) return;

      const startTime = performance.now();

      function step(now){
        const t = Math.min((now - startTime) / duration, 1);
        const eased = 1 - Math.pow(1 - t, 3);

        const mDeg = moviesDeg * eased;
        const tDeg = tvDeg * eased;

        el.style.background = `conic-gradient(
          rgba(124,92,255,.95) 0deg ${mDeg}deg,
          rgba(78,161,255,.95) ${mDeg}deg ${mDeg + tDeg}deg,
          rgba(64,208,160,.95) ${mDeg + tDeg}deg 360deg
        )`;

        if (t < 1){
          requestAnimationFrame(step);
        }
      }

      el.style.background = `conic-gradient(
        rgba(124,92,255,.95) 0deg 0deg,
        rgba(78,161,255,.95) 0deg 0deg,
        rgba(64,208,160,.95) 0deg 360deg
      )`;

      requestAnimationFrame(step);
    }

    function setStatCardVisible(valueId, visible){
      const el = document.getElementById(valueId);
      const card = el ? el.closest(".statCard") : null;
      if (card){
        card.style.display = visible ? "" : "none";
      }
    }

    async function loadStats(windowKey = STATS_WINDOW){
      setActiveStatsWindow(windowKey);
      try{
        const r = await fetch(`/api/stats/overview?window=${encodeURIComponent(windowKey)}`, { cache: "no-store" });
        const j = await r.json().catch(() => ({}));

        if (!r.ok){
          throw new Error(j.error || ("HTTP " + r.status));
        }

        const o = j.overview || {};
        const availability = j.availability || {};

        setStatCardVisible("nextUpAnime", !!availability.anime);
        setStatCardVisible("airingTonight", !!availability.sonarr);
        setStatCardVisible("radarrMissing", !!availability.radarr);

        const queueHealthCard = document.getElementById("queueHealthList")?.closest(".card");
        if (queueHealthCard){
          const hasAnyQueueHealth =
            Number(o.continue_watching_count ?? 0) > 0 ||
            Number(o.nextup_tv_count ?? 0) > 0 ||
            (!!availability.anime && Number(o.nextup_anime_count ?? 0) >= 0) ||
            Number(o.unwatched_movies ?? 0) > 0 ||
            (!!availability.sonarr && Number(o.airing_tonight_count ?? 0) >= 0) ||
            Number(o.series_remaining ?? 0) > 0 ||
            (!!availability.radarr && Number(o.radarr_missing_count ?? 0) >= 0);
          queueHealthCard.style.display = hasAnyQueueHealth ? "" : "none";
        }

        animateValue("watchedMovies", o.watched_movies ?? 0);
        animateValue("watchedEpisodes", o.watched_episodes ?? 0);

        const totalMovies = Number(o.total_movies ?? 0);
        const watchedMoviesCount = Number(o.watched_movies ?? 0);
        const movieCompletionPercent = Number(o.completion_percent ?? 0);

        const backlogFill = document.getElementById("movieBacklogFill");
        const backlogLabel = document.getElementById("movieBacklogLabel");

        if (backlogFill){
          backlogFill.style.width = `${Math.max(0, Math.min(100, movieCompletionPercent))}%`;
        }
        if (backlogLabel){
          backlogLabel.textContent = `${watchedMoviesCount} / ${totalMovies} watched`;
        }
        animateValue("watchedTvEpisodes", o.watched_tv_episodes ?? 0);
        animateValue("watchedAnimeEpisodes", o.watched_anime_episodes ?? 0);
        animateValue("watchedTvEpisodesMirror", o.watched_tv_episodes ?? 0);
        animateValue("watchedAnimeEpisodesMirror", o.watched_anime_episodes ?? 0);
        animateValue("seriesProgress", o.series_in_progress ?? 0);
        animateValue("seriesProgressChip", o.series_in_progress ?? 0);
        animateValue("completedSeries", o.completed_series ?? 0);
        animateValue("continueWatching", o.continue_watching_count ?? 0);
        animateValue("nextUpTv", o.nextup_tv_count ?? 0);
        animateValue("nextUpAnime", o.nextup_anime_count ?? 0);
        animateValue("seriesRemaining", o.series_remaining ?? 0);
        animateValue("unwatchedMovies", o.unwatched_movies ?? 0);
        animateValue("airingTonight", o.airing_tonight_count ?? 0);
        animateValue("radarrMissing", o.radarr_missing_count ?? 0);

        const t = j.time_stats || {};
        animateValue("currentStreak", t.current_streak ?? 0);
        animateValue("longestStreak", t.longest_streak ?? 0);
        document.getElementById("avgMovieRuntime").textContent = `${Number(t.average_movie_runtime ?? 0).toFixed(1)}m`;
        document.getElementById("avgEpisodeRuntime").textContent = `${Number(t.average_episode_runtime ?? 0).toFixed(1)}m`;
        animateValue("startedSeries", t.started_series ?? 0);
        animateValue("finishedSeries", t.finished_series ?? 0);
        document.getElementById("completionRate").textContent = `${Number(t.completion_rate ?? 0).toFixed(1)}%`;
        document.getElementById("bestWatchDay").textContent = t.best_day || "—";

        const heatmapRows = j.heatmap || [];
        renderHeatmap(heatmapRows);
        renderWeekdayBreakdown(j.weekday_counts || {});

        const totalPlays = Object.values(j.weekday_counts || {}).reduce((sum, v) => sum + Number(v || 0), 0);
        const activeDays = heatmapRows.filter(x => Number(x.count || 0) > 0).length;

        animateValue("activityTotalPlays", totalPlays);
        animateValue("activityActiveDays", activeDays);
        animateValue("activityCurrentStreak", t.current_streak ?? 0);
        animateValue("activityLongestStreak", t.longest_streak ?? 0);

        renderBarList(document.getElementById("topShowsList"), j.top_shows || [], row => `${row.count ?? 0} watched`, "", "top_shows");
        renderBarList(document.getElementById("topAnimeList"), j.top_anime || [], row => `${row.count ?? 0} watched`, "anime", "top_anime");
        renderBarList(document.getElementById("topGenresList"), j.top_genres || [], row => `${row.count ?? 0} plays`, "genre", "top_genres");
        renderQueueHealth(document.getElementById("queueHealthList"), j.queue_health_rows || []);
        renderCurrentActivity(document.getElementById("currentActivityList"), j.current_sections || {});

        const watchedMovies = Number(o.watched_movies ?? 0);
        const watchedTvEpisodes = Number(o.watched_tv_episodes ?? 0);
        const watchedAnimeEpisodes = Number(o.watched_anime_episodes ?? 0);
        const watchedTotal = watchedMovies + watchedTvEpisodes + watchedAnimeEpisodes;

        const moviesPct = watchedTotal > 0 ? (watchedMovies / watchedTotal) * 100 : 0;
        const tvPct = watchedTotal > 0 ? (watchedTvEpisodes / watchedTotal) * 100 : 0;
        const animePct = watchedTotal > 0 ? (watchedAnimeEpisodes / watchedTotal) * 100 : 0;

        document.getElementById("splitMoviesMeta").textContent = `${watchedMovies} • ${moviesPct.toFixed(0)}%`;
        document.getElementById("splitTvMeta").textContent = `${watchedTvEpisodes} • ${tvPct.toFixed(0)}%`;
        document.getElementById("splitAnimeMeta").textContent = `${watchedAnimeEpisodes} • ${animePct.toFixed(0)}%`;
        document.getElementById("watchSplitTotal").textContent = `${watchedTotal}`;

        const moviesDeg = watchedTotal > 0 ? (watchedMovies / watchedTotal) * 360 : 0;
        const tvDeg = watchedTotal > 0 ? (watchedTvEpisodes / watchedTotal) * 360 : 0;

        const donut = document.getElementById("watchSplitDonut");
        if (donut){
          animateDonut(donut, moviesDeg, tvDeg, 900);
        }
      }catch(e){
        console.error(e);
      }
    }

    document.querySelectorAll('#statsWindowFilters .filterPill').forEach(btn => {
      btn.addEventListener('click', () => {
        const w = String(btn.getAttribute('data-window') || 'lifetime');
        loadStats(w);
      });
    });

    (async function initStatsPage(){
      try{
        const r = await fetch("/settings/api", { cache: "no-store" });
        const settings = await r.json().catch(() => ({}));
        applyStatsLayoutFromSettings(settings || {});
      }catch(err){
        console.warn("Failed to load stats layout settings", err);
      }
      loadStats();
    })();
  
    function applyStatsLayoutFromSettings(settings){
      try{
        const wrap = document.querySelector(".wrap");
        if (!wrap) return;

        const order = String(settings.stats_layout_order || "")
          .split(",")
          .map(s => s.trim())
          .filter(Boolean);

        const hidden = new Set(
          String(settings.stats_layout_hidden || "")
            .split(",")
            .map(s => s.trim())
            .filter(Boolean)
        );

        const topbar = wrap.querySelector(".topbar");

        const sectionMap = {
          overview: wrap.querySelector('[data-stats-section="overview"]'),
          watch_window: wrap.querySelector('[data-stats-section="watch_window"]'),
          watch_activity: wrap.querySelector('[data-stats-section="watch_activity"]'),
          top_shows: wrap.querySelector('[data-stats-section="top_pair_one"]'),
          top_genres: wrap.querySelector('[data-stats-section="top_pair_one"]'),
          top_anime: wrap.querySelector('[data-stats-section="top_pair_two"]'),
          queue_health: wrap.querySelector('[data-stats-section="top_pair_two"]'),
          current_activity: wrap.querySelector('[data-stats-section="top_pair_three"]'),
          watch_split: wrap.querySelector('[data-stats-section="top_pair_three"]'),
        };

        const pairOne = wrap.querySelector('[data-stats-section="top_pair_one"]');
        const pairTwo = wrap.querySelector('[data-stats-section="top_pair_two"]');
        const pairThree = wrap.querySelector('[data-stats-section="top_pair_three"]');

        const pairOneCards = pairOne ? pairOne.querySelectorAll(".card") : [];
        const pairTwoCards = pairTwo ? pairTwo.querySelectorAll(".card") : [];
        const pairThreeCards = pairThree ? pairThree.querySelectorAll(".card") : [];

        if (pairOneCards[0]) pairOneCards[0].style.display = hidden.has("top_shows") ? "none" : "";
        if (pairOneCards[1]) pairOneCards[1].style.display = hidden.has("top_genres") ? "none" : "";
        if (pairTwoCards[0]) pairTwoCards[0].style.display = hidden.has("top_anime") ? "none" : "";
        if (pairTwoCards[1]) pairTwoCards[1].style.display = hidden.has("queue_health") ? "none" : "";
        if (pairThreeCards[0]) pairThreeCards[0].style.display = hidden.has("current_activity") ? "none" : "";
        if (pairThreeCards[1]) pairThreeCards[1].style.display = hidden.has("watch_split") ? "none" : "";

        if (sectionMap.overview) sectionMap.overview.style.display = hidden.has("overview") ? "none" : "";
        if (sectionMap.watch_window) sectionMap.watch_window.style.display = hidden.has("watch_window") ? "none" : "";
        if (sectionMap.watch_activity) sectionMap.watch_activity.style.display = hidden.has("watch_activity") ? "none" : "";

        if (pairOne) pairOne.style.display = (hidden.has("top_shows") && hidden.has("top_genres")) ? "none" : "";
        if (pairTwo) pairTwo.style.display = (hidden.has("top_anime") && hidden.has("queue_health")) ? "none" : "";
        if (pairThree) pairThree.style.display = (hidden.has("current_activity") && hidden.has("watch_split")) ? "none" : "";

        const uniqueNodes = [];
        order.forEach(key => {
          const node = sectionMap[key];
          if (node && !uniqueNodes.includes(node)){
            uniqueNodes.push(node);
          }
        });

        uniqueNodes.forEach(node => {
          if (node && topbar && node.parentNode === wrap){
            wrap.insertBefore(node, null);
          }
        });

      }catch(e){
        console.warn("Stats layout apply failed", e);
      }
    }

