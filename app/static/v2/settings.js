
      const fields = [
        "limit_continue_watching",
        "limit_nextup_tv",
        "limit_nextup_anime",
        "limit_series_remaining",
        "limit_latest_unwatched_tv",
        "limit_latest_unwatched_anime",
        "limit_radarr_recent",
        "limit_radarr_upcoming",
        "limit_radarr_missing",
        "limit_sonarr_upcoming",
        "limit_sonarr_missing",
        "limit_download_activity",
        "limit_seerr_requests",
        "limit_discover_results",
        "stats_layout_order",
        "stats_layout_hidden",
        "tmdb_bearer_token",
        "tmdb_api_key",
        "trakt_client_id",
        "letterboxd_rss_url",
        "letterboxd_rss_urls",
        "discover_title_overrides",
        "discover_weight_tmdb",
        "discover_weight_tmdb_popular",
        "discover_weight_trakt",
        "discover_weight_trakt_popular",
        "discover_weight_letterboxd",
        "discover_weight_tvmaze",
        "discover_weight_anilist",
        "discover_bonus_2",
        "discover_bonus_3",
        "discover_bonus_4",
        "discover_bonus_5",
        "discover_bonus_6",
        "discover_hot_threshold",
        "discover_enrich_scale",
        "discover_weight_tmdb_popular",
        "discover_weight_trakt",
        "discover_weight_trakt_popular",
        "discover_weight_letterboxd",
        "discover_weight_tvmaze",
        "discover_weight_anilist",
        "discover_bonus_2",
        "discover_bonus_3",
        "discover_bonus_4",
        "discover_bonus_5",
        "discover_bonus_6",
        "discover_hot_threshold",
        "discover_enrich_scale",
        "discover_weight_trakt",
        "discover_bonus_2",
        "discover_bonus_3",
        "discover_bonus_4",
        "discover_hot_threshold"
      ];

      const checkboxFields = [
        "show_guidance",
        "show_sec_cw",
        "show_sec_nextup_tv",
        "show_sec_sonarr",
        "show_sec_nextup_anime",
        "show_sec_rem",
        "show_sec_latest_tv",
        "show_sec_latest_anime",
        "show_sec_radarr_recent",
        "show_sec_radarr_missing",
        "show_sec_downloads",
        "show_sec_my_requests",
        "hide_future_nextup_for_hidden_series"
      ];
      const statusBox = document.getElementById("statusBox");
      const discoverEnrichScale = document.getElementById("discover_enrich_scale");
      const discoverEnrichScaleValue = document.getElementById("discover_enrich_scale_value");

      function syncDiscoverEnrichScaleLabel(){
        if (!discoverEnrichScale || !discoverEnrichScaleValue) return;
        const v = String(discoverEnrichScale.value || "100").trim() || "100";
        discoverEnrichScaleValue.textContent = `${v}%`;
      }

      function setStatus(text, kind){
        statusBox.className = "status" + (kind ? (" " + kind) : "");
        statusBox.textContent = text;
        clearTimeout(setStatus.timer);
        if (kind === 'ok') setStatus.timer = setTimeout(() => statusBox.textContent = '', 3200);
      }

      function resetDiscoverDefaults(){
        const defaults = {
          discover_weight_tmdb: "1.0",
          discover_weight_tmdb_popular: "0.95",
          discover_weight_trakt: "1.0",
          discover_weight_trakt_popular: "0.90",
          discover_weight_letterboxd: "0.58",
          discover_weight_tvmaze: "0.80",
          discover_weight_anilist: "0.92",
          discover_bonus_2: "0.08",
          discover_bonus_3: "0.18",
          discover_bonus_4: "0.28",
          discover_bonus_5: "0.34",
          discover_bonus_6: "0.40",
          discover_hot_threshold: "0.72",
          discover_enrich_scale: "100"
        };

        for (const [key, value] of Object.entries(defaults)){
          const el = document.getElementById(key);
          if (!el) continue;
          el.value = value;
          paintRange(el);
        }

        syncDiscoverEnrichScaleLabel();
        setStatus("✅ Discover defaults restored in the form. Click Save Preferences to keep them.", "ok");
      }

      const rssFeedsList = document.getElementById("rssFeedsList");
      const rssStatus = document.getElementById("rssStatus");
      const regenRssTokenBtn = document.getElementById("regenRssTokenBtn");

      function setRssStatus(text, kind=""){
        if (!rssStatus) return;
        rssStatus.className = "status" + (kind ? (" " + kind) : "");
        rssStatus.textContent = text;
      }

      async function qdCopyText(val){
        const s = String(val || "");
        try{
          if (navigator.clipboard && navigator.clipboard.writeText){
            await navigator.clipboard.writeText(s);
            return true;
          }
        }catch(_){}
        try{
          const ta = document.createElement("textarea");
          ta.value = s;
          ta.setAttribute("readonly", "readonly");
          ta.style.position = "fixed";
          ta.style.left = "-9999px";
          document.body.appendChild(ta);
          ta.select();
          const ok = document.execCommand("copy");
          document.body.removeChild(ta);
          return !!ok;
        }catch(_){
          return false;
        }
      }

      function renderRssFeeds(data){
        if (!rssFeedsList) return;

        const feeds = Array.isArray(data?.feeds) ? data.feeds : [];
        if (!feeds.length){
          rssFeedsList.innerHTML = `
            <div class="field" style="min-height:auto;">
              <div style="font-weight:800; margin-bottom:4px;">No RSS feeds available</div>
              <div style="color:var(--muted); font-size:13px; line-height:1.4;">
                RSS feeds appear here when the required services are configured for your account.
              </div>
            </div>
          `;
          return;
        }

        rssFeedsList.innerHTML = feeds.map(feed => `
          <div class="field" style="min-height:auto; padding:12px 14px;">
            <div style="display:flex; justify-content:space-between; gap:12px; align-items:flex-start; flex-wrap:wrap;">
              <div style="min-width:0; flex:1 1 320px;">
                <div style="font-weight:900; margin-bottom:6px;">${feed.label || feed.key || "RSS Feed"}</div>
                <div style="font-size:12px; color:var(--muted); line-height:1.35; word-break:break-all;">${feed.url || ""}</div>
              </div>
              <div style="display:flex; gap:8px; flex-wrap:wrap;">
                <button class="btn secondary" type="button" data-rss-copy="${feed.url || ""}">Copy URL</button>
                <a class="btn secondary" href="${feed.url || "#"}" target="_blank" rel="noopener">Open</a>
              </div>
            </div>
          </div>
        `).join("");

        rssFeedsList.querySelectorAll("[data-rss-copy]").forEach(btn => {
          btn.addEventListener("click", async () => {
            const url = btn.getAttribute("data-rss-copy") || "";
            const ok = await qdCopyText(url);
            setRssStatus(ok ? "RSS feed URL copied." : "Copy failed. Copy the URL manually.", ok ? "ok" : "bad");
          });
        });
      }

      async function loadRssFeeds(){
        setRssStatus("Loading RSS feeds...");
        try{
          const r = await fetch("/settings/rss-info", { cache: "no-store" });
          const data = await r.json().catch(() => ({}));
          if (!r.ok || !data.ok){
            throw new Error(data.error || ("HTTP " + r.status));
          }
          renderRssFeeds(data);
          setRssStatus("RSS feeds ready.", "ok");
        }catch(e){
          console.error(e);
          if (rssFeedsList){
            rssFeedsList.innerHTML = "";
          }
          setRssStatus("Failed to load RSS feeds: " + (e.message || e), "bad");
        }
      }

      async function regenerateRssToken(){
        setRssStatus("Regenerating RSS token...");
        try{
          const r = await fetch("/settings/rss-token/regenerate", {
            method: "POST",
            headers: { "Content-Type": "application/json" }
          });
          const data = await r.json().catch(() => ({}));
          if (!r.ok || !data.ok){
            throw new Error(data.error || ("HTTP " + r.status));
          }
          await loadRssFeeds();
          setRssStatus("RSS token regenerated. Update any feed reader subscriptions with the new URLs.", "ok");
        }catch(e){
          console.error(e);
          setRssStatus("Failed to regenerate RSS token: " + (e.message || e), "bad");
        }
      }

      async function clearDiscoverCache(){
        setStatus("Clearing Discover cache...", "");
        try{
          const r = await fetch("/api/discover/clear-cache", {
            method: "POST",
            headers: { "Content-Type": "application/json" }
          });
          const data = await r.json().catch(() => ({}));
          if (!r.ok || !data.ok){
            throw new Error(data.error || ("HTTP " + r.status));
          }
          setStatus("✅ Discover cache cleared. The next Discover load will rebuild fresh results.", "ok");
        }catch(e){
          console.error(e);
          setStatus("Failed to clear Discover cache: " + e.message, "bad");
        }
      }

      function paintRange(el){
        if (!el) return;
        const min = Number(el.min || 0);
        const max = Number(el.max || 100);
        const val = Number(el.value || min);
        const pct = max > min ? ((val - min) / (max - min)) * 100 : 0;

        el.style.setProperty(
          "--range-bg",
          `linear-gradient(90deg,
            rgba(124,92,255,.95) 0%,
            rgba(78,161,255,.92) ${pct}%,
            rgba(255,255,255,.16) ${pct}%,
            rgba(255,255,255,.16) 100%)`
        );

        const pill = document.getElementById("val_" + el.id);
        if (pill) pill.textContent = String(val);
      }

      function paintAllRanges(){
        fields.forEach((k) => {
          const el = document.getElementById(k);
          if (!el) return;
          paintRange(el);
        });
      }

      const letterboxdFeedsField = document.getElementById("letterboxd_rss_urls");
      const letterboxdFeedsEditor = document.getElementById("letterboxdFeedsEditor");
      const addLetterboxdFeedBtn = document.getElementById("addLetterboxdFeed");

      function qdEscAttr(v){
        return String(v ?? "")
          .replace(/&/g, "&amp;")
          .replace(/"/g, "&quot;")
          .replace(/</g, "&lt;")
          .replace(/>/g, "&gt;");
      }

      function parseLetterboxdFeeds(raw){
        raw = String(raw || "").replace(/\r\n/g, "\n").trim();
        if (!raw) return [];

        return raw
          .split("\n")
          .map(line => String(line || "").trim())
          .filter(Boolean)
          .map(line => {
            const parts = line.split("|");
            if (parts.length >= 2) {
              const label = String(parts.shift() || "").trim();
              const url = String(parts.join("|") || "").trim();
              return { label, url };
            }
            return { label: "", url: String(line || "").trim() };
          });
      }

      function serializeLetterboxdFeeds(rows){
        return (rows || [])
          .map(r => ({
            label: String(r.label || "").trim(),
            url: String(r.url || "").trim(),
          }))
          .filter(r => r.label || r.url)
          .map(r => r.label ? `${r.label} | ${r.url}` : r.url)
          .join("\n");
      }

      function collectLetterboxdFeedRows(){
        if (!letterboxdFeedsEditor) return [];
        return [...letterboxdFeedsEditor.querySelectorAll(".feedRow")].map(row => ({
          label: row.querySelector('[data-feed-field="label"]')?.value || "",
          url: row.querySelector('[data-feed-field="url"]')?.value || "",
        }));
      }

      function syncLetterboxdFeedsHiddenField(){
        if (!letterboxdFeedsField) return;
        letterboxdFeedsField.value = serializeLetterboxdFeeds(collectLetterboxdFeedRows());
      }

      function renderLetterboxdFeedsEmptyState(){
        if (!letterboxdFeedsEditor) return;
        const rows = letterboxdFeedsEditor.querySelectorAll(".feedRow");
        const existing = letterboxdFeedsEditor.querySelector(".feedEmpty");

        if (!rows.length){
          if (!existing){
            const empty = document.createElement("div");
            empty.className = "feedEmpty";
            empty.textContent = "No Letterboxd feeds added yet.";
            letterboxdFeedsEditor.appendChild(empty);
          }
        } else if (existing){
          existing.remove();
        }
      }

      function makeLetterboxdFeedRow(feed = {}){
        const row = document.createElement("div");
        row.className = "feedRow";
        row.innerHTML = `
          <div class="feedCell">
            <input type="text" data-feed-field="label" placeholder="Kurstboy" value="${qdEscAttr(feed.label || "")}">
          </div>
          <div class="feedCell">
            <input type="text" data-feed-field="url" placeholder="https://letterboxd.com/name/rss/" value="${qdEscAttr(feed.url || "")}">
          </div>
          <div class="feedCell">
            <button type="button" class="feedDelete" title="Remove feed">×</button>
          </div>
        `;

        row.querySelectorAll("input").forEach(input => {
          input.addEventListener("input", syncLetterboxdFeedsHiddenField);
        });

        row.querySelector(".feedDelete").addEventListener("click", () => {
          row.remove();
          renderLetterboxdFeedsEmptyState();
          syncLetterboxdFeedsHiddenField();
        });

        return row;
      }

      function renderLetterboxdFeedsEditor(){
        if (!letterboxdFeedsEditor || !letterboxdFeedsField) return;

        const rows = parseLetterboxdFeeds(letterboxdFeedsField.value || "");
        letterboxdFeedsEditor.innerHTML = `
          <div class="feedHeader">
            <div>Label</div>
            <div>RSS URL</div>
            <div></div>
          </div>
        `;

        rows.forEach(feed => {
          letterboxdFeedsEditor.appendChild(makeLetterboxdFeedRow(feed));
        });

        renderLetterboxdFeedsEmptyState();
        syncLetterboxdFeedsHiddenField();
      }

      function addLetterboxdFeedRow(feed = {}){
        if (!letterboxdFeedsEditor) return;
        const empty = letterboxdFeedsEditor.querySelector(".feedEmpty");
        if (empty) empty.remove();
        letterboxdFeedsEditor.appendChild(makeLetterboxdFeedRow(feed));
        syncLetterboxdFeedsHiddenField();
      }

      if (addLetterboxdFeedBtn){
        addLetterboxdFeedBtn.addEventListener("click", () => {
          addLetterboxdFeedRow({ label: "", url: "" });
        });
      }

      function getPayload(){
        syncLetterboxdFeedsHiddenField();
        const payload = {};
        for (const k of fields){
          const el = document.getElementById(k);
          if (!el) continue;
          if (k === "letterboxd_rss_urls") {
          payload[k] = el ? String(el.value || "").replace(/\r\n/g,"\n").trim() : "";
        } else {
          payload[k] = el ? String(el.value || "").trim() : "";
        }
        }
        for (const k of checkboxFields){
          const el = document.getElementById(k);
          payload[k] = (el && el.checked) ? "1" : "";
        }
        payload.homepage_section_order = JSON.stringify(readHomepageOrder());
        return payload;
      }

      function syncHomepageSectionToggleVisibility(settings){
        const hasJellyfin = !!(
          String(settings?.jellyfin_url || "").trim() &&
          settings?.jellyfin_configured_key &&
          String(settings?.jellyfin_user || "").trim()
        );

        const hasSonarr = !!(
          String(settings?.sonarr_url || "").trim() &&
          settings?.sonarr_configured_key
        );

        const hasRadarr = !!(
          String(settings?.radarr_url || "").trim() &&
          settings?.radarr_configured_key
        );

        const hasSeerr = !!(
          String(settings?.seerr_url || "").trim() &&
          settings?.seerr_configured_key
        );

        const hasAnime = hasJellyfin && !!(
          String(settings?.anime_path || settings?.anime_paths || settings?.animePath || "").trim()
        );

        const visibility = {
          show_sec_cw: hasJellyfin,
          show_sec_nextup_tv: hasJellyfin,
          show_sec_sonarr: hasSonarr,
          show_sec_nextup_anime: hasAnime,
          show_sec_rem: hasJellyfin,
          show_sec_latest_tv: hasJellyfin,
          show_sec_latest_anime: hasAnime,
          show_sec_radarr_recent: hasRadarr,
          show_sec_radarr_missing: hasRadarr,
          show_sec_downloads: (hasSonarr || hasRadarr),
          show_sec_my_requests: hasSeerr,
        };

        const mapToOrderId = {
          show_sec_cw: "sec-cw",
          show_sec_nextup_tv: "sec-nextup-tv",
          show_sec_sonarr: "sec-sonarr",
          show_sec_nextup_anime: "sec-nextup-anime",
          show_sec_rem: "sec-rem",
          show_sec_latest_tv: "sec-latest-tv",
          show_sec_latest_anime: "sec-latest-anime",
          show_sec_radarr_recent: "sec-radarr-recent",
          show_sec_radarr_missing: "sec-radarr-missing",
          show_sec_my_requests: "sec-my-requests",
        };

        Object.entries(visibility).forEach(([key, on]) => {
          const row = document.querySelector(`[data-section-toggle="${key}"]`);
          if (row) row.style.display = on ? "" : "none";

          const orderId = mapToOrderId[key];
          const orderRow = orderId ? document.querySelector(`[data-order-item="${orderId}"]`) : null;
          if (orderRow) orderRow.style.display = on ? "" : "none";
        });

        const list = getHomepageOrderListEl();
        if (list){
          Array.from(list.querySelectorAll(".orderItem")).forEach(el => {
            const isHidden = el.style.display === "none";
            el.draggable = !isHidden;
          });
        }
      }

      const homepageOrderDefault = [
        "sec-cw",
        "sec-nextup-tv",
        "sec-sonarr",
        "sec-nextup-anime",
        "sec-rem",
        "sec-latest-tv",
        "sec-latest-anime",
        "sec-radarr-recent",
        "sec-radarr-missing",
        "sec-my-requests",
      ];

      function getHomepageOrderListEl(){
        return document.getElementById("homepageOrderList");
      }

      function normalizeHomepageOrder(rawOrder){
        const valid = new Set(homepageOrderDefault);
        const out = [];
        (Array.isArray(rawOrder) ? rawOrder : []).forEach(v => {
          const s = String(v || "").trim();
          if (valid.has(s) && !out.includes(s)) out.push(s);
        });
        homepageOrderDefault.forEach(v => {
          if (!out.includes(v)) out.push(v);
        });
        return out;
      }

      function readHomepageOrder(){
        const list = getHomepageOrderListEl();
        if (!list) return [...homepageOrderDefault];
        return Array.from(list.querySelectorAll(".orderItem"))
          .map(el => String(el.getAttribute("data-order-item") || "").trim())
          .filter(Boolean);
      }

      function applyHomepageOrder(order){
        const list = getHomepageOrderListEl();
        if (!list) return;
        const normalized = normalizeHomepageOrder(order);
        const byId = {};
        list.querySelectorAll(".orderItem").forEach(el => {
          byId[String(el.getAttribute("data-order-item") || "").trim()] = el;
        });
        normalized.forEach(id => {
          if (byId[id]) list.appendChild(byId[id]);
        });
      }

      function initHomepageOrderDragDrop(){
        const list = getHomepageOrderListEl();
        if (!list || list.dataset.dragInit === "1") return;
        list.dataset.dragInit = "1";

        let dragEl = null;

        list.addEventListener("dragstart", (e) => {
          const item = e.target.closest(".orderItem");
          if (!item) return;
          dragEl = item;
          item.classList.add("dragging");
          try{
            e.dataTransfer.effectAllowed = "move";
            e.dataTransfer.setData("text/plain", item.getAttribute("data-order-item") || "");
          }catch(_){}
        });

        list.addEventListener("dragend", () => {
          list.querySelectorAll(".orderItem.dragging").forEach(el => el.classList.remove("dragging"));
          dragEl = null;
        });

        list.addEventListener("dragover", (e) => {
          e.preventDefault();
          const after = getDragAfterElement(list, e.clientY);
          if (!dragEl) return;
          if (!after){
            list.appendChild(dragEl);
          } else if (after !== dragEl){
            list.insertBefore(dragEl, after);
          }
        });
      }

      function getDragAfterElement(container, y){
        const els = [...container.querySelectorAll(".orderItem:not(.dragging)")];
        let closest = { offset: Number.NEGATIVE_INFINITY, el: null };

        els.forEach(el => {
          const box = el.getBoundingClientRect();
          const offset = y - box.top - box.height / 2;
          if (offset < 0 && offset > closest.offset){
            closest = { offset, el };
          }
        });

        return closest.el;
      }

      const statsLayoutDefault = [
        "overview",
        "watch_window",
        "watch_activity",
        "top_shows",
        "top_genres",
        "top_anime",
        "queue_health",
        "current_activity",
        "watch_split"
      ];

      function getStatsLayoutListEl(){
        return document.getElementById("statsLayoutList");
      }

      function normalizeStatsLayout(rawOrder){
        const valid = new Set(statsLayoutDefault);
        const out = [];
        (Array.isArray(rawOrder) ? rawOrder : []).forEach(v => {
          const s = String(v || "").trim();
          if (valid.has(s) && !out.includes(s)) out.push(s);
        });
        statsLayoutDefault.forEach(v => {
          if (!out.includes(v)) out.push(v);
        });
        return out;
      }

      function readStatsLayoutOrder(){
        const list = getStatsLayoutListEl();
        if (!list) return [...statsLayoutDefault];
        return Array.from(list.querySelectorAll(".orderItem"))
          .map(el => String(el.getAttribute("data-stats-item") || "").trim())
          .filter(Boolean);
      }

      function applyStatsLayoutOrder(order){
        const list = getStatsLayoutListEl();
        if (!list) return;
        const normalized = normalizeStatsLayout(order);
        const byId = {};
        list.querySelectorAll(".orderItem").forEach(el => {
          byId[String(el.getAttribute("data-stats-item") || "").trim()] = el;
        });
        normalized.forEach(id => {
          if (byId[id]) list.appendChild(byId[id]);
        });
        syncStatsLayoutInputs();
      }

      function applyStatsHidden(hiddenList){
        const hidden = new Set(Array.isArray(hiddenList) ? hiddenList : []);
        document.querySelectorAll('[data-stats-visible]').forEach(cb => {
          const id = String(cb.getAttribute('data-stats-visible') || '').trim();
          cb.checked = !hidden.has(id);
        });
        syncStatsLayoutInputs();
      }

      function syncStatsLayoutInputs(){
        const orderInput = document.getElementById("stats_layout_order");
        const hiddenInput = document.getElementById("stats_layout_hidden");
        if (orderInput){
          orderInput.value = readStatsLayoutOrder().join(",");
        }
        if (hiddenInput){
          const hidden = Array.from(document.querySelectorAll('[data-stats-visible]'))
            .filter(cb => !cb.checked)
            .map(cb => String(cb.getAttribute('data-stats-visible') || '').trim())
            .filter(Boolean);
          hiddenInput.value = hidden.join(",");
        }
      }

      function initStatsLayout(){
        const list = getStatsLayoutListEl();
        if (!list || list.dataset.dragInit === "1") return;
        list.dataset.dragInit = "1";

        let dragEl = null;

        list.addEventListener("dragstart", (e) => {
          const item = e.target.closest(".orderItem");
          if (!item) return;
          dragEl = item;
          item.classList.add("dragging");
          try{
            e.dataTransfer.effectAllowed = "move";
            e.dataTransfer.setData("text/plain", item.getAttribute("data-stats-item") || "");
          }catch(_){}
        });

        list.addEventListener("dragend", () => {
          list.querySelectorAll(".orderItem.dragging").forEach(el => el.classList.remove("dragging"));
          dragEl = null;
          syncStatsLayoutInputs();
        });

        list.addEventListener("dragover", (e) => {
          e.preventDefault();
          const after = getDragAfterElement(list, e.clientY);
          if (!dragEl) return;
          if (!after){
            list.appendChild(dragEl);
          } else if (after !== dragEl){
            list.insertBefore(dragEl, after);
          }
        });

        list.querySelectorAll('[data-stats-visible]').forEach(cb => {
          cb.addEventListener('change', syncStatsLayoutInputs);
        });

        syncStatsLayoutInputs();
      }

      async function loadSettings(){
        setStatus("Loading settings...", "");
        try{
          const r = await fetch("/settings/api", { cache: "no-store" });
          const data = await r.json();
          if (!r.ok || !data || data.ok === false || !("limit_continue_watching" in data)) throw Error("Reload and try again.");

          for (const k of fields){
            const el = document.getElementById(k);
            if (!el) continue;
            const fallback = el.getAttribute("value") || el.min || "1";
            const raw = (data && data[k] !== undefined && data[k] !== null) ? String(data[k]) : "";
            el.value = raw !== "" ? raw : fallback;
            if (el.type === "number" && !el.validity.valid) {
              el.value = Math.min(Number(el.max), Math.max(Number(el.min), Number(el.value || fallback)));
            }
          }

          for (const k of checkboxFields){
            const el = document.getElementById(k);
            if (!el) continue;
            const raw = (data && data[k] !== undefined && data[k] !== null) ? String(data[k]).trim().toLowerCase() : "";
            el.checked = ["1","true","yes","on"].includes(raw);
          }

          renderLetterboxdFeedsEditor();
          syncHomepageSectionToggleVisibility(data || {});

          let savedOrder = [];
          try{
            savedOrder = JSON.parse(String(data.homepage_section_order || "[]"));
          }catch(_){
            savedOrder = [];
          }
          applyHomepageOrder(savedOrder);
          syncHomepageSectionToggleVisibility(data || {});
          applyHomepageOrder(savedOrder);
          initHomepageOrderDragDrop();
          initStatsLayout();

          const statsOrderRaw = String(data.stats_layout_order || "").trim();
          const statsOrder = statsOrderRaw
            ? statsOrderRaw.split(",").map(s => s.trim()).filter(Boolean)
            : [...statsLayoutDefault];
          applyStatsLayoutOrder(statsOrder);

          const statsHiddenRaw = String(data.stats_layout_hidden || "").trim();
          const statsHidden = statsHiddenRaw
            ? statsHiddenRaw.split(",").map(s => s.trim()).filter(Boolean)
            : [];
          applyStatsHidden(statsHidden);

          paintAllRanges();
          syncDiscoverEnrichScaleLabel();
          baseline = JSON.stringify(getPayload());
          prefs.querySelectorAll('section[inert]').forEach(s => s.inert = false);
          refreshEditor();
          setStatus("", "ok");
        }catch(e){
          console.error(e);
          setStatus("Failed to load settings: " + e.message, "bad");
        }
      }

      async function saveSettings(){
        if (saving || !baseline) return;
        const invalid = prefs.querySelector('input:invalid');
        if (invalid) {
          selectPage(invalid.closest('section').id);
          invalid.reportValidity();
          return;
        }
        saving = save.disabled = document.getElementById('reloadBtn').disabled = true;
        setStatus("Saving preferences...", "");
        try{
          const payload = getPayload();
          const r = await fetch("/settings/api", {
            method: "POST",
            headers: { "Content-Type": "application/json" },
            body: JSON.stringify(payload)
          });
          const data = await r.json().catch(() => ({}));
          if (!r.ok || !data.ok){
            throw new Error(data.error || ("HTTP " + r.status));
          }
          paintAllRanges();
          baseline = JSON.stringify(payload);
          refreshEditor();
          setStatus("Preferences saved.", "ok");
        }catch(e){
          console.error(e);
          setStatus("Could not save preferences. Try again.", "bad");
        }finally{
          saving = save.disabled = document.getElementById('reloadBtn').disabled = false;
        }
      }

      for (const k of fields){
        const el = document.getElementById(k);
        if (!el) continue;
        el.addEventListener("input", () => paintRange(el));
        el.addEventListener("change", () => paintRange(el));
      }

      if (discoverEnrichScale){
        discoverEnrichScale.addEventListener("input", syncDiscoverEnrichScaleLabel);
        discoverEnrichScale.addEventListener("change", syncDiscoverEnrichScaleLabel);
      }

      document.getElementById("saveBtn").addEventListener("click", saveSettings);

      if (regenRssTokenBtn){
        regenRssTokenBtn.addEventListener("click", regenerateRssToken);
      }

      document.querySelectorAll("[data-reveal-target]").forEach(btn => {
        btn.addEventListener("click", () => {
          const targetId = btn.getAttribute("data-reveal-target");
          const input = targetId ? document.getElementById(targetId) : null;
          if (!input) return;

          const isHidden = input.type === "password";
          input.type = isHidden ? "text" : "password";
          btn.textContent = isHidden ? "Hide" : "Show";
        });
      });
      document.getElementById("reloadBtn").addEventListener("click", () => { bar.hidden = true; location.reload(); });

      const discoverResetDefaultsBtn = document.getElementById("discoverResetDefaultsBtn");
      if (discoverResetDefaultsBtn){
        discoverResetDefaultsBtn.addEventListener("click", () => {
          if (!confirm("Reset Discover scoring weights, bonuses, HOT threshold, and enrichment to defaults?")) return;
          resetDiscoverDefaults();
        });
      }

      const discoverClearCacheBtn = document.getElementById("discoverClearCacheBtn");
      if (discoverClearCacheBtn){
        discoverClearCacheBtn.addEventListener("click", () => {
          if (!confirm("Clear all cached Discover results and source fetches? The next Discover load will rebuild from scratch.")) return;
          clearDiscoverCache();
        });
      }

      const changePasswordBtn = document.getElementById("changePasswordBtn");
      const pwStatus = document.getElementById("pwStatus");

      async function changePassword(){
        if (!changePasswordBtn || !pwStatus) return;

        const currentPassword = document.getElementById("current_password")?.value || "";
        const newPassword = document.getElementById("new_password")?.value || "";
        const confirmPassword = document.getElementById("confirm_password")?.value || "";

        pwStatus.className = "status";
        pwStatus.textContent = "Changing password...";

        try{
          const r = await fetch("/settings/password", {
            method: "POST",
            headers: { "Content-Type": "application/json" },
            body: JSON.stringify({
              current_password: currentPassword,
              new_password: newPassword,
              confirm_password: confirmPassword
            })
          });

          const data = await r.json().catch(() => ({}));
          if (!r.ok || !data.ok){
            throw new Error(data.error || ("HTTP " + r.status));
          }

          document.getElementById("current_password").value = "";
          document.getElementById("new_password").value = "";
          document.getElementById("confirm_password").value = "";

          pwStatus.className = "status ok";
          pwStatus.textContent = "Password changed successfully.";
        }catch(e){
          pwStatus.className = "status bad";
          pwStatus.textContent = "Failed to change password: " + (e.message || e);
        }
      }

      if (changePasswordBtn){
        changePasswordBtn.addEventListener("click", changePassword);
      }

      const prefs = document.getElementById('prefs');
      const bar = prefs.querySelector('footer');
      const save = document.getElementById('saveBtn');
      let baseline, saving = false, rssLoaded = false;
      function selectPage(id){
        prefs.querySelectorAll('section').forEach(s => s.hidden = s.id !== id);
        prefs.querySelectorAll('[data-page]').forEach(b => {
          if (b.dataset.page === id) b.setAttribute('aria-current','page');
          else b.removeAttribute('aria-current');
        });
        if (id === 'rss' && !rssLoaded) {
          rssLoaded = true;
          loadRssFeeds();
        }
      }
      prefs.querySelectorAll('[data-page]').forEach(b => b.onclick = () => selectPage(b.dataset.page));
      prefs.querySelectorAll('.orderItem').forEach(row => {
        const title = row.querySelector('strong').textContent;
        row.querySelectorAll('input[type=number]').forEach(n => {
          n.setAttribute('aria-label', title + ' ' + n.parentElement.textContent.trim());
        });
      });
      selectPage('home');

      function refreshEditor(){
        if (!baseline) return;
        syncStatsLayoutInputs();
        bar.hidden = JSON.stringify(getPayload()) === baseline;
        for (const list of [getHomepageOrderListEl(),getStatsLayoutListEl()]){
          const rows = [...list.children].filter(r => r.style.display !== 'none');
          rows.forEach((r,i) => {
            const buttons = r.querySelectorAll('.moves button');
            buttons[0].disabled = !i;
            buttons[1].disabled = i === rows.length-1;
          });
          if (list.id === 'homepageOrderList') document.getElementById('emptyHome').hidden = !!rows.length;
        }
      }
      prefs.querySelectorAll('.moves button').forEach(b => b.onclick = () => {
        const row = b.closest('.orderItem');
        const up = b === b.parentElement.firstElementChild;
        const next = up ? 'previousElementSibling' : 'nextElementSibling';
        let other = row[next];
        while (other && other.style.display === 'none') other = other[next];
        if (!other) return;
        if (up) other.before(row);
        else other.after(row);
        refreshEditor();
        (b.disabled ? b.parentElement.querySelector(':enabled') : b)?.focus();
      });
      document.getElementById('resetHome').onclick = () => {
        applyHomepageOrder(homepageOrderDefault);
        prefs.querySelectorAll('#home .orderItem').forEach(row => {
          if (row.style.display !== 'none') row.querySelectorAll('input[type=number]').forEach(n => n.value = n.defaultValue);
        });
        refreshEditor();
      };
      for (const event of ['input','change','dragend']) prefs.addEventListener(event, refreshEditor);
      window.addEventListener('beforeunload', e => {
        if (!bar.hidden) { e.preventDefault(); e.returnValue = ''; }
      });
      loadSettings();
    
    