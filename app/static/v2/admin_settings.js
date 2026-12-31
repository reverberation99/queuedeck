
      function formatAdminDurationFromIso(iso){
        const s = String(iso || "").trim();
        if (!s) return "--";
        const started = new Date(s);
        if (Number.isNaN(started.getTime())) return s;

        let diff = Math.max(0, Date.now() - started.getTime());
        const sec = Math.floor(diff / 1000);
        const days = Math.floor(sec / 86400);
        const hours = Math.floor((sec % 86400) / 3600);
        const mins = Math.floor((sec % 3600) / 60);

        if (days > 0) return `${days}d ${hours}h ${mins}m`;
        if (hours > 0) return `${hours}h ${mins}m`;
        return `${mins}m`;
      }

      function adminPrettyState(status, running){
        const s = String(status || "").trim();
        if (s) return s;
        return running ? "running" : "stopped";
      }

      function adminPrettyHealth(healthStatus){
        const s = String(healthStatus || "").trim();
        return s || "n/a";
      }

      function formatAdminBytes(bytes){
        const n = Number(bytes || 0);
        if (!Number.isFinite(n) || n <= 0) return "0 B";
        const units = ["B", "KB", "MB", "GB", "TB", "PB"];
        let v = n;
        let i = 0;
        while (v >= 1024 && i < units.length - 1){
          v /= 1024;
          i += 1;
        }
        return `${v.toFixed(v >= 100 ? 0 : v >= 10 ? 1 : 2)} ${units[i]}`;
      }

      async function loadAdminSystemUsage(){
        const cpuText = document.getElementById("adminCpuText");
        const memText = document.getElementById("adminMemText");
        const diskText = document.getElementById("adminDiskText");
        const cpuBar = document.getElementById("adminCpuBar");
        const memBar = document.getElementById("adminMemBar");
        const diskBar = document.getElementById("adminDiskBar");
        const status = document.getElementById("adminSystemUsageStatus");
        const btn = document.getElementById("refreshAdminSystemUsageBtn");
        const help = document.getElementById("adminSystemUsageHelp");

        const containerName = document.getElementById("adminContainerName");
        const containerState = document.getElementById("adminContainerState");
        const containerHealth = document.getElementById("adminContainerHealth");
        const containerRestarts = document.getElementById("adminContainerRestarts");
        const containerImage = document.getElementById("adminContainerImage");
        const containerUptime = document.getElementById("adminContainerUptime");

        if (!cpuText || !memText || !diskText || !cpuBar || !memBar || !diskBar) return;

        if (btn) btn.disabled = true;
        if (help){
          help.style.display = "none";
          help.textContent = "";
        }
        if (status) status.textContent = "Loading...";

        try{
          const r = await fetch("/api/admin/system-usage", { cache: "no-store", credentials: "same-origin" });
          const j = await r.json().catch(() => ({}));

          if (!r.ok || !j.ok){
            throw new Error(j.error || ("HTTP " + r.status));
          }

          const cpu = Number(j.cpu_percent || 0);
          const memUsed = Number(j.mem_used || 0);
          const memLimit = Number(j.mem_limit || 0);
          const memPct = Number(j.mem_percent || 0);
          const sizeRw = Number(j.size_rw || 0);
          const sizeRootFs = Number(j.size_root_fs || 0);
          const appSize = Number(j.app_size || 0);
          const dataSize = Number(j.data_size || 0);

          cpuText.textContent = j.cpu_percent == null ? "--" : `${cpu.toFixed(2)}%`;
          memText.textContent = j.mem_used == null ? "--" : !memLimit ? formatAdminBytes(memUsed) : `${formatAdminBytes(memUsed)} / ${formatAdminBytes(memLimit)} (${memPct.toFixed(2)}%)`;

          const storageParts = [];
          if (j.size_rw != null) storageParts.push(`RW ${formatAdminBytes(sizeRw)}`);
          if (sizeRootFs > 0) storageParts.push(`RootFS ${formatAdminBytes(sizeRootFs)}`);
          if (appSize > 0) storageParts.push(`/app ${formatAdminBytes(appSize)}`);
          if (dataSize > 0) storageParts.push(`/data ${formatAdminBytes(dataSize)}`);
          diskText.textContent = storageParts.join(" • ") || "--";

          cpuBar.style.width = `${Math.max(0, Math.min(100, cpu))}%`;
          memBar.style.width = `${Math.max(0, Math.min(100, memPct))}%`;

          let storagePct = 0;
          if (sizeRootFs > 0 && sizeRw > 0){
            storagePct = (sizeRw / sizeRootFs) * 100;
          }
          diskBar.style.width = `${Math.max(0, Math.min(100, storagePct))}%`;

          if (containerName) containerName.textContent = j.container_name || j.container_id || "--";
          if (containerState) containerState.textContent = adminPrettyState(j.status, j.running);
          if (containerHealth) containerHealth.textContent = adminPrettyHealth(j.health_status);
          if (containerRestarts) containerRestarts.textContent = String(j.restart_count ?? "--");
          if (containerImage) containerImage.textContent = j.image || "--";

          if (containerUptime){
            if (j.started_at){
              containerUptime.textContent = `Up for ${formatAdminDurationFromIso(j.started_at)}`;
            } else if (j.finished_at){
              containerUptime.textContent = `Last stopped: ${j.finished_at}`;
            } else {
              containerUptime.textContent = "--";
            }
          }

          if (help){
            help.style.display = "none";
            help.textContent = "";
          }
          if (status) status.textContent = `Updated ${new Date().toLocaleTimeString()}.`;
        }catch(e){
          if (help){
            help.style.display = "";
            if (String(e.message || e).includes("docker_socket_not_mounted")){
              help.textContent = "Container stats are disabled in the isolated development environment.";
            } else {
              help.textContent = "Container stats are temporarily unavailable. Try Refresh Usage in a moment.";
            }
          }
          if (status) status.textContent = `Load failed: ${e.message || e}`;
        }finally{
          if (btn) btn.disabled = false;
        }
      }

      const fields = [
        "tmdb_bearer_token",
        "tmdb_api_key",
        "trakt_client_id",
        "letterboxd_rss_urls",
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
        "discover_cache_ttl_minutes",
        "discover_title_overrides",
      ];

      const statusBox = document.getElementById("statusBox");
      const letterboxdFeedsField = document.getElementById("letterboxd_rss_urls");
      const letterboxdFeedsEditor = document.getElementById("letterboxdFeedsEditor");
      const addLetterboxdFeedBtn = document.getElementById("addLetterboxdFeed");

      function setStatus(text, kind){
        statusBox.className = "status" + (kind ? (" " + kind) : "");
        statusBox.textContent = text;
        actions.hidden = !text && changes.hidden;
        clearTimeout(setStatus.timer);
        if (kind === 'ok' && text) setStatus.timer = setTimeout(() => setStatus('', ''), 4000);
      }

      function ensureDiscoverWarmUi(){
        let box = document.getElementById("discoverWarmProgressBox");
        if (box) return box;

        box = document.createElement("div");
        box.id = "discoverWarmProgressBox";
        box.style.display = "none";
        box.style.marginTop = "10px";
        box.style.padding = "10px 12px";
        box.style.border = "1px solid rgba(255,255,255,.10)";
        box.style.borderRadius = "12px";
        box.style.background = "rgba(255,255,255,.03)";

        const label = document.createElement("div");
        label.id = "discoverWarmProgressLabel";
        label.style.fontSize = "12px";
        label.style.opacity = ".85";
        label.style.marginBottom = "8px";
        label.textContent = "Preparing Discover...";

        const wrap = document.createElement("div");
        wrap.style.height = "8px";
        wrap.style.borderRadius = "999px";
        wrap.style.background = "rgba(255,255,255,.08)";
        wrap.style.overflow = "hidden";

        const bar = document.createElement("div");
        bar.id = "discoverWarmProgressBar";
        bar.style.height = "100%";
        bar.style.width = "0%";
        bar.style.borderRadius = "999px";
        bar.style.background = "linear-gradient(90deg, rgba(124,92,255,.95), rgba(78,161,255,.92))";
        bar.style.transition = "width .25s ease";

        wrap.appendChild(bar);
        box.appendChild(label);
        box.appendChild(wrap);

        if (statusBox && statusBox.parentNode){
          statusBox.parentNode.insertBefore(box, statusBox.nextSibling);
        }

        return box;
      }

      function setDiscoverWarmUi(message, percent, show){
        const box = ensureDiscoverWarmUi();
        const label = document.getElementById("discoverWarmProgressLabel");
        const bar = document.getElementById("discoverWarmProgressBar");
        if (!box || !label || !bar) return;

        box.style.display = show ? "" : "none";
        label.textContent = message || "Preparing Discover...";
        bar.style.width = `${Math.max(0, Math.min(100, Number(percent || 0)))}%`;
      }

      async function pollDiscoverWarmUntilDone(){
        let tries = 0;
        const maxTries = 240; // 4 minutes

        while (tries < maxTries){
          tries += 1;

          let j = {};
          try{
            const r = await fetch("/api/discover/warm-status", {
              cache: "no-store",
              credentials: "same-origin"
            });
            j = await r.json().catch(() => ({}));
          }catch(e){
            setStatus("Saved, but Discover status check failed.", "warn");
            setDiscoverWarmUi("Saved, but Discover status check failed.", 100, true);
            return;
          }

          const total = Math.max(1, Number(j.total || 1));
          const progress = Math.max(0, Number(j.progress || 0));
          const pct = Math.round((progress / total) * 100);
          const msg = String(j.message || "Preparing Discover...").trim();
          const eta = String(j.eta_bucket || "").trim();
          const unresolvedAnimeCount = Number(j.unresolved_anime_count || 0);

          if (j.running){
            const fullMsg = eta ? `${msg} • ${eta}` : msg;
            setStatus(fullMsg, "warn");
            setDiscoverWarmUi(fullMsg, pct, true);
            setDiscoverPrimingStorage(true, fullMsg, pct, eta);
            await new Promise(r => setTimeout(r, 1000));
            continue;
          }

          let readyMsg = "Settings saved. Discover is ready.";
          if (unresolvedAnimeCount > 0){
            readyMsg = `Settings saved. Discover is ready. ${unresolvedAnimeCount} anime titles may benefit from suggestions.`;
          }

          setDiscoverWarmUi(msg || "Discover ready.", 100, true);
          setStatus(readyMsg, "ok");

          setTimeout(() => {
            setDiscoverWarmUi("", 0, false);
          }, 1200);

          return;
        }

        setStatus("Settings saved. Discover is still warming in the background.", "warn");
        setDiscoverWarmUi("Discover is still warming in the background.", 100, true);
      }

      function adminDiscoverAnimeEnabled(){
        const input = document.getElementById("discover_weight_anilist");
        const v = Number(input?.value || 0);
        return Number.isFinite(v) && v > 0;
      }

      function setDiscoverPrimingStorage(active, message="", percent=0, eta=""){
        try{
          const payload = {
            active: !!active,
            message: String(message || ""),
            percent: Number(percent || 0),
            eta: String(eta || ""),
            updated: Date.now()
          };
          localStorage.setItem("qd_discover_priming", JSON.stringify(payload));
        }catch(e){}
      }

      function clearDiscoverPrimingStorage(){
        try{
          localStorage.removeItem("qd_discover_priming");
        }catch(e){}
      }

      function loginAuditFmtTs(ts){
        const n = Number(ts || 0);
        if (!Number.isFinite(n) || n <= 0) return "—";
        try{
          return new Date(n * 1000).toLocaleString();
        }catch(_){
          return "—";
        }
      }

      function renderLoginAuditSummary(summary){
        const failed24 = document.getElementById("loginAuditFailed24h");
        const failed7d = document.getElementById("loginAuditFailed7d");
        const success24 = document.getElementById("loginAuditSuccess24h");
        const topIps = document.getElementById("loginAuditTopIps");

        if (failed24) failed24.textContent = String(summary?.failed_24h ?? 0);
        if (failed7d) failed7d.textContent = String(summary?.failed_7d ?? 0);
        if (success24) success24.textContent = String(summary?.success_24h ?? 0);

        if (topIps){
          const rows = Array.isArray(summary?.top_ips) ? summary.top_ips : [];
          if (!rows.length){
            topIps.innerHTML = '<div class="muted">No failed-login IPs in the last 24 hours.</div>';
          } else {
            topIps.innerHTML = rows.map(row => {
              const ip = String(row.ip_address || "unknown");
              const count = Number(row.count || 0);
              return `<div style="display:flex;justify-content:space-between;gap:12px;padding:6px 0;border-bottom:1px solid rgba(255,255,255,.06);"><span>${ip}</span><strong>${count}</strong></div>`;
            }).join("");
          }
        }
      }

      function renderLoginAuditRecent(items){
        const body = document.getElementById("loginAuditRecentBody");
        if (!body) return;

        const rows = Array.isArray(items) ? items : [];
        if (!rows.length){
          body.innerHTML = '<tr><td colspan="4" style="padding:12px; opacity:.7;">No login activity yet.</td></tr>';
          return;
        }

        body.innerHTML = rows.map(row => {
          const when = loginAuditFmtTs(row.created_at);
          const user = String(row.attempted_username || "").trim() || "—";
          const ip = String(row.ip_address || "").trim() || "—";
          const ok = !!row.success;
          const status = ok
            ? '<span style="color:#86efac;font-weight:700;">Success</span>'
            : '<span style="color:#fca5a5;font-weight:700;">Failed</span>';

          return `<tr>
            <td style="padding:10px;border-top:1px solid rgba(255,255,255,.06);">${when}</td>
            <td style="padding:10px;border-top:1px solid rgba(255,255,255,.06);">${user}</td>
            <td style="padding:10px;border-top:1px solid rgba(255,255,255,.06);">${ip}</td>
            <td style="padding:10px;border-top:1px solid rgba(255,255,255,.06);">${status}</td>
          </tr>`;
        }).join("");
      }

      async function loadLoginAudit(){
        const card = document.getElementById("loginSecurityCard");
        if (!card) return;

        try{
          const [summary, recent] = await Promise.all([
            fetch("/admin/api/login-audit/summary", { credentials:"same-origin" }).then(r => r.json()),
            fetch("/admin/api/login-audit/recent?limit=20", { credentials:"same-origin" }).then(r => r.json()),
          ]);

          if (!summary?.ok){
            throw new Error(summary?.error || "Failed to load login audit summary");
          }
          if (!recent?.ok){
            throw new Error(recent?.error || "Failed to load recent login attempts");
          }

          renderLoginAuditSummary(summary);
          renderLoginAuditRecent(recent.items || []);
        }catch(e){
          const topIps = document.getElementById("loginAuditTopIps");
          const body = document.getElementById("loginAuditRecentBody");
          if (topIps) topIps.innerHTML = `<div class="muted">Could not load login audit: ${String(e.message || e)}</div>`;
          if (body) body.innerHTML = '<tr><td colspan="4" style="padding:12px; color:#fca5a5;">Could not load login audit.</td></tr>';
        }
      }

      async function clearLoginAudit(){
        try{
          const r = await fetch("/admin/api/login-audit/clear", {
            method:"POST",
            credentials:"same-origin"
          });
          const j = await r.json().catch(() => ({}));
          if (!r.ok || !j.ok){
            throw new Error(j.error || ("HTTP " + r.status));
          }
          setStatus("Login audit cleared.", "ok");
        }catch(e){
          setStatus("Failed to clear login audit.", "bad");
        }
      }

      async function adminPrimeDiscoverRequest(label, url, percent){
        setStatus(label, "warn");
        setDiscoverWarmUi(label, percent, true);
        setDiscoverPrimingStorage(true, label, percent, "");

        const r = await fetch(url, {
          cache: "no-store",
          credentials: "same-origin"
        });

        const data = await r.json().catch(() => ({}));
        if (!r.ok || !data.ok){
          throw new Error(data.error || ("HTTP " + r.status));
        }
      }

      function normalizeAnimeSuggestionText(s){
        return String(s || "")
          .toLowerCase()
          .replace(/[^a-z0-9]+/g, " ")
          .replace(/\s+/g, " ")
          .trim();
      }

      function stripAnimeSeasonWords(s){
        return normalizeAnimeSuggestionText(s)
          .replace(/\b(final season|season \d+|\d+(st|nd|rd|th) season|part \d+)\b/g, " ")
          .replace(/\s+/g, " ")
          .trim();
      }

      function shouldAutoApplyAnimeSuggestion(originalTitle, overrideTitle){
        const orig = String(originalTitle || "").trim();
        const over = String(overrideTitle || "").trim();
        if (!orig || !over) return false;

        const origNorm = normalizeAnimeSuggestionText(orig);
        const overNorm = normalizeAnimeSuggestionText(over);
        const origBase = stripAnimeSeasonWords(orig);
        const overBase = stripAnimeSeasonWords(over);

        if (!origNorm || !overNorm) return false;

        // Safe: season/part/final-season cleanup that points to the same base title.
        if (origBase && overBase && origBase === overBase) return true;

        // Safe-ish: original contains explicit season/part markers and override is shorter.
        if (
          /(season|part|final season|\b\d+(st|nd|rd|th) season\b)/i.test(orig) &&
          overNorm.length <= origNorm.length
        ){
          return true;
        }

        // Safe-ish: same franchise root / strong token overlap.
        const origTokens = new Set(origBase.split(" ").filter(Boolean));
        const overTokens = new Set(overBase.split(" ").filter(Boolean));
        let overlap = 0;
        for (const t of origTokens){
          if (overTokens.has(t)) overlap += 1;
        }
        if (overlap >= 2 && overTokens.size >= 1) return true;

        return false;
      }

      async function appendAutoAnimeSuggestions(){
        if (!adminDiscoverAnimeEnabled()) return { applied: 0, review: 0 };

        try{
          setStatus("Generating anime title suggestions...", "warn");
          setDiscoverWarmUi("Generating anime title suggestions...", 97, true);
          setDiscoverPrimingStorage(true, "Generating anime title suggestions...", 97, "");

          const r = await fetch("/api/discover/generate-title-overrides", {
            method: "POST",
            credentials: "same-origin"
          });

          const data = await r.json().catch(() => ({}));
          if (!r.ok || !data.ok) return { applied: 0, review: 0 };

          const suggestions = Array.isArray(data.suggestions) ? data.suggestions : [];
          if (!suggestions.length) return { applied: 0, review: 0 };

          const ta = document.getElementById("discover_title_overrides");
          if (!ta) return { applied: 0, review: 0 };

          const existing = String(ta.value || "").trim();
          const existingLines = existing ? existing.split(/\r?\n/).map(x => x.trim()).filter(Boolean) : [];

          const reviewHeader = "# Review these anime suggestions manually:";

          // Split current textarea into:
          // - existing saved rules
          // - existing review suggestions
          const baseLines = [];
          const existingReviewLines = [];
          let inReviewSection = false;

          for (const line of existingLines){
            if (line === reviewHeader){
              inReviewSection = true;
              continue;
            }
            if (inReviewSection){
              if (line && !line.startsWith("#")) existingReviewLines.push(line);
            } else {
              baseLines.push(line);
            }
          }

          const existingSet = new Set(baseLines.map(x => x.toLowerCase()));
          const existingReviewSet = new Set(existingReviewLines.map(x => x.toLowerCase()));

          const autoLines = [];
          const reviewLines = [];
          const autoSet = new Set();
          const reviewSet = new Set();

          for (const row of suggestions){
            const left = String(row.original_title || "").trim();
            const right = String(row.override_title || "").trim();
            if (!left || !right) continue;

            const line = `${left} | ${right}`;
            const key = line.toLowerCase();

            if (existingSet.has(key) || existingReviewSet.has(key) || autoSet.has(key) || reviewSet.has(key)) {
              continue;
            }

            if (shouldAutoApplyAnimeSuggestion(left, right)){
              autoLines.push(line);
              autoSet.add(key);
              existingSet.add(key);
            } else {
              reviewLines.push(line);
              reviewSet.add(key);
            }
          }

          const merged = [...baseLines, ...autoLines];

          const finalReviewLines = [...existingReviewLines];
          const finalReviewSet = new Set(existingReviewLines.map(x => x.toLowerCase()));
          for (const line of reviewLines){
            const key = line.toLowerCase();
            if (finalReviewSet.has(key)) continue;
            finalReviewLines.push(line);
            finalReviewSet.add(key);
          }

          if (finalReviewLines.length){
            if (merged.length) merged.push("");
            merged.push(reviewHeader);
            merged.push(...finalReviewLines);
          }

          ta.value = merged.join("\n");

          if (autoLines.length || reviewLines.length){
            const payload = {};
            for (const id of fields){
              const el = document.getElementById(id);
              if (!el) continue;
              payload[id] = el.value;
            }

            const saveResp = await fetch("/settings/api", {
              method: "POST",
              headers: { "Content-Type": "application/json" },
              credentials: "same-origin",
              body: JSON.stringify(payload)
            });

            const saveData = await saveResp.json().catch(() => ({}));
            if (!saveResp.ok || !saveData.ok){
              console.warn("Could not persist auto anime suggestions", saveData);
            }
          }

          return {
            applied: autoLines.length,
            review: reviewLines.length
          };
        }catch(e){
          console.warn("Auto anime suggestions skipped", e);
          return { applied: 0, review: 0 };
        }
      }


      async function primeDiscoverPagesFromAdmin(){
        const jobs = [
          {
            label: "Priming Discover aggregate page 1...",
            url: "/api/discover/items?source=aggregate&media=all&page=1",
            percent: 62
          },
          {
            label: "Priming Discover aggregate page 2...",
            url: "/api/discover/items?source=aggregate&media=all&page=2",
            percent: 74
          }
        ];

        try{
          const feedResp = await fetch("/api/discover/letterboxd-sources", {
            cache: "no-store",
            credentials: "same-origin"
          });

          const feedData = await feedResp.json().catch(() => ({}));
          const feedItems = Array.isArray(feedData.items) ? feedData.items : [];

          for (const item of feedItems){
            const sourceKey = String(item.key || "").trim();
            const label = String(item.label || "Letterboxd Feed").trim() || "Letterboxd Feed";
            if (!sourceKey) continue;

            jobs.push({
              label: `Priming ${label}...`,
              url: `/api/discover/items?source=${encodeURIComponent(sourceKey)}&media=movie&page=1`,
              percent: 82
            });
          }
        }catch(e){
          console.warn("Could not load Letterboxd feed sources for priming", e);
        }

        if (adminDiscoverAnimeEnabled()){
          jobs.push(
            {
              label: "Priming Discover anime page 1...",
              url: "/api/discover/items?source=anime_aggregate&media=tv&page=1",
              percent: 90
            },
            {
              label: "Priming Discover anime page 2...",
              url: "/api/discover/items?source=anime_aggregate&media=tv&page=2",
              percent: 96
            }
          );
        }

        for (const job of jobs){
          await adminPrimeDiscoverRequest(job.label, job.url, job.percent);
        }

        const suggestionResult = await appendAutoAnimeSuggestions();

        // Ensure UI reflects persisted suggestions from backend
        try {
          await load();
        } catch (e) {
          console.warn("reload after suggestions failed", e);
        }

        let readyText = "Discover primed and ready.";
        if ((suggestionResult.applied || 0) > 0 && (suggestionResult.review || 0) > 0){
          readyText = `Discover primed and ready. Added ${suggestionResult.applied} anime rule(s); ${suggestionResult.review} more need review.`;
        } else if ((suggestionResult.applied || 0) > 0){
          readyText = `Discover primed and ready. Added ${suggestionResult.applied} anime suggestion rule(s).`;
        } else if ((suggestionResult.review || 0) > 0){
          readyText = `Discover primed and ready. ${suggestionResult.review} anime suggestion(s) need review.`;
        }

        setStatus("Settings saved. Discover is ready.", "ok");
        setDiscoverWarmUi(readyText, 100, true);

        setTimeout(() => {
          setDiscoverWarmUi("", 0, false);
        }, 1200);
      }

      async function startDiscoverWarmFromAdmin(){
        setStatus("Preparing Discover data...", "warn");
        setDiscoverWarmUi("Preparing Discover data...", 6, true);
        setDiscoverPrimingStorage(true, "Preparing Discover data...", 6, "");

        try{
          const warmResp = await fetch("/api/discover/warm", {
            method: "POST",
            credentials: "same-origin"
          });

          if (!warmResp.ok){
            const warmErr = await warmResp.text().catch(() => "");
            throw new Error(warmErr || ("HTTP " + warmResp.status));
          }
        }catch(e){
          setStatus("Settings saved, but Discover warm could not be started.", "warn");
          setDiscoverWarmUi("Settings saved, but Discover warm could not be started.", 100, true);
          clearDiscoverPrimingStorage();
          return;
        }

        await pollDiscoverWarmUntilDone();

        try{
          await primeDiscoverPagesFromAdmin();
          clearDiscoverPrimingStorage();
        }catch(e){
          console.error(e);
          setStatus("Settings saved, but Discover priming did not fully complete.", "warn");
          setDiscoverWarmUi("Discover partially primed. First visit may still take a moment.", 100, true);
          clearDiscoverPrimingStorage();

          setTimeout(() => {
            setDiscoverWarmUi("", 0, false);
          }, 1800);
        }
      }


      const sliderFields = [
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
        "discover_cache_ttl_minutes",
      ];

      function syncSliderValue(id){
        const input = document.getElementById(id);
        const out = document.getElementById("val_" + id);
        if (!input || !out) return;

        if (id === "discover_enrich_scale"){
          out.textContent = String(input.value || "0");
        } else if (id === "discover_cache_ttl_minutes"){
          out.textContent = String(parseInt(input.value || "30", 10));
        } else {
          out.textContent = Number(input.value || 0).toFixed(2);
        }
      }

      function bindSliderValues(){
        sliderFields.forEach(id => {
          const input = document.getElementById(id);
          if (!input) return;
          input.addEventListener("input", () => syncSliderValue(id));
          syncSliderValue(id);
        });
      }

      function parseLetterboxdFeeds(raw){
        return String(raw || "")
          .split(/\r?\n/)
          .map(line => line.trim())
          .filter(Boolean)
          .map(line => {
            const parts = line.split("|");
            if (parts.length >= 2){
              return {
                label: String(parts[0] || "").trim(),
                url: String(parts.slice(1).join("|") || "").trim(),
              };
            }
            return { label: "", url: line };
          });
      }

      function readLetterboxdFeedRows(){
        if (!letterboxdFeedsEditor) return [];
        return [...letterboxdFeedsEditor.querySelectorAll(".feedRow")].map(row => ({
          label: String(row.querySelector('[data-feed-field="label"]')?.value || "").trim(),
          url: String(row.querySelector('[data-feed-field="url"]')?.value || "").trim(),
        }));
      }

      function syncLetterboxdFeedsHiddenField(){
        if (!letterboxdFeedsField) return;
        const rows = readLetterboxdFeedRows()
          .filter(feed => feed.label || feed.url)
          .map(feed => `${feed.label} | ${feed.url}`.trim());
        letterboxdFeedsField.value = rows.join("\n");
        renderLetterboxdFeedsEmptyState();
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
          <input data-feed-field="label" type="text" placeholder="Label" value="${String(feed.label || "").replace(/"/g, '&quot;')}" />
          <input data-feed-field="url" type="text" placeholder="https://letterboxd.com/.../rss/" value="${String(feed.url || "").replace(/"/g, '&quot;')}" />
          <button class="btn secondary" type="button" data-feed-remove="1">Remove</button>
        `;

        row.querySelectorAll("input").forEach(input => {
          input.addEventListener("input", syncLetterboxdFeedsHiddenField);
        });

        row.querySelector('[data-feed-remove="1"]').addEventListener("click", () => {
          row.remove();
          renderLetterboxdFeedsEmptyState();
          syncLetterboxdFeedsHiddenField();
          markChanges();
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

      async function load(){
        try{
          const r = await fetch("/settings/api", { credentials:"same-origin" });
          const data = await r.json();

          if (!r.ok || !data || !('discover_weight_tmdb' in data)) throw Error('Settings unavailable');
          fields.forEach(k => {
            const el = document.getElementById(k);
            if (!el) return;

            const incoming = data[k];

            // Important:
            // For fresh installs, many admin app settings may be blank/missing.
            // Do NOT overwrite range inputs with "" because browsers snap them to midpoint (1.00).
            // Let the HTML default value remain in place instead.
            if (incoming === undefined || incoming === null || String(incoming) === "") {
              return;
            }

            el.value = String(incoming);
          });

          renderLetterboxdFeedsEditor();
          bindSliderValues();
          savedFields = snapshot();
          panels.forEach(p => p.inert = false);
          setStatus('', '');
        }catch(e){
          console.error(e);
          setStatus("Failed to load admin settings.", "bad");
        }
      }

      async function save(){
        if (!savedFields || saving) return;
        saving = saveButton.disabled = true;
        document.getElementById('reloadBtn').disabled = true;
        setStatus('Saving shared settings…','warn');
        try{
          syncLetterboxdFeedsHiddenField();

          const submitted = snapshot();
          const payload = {};
          fields.forEach(k => {
            const el = document.getElementById(k);
            payload[k] = el ? String(el.value || "").trim() : "";
          });

          const r = await fetch("/settings/api", {
            method:"POST",
            headers:{ "Content-Type":"application/json" },
            credentials:"same-origin",
            body: JSON.stringify(payload)
          });

          const data = await r.json().catch(() => ({}));
          if (!r.ok || !data.ok){
            throw new Error(data.error || ("HTTP " + r.status));
          }

          savedFields = submitted;
          markChanges();
          await startDiscoverWarmFromAdmin();
        }catch(e){
          console.error(e);
          setStatus("Failed to save admin settings.", "bad");
        }finally{
          saving = saveButton.disabled = false;
          document.getElementById('reloadBtn').disabled = false;
          markChanges();
        }
      }

      document.getElementById("saveBtn").addEventListener("click", save);
      document.getElementById("reloadBtn").addEventListener("click", () => { changes.hidden = true; location.reload(); });

      const refreshLoginAuditBtn = document.getElementById("refreshLoginAuditBtn");
      const clearLoginAuditBtn = document.getElementById("clearLoginAuditBtn");

      refreshLoginAuditBtn && refreshLoginAuditBtn.addEventListener("click", async () => {
        setStatus("Refreshing login audit...", "ok");
        refreshLoginAuditBtn.disabled = true;
        try{
          await loadLoginAudit();
          setStatus("Login audit refreshed.", "ok");
        }finally{
          refreshLoginAuditBtn.disabled = false;
        }
      });

      clearLoginAuditBtn && clearLoginAuditBtn.addEventListener("click", async () => {
        const ok = window.confirm("Clear the login audit log?");
        if (!ok) return;
        clearLoginAuditBtn.disabled = true;
        try{
          await clearLoginAudit();
        }finally{
          clearLoginAuditBtn.disabled = false;
        }
      });

      document.querySelectorAll(".revealBtn").forEach(btn => {
        btn.addEventListener("click", () => {
          const target = document.getElementById(btn.getAttribute("data-reveal-target") || "");
          if (!target) return;
          const isPw = target.type === "password";
          target.type = isPw ? "text" : "password";
          btn.textContent = isPw ? "Hide" : "Show";
        });
      });

      const refreshAdminSystemUsageBtn = document.getElementById("refreshAdminSystemUsageBtn");
      if (refreshAdminSystemUsageBtn){
        refreshAdminSystemUsageBtn.addEventListener("click", loadAdminSystemUsage);
      }
      const control = document.getElementById('control');
      const actions = document.getElementById('adminActions');
      const changes = document.getElementById('changes');
      const saveButton = document.getElementById('saveBtn');
      const panels = [...control.querySelectorAll('[data-panel]')];
      let savedFields, saving = false;
      function snapshot(){
        return JSON.stringify(fields.map(id => document.getElementById(id).value));
      }
      function markChanges(){
        if (!savedFields) return;
        changes.hidden = snapshot() === savedFields;
        actions.hidden = changes.hidden && !statusBox.textContent && !saving;
      }
      function navigateAdmin(){
        const page = panels.find(p => '#'+p.id === location.hash);
        for (const panel of panels) panel.hidden = panel !== page;
        document.getElementById('overview').hidden = !!page;
        document.getElementById('backAdmin').hidden = !page;
        (page || document.getElementById('overview')).querySelector('h1').focus({preventScroll:true});
        window.scrollTo(0,0);
        if (page?.id === 'system') loadAdminSystemUsage();
        if (page?.id === 'security') loadLoginAudit();
      }
      window.addEventListener('hashchange', navigateAdmin);
      window.addEventListener('beforeunload', e => {
        if (!changes.hidden) { e.preventDefault(); e.returnValue = ''; }
      });
      control.addEventListener('input',markChanges);
      control.addEventListener('change',markChanges);
      navigateAdmin();
      setInterval(() => {
        if (!document.hidden && !document.getElementById('system').hidden) loadAdminSystemUsage();
      },5000);
      load();
