
(function(){
  const btn = document.getElementById("generateDiscoverOverridesBtn");
  const status = document.getElementById("generateDiscoverOverridesStatus");
  const ta = document.getElementById("discover_title_overrides");
  if (!btn || !ta) return;

  btn.addEventListener("click", async () => {
    btn.disabled = true;
    if (status) status.textContent = "Generating suggestions...";
    try{
      const r = await fetch("/api/discover/generate-title-overrides", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        cache: "no-store",
        credentials: "same-origin"
      });

      const raw = await r.text();
      let data = {};
      try{
        data = raw ? JSON.parse(raw) : {};
      }catch(parseErr){
        throw new Error("non_json_response: " + raw.slice(0, 180));
      }

      if (!r.ok || !data.ok){
        throw new Error(data.error || ("generation_failed_http_" + r.status));
      }

      const suggestions = Array.isArray(data.suggestions) ? data.suggestions : [];
      if (!suggestions.length){
        if (status) status.textContent = "No suggestions found right now.";
        return;
      }

      const lines = suggestions
        .map(row => {
          if (row && typeof row === "object"){
            const left = String(row.original_title || "").trim();
            const right = String(row.override_title || "").trim();
            if (left && right) return `${left} | ${right}`;
          }
          return String(row || "").trim();
        })
        .filter(Boolean);

      if (!lines.length){
        if (status) status.textContent = "No suggestions found right now.";
        return;
      }

      const existing = String(ta.value || "").trim();
      const existingLines = existing
        ? existing.split(/\r?\n/).map(x => x.trim()).filter(Boolean)
        : [];

      const existingSet = new Set(existingLines.map(x => x.toLowerCase()));
      const dedupedNew = [];

      for (const line of lines){
        const k = String(line || "").trim().toLowerCase();
        if (!k || existingSet.has(k)) continue;
        existingSet.add(k);
        dedupedNew.push(String(line || "").trim());
      }

      if (!dedupedNew.length){
        if (status) status.textContent = "No new suggestions found.";
        return;
      }

      ta.value = [...existingLines, ...dedupedNew].join("\n");
      ta.dispatchEvent(new Event("input", {bubbles:true}));
      if (status) status.textContent = `Added ${dedupedNew.length} suggestion(s). Review and click Save.`;
    }catch(e){
      if (status) status.textContent = "Generate failed: " + String(e?.message || e);
      console.error("Generate suggestions failed:", e);
    }finally{
      btn.disabled = false;
    }
  });
})();
