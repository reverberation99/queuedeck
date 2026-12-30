// Each endpoint owns its failure state. Combined rows may still have useful cards.
function qdProviderStatus(failed, cfg, retry, mobile = false) {
  const sections = [
    ["cw", "cw", "Jellyfin", "continue-watching"],
    ["nextup-tv", "nextTv", "Jellyfin", "nextup/split"],
    ["nextup-anime", "nextAnime", "Jellyfin", "nextup/split"],
    ["rem", "remaining", "Jellyfin", "series-remaining"],
    ["latest-tv", "latestUnwatchedSeries", "Jellyfin", "latest-unwatched-split"],
    ["latest-anime", "latestAnime", "Jellyfin", "latest-unwatched-split"],
    ["radarr-recent", "latestMovies", "Radarr", "recent-unwatched"],
    ["radarr-missing", "upcomingMissingMovies", "Radarr", "upcoming-missing"],
    ["sonarr", "upcomingMissingTv", "Sonarr", "upcoming", "missing"],
    ["my-requests", "requested", "Seerr", "my-requests"]
  ];
  let shown = false;
  for (const [id, phone, name, ...paths] of sections) {
    const section = document.getElementById(mobile ? phone+"Section" : "sec-"+id);
    if (!section) continue;
    section.querySelector(".qd-outage")?.remove();
    const key = name.toLowerCase();
    const unavailable = paths.filter(path => failed.has(key+"/"+path));
    if (!unavailable.length) continue;
    if (mobile) {
      if (!cfg[key+"_configured_key"] || !cfg[key+"_url"]) continue;
      if (key === "jellyfin" && !cfg.jellyfin_user) continue;
      if (id.endsWith("-anime") && !(cfg.anime_path || cfg.anime_paths || cfg.animePath)) continue;
    } else if (section.style.display === "none" && id !== "cw") continue;
    section.style.display = "";
    const empty = section.querySelector(".empty");
    if (empty) empty.style.display = "none";
    const chip = document.getElementById("chip-"+id);
    if (chip && chip.textContent === "0") chip.textContent = "—";
    const notice = document.createElement("div");
    notice.className = "qd-outage";
    notice.setAttribute("role", "status");
    notice.style.cssText = "display:flex;align-items:center;gap:12px;flex-wrap:wrap;padding:12px 16px;margin:8px 0;border-radius:12px;background:#ffbc4910;color:#ffda96;font-size:14px";
    notice.textContent = unavailable.length === paths.length
      ? name+" temporarily unavailable."
      : "Sonarr couldn’t load "+unavailable[0]+" episodes.";
    const button = document.createElement("button");
    button.type = "button";
    button.className = "btn secondary";
    button.style.cssText = "cursor:pointer;border:1px solid #ffda9660;background:transparent;color:inherit;border-radius:9px;padding:8px 14px";
    button.textContent = "Try again";
    button.onclick = async () => {
      button.disabled = true;
      button.textContent = "Retrying…";
      try { await retry(); }
      finally { button.disabled = false; button.textContent = "Try again"; }
    };
    notice.append(button);
    section.append(notice);
    shown = true;
  }
  return shown;
}
