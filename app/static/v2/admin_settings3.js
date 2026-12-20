
(function(){
  const btn = document.getElementById("clearDiscoverCacheBtn");
  const status = document.getElementById("clearDiscoverCacheStatus");
  if (!btn) return;

  btn.addEventListener("click", async () => {
    btn.disabled = true;
    if (status) status.textContent = "Clearing discover cache...";
    try{
      const r = await fetch("/api/discover/clear-cache", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        cache: "no-store"
      });
      const data = await r.json().catch(() => ({}));
      if (!r.ok || !data.ok){
        throw new Error(data.error || "clear_failed");
      }
      if (status) status.textContent = "Discover cache cleared.";
    }catch(e){
      if (status) status.textContent = "Clear failed.";
      console.error(e);
    }finally{
      btn.disabled = false;
    }
  });
})();
