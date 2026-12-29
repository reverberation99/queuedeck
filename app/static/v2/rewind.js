(() => {
  const slides = [...document.querySelectorAll('article section')];
  if (!slides.length) return;
  const {viewer,year} = document.body.dataset;
  try { localStorage.setItem("qd.rewind."+viewer+"."+year, "seen"); } catch {}
  document.querySelectorAll(".poster").forEach(img => {
    img.loading = "eager";
    img.onload = () => { img.hidden = false; };
    if (img.complete && img.naturalWidth) img.hidden = false;
  });
  const prev = document.querySelector('#prev'), next = document.querySelector('#next');
  let i = 0;
  function go(n) {
    i = Math.max(0,n) % slides.length;
    slides.forEach((slide,k) => slide.hidden = k !== i);
    document.body.className = slides[i].dataset.theme;
    document.querySelectorAll('nav i').forEach((bar,k) => bar.classList.toggle('on',k<=i));
    document.querySelector('#step').textContent = (i+1)+' / '+slides.length;
    prev.disabled = !i;
    next.textContent = i === slides.length-1 ? 'Replay' : 'Next →';
    window.scrollTo(0,0);
  }
  prev.onclick = () => go(i-1);
  next.onclick = () => go(i+1);
  document.addEventListener('keydown', e => {
    if(e.key==='ArrowRight') go(i+1);
    if(e.key==='ArrowLeft') go(i-1);
  });
  let start;
  document.addEventListener("touchstart", e => { start = e.touches[0]; }, {passive:true});
  document.addEventListener("touchend", e => {
    if (!start) return;
    const dx=e.changedTouches[0].clientX-start.clientX, dy=e.changedTouches[0].clientY-start.clientY;
    if (Math.abs(dx)>55 && Math.abs(dx)>2*Math.abs(dy)) go(i+(dx<0?1:-1));
    start=null;
  });
  go(0);
})();
