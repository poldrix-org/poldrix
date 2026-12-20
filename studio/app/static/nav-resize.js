// The left navigation's width: drag its edge (or arrow keys on it); double-click for the usual width. Kept in this browser.
(() => {
  const bar = document.querySelector(".nav-resize");
  if (!bar) return;
  const root = document.documentElement, MIN = 180, MAX = 480, USUAL = 232;
  const now = () => Math.round(document.getElementById("nav-more").getBoundingClientRect().width) || USUAL;
  const set = (w, keep) => {
    w = Math.max(MIN, Math.min(MAX, Math.round(w)));
    root.style.setProperty("--nav-w", w + "px");
    bar.setAttribute("aria-valuenow", w);
    if (keep) try { w === USUAL ? localStorage.removeItem("navW") : localStorage.setItem("navW", w); } catch (e) {}
  };
  bar.setAttribute("aria-valuenow", now());
  bar.addEventListener("pointerdown", (e) => {
    if (e.button !== 0) return;
    e.preventDefault();
    bar.setPointerCapture(e.pointerId);
    document.body.classList.add("nav-resizing");
    const move = (m) => set(m.clientX, false);
    const up = () => {
      bar.removeEventListener("pointermove", move);
      document.body.classList.remove("nav-resizing");
      set(now(), true);
    };
    bar.addEventListener("pointermove", move);
    bar.addEventListener("pointerup", up, { once: true });
    bar.addEventListener("pointercancel", up, { once: true });
  });
  bar.addEventListener("dblclick", () => set(USUAL, true));
  bar.addEventListener("keydown", (e) => {
    const step = e.shiftKey ? 40 : 10;
    const to = { ArrowLeft: now() - step, ArrowRight: now() + step, Home: MIN, End: MAX }[e.key];
    if (to === undefined) return;
    e.preventDefault();
    set(to, true);
  });
})();
