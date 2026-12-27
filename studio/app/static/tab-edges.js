// SPDX-License-Identifier: AGPL-3.0-only
// Tabs that don't fit on a phone scroll sideways: the open one comes into view, and the side with more fades (style.css, .more-left, .more-right).
(() => {
  const bars = [...document.querySelectorAll(".ws-tabs")];           // (other tabs wrap, or have a "…" menu)
  const edges = (bar) => {
    const left = bar.scrollLeft, over = bar.scrollWidth - bar.clientWidth;
    bar.classList.toggle("more-left", left > 2);
    bar.classList.toggle("more-right", over - left > 2);
  };
  const show = (bar) => {
    const on = bar.querySelector(".active");
    if (on && bar.scrollWidth > bar.clientWidth) bar.scrollLeft += on.getBoundingClientRect().left - bar.getBoundingClientRect().left - (bar.clientWidth - on.offsetWidth) / 2;
    edges(bar);
  };
  for (const bar of bars) {
    bar.addEventListener("scroll", () => edges(bar), { passive: true });
    bar.addEventListener("click", () => setTimeout(() => show(bar)));
    show(bar);
  }
  window.addEventListener("resize", () => bars.forEach(show));
})();
