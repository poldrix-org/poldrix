// In-page tabs (Data Governance, Data Products, a domain, a glossary term):
//   <nav class="tabs page-tabs" role="tablist"><a role="tab" href="#catalog" aria-controls="tab-catalog">Catalog</a>…</nav>
//   <section role="tabpanel" id="tab-catalog">…</section>
// The address says which tab is open (#catalog: links, reloads, the back button); an address naming something inside a
// panel (#todo, #share-todo) opens that panel. [data-fill] boxes in the open panel reach down to the window's bottom.
(() => {
  const bar = document.querySelector(".page-tabs");
  if (!bar) return;
  const tabs = [...bar.querySelectorAll('[role="tab"]')];
  const name = (t) => t.getAttribute("href").slice(1);
  const panel = (t) => document.getElementById(t.getAttribute("aria-controls"));

  const fill = () => document.querySelectorAll('[role="tabpanel"]:not([hidden]) [data-fill]').forEach((el) => {
    const top = el.getBoundingClientRect().top + window.scrollY;
    el.style.maxHeight = Math.max(320, window.innerHeight - top - 24) + "px";
  });

  const show = (t, remember) => {
    tabs.forEach((x) => {
      const on = x === t;
      x.classList.toggle("active", on);
      x.setAttribute("aria-selected", String(on));
      x.tabIndex = on ? 0 : -1;
      panel(x).hidden = !on;
    });
    if (remember) history.replaceState(null, "", location.pathname + location.search + "#" + name(t));
    fill();
  };

  const fromAddress = () => {
    const h = decodeURIComponent(location.hash.slice(1));
    let t = tabs.find((x) => name(x) === h), el = null;
    if (!t && h) {
      el = document.getElementById(h);
      t = el && tabs.find((x) => panel(x).contains(el));
    }
    show(t || tabs.find((x) => name(x) === bar.dataset.default) || tabs[0], false);     // (data-default: a search in that tab)
    if (t && el) requestAnimationFrame(() => el.scrollIntoView({ block: "start" }));   // (it was hidden when the browser looked for it)
  };

  tabs.forEach((t, i) => {
    t.addEventListener("click", (e) => { e.preventDefault(); show(t, true); });
    t.addEventListener("keydown", (e) => {
      const to = { ArrowRight: i + 1, ArrowLeft: i - 1, Home: 0, End: tabs.length - 1 }[e.key];
      if (to === undefined) return;
      e.preventDefault();
      const n = tabs[(to + tabs.length) % tabs.length];
      show(n, true);
      n.focus();
    });
  });
  window.addEventListener("hashchange", fromAddress);
  window.addEventListener("resize", fill);
  fromAddress();
})();
