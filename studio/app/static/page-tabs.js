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
      const box = n.closest("details.tab-more");      // (a tab inside the closed "…" can't take the focus: open it)
      bar.querySelectorAll("details.tab-more").forEach((d) => { d.open = d === box; });
      n.focus();
    });
  });
  window.addEventListener("hashchange", fromAddress);
  window.addEventListener("resize", fill);
  fromAddress();

  // Responsive overflow ("…") for wide .page-tabs bars (mirrors _table.html)
  if (tabs.length > 4) {
    const more = document.createElement("details");
    more.className = "menu tab-more";
    more.hidden = true;
    const sum = document.createElement("summary");
    sum.setAttribute("role", "button");
    sum.className = "btn small secondary";
    sum.setAttribute("aria-label", "More tabs");
    sum.title = "More tabs";
    sum.textContent = "…";
    const list = document.createElement("div");
    list.className = "menu-list";
    more.append(sum, list);
    bar.append(more);
    const fits = () => {
      const shown = [...bar.querySelectorAll(':scope > [role="tab"], :scope > details.tab-more:not([hidden])')];
      return shown.length <= 1 || shown.every((x) => x.offsetTop === shown[0].offsetTop);
    };
    const mark = () => sum.classList.toggle("active", !!list.querySelector(".active"));
    const fit = () => {
      tabs.forEach((t) => bar.insertBefore(t, more));
      more.hidden = true;
      if (fits()) return mark();
      more.hidden = false;
      for (let i = tabs.length - 1; i > 0 && !fits(); i--) list.prepend(tabs[i]);
      mark();
    };
    tabs.forEach((t) => t.addEventListener("click", () => { if (list.contains(t)) more.open = false; setTimeout(mark); }));
    let lastW = 0;
    if (window.ResizeObserver) {
      new ResizeObserver(() => { if (bar.clientWidth !== lastW) { lastW = bar.clientWidth; fit(); } }).observe(bar);
    }
    fit();
  }
})();
