// SPDX-License-Identifier: AGPL-3.0-only
// Small things of the table, report and incident pages.
// - "Used by" under a column (_gov_table.html): opens a row under it with where it comes from and what uses it, and closes it again.
// - data-copy-from="#id": copies that field's text (a message to paste in a chat); without a clipboard the text is selected.
// - data-table-tab="quality": a link to a tab of the table; on the table's own page it opens the tab.
// - data-opens="#id": opens that form, and closes it and the others of its row again; data-closes="#id" (Cancel) closes it.
// - data-adds="#id" (+ Call a webhook): shows that part of a form, for good.
// - a link to a part of a table's governance information (#gov-people, the contract, the AI drafts) opens the tab it's in, and
//   the form for what's missing there (data-missing).
// - rows under a heading (tr.row-group with a data-folds="key" button; its rows data-g="key") fold and open; chips (data-only="word"
//   in data-only-in="#table") leave the rows whose data-is has that word, folded or not.
// - role="tab" data-part="id" buttons: show that part, hide the other tabs' (arrow keys too).
document.addEventListener("click", (e) => {
  const b = e.target.closest("[role=tab][data-part]");
  if (!b) return;
  for (const t of b.closest("[role=tablist]").querySelectorAll("[data-part]")) {
    t.classList.toggle("active", t === b); t.setAttribute("aria-selected", t === b); t.tabIndex = t === b ? 0 : -1;
    const part = document.getElementById(t.dataset.part);
    if (part) part.hidden = t !== b;                     // (a query's results show their own)
  }
});
document.addEventListener("keydown", (e) => {
  const b = e.target.closest?.("[role=tab][data-part]"), way = {ArrowRight: 1, ArrowLeft: -1}[e.key];
  if (!b || !way) return;
  const all = [...b.closest("[role=tablist]").querySelectorAll("[data-part]")], to = all[(all.indexOf(b) + way + all.length) % all.length];
  to.click(); to.focus();
});
(() => {
  const only = (table, word) => {
    for (const r of table.querySelectorAll("tr[data-g]")) {
      const b = table.querySelector(`[data-folds="${r.dataset.g}"]`);
      r.hidden = word ? !(r.dataset.is || "").split(" ").includes(word) : !!b && b.getAttribute("aria-expanded") !== "true";
    }
    for (const h of table.querySelectorAll("tr[data-head]")) h.hidden = !!word && !table.querySelector(`tr[data-g="${h.dataset.head}"]:not([hidden])`);
  };
  document.addEventListener("click", (e) => {
    const f = e.target.closest("[data-folds]"), c = e.target.closest("[data-only]");
    if (f) {
      const open = f.getAttribute("aria-expanded") !== "true";
      f.setAttribute("aria-expanded", open);
      f.closest("table").querySelectorAll(`tr[data-g="${f.dataset.folds}"]`).forEach((r) => { r.hidden = !open; });
    } else if (c) {
      const bar = c.closest("[data-only-in]");
      bar.querySelectorAll("[data-only]").forEach((x) => { x.classList.toggle("active", x === c); x.setAttribute("aria-pressed", x === c); });
      only(document.querySelector(bar.dataset.onlyIn), c.dataset.only);
    }
  });
})();
(() => {
  const openerOf = (form) => document.querySelector(`[data-opens="#${form.id}"]`);
  const missing = (el) => { const b = el && el.querySelector("[data-missing]"); if (b && b.getAttribute("aria-expanded") !== "true") b.click(); };
  if (/^#gov-[a-z]+$/.test(location.hash)) addEventListener("load", () => missing(document.querySelector(location.hash)));
  const flip = (a, open) => { a.setAttribute("aria-expanded", open); a.textContent = open ? "Hide uses" : "Used by"; };
  document.addEventListener("click", (e) => {
    const a = e.target.closest("[data-col-uses]");
    if (a) {
      e.preventDefault();
      const row = a.closest("tr"), under = row.nextElementSibling;
      if (under && under.matches(".cu-row")) { under.remove(); return flip(a, false); }
      const tr = document.createElement("tr"), td = document.createElement("td");
      tr.className = "cu-row"; td.colSpan = row.cells.length; td.setAttribute("aria-live", "polite"); td.innerHTML = '<span class="muted">Looking it up…</span>';
      tr.append(td); row.after(tr); flip(a, true);
      htmx.ajax("GET", a.dataset.colUses, {target: td, swap: "innerHTML"});
      return;
    }
    const t = e.target.closest("[data-table-tab]"), tab = t && document.querySelector(`.table-tabs [data-tab="${t.dataset.tableTab}"]`);
    if (tab) { e.preventDefault(); tab.click(); return; }
    const o = e.target.closest("[data-opens]");
    if (o) {
      for (const x of o.parentElement.querySelectorAll("[data-opens]")) {
        const form = document.querySelector(x.dataset.opens), open = x === o && form.hidden;
        form.hidden = !open; x.setAttribute("aria-expanded", open);
        if (open) form.querySelector("input:not([type=hidden]), select, textarea")?.focus();
      }
      return;
    }
    const n = e.target.closest("[data-adds]");
    if (n) {
      const what = document.querySelector(n.dataset.adds);
      what.hidden = false; n.hidden = true; what.querySelector("input:not([type=hidden]), select, textarea")?.focus();
      return;
    }
    const c = e.target.closest("[data-closes]");
    if (c) {
      const form = document.querySelector(c.dataset.closes), from = openerOf(form);
      form.reset?.(); form.hidden = true;
      if (from) { from.setAttribute("aria-expanded", false); from.focus(); }
      return;
    }
    const g = e.target.closest('a[href^="#gov-"]'), part = g && document.querySelector(g.getAttribute("href"));
    if (part) {
      const pane = part.closest("[data-pane]");
      if (pane && pane.hidden) { e.preventDefault(); document.querySelector(`.table-tabs [data-tab="${pane.dataset.pane}"]`).click(); }
      setTimeout(() => { missing(part); part.scrollIntoView({block: "start"}); }, 60);
      return;
    }
    const b = e.target.closest("[data-copy-from]"), from = b && document.querySelector(b.dataset.copyFrom);
    if (!from) return;
    const done = () => { const was = b.textContent; b.textContent = "Copied"; setTimeout(() => { b.textContent = was; }, 1600); };
    const pick = () => { from.hidden = false; from.focus(); from.select(); };
    if (navigator.clipboard) navigator.clipboard.writeText(from.value).then(done, pick); else pick();
  });
  document.addEventListener("htmx:afterSettle", () => window.initListFilters?.(document));    // (a filter box that came later)
})();
