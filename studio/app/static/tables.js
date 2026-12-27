// SPDX-License-Identifier: AGPL-3.0-only
// Small things of the table, report and incident pages.
// - "Used by" under a column (_gov_table.html): opens a row under it with where it comes from and what uses it, and closes it again.
// - data-copy-from="#id": copies that field's text (a message to paste in a chat); without a clipboard the text is selected.
// - data-table-tab="quality": a link to a tab of the table; on the table's own page it opens the tab.
// - data-opens="#id": opens that form, and closes it and the others of its row again.
(() => {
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
    const b = e.target.closest("[data-copy-from]"), from = b && document.querySelector(b.dataset.copyFrom);
    if (!from) return;
    const done = () => { const was = b.textContent; b.textContent = "Copied"; setTimeout(() => { b.textContent = was; }, 1600); };
    const pick = () => { from.hidden = false; from.focus(); from.select(); };
    if (navigator.clipboard) navigator.clipboard.writeText(from.value).then(done, pick); else pick();
  });
})();
