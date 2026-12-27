// Who reads each table (GET /governance/readers), fetched after the page: a product's draft and the hand-over.
// - [data-readers="<url>"] holds the tables; each [data-reads="schema.table"] in it gets its line ("read by 3 workspaces, 9 of
//   13 columns"). What can't be told stays empty.
// - A draft: unticking a table or column of the latest version says who reads it and which version that makes ("gone": the
//   server's rule, products.if_gone).
// - [data-filter] filters the rows ([data-filter-row]) of its fieldset; [data-ticked] counts what's ticked.
(() => {
  if (window.tableReaders) return;
  window.tableReaders = true;
  const spaces = (n, other) => `${n} ${other ? "other " : ""}workspace${n === 1 ? "" : "s"}`;
  const list = (xs) => xs.length < 2 ? xs.join("") : `${xs.slice(0, -1).join(", ")} and ${xs[xs.length - 1]}`;

  async function fill(box) {
    if (box.dataset.filled) return;
    box.dataset.filled = "1";
    let got;
    try {
      const r = await fetch(box.dataset.readers, { headers: { Accept: "application/json" } });
      if (!r.ok) return;
      got = await r.json();
    } catch { return; }
    box.readers = got;
    const other = "readersOther" in box.dataset;
    box.querySelectorAll("[data-reads]").forEach((el) => {
      const t = got.tables[el.dataset.reads];
      if (!t) return;
      if (!t.workspaces) { el.textContent = other ? "nobody else reads it" : ""; return; }
      const cols = other || !t.of ? "" : t.used === null ? ", all columns" : t.used ? `, ${t.used} of ${t.of} columns` : "";
      el.textContent = `read by ${spaces(t.workspaces, other)}${cols}`;
    });
    box.querySelectorAll("[data-prod-table]").forEach(warn);
  }

  // what's left out of the latest version, and who reads that
  function warn(row) {
    const box = row.closest("[data-readers]"), got = box && box.readers;
    if (!got || !got.gone) return;
    const all = row.querySelector("[data-prod-all]"), ref = all.value.toLowerCase(), was = got.gone.tables[ref];
    const old = row.nextElementSibling?.matches(".prod-warn") ? row.nextElementSibling : null;
    old?.remove();
    if (!was) return;
    const boxes = [...row.querySelectorAll(".prod-col-list input[type=checkbox]")], on = boxes.filter((c) => c.checked).map((c) => c.value);
    const gone = !all.checked ? null : on.length ? was.filter((c) => boxes.some((b) => b.value === c) && !on.includes(c)) : [];
    if (gone && !gone.length) return;
    const t = got.tables[ref] || { by: [] };
    const by = gone ? t.by.filter((w) => w.all || w.columns.some((c) => gone.some((g) => g.toLowerCase() === c.toLowerCase()))) : t.by;
    const names = by.map((w) => w.name).filter(Boolean), hidden = by.length - names.length;
    if (hidden) names.push(names.length ? `${hidden} more` : `${spaces(hidden)} you aren't in`);
    const p = document.createElement("p"), b = document.createElement("b"), what = gone ? (gone.length === 1 ? gone[0] : `${gone.length} of its columns`) : "this table";
    p.className = "notice warning prod-warn"; p.setAttribute("role", "status");
    if (by.length) { b.textContent = `${spaces(by.length)} read${by.length === 1 ? "s" : ""} ${what}:`; p.append(b, ` ${list(names)}. `); }
    p.append(`Without ${by.length ? (gone && gone.length > 1 ? "them" : "it") : what} this becomes version ${got.gone.next}; who subscribes keeps ${got.gone.now} until you retire it. `);
    if (by.length && got.see) { const a = document.createElement("a"); a.href = `${box.dataset.demand}#tables`; a.textContent = "See what they use"; p.append(a); }
    row.after(p);
  }

  const ticked = (box) => { const n = box.querySelector("[data-ticked]"); if (n) n.textContent = box.querySelectorAll("[data-filter-row] input:checked").length; };
  document.addEventListener("change", (e) => {
    const row = e.target.closest?.("[data-prod-table]");
    if (row) warn(row);
    const box = e.target.closest?.("[data-readers]");
    if (box) ticked(box);
  });
  document.addEventListener("input", (e) => {
    if (!e.target.matches?.("[data-filter]")) return;
    const q = e.target.value.trim().toLowerCase(), box = e.target.closest("fieldset");
    let n = 0;
    box.querySelectorAll("[data-filter-row]").forEach((r) => { r.hidden = !!q && !r.dataset.filterRow.includes(q); n += !r.hidden; });
    const none = box.querySelector("[data-filter-none]");
    if (none) none.hidden = n > 0;
  });
  document.addEventListener("keydown", (e) => { if (e.key === "Enter" && e.target.matches?.("[data-filter]")) e.preventDefault(); });
  const start = () => document.querySelectorAll("[data-readers]").forEach(fill);
  if (document.readyState === "loading") document.addEventListener("DOMContentLoaded", start); else start();
  document.addEventListener("htmx:afterSettle", start);
})();
