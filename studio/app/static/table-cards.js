// On a phone, a list's rows show as cards (style.css, .cards-phone): this says which tables, and which cell is which.
// A table gets cards when it has headings, three columns or more, and no fields to fill in; class="no-cards" keeps one as it is.
// A short value that doesn't say what it is (a date, a number, a name) gets its column's heading in front of it.
(() => {
  const FIELDS = "input:not([type=hidden]), select, textarea:not([hidden])";
  const filled = (td) => td.textContent.trim() || td.querySelector("svg, img, button, [hx-get]");
  // a long technical name breaks after a dot or an underscore, not in the middle of a word (a phone only: columns keep their widths)
  const soften = (el) => {
    if (el.querySelector("wbr")) return;
    const walk = document.createTreeWalker(el, NodeFilter.SHOW_TEXT), texts = [];
    while (walk.nextNode()) if (/[._]\w/.test(walk.currentNode.data)) texts.push(walk.currentNode);
    for (const t of texts) {
      const name = document.createElement("span");                     // (one element: loose pieces would be a flex box's items, with its gap)
      name.append(...t.data.split(/(?<=[._])(?=\w)/).flatMap((x, i) => i ? [document.createElement("wbr"), x] : [x]));
      t.replaceWith(name);
    }
  };
  const phone = matchMedia("(max-width: 700px)");
  const mark = (table) => {
    const head = table.tHead && table.tHead.rows[0], body = table.tBodies[0];
    if (!head || !body || head.cells.length < 3 || table.matches(".no-cards") || table.closest("td")) return;
    if (head.querySelector(FIELDS) || [...body.querySelectorAll(FIELDS)].some((f) => !f.closest("details, dialog"))) return;
    const heads = [...head.cells].map((h) => h.textContent.trim());
    for (const tr of body.rows) {
      const cells = [...tr.cells];
      if (cells.length !== heads.length) { cells[0]?.classList.add("tc-name"); continue; }
      const name = cells.find((c) => c.matches(".name")) || cells.find((c) => c.textContent.trim()) || cells[0];
      const state = cells.find((c) => c !== name && c.querySelector(":scope > .status, :scope > .badge") && c.textContent.trim().length < 30);
      tr.classList.toggle("tc-stated", !!state);
      if (phone.matches) name.querySelectorAll(":scope > a, :scope > code").forEach(soften);
      cells.forEach((c, i) => {
        const text = c.textContent.replace(/\s+/g, " ").trim(), other = c !== name && c !== state;
        c.classList.toggle("tc-name", c === name); c.classList.toggle("tc-state", c === state);
        c.classList.toggle("tc-none", other && !filled(c)); c.classList.toggle("tc-long", other && text.length > 40);
        if (other && heads[i] && text && text.length <= 40 && !c.querySelector("button, .status, .badge") && !(c.children.length === 1 && c.firstElementChild.matches("a"))) c.dataset.label = heads[i];
        else delete c.dataset.label;
      });
    }
    table.classList.add("cards-phone");
  };
  const all = (root) => { (root.matches?.("table.items") ? [root] : root.querySelectorAll("table.items")).forEach(mark); };
  all(document);
  // parts that come or change later (htmx): the tables in them, and the one they're in
  for (const ev of ["htmx:afterSettle", "htmx:afterRequest"]) document.body.addEventListener(ev, (e) => { all(e.target); const t = e.target.closest?.("table.items"); if (t) mark(t); });
})();
