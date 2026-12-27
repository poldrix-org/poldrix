// On a phone, a list's rows show as cards (style.css, .cards-phone): this says which tables, and which cell is which.
// A table gets cards when it has headings and three columns or more; class="no-cards" keeps one as it is. A cell with a field to
// fill in takes a line of its own, its column's heading above it. A row's ⋯ menu stands at the top right of its card.
// A short value that doesn't say what it is (a date, a number, a name) gets its column's heading in front of it.
(() => {
  const FIELDS = "input:not([type=hidden]), select, textarea:not([hidden])";
  const outside = (td, what) => [...td.querySelectorAll(what)].filter((x) => !x.closest("details, dialog"));      // (not what a menu or a fold holds)
  const says = (td) => { const c = td.cloneNode(true); c.querySelectorAll("select, textarea, template, script").forEach((x) => x.remove()); return c.textContent.trim(); };
  const number = (text) => /^[\d.,\s]+%?$/.test(text);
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
  const watched = new WeakSet();
  const phone = matchMedia("(max-width: 700px)");
  const mark = (table) => {
    const head = table.tHead && table.tHead.rows[0], body = table.tBodies[0];
    if (!head || !body || head.cells.length < 3 || table.matches(".no-cards, .cj-table") || table.closest("td") || head.querySelector(FIELDS)) return;
    const heads = [...head.cells].map((h) => h.textContent.trim());
    for (const tr of body.rows) {
      const cells = [...tr.cells];
      if (cells.length !== heads.length) { cells[0]?.classList.add("tc-name"); continue; }
      const name = cells.find((c) => c.matches(".name")) || cells.find((c) => says(c)) || cells.find((c) => outside(c, FIELDS + ", button, a").length) || cells[0];
      const state = cells.find((c) => c !== name && c.querySelector(":scope > .status, :scope > .badge") && c.textContent.trim().length < 30);
      const menu = cells.find((c) => c !== name && c.querySelector("details.item-menu:not(.in-text)") && !outside(c, "a, button, input:not([type=hidden]), select").length);
      tr.classList.toggle("tc-stated", !!state); tr.classList.toggle("tc-menued", !!menu);
      if (phone.matches) name.querySelectorAll(":scope > a, :scope > code").forEach(soften);
      cells.forEach((c, i) => {
        const text = c.textContent.replace(/\s+/g, " ").trim(), other = c !== name && c !== state;
        c.classList.toggle("tc-name", c === name); c.classList.toggle("tc-state", c === state);
        const fields = outside(c, FIELDS), tick = other && fields.length === 1 && !text && fields[0].matches("[type=checkbox], [type=radio]");
        c.classList.toggle("tc-menu", c === menu); c.classList.toggle("tc-tick", tick); c.classList.toggle("tc-field", fields.length > 0 && !tick);
        c.classList.toggle("tc-none", other && !filled(c) && !fields.length); c.classList.toggle("tc-long", other && !fields.length && text.length > 40);
        const link = c.children.length === 1 && c.firstElementChild.matches("a") && !number(text);           // (a name that is a link says what it is; a number doesn't)
        if (heads[i] && (fields.length ? !tick : other && c !== menu && text && text.length <= 40 && !c.querySelector("button, .status, .badge") && !link)) c.dataset.label = heads[i];
        else delete c.dataset.label;
      });
    }
    table.classList.add("cards-phone");
    if (!watched.has(body) && body.querySelector(FIELDS)) {               // (a form's table gets rows while somebody fills it in)
      watched.add(body);
      new MutationObserver(() => mark(table)).observe(body, { childList: true });
    }
  };
  const all = (root) => { (root.matches?.("table.items") ? [root] : root.querySelectorAll("table.items")).forEach(mark); };
  all(document);
  // parts that come or change later (htmx): the tables in them, and the one they're in
  for (const ev of ["htmx:afterSettle", "htmx:afterRequest"]) document.body.addEventListener(ev, (e) => { all(e.target); const t = e.target.closest?.("table.items"); if (t) mark(t); });
})();
