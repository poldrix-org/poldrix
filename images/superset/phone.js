/* A report on a phone: its charts under each other at the full width, left to right then top to bottom, numbers as low cards.
   Superset has no layout for a narrow screen, so before it draws a dashboard the layout it reads is changed here, in this browser
   only: Superset then measures and draws every chart at the new width itself. Only where a dashboard is shown on its own
   (?standalone, how Studio shows a report and other sites embed one), never where its layout is edited or saved.
   In every page's head, before Superset's own scripts (head_custom_extra.html, a template: no double braces here). */
(() => {
  const NUMBERS = ["big_number", "big_number_total", "pop_kpi"], LOW = 20;            // (heights are in units of 8 px)
  const LEAF = ["CHART", "MARKDOWN", "DYNAMIC"];

  function stack(layout, numbers) {
    const out = {}, seen = new Set();
    const place = (id, parents, rows) => {
      const n = layout[id];
      if (!n || seen.has(id)) return;
      seen.add(id);
      const kids = n.children || [];
      if (LEAF.includes(n.type)) {
        const row = `ROW-phone-${id}`, meta = { ...n.meta, width: 12 };
        if (numbers.has(meta.chartId)) meta.height = Math.min(meta.height || LOW, LOW);
        out[row] = { id: row, type: "ROW", children: [id], parents, meta: { background: "BACKGROUND_TRANSPARENT" } };
        out[id] = { ...n, meta, parents: [...parents, row] };
        rows.push(row);
      } else if (n.type === "ROW" || n.type === "COLUMN") {
        for (const k of kids) place(k, parents, rows);
      } else {                                                                         // (the root, the grid, tabs, headers, dividers: as they are)
        const inside = [];
        for (const k of kids) place(k, [...parents, id], inside);
        out[id] = { ...n, children: inside, ...(n.parents ? { parents } : {}) };
        rows.push(id);
      }
    };
    place("ROOT_ID", [], []);
    for (const [id, n] of Object.entries(layout)) if (!seen.has(id)) out[id] = n;      // (the header, the version)
    return out;
  }

  /* the dashboard as its API gives it, laid out for a phone; filters go in a bar above the charts, and without any there is no bar */
  function forPhone(d, numbers) {
    const meta = JSON.parse(d.json_metadata || "{}"), layout = JSON.parse(d.position_json || "null");
    if (layout && layout.ROOT_ID) d.position_json = JSON.stringify(stack(layout, numbers));
    if ((meta.native_filter_configuration || []).length) meta.filter_bar_orientation = "HORIZONTAL"; else d.phoneNoFilters = true;
    d.json_metadata = JSON.stringify(meta);
    return d;
  }
  if (typeof module !== "undefined") { module.exports = { stack, forPhone }; return; }

  const q = new URLSearchParams(location.search), narrow = matchMedia("(max-width: 699px)");
  if (!/^\/superset\/dashboard\//.test(location.pathname) || !q.has("standalone") || q.has("edit")) return;
  narrow.addEventListener("change", () => location.reload());                          // (turned on its side, or a window made wider: the other layout)
  if (!narrow.matches) return;
  const style = document.createElement("style");
  style.textContent = "html.phone-no-filters [data-test=dashboard-filters-panel], html.phone-no-filters [data-test=dashboard-filters-panel] * { width: 0 !important; visibility: hidden !important; } " +
    ".dashboard .grid-container, .dashboard-content .grid-container { margin: 8px 12px 12px !important; }";
  document.head.append(style);
  const plain = window.fetch;
  window.fetch = async (input, init) => {
    const url = new URL(typeof input === "string" ? input : input.url || String(input), location.href);
    const method = String((init && init.method) || input.method || "GET").toUpperCase(), res = plain(input, init);
    if (method !== "GET" || url.origin !== location.origin || !/^\/api\/v1\/dashboard\/[^/]+\/?$/.test(url.pathname)) return res;
    const got = await res;
    if (!got.ok) return got;
    try {
      const body = await got.clone().json();
      if (!body.result || !body.result.position_json) return got;
      let numbers = new Set();
      try {                                                                            // (which charts are single numbers; not known: they keep their height)
        const c = await (await plain(`${url.pathname.replace(/\/$/, "")}/charts`, { credentials: "same-origin" })).json();
        numbers = new Set(c.result.filter((x) => NUMBERS.includes(x.form_data && x.form_data.viz_type)).map((x) => x.id));
      } catch (e) { /* */ }
      forPhone(body.result, numbers);
      document.documentElement.classList.toggle("phone-no-filters", !!body.result.phoneNoFilters);
      return new Response(JSON.stringify(body), { status: got.status, statusText: got.statusText, headers: got.headers });
    } catch (e) { return got; }                                                        // (a layout this can't read: as it was made)
  };
})();
