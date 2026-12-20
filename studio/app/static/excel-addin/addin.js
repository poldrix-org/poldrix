// The Poldrix add-in for Excel (addin.py, docs/excel.md): the panel, and POLDRIX.MEASURE, in one shared runtime.
// Everything goes to the Studio that served this page, with the add-in's token (a personal access token made in the
// sign-in dialog): rows through the OData feed, details and measures through the REST tools.
(() => {
  "use strict";
  const S = location.origin;
  const KEY = "poldrix.excel.token", NAME = "poldrix.excel.name", REG = "poldrix.tables";
  const MAX_ROWS = 100000, CHUNK = 2000;
  const FMT = { "Edm.Date": "yyyy-mm-dd", "Edm.DateTimeOffset": "yyyy-mm-dd hh:mm:ss", "Edm.TimeOfDay": "hh:mm:ss", "Edm.String": "@", "Edm.Guid": "@" };
  let token = localStorage.getItem(KEY) || "";

  // ── Studio ────────────────────────────────────────────────────────
  class Refused extends Error {}
  // Only Studio's own paths: a workbook's settings (its registry of inserted tables) are the workbook author's, so a
  // feed in them that points anywhere else must never get the token.
  function own(path) {
    const u = new URL(path, S);
    if (u.origin !== S || !path.startsWith("/") || path.startsWith("//")) throw new Refused("That address isn't this Poldrix Studio's.");
    return u.pathname + u.search;
  }
  async function call(path, opts = {}) {
    const r = await fetch(S + own(path), { ...opts, headers: { ...(opts.headers || {}), Authorization: "Bearer " + token, Accept: opts.accept || "application/json" } });
    if (opts.accept === "application/xml" && r.ok) return r.text();
    const body = await r.json().catch(() => ({}));
    const msg = typeof body.error === "string" ? body.error : (body.error && body.error.message) || r.statusText;
    if (r.status === 401) { forget(); throw new Refused("Sign in again (" + msg + ")"); }
    if (!r.ok) throw new Refused(msg);
    return body;
  }
  const tool = (name, args) => call("/api/rest/" + name, { method: "POST", headers: { "Content-Type": "application/json" }, body: JSON.stringify(args) });
  const rel = (url) => {                  // a feed's or next page's address, as a path of this Studio (or refused)
    const u = new URL(url, S);
    if (u.origin !== S) throw new Refused("That address isn't this Poldrix Studio's.");
    return u.pathname + u.search;
  };
  const feedPath = (feed) => {           // a feed a workbook names: only Studio's OData feeds
    const p = rel(feed);
    if (!/^\/odata\/[^?#]*\/$/.test(p)) throw new Refused("That isn't a Poldrix data feed.");
    return p;
  };

  // ── a feed's entity set, as rows for a sheet ──────────────────────
  const serial = (ms) => ms / 86400000 + 25569;
  function cell(v, type) {
    if (v === null || v === undefined) return "";
    if (type === "Edm.Date" && /^\d{4}-\d{2}-\d{2}$/.test(v)) return serial(Date.UTC(+v.slice(0, 4), +v.slice(5, 7) - 1, +v.slice(8, 10)));
    if (type === "Edm.DateTimeOffset" && typeof v === "string") { const ms = Date.parse(v); return isNaN(ms) ? v : serial(ms); }
    if (type === "Edm.TimeOfDay" && typeof v === "string") { const [h, m, s] = v.split(":").map(Number); return ((h * 60 + m) * 60 + (s || 0)) / 86400; }
    if (typeof v === "string" && /^[=+\-@]/.test(v)) return "'" + v;          // (text, never a formula)
    if (typeof v === "object") return JSON.stringify(v);
    return v;
  }
  // a model's number format in Excel's terms: {currency: "USD", percent, scale} (the feed's Measures annotations, or
  // a d3 format like "$,.0f" from query_semantic_model) → "[$$-409]#,##0", "0.0%", "#,##0.0"; "" when it says nothing.
  // A currency carries its locale: Excel shows a bare "$" (even quoted) as the reader's own currency, £ in a British Excel.
  const SYMBOL = { USD: "[$$-409]", EUR: "[$€-2]", GBP: "[$£-809]", JPY: "[$¥-411]" };
  function excelFormat(f) {
    if (!f || (!f.currency && !f.percent && f.scale == null)) return "";
    const dec = f.scale > 0 ? "." + "0".repeat(Math.min(f.scale, 10)) : "";
    if (f.percent) return "0" + dec + "%";
    const sym = f.currency ? (SYMBOL[f.currency] || `"${f.currency} "`) : "";
    return sym + "#,##0" + dec;
  }
  function fromD3(spec) {
    const m = /^[-+( ]?(\$)?0?\d*,?(?:\.(\d+))?~?([dfe%])?$/.exec(String(spec || "").trim());
    if (!m || !(m[1] || m[2] || m[3]) || m[3] === "e") return "";
    return excelFormat({ currency: m[1] ? "USD" : "", percent: m[3] === "%", scale: m[3] === "d" ? 0 : m[2] != null ? Number(m[2]) : null });
  }
  function annotated(p) {
    const f = {};
    for (const a of p.getElementsByTagName("Annotation")) {
      const t = (a.getAttribute("Term") || "").split(".").pop();
      if (t === "ISOCurrency") f.currency = a.getAttribute("String");
      else if (t === "Unit" && a.getAttribute("String") === "%") f.percent = true;
      else if (t === "Scale") f.scale = Number(a.getAttribute("Int"));
    }
    return excelFormat(f);
  }
  // a column's display name (Common.Label in the feed, set by the team that owns the table), or ""
  const labelOf = (p) => { const a = [...p.getElementsByTagName("Annotation")].find((x) => (x.getAttribute("Term") || "").split(".").pop() === "Label"); return a ? a.getAttribute("String") || "" : ""; };
  // headers: display names (friendly) or the columns' own names; one display name like another header falls back to its own name
  function heads(cols, friendly) {
    const seen = new Set();
    return cols.map((c) => { let h = friendly && c.label ? c.label : c.name; if (seen.has(h.toLowerCase())) h = c.name; seen.add(h.toLowerCase()); return h; });
  }
  async function columns(feed, set) {
    const xml = await call(feedPath(feed) + "$metadata", { accept: "application/xml" });
    const doc = new DOMParser().parseFromString(xml, "application/xml");
    const es = [...doc.getElementsByTagName("EntitySet")].find((e) => e.getAttribute("Name") === set);
    if (!es) throw new Refused("The feed has no " + set + " (any more)");
    const type = es.getAttribute("EntityType").split(".").pop();
    const et = [...doc.getElementsByTagName("EntityType")].find((e) => e.getAttribute("Name") === type);
    return [...et.getElementsByTagName("Property")].map((p) => ({ name: p.getAttribute("Name"), type: p.getAttribute("Type"), fmt: annotated(p), label: labelOf(p) }))
      .filter((c) => c.name !== "_row");
  }
  async function read(feed, set, progress) {
    const cols = await columns(feed, set);
    let url = feedPath(feed) + encodeURIComponent(set) + "?$count=true&$top=" + MAX_ROWS, total = null;
    const rows = [];
    while (url) {
      const page = await call(url);
      if (total === null) total = page["@odata.count"];
      for (const o of page.value) rows.push(cols.map((c) => cell(o[c.name], c.type)));
      if (progress) progress(rows.length, total);
      url = page["@odata.nextLink"] && rows.length < MAX_ROWS ? rel(page["@odata.nextLink"]) : "";
    }
    return { cols, rows, total: total ?? rows.length };
  }

  // ── the workbook ──────────────────────────────────────────────────
  const settings = () => Office.context.document.settings;
  const registry = () => settings().get(REG) || {};
  function remember(name, what) {
    const r = registry();
    if (what) r[name] = what; else delete r[name];
    settings().set(REG, r);
    return new Promise((ok) => settings().saveAsync(() => ok()));
  }
  const clean = (s, n) => (s.replace(/[^A-Za-z0-9_]/g, "_").replace(/^([^A-Za-z_])/, "_$1") || "t").slice(0, n);

  // A refreshed table that grew needs cells it didn't have: below it and beside it. These are the blocks of those cells,
  // [row, column, rows, columns] from the table's top-left cell, for a table of oldRows x oldCols becoming rows x cols.
  function grownInto(oldRows, oldCols, rows, cols) {
    const out = [];
    if (rows > oldRows) out.push([oldRows, 0, rows - oldRows, cols]);
    if (cols > oldCols) out.push([0, oldCols, Math.min(rows, oldRows), cols - oldCols]);
    return out;
  }
  class NoRoom extends Error {}

  async function write(target, title, data, friendly) {
    // target: {at: "selection" | "sheet"} for a new table, {table: name} to refresh one.
    return Excel.run(async (ctx) => {
      let start, name = target.table;
      if (target.table) {
        const t = ctx.workbook.tables.getItemOrNullObject(target.table);
        await ctx.sync();
        if (t.isNullObject) return null;
        const rg = t.getRange();
        rg.load("address,rowCount,columnCount");
        await ctx.sync();
        const [sheet, addr] = rg.address.split("!");
        start = ctx.workbook.worksheets.getItem(sheet.replace(/^'|'$/g, "").replace(/''/g, "'")).getRange(addr.split(":")[0]);
        // never over what's below or beside it: the table stays as it was, and says so
        const used = grownInto(rg.rowCount, rg.columnCount, 1 + Math.max(data.rows.length, 1), data.cols.length)
          .map(([r, c, h, w]) => start.getOffsetRange(r, c).getResizedRange(h - 1, w - 1).getUsedRangeOrNullObject(true));
        await ctx.sync();
        if (used.some((u) => !u.isNullObject)) {
          throw new NoRoom(`${title} wasn't refreshed: it now has ${data.rows.length.toLocaleString()} rows and ${data.cols.length} columns, ` +
                           "and there's something in the way below or beside it. Move that, then refresh again.");
        }
        const was = t.convertToRange();
        was.clear();
      } else {
        const tables = ctx.workbook.tables;
        tables.load("items/name");
        const sheets = ctx.workbook.worksheets;
        sheets.load("items/name");
        await ctx.sync();
        const taken = new Set(tables.items.map((t) => t.name.toLowerCase()));
        const base = "px_" + clean(title, 60);
        name = base;
        for (let k = 2; taken.has(name.toLowerCase()); k++) name = base + "_" + k;
        if (target.at === "sheet") {
          const names = new Set(sheets.items.map((s) => s.name.toLowerCase()));
          const b = title.replace(/[\[\]:*?\/\\']/g, "_").slice(0, 28) || "Poldrix";
          let sn = b;
          for (let k = 2; names.has(sn.toLowerCase()); k++) sn = b.slice(0, 26) + " " + k;
          const ws = ctx.workbook.worksheets.add(sn);
          ws.activate();
          start = ws.getRange("A1");
        } else {
          start = ctx.workbook.getSelectedRange().getCell(0, 0);
        }
      }
      const n = data.cols.length;
      const head = start.getResizedRange(0, n - 1);
      head.numberFormat = [data.cols.map(() => "@")];
      head.values = [heads(data.cols, friendly)];
      const fm = data.cols.map((c) => c.fmt || FMT[c.type] || "General");
      const body = data.rows.length ? data.rows : [data.cols.map(() => "")];
      for (let i = 0; i < body.length; i += CHUNK) {
        const part = body.slice(i, i + CHUNK);
        const r = start.getOffsetRange(1 + i, 0).getResizedRange(part.length - 1, n - 1);
        r.numberFormat = part.map(() => fm);
        r.values = part;
        await ctx.sync();
      }
      const all = start.getResizedRange(body.length, n - 1);
      const t = all.worksheet.tables.add(all, true);
      t.name = name;
      all.format.autofitColumns();
      await ctx.sync();
      return name;
    });
  }

  async function insert(title, feed, set, at, friendly = true) {
    busy("Reading " + title + "…");
    try {
      const data = await read(feed, set, (n, total) => busy(`Reading ${title}: ${n.toLocaleString()}${total ? " of " + total.toLocaleString() : ""} rows…`));
      busy("Writing " + data.rows.length.toLocaleString() + " rows…");
      const name = await write({ at }, title, data, friendly);
      await remember(name, { title, feed, set, friendly });
      done(`${title}: ${data.rows.length.toLocaleString()} rows in table ${name}` +
           (data.total > data.rows.length ? `, the first of ${data.total.toLocaleString()} (more: Open in Excel in Studio, Power Query)` : "") + ".");
      $("#px-refresh").hidden = false;
    } catch (e) { fail(e); }
  }

  async function refreshAll() {
    const r = registry(), names = Object.keys(r);
    if (!names.length) return done("Nothing inserted from Poldrix in this workbook yet.");
    let n = 0;
    const blocked = [];
    try {
      for (const name of names) {
        busy(`Refreshing ${r[name].title} (${++n} of ${names.length})…`);
        const data = await read(r[name].feed, r[name].set);
        try {
          if (await write({ table: name }, r[name].title, data, r[name].friendly !== false) === null) await remember(name, null);   // (the table was deleted)
        } catch (e) {
          if (!(e instanceof NoRoom)) throw e;
          blocked.push(e.message);                                       // (the others are refreshed all the same)
        }
      }
      const ok = names.length - blocked.length;
      done(`Refreshed ${ok} table${ok === 1 ? "" : "s"}, ${new Date().toLocaleTimeString()}.` + (blocked.length ? " " + blocked.join(" ") : ""));
    } catch (e) { fail(e); }
  }

  // ── POLDRIX.MEASURE ───────────────────────────────────────────────
  // A text in an Excel formula: in double quotes, a quote inside doubled (a workspace called Sales "EU").
  const xlText = (s) => '"' + String(s).replace(/"/g, '""') + '"';
  const measureFormula = (model, measure, by) => `=POLDRIX.MEASURE(${xlText(model)}, ${xlText(measure)}${by ? `, ${xlText(by + "=…")}` : ""})`;
  const cache = new Map();
  function filterOf(f) {
    const m = String(f).match(/^\s*([\w.]+)\s*(<>|!=|>=|<=|=|>|<|\bnot in\b|\bin\b)\s*(.*?)\s*$/i);
    if (!m) throw new CustomFunctions.Error(CustomFunctions.ErrorCode.invalidValue, `A filter is field=value (or <>, >, >=, <, <=, in a|b): ${f}`);
    const op = m[2].toLowerCase() === "<>" ? "!=" : m[2].toLowerCase();
    return { field: m[1], op, value: op.endsWith("in") ? m[3].split("|") : m[3] };
  }
  async function modelRef(model) {
    const i = model.lastIndexOf("/");
    if (i > 0) return [model.slice(0, i), model.slice(i + 1)];
    const found = (await call("/excel-addin/api/catalog?q=" + encodeURIComponent(model))).models.filter((x) => x.name.toLowerCase() === model.toLowerCase());
    if (found.length !== 1) throw new Refused(found.length ? `More than one model ${model}: "<workspace>/${model}"` : `No semantic model ${model} that you can see`);
    return [found[0].workspace, found[0].name];
  }
  // (a number in the measure's format, "$1,234,568", where Excel takes data types from custom functions; else the number)
  const formatted = () => { try { return Office.context.requirements.isSetSupported("CustomFunctionsRuntime", "1.4"); } catch (e) { return false; } };
  async function MEASURE(model, measure, filters) {
    if (!token) throw new CustomFunctions.Error(CustomFunctions.ErrorCode.notAvailable, "Sign in to Poldrix: Data › Poldrix");
    const fl = (filters || []).flat().filter((f) => f !== null && f !== undefined && f !== "").map(filterOf);
    const key = JSON.stringify([model, measure, fl]);
    const hit = cache.get(key);
    if (hit && hit.at > Date.now() - 30000) return hit.value;
    try {
      const [workspace, name] = await modelRef(String(model));
      const r = await tool("query_semantic_model", { workspace, model: name, measures: [String(measure)], by: [], filters: fl, limit: 1 });
      let v = r.rows && r.rows[0] ? r.rows[0][0] : null;
      if (typeof v === "string" && /^-?\d+(\.\d+)?([eE][+-]?\d+)?$/.test(v)) v = Number(v);
      const nf = typeof v === "number" ? fromD3((r.formats || {})[(r.columns || [])[0]]) : "";
      const value = v === null || v === undefined ? "" : nf && formatted() ? { type: "FormattedNumber", basicValue: v, numberFormat: nf } : v;
      cache.set(key, { at: Date.now(), value });
      return value;
    } catch (e) {
      throw new CustomFunctions.Error(CustomFunctions.ErrorCode.notAvailable, String(e.message || e).slice(0, 250));
    }
  }
  if (typeof CustomFunctions !== "undefined" && CustomFunctions.associate) CustomFunctions.associate("MEASURE", MEASURE);

  // ── the panel ─────────────────────────────────────────────────────
  const $ = (s) => document.querySelector(s);
  function el(tag, attrs, ...kids) {
    const e = document.createElement(tag);
    for (const [k, v] of Object.entries(attrs || {})) {
      if (k.startsWith("on")) e.addEventListener(k.slice(2), v);
      else if (v !== false && v !== null && v !== undefined) e.setAttribute(k, v === true ? "" : v);
    }
    for (const k of kids.flat()) if (k !== null && k !== undefined && k !== false) e.append(k.nodeType ? k : String(k));
    return e;
  }
  const fill = (e, ...kids) => e.replaceChildren(...kids.filter((k) => k !== null && k !== undefined && k !== false));
  const busy = (t) => { $("#px-status").textContent = t; $("#px-status").className = "px-muted"; };
  const done = (t) => { $("#px-status").textContent = t; $("#px-status").className = "px-ok"; };
  const fail = (e) => { $("#px-status").textContent = String(e.message || e); $("#px-status").className = "px-error"; };

  function forget() {
    token = "";
    localStorage.removeItem(KEY);
    localStorage.removeItem(NAME);
    show();
  }
  function show() {
    const on = !!token;
    $("#px-signin").hidden = on;
    $("#px-find").hidden = !on;
    $("#px-signout").hidden = !on;
    $("#px-who").textContent = on ? localStorage.getItem(NAME) || "" : "";
    $("#px-refresh").hidden = !on || !Object.keys(registry()).length;
    if (!on) $("#px-item").hidden = true;
    if (on && !$("#px-results").childElementCount) search("");
  }
  function signIn() {
    Office.context.ui.displayDialogAsync(S + "/excel-addin/connect", { height: 60, width: 35 }, (res) => {
      if (res.status !== Office.AsyncResultStatus.Succeeded) return fail("The sign-in window didn't open: " + res.error.message);
      const d = res.value;
      d.addEventHandler(Office.EventType.DialogMessageReceived, (arg) => {
        try {
          const m = JSON.parse(arg.message);
          if (m.token) { token = m.token; localStorage.setItem(KEY, token); localStorage.setItem(NAME, m.name || ""); busy(""); }   // (no "Signed out" left over)
        } finally { d.close(); }
        show();
      });
    });
  }
  async function signOut() {
    try { await call("/excel-addin/api/signout", { method: "POST" }); } catch (e) { /* (gone already) */ }
    forget();
    done("Signed out; the add-in's token is revoked.");
  }

  let asked = 0;
  async function search(q) {
    const n = ++asked;
    busy("Searching…");
    try {
      const r = await call("/excel-addin/api/catalog?q=" + encodeURIComponent(q));
      if (n !== asked || !$("#px-item").hidden) return;              // (a newer search, or an item open: its status stays)
      if (r.user) { localStorage.setItem(NAME, r.user.name || r.user.username); $("#px-who").textContent = r.user.name || r.user.username; }
      const list = $("#px-results");
      const prods = r.products || [];
      fill(list,
        prods.length ? el("h3", null, "Data products") : null,
        ...prods.map((p) => el("button", { class: "px-hit", onclick: () => openProduct(p) },
          el("b", null, p.name), " ", el("small", { class: "px-muted" }, [p.domain, "v" + p.version].filter(Boolean).join(" · ")),
          ...productBadges(p),
          el("div", { class: "px-desc" }, `Owner ${p.owner || "none"}` + (p.subscription ? ` · ${p.subscription.workspace} subscribes` : ""))) ),
        r.models.length ? el("h3", null, "Semantic models") : null,
        ...r.models.map((m) => el("button", { class: "px-hit", onclick: () => openModel(m) },
          el("b", null, m.name), " ", el("small", { class: "px-muted" }, m.workspace),
          m.product ? el("span", { class: "px-badge" }, "data product") : null,
          m.description ? el("div", { class: "px-desc" }, m.description) : null)),
        r.tables.length ? el("h3", null, "Tables") : null,
        ...r.tables.map((t) => el("button", { class: "px-hit", onclick: () => openTable(t) },
          el("b", null, t.name), " ", el("small", { class: "px-muted" }, `${t.schema} · ${t.lakehouse}`),
          t.endorsement ? el("span", { class: "px-badge" + (t.endorsement === "certified" ? " px-cert" : "") }, t.endorsement) : null,
          t.quality ? el("span", { class: "px-badge px-q-" + t.quality }, "quality " + t.quality) : null,
          t.description ? el("div", { class: "px-desc" }, t.description) : null)),
        !prods.length && !r.models.length && !r.tables.length ? el("p", { class: "px-muted" }, q ? "Nothing found." : "Nothing you can read yet.") : null);
      done(q ? `${prods.length} data product${prods.length === 1 ? "" : "s"}, ${r.tables.length} table${r.tables.length === 1 ? "" : "s"}, ${r.models.length} model${r.models.length === 1 ? "" : "s"}.` : "");
    } catch (e) { if (n === asked && $("#px-item").hidden) fail(e); }
  }

  function panel(...kids) {
    const p = $("#px-item");
    fill(p, el("button", { class: "px-small px-back", onclick: () => { p.hidden = true; $("#px-find").hidden = false; } }, "‹ Back"), ...kids);
    p.hidden = false;
    $("#px-find").hidden = true;
  }
  // (headers: display names unless the person unticks it; remembered for the next insert, and per table for its refreshes)
  const friendlyNow = () => { try { return localStorage.getItem("px-friendly") !== "0"; } catch (e) { return true; } };
  function inserts(title, feed, set) {
    const box = el("input", { type: "checkbox", id: "px-friendly" });
    box.checked = friendlyNow();
    box.addEventListener("change", () => { try { localStorage.setItem("px-friendly", box.checked ? "1" : "0"); } catch (e) { /* (no storage) */ } });
    return el("div", null,
      el("label", { class: "px-check" }, box, " Friendly column names (the team's display names, where it has them)"),
      el("div", { class: "px-row" },
        el("button", { onclick: () => insert(title, feed, set, "selection", box.checked) }, "Insert at the selection"),
        el("button", { class: "px-secondary", onclick: () => insert(title, feed, set, "sheet", box.checked) }, "In a new sheet")));
  }

  async function openTable(t) {
    const full = `${t.lakehouse}.${t.schema}.${t.name}`;
    const facts = [t.owner && `Owner ${t.owner}`, t.steward && `steward ${t.steward}`, t.endorsement, t.quality && `quality checks ${t.quality}`,
                   t.rows != null && `${Number(t.rows).toLocaleString()} rows`, t.changed && `changed ${t.changed}`].filter(Boolean);
    const access = el("p", { class: "px-muted" }, el("small", null, "…"));
    panel(el("h2", null, t.name), el("p", { class: "px-muted" }, `${t.workspace} · ${t.lakehouse}.${t.schema}`),
          t.description ? el("p", null, t.description) : null, facts.length ? el("p", null, el("small", null, facts.join(" · "))) : null,
          access, inserts(t.name, t.feed, t.set));
    try {
      const a = await tool("explain_access", { table: full });
      // (masked: the columns and how, an object; the reasons say "<column>: masked by …" or "rows: …": each reason once)
      const masked = Array.isArray(a.masked) ? a.masked : Object.keys(a.masked || {});
      const why = [...new Set((a.why || []).map((w) => typeof w === "string" ? w.replace(/^[\w.]+: (masked )?by /, "").replace(/^rows: /, "") : JSON.stringify(w)))];
      access.replaceChildren(el("small", null, a.limited
        ? [a.rows_limited ? "You see some of its rows. " : "", masked.length ? `Masked for you: ${masked.join(", ")}. ` : "",
           why.length ? `Why: ${why.join("; ")}.` : ""]
        : "Nothing limits what you see of it."));
    } catch (e) { access.replaceChildren(el("small", null, String(e.message || e))); }
  }

  function productBadges(p) {
    const c = p.certified || {};
    return [c.state ? el("span", { class: "px-badge" + (c.state === "certified" ? " px-cert" : "") }, c.state) : null,
            // (kept: the full promise, or only its interface when it promises no freshness or checks)
            p.warranty ? el("span", { class: "px-badge" + (p.warranty_state === "kept" ? " px-q-passing" : p.warranty_state === "degraded" ? " px-q-failing" : "") },
                            p.warranty_state === "degraded" ? "warranty broken" : p.warranty_state !== "kept" ? "warranty not yet measured"
                              : p.warranty === "Warranty kept" ? "warranty kept" : "interface kept") : null];
  }

  function openProduct(p) {
    const c = p.certified || {};
    const facts = [p.domain && `Domain ${p.domain}`, `owner ${p.owner || "none"}`, `version ${p.version}`,
                   c.state === "certified" && `certified by ${c.by}` + (c.until ? ` until ${c.until}` : ""),
                   p.warranty].filter(Boolean);
    const studio = el("a", { href: p.studio, target: "_blank", rel: "noopener" }, "Open it in Studio");
    let body;
    if (p.subscription) {
      body = [el("p", null, el("small", null, `${p.subscription.workspace} subscribes to version ${p.subscription.version}: you read it through its views, with your own rules.`)),
              p.model ? el("div", { class: "px-row" }, el("button", { onclick: () => openModel(p.model) }, "Ask its model")) : null,
              el("h3", null, "Its tables"),
              ...p.views.map((t) => el("div", { class: "px-row" }, el("span", null, t.table),
                el("button", { class: "px-small", onclick: () => openTable({ ...t, description: `${p.name}, version ${p.subscription.version}` }) }, "Open")))];
    } else {
      body = [el("p", null, el("small", null, "None of your workspaces subscribes to it yet. Subscribing (and accepting its terms) is done in Studio, by your workspace's admin.")),
              el("h3", null, "Its tables"), el("p", { class: "px-muted" }, p.tables.join(", "))];
    }
    panel(el("h2", null, p.name), el("div", null, ...productBadges(p)), p.description ? el("p", null, p.description) : null,
          el("p", null, el("small", null, facts.join(" · "))), ...body, el("p", null, el("small", null, studio)));
    done("");
  }

  async function openModel(m) {
    panel(el("h2", null, m.name), el("p", { class: "px-muted" }, m.workspace), m.description ? el("p", null, m.description) : null, el("p", { class: "px-muted" }, "…"));
    let d;
    try { d = await call(`/excel-addin/api/model?workspace=${encodeURIComponent(m.pid)}&id=${encodeURIComponent(m.id)}`); } catch (e) { return fail(e); }
    const box = (name, items, label) => el("fieldset", { class: "px-checks" }, el("legend", null, label),
      ...items.map((x) => el("label", null, el("input", { type: "checkbox", name, value: x[0] }), " ", x[1])));
    const out = el("input", { readonly: true, class: "px-formula", "aria-label": "A formula" });
    const go = el("button", { disabled: true }, "Insert the question");
    const go2 = el("button", { class: "px-secondary", disabled: true }, "In a new sheet");
    const seg = (xs) => xs.map((x) => encodeURIComponent(x).replace(/%40/g, "@")).join(",");
    let path = "", what = "";
    const form = el("form", { onchange: () => {
      const ticked = (n) => [...form.querySelectorAll(`input[name="${n}"]:checked`)].map((i) => i.value);
      const ms = ticked("m"), ts = ticked("t"), by = ticked("by");
      const all = ms.flatMap((x) => [x, ...ts.map((t) => `${x}@${t}`)]);
      path = all.length ? `measures/${seg(all)}/` + (by.length ? `by/${seg(by)}/` : "") : "";
      what = all.join(", ") + (by.length ? " by " + by.join(", ") : "");
      go.disabled = go2.disabled = !path;
      out.value = all.length ? measureFormula(`${m.workspace}/${m.name}`, all[0], by[0]) : "";
    } },
      box("m", d.measures.map((x) => [x, x]), "Measures"),
      d.times.length ? box("t", d.times.map((x) => [x, x]), "Over time, too") : null,
      el("details", null, el("summary", null, `By fields (${d.fields.length})`), box("by", d.fields.map((x) => [x, x]), "By")));
    go.addEventListener("click", () => insert(`${m.name} ${what}`.slice(0, 80), d.feed + path, "result", "selection"));
    go2.addEventListener("click", () => insert(`${m.name} ${what}`.slice(0, 80), d.feed + path, "result", "sheet"));
    panel(el("h2", null, m.name), el("p", { class: "px-muted" }, m.workspace), m.description ? el("p", null, m.description) : null,
          d.views.length ? el("div", null, el("h3", null, "Its views"),
            ...d.views.map((v) => el("div", { class: "px-row" }, el("span", null, v),
              el("button", { class: "px-small", onclick: () => insert(`${m.name} ${v}`, d.feed, v, "selection") }, "Insert")))) : null,
          el("h3", null, "A question"), form, el("div", { class: "px-row" }, go, go2),
          el("p", { class: "px-muted" }, el("small", null, "Or in a cell (one value, filtered):")), out);
  }

  function start() {
    document.querySelectorAll("[data-studio]").forEach((e) => { e.textContent = S; });
    $("#px-studio").href = S;
    $("#px-signin-btn").addEventListener("click", signIn);
    $("#px-signout").addEventListener("click", (e) => { e.preventDefault(); signOut(); });
    $("#px-refresh").addEventListener("click", refreshAll);
    let timer;
    $("#px-q").addEventListener("input", (e) => { clearTimeout(timer); timer = setTimeout(() => search(e.target.value.trim()), 300); });
    show();
  }
  if (typeof Office !== "undefined" && Office.onReady) Office.onReady(() => { if (document.readyState === "loading") document.addEventListener("DOMContentLoaded", start); else start(); });
  window.poldrixAddin = { cell, filterOf, MEASURE, excelFormat, fromD3, annotated, heads, grownInto, measureFormula };          // (tests)
})();
