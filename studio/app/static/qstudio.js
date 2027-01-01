/* Query Studio (templates/_qstudio.html): one query built three ways. SQL in Ace (completion from the target's
 * tables, Ctrl+Enter runs the statement at the cursor or the selection, Format, Plan, Stop); Visual: steps as blocks
 * (the dataflow engine's), each showing rows in → out, joins that lose or double rows, the rows after any step; Ask:
 * changes in words, proposed as a diff to accept. Results get sorting, a filter, copy, more rows, and a profile per
 * column whose bars are clicks: a filter step (Visual) or the filter written into the SQL.
 * Every text from the server or the data goes in as textContent: nothing here builds HTML from data. */
(function () {
  "use strict";
  const $ = (s, r) => (r || document).querySelector(s), $$ = (s, r) => [...(r || document).querySelectorAll(s)];
  function el(tag, props, ...kids) {
    const e = document.createElement(tag);
    for (const [k, v] of Object.entries(props || {})) {
      if (v === undefined || v === null || v === false) continue;
      if (k === "class") e.className = v;
      else if (k === "text") e.textContent = v;
      else if (k.startsWith("on")) e.addEventListener(k.slice(2), v);
      else if (k === "dataset") Object.assign(e.dataset, v);
      else if (k in e && typeof v !== "string") e[k] = v;
      else e.setAttribute(k, v === true ? "" : v);
    }
    for (const k of kids.flat()) if (k !== null && k !== undefined && k !== false) e.append(k instanceof Node ? k : String(k));
    return e;
  }
  const toast = (text, kind) => document.body.dispatchEvent(new CustomEvent("toast", {detail: {text, kind: kind || "ok"}}));
  const rid = () => "r" + Math.random().toString(36).slice(2, 12);
  const fmtN = (n) => n === null || n === undefined ? "?" : Number(n).toLocaleString();

  /* A call to Studio: JSON or a form; ApiErrors come back as a toast in HX-Trigger (the htmx convention). */
  async function call(url, body, opts) {
    const o = opts || {};
    const init = {method: "POST", credentials: "same-origin", headers: {"HX-Request": "true"}, signal: o.signal};
    if (body instanceof FormData) init.body = body;
    else { init.headers["Content-Type"] = "application/json"; init.body = JSON.stringify(body || {}); }
    const r = await fetch(url, init);
    const trig = r.headers.get("HX-Trigger");
    if (trig) {
      try { const t = JSON.parse(trig).toast; if (t && t.kind === "error") throw new Error(t.text); } catch (e) { if (e instanceof SyntaxError) {} else throw e; }
    }
    if (!r.ok) throw new Error(r.status === 403 ? "You may not do this here." : `It didn't work (${r.status}).`);
    return o.html ? r.text() : r.json();
  }

  // ── Ace ──────────────────────────────────────────────────────────────────
  let aceLoading = null;
  function loadAce() {
    if (window.ace && window.ace.require && window.ace.require("ace/ext/language_tools")) return Promise.resolve();
    if (aceLoading) return aceLoading;
    const add = (src) => new Promise((ok, bad) => { const s = el("script", {src}); s.onload = ok; s.onerror = bad; document.head.append(s); });
    aceLoading = (window.ace ? Promise.resolve() : add("/static/vendor/ace/ace.js")).then(() => add("/static/vendor/ace/ext-language_tools.js"))
      .then(() => window.ace.config.set("basePath", "/static/vendor/ace"));
    return aceLoading;
  }
  const dark = () => document.documentElement.dataset.theme === "dark" ||
    (document.documentElement.dataset.theme !== "light" && matchMedia("(prefers-color-scheme: dark)").matches);

  const schemas = new Map();             // "pid|target" -> Promise<{tables}>
  function schemaOf(pid, target) {
    const key = pid + "|" + target;
    if (!schemas.has(key)) schemas.set(key, fetch(`/w/${pid}/sql-schema?target=${encodeURIComponent(target)}`, {credentials: "same-origin"})
      .then(r => r.ok ? r.json() : {tables: {}}).catch(() => ({tables: {}})));
    return schemas.get(key);
  }

  /* Statements of a script with where each starts and ends (quotes, comments and $$ bodies respected). */
  function statements(text) {
    const out = []; let start = 0, i = 0;
    while (i < text.length) {
      const c = text[i], two = text.slice(i, i + 2);
      if (c === "'" || c === '"') { const q = c; i++; while (i < text.length && !(text[i] === q && text[i + 1] !== q)) i += text[i] === q ? 2 : 1; i++; }
      else if (two === "--") { while (i < text.length && text[i] !== "\n") i++; }
      else if (two === "/*") { const j = text.indexOf("*/", i + 2); i = j < 0 ? text.length : j + 2; }
      else if (c === ";") { out.push([start, i]); i++; start = i; }
      else i++;
    }
    out.push([start, text.length]);
    const code = (a, b) => text.slice(a, b).replace(/--[^\n]*|\/\*[\s\S]*?\*\//g, "").trim();
    return out.filter(([a, b]) => code(a, b));
  }

  function setupEditor(ta, opts) {
    if (ta._ace || ta.dataset.aceing) return Promise.resolve(ta._ace);
    ta.dataset.aceing = "1";
    return loadAce().then(() => {
      const target = () => opts.target();
      const box = el("div", {class: "qs-ace", role: "presentation"});
      ta.after(box); ta.hidden = true;
      const ed = window.ace.edit(box, {
        mode: target() === "eventhouse" ? "ace/mode/pgsql" : "ace/mode/sql", theme: dark() ? "ace/theme/tomorrow_night" : "ace/theme/chrome",
        minLines: +(ta.getAttribute("rows") || 10), maxLines: 40, fontSize: 13, showPrintMargin: false, tabSize: 2, useSoftTabs: true,
        enableBasicAutocompletion: true, enableLiveAutocompletion: true, enableSnippets: false, wrap: true,
        enableKeyboardAccessibility: true, readOnly: ta.readOnly,
      });
      ed.textInput.getElement().setAttribute("aria-label", (ta.getAttribute("aria-label") || "SQL") + ". Ctrl+Enter runs the statement at the cursor. Escape, then Tab, leaves the editor");
      ed.setValue(ta.value, -1);
      ed.session.getUndoManager().reset();
      ed.session.on("change", () => { ta.value = ed.getValue(); ta.dispatchEvent(new Event("input", {bubbles: true})); });
      matchMedia("(prefers-color-scheme: dark)").addEventListener("change", () => ed.setTheme(dark() ? "ace/theme/tomorrow_night" : "ace/theme/chrome"));
      const tools = window.ace.require("ace/ext/language_tools");
      ed.completers = [tools.keyWordCompleter, {
        identifierRegexps: [/[a-zA-Z_0-9.$¢-￿]/],
        getCompletions(_e, _s, _p, prefix, cb) {
          schemaOf(opts.pid, target()).then(s => {
            const items = [], dot = prefix.lastIndexOf(".");
            for (const [t, cols] of Object.entries(s.tables || {})) {
              items.push({caption: t, value: t, meta: "table", score: 900});
              const short = t.split(".").pop();
              if (dot < 0) items.push({caption: short, value: short, meta: t, score: 700});
              for (const [c, typ] of cols) items.push({caption: dot >= 0 ? prefix.slice(0, dot + 1) + c : c, value: dot >= 0 ? prefix.slice(0, dot + 1) + c : c, meta: `${short} · ${typ}`, score: 500});
            }
            cb(null, items);
          });
        },
      }];
      ed.commands.addCommand({name: "runStatement", bindKey: {win: "Ctrl-Enter", mac: "Cmd-Enter"}, exec: () => opts.run && opts.run("statement")});
      ed.commands.addCommand({name: "runAll", bindKey: {win: "Ctrl-Shift-Enter", mac: "Cmd-Shift-Enter"}, exec: () => opts.run && opts.run("all")});
      ed.commands.addCommand({name: "format", bindKey: {win: "Shift-Alt-F", mac: "Shift-Alt-F"}, exec: () => opts.format && opts.format()});
      ta._ace = ed;
      return ed;
    });
  }

  /* For sql-ai.js and the history: put text into an editor (undoable), read its selection. */
  window.poldrixSql = {
    editor: (ta) => ta && ta._ace,
    set(ta, text, replace) {
      const ed = ta && ta._ace;
      if (!ed) return false;
      ed.focus();
      if (replace) ed.selectAll();
      ed.insert(text);
      return true;
    },
    selection(ta) { const ed = ta && ta._ace; return ed ? ed.getSelectedText() : null; },
  };

  // ── one editor on the page ───────────────────────────────────────────────
  class Studio {
    constructor(root) {
      this.root = root;
      this.d = root.dataset;
      this.pid = this.d.pid;
      this.ta = $("textarea[data-sql-editor]", root);
      this.results = $(".qs-results", root);
      this.spec = JSON.parse(($(".qs-spec", root) || {}).textContent || "null") || {source: {}, steps: []};
      if (!this.spec.steps) this.spec.steps = [];
      this.sel = this.spec.steps.length;
      this.info = null; this.counts = null; this.lastGen = null; this.editing = null; this.run_ = null;
      this.lens = this.d.visual === "1" ? (this.d.mode || "sql") : "sql";
      setupEditor(this.ta, {pid: this.pid, target: () => this.target(), run: (s) => this.run(s), format: () => this.format()})
        .then(() => { this.grip(); if (this.lens === "sql") this.ta._ace.focus(); });
      root.addEventListener("click", (e) => this.click(e));
      this.saved = this.state();
      this.ta.addEventListener("input", () => this.dirtyNow());
      if (this.d.save) this.saveButton();
      this.showLens(this.lens, true);
      if (this.lens !== "sql") this.refresh(true);
    }
    target() {
      const from = this.d.targetFrom && $(this.d.targetFrom);
      return from ? from.value : this.d.target;
    }
    lakehouse() {
      if (this.d.dataflow) return (this.spec.destination && this.spec.destination.lakehouse) || (this.spec.source && this.spec.source.lakehouse) || (this.list("lakehouses")[0] || "");
      const t = this.target(); return t.startsWith("lakehouse:") ? t.slice(10) : "";
    }
    list(name) { try { return JSON.parse(this.d[name] || "[]"); } catch (e) { return []; } }
    tablesLakehouse() { const t = this.d.target || ""; return t.startsWith("lakehouse:") ? t.slice(10) : this.lakehouse(); }
    body(extra) { return {spec: this.spec, ...(this.d.dataflow ? {dataflow: this.d.dataflow} : {}), ...(extra || {})}; }
    text() { return this.ta._ace ? this.ta._ace.getValue() : this.ta.value; }
    setText(t) { if (!window.poldrixSql.set(this.ta, t, true)) this.ta.value = t; this.ta.dispatchEvent(new Event("input", {bubbles: true})); }

    click(e) {
      const b = e.target.closest("[data-qs]");
      if (b && this.root.contains(b)) {
        const a = b.dataset.qs;
        if (a === "run") this.run("selection");
        else if (a === "stop") this.stop();
        else if (a === "format") this.format();
        else if (a === "plan") this.plan();
        return;
      }
      const l = e.target.closest("[data-lens]");
      if (l && this.root.contains(l)) this.setLens(l.dataset.lens);
      const ins = e.target.closest("[data-qs-insert]");
      if (ins && this.root.contains(ins)) { e.preventDefault(); this.explorerPick(ins); }
    }

    // ── the line between the query and its rows: drag it, or the arrow keys; where it's left holds on every query ──
    grip() {
      const g = $(".qs-grip", this.root), ed = this.ta._ace, box = ed.container, key = "poldrix-qs-height", least = 140;
      const most = () => Math.max(least, Math.round(innerHeight * 0.8)), auto = {minLines: ed.getOption("minLines"), maxLines: ed.getOption("maxLines")};
      const keep = (h) => { try { h ? localStorage.setItem(key, h) : localStorage.removeItem(key); } catch (e) { /* no storage */ } };
      const said = () => { g.setAttribute("aria-valuemin", least); g.setAttribute("aria-valuemax", most()); g.setAttribute("aria-valuenow", Math.min(most(), box.offsetHeight)); };
      let was = 0;                                   // (its own height, as long as nobody moved the line)
      const set = (h) => {
        if (!was) was = box.offsetHeight;
        h = h && Math.round(Math.min(most(), Math.max(least, h)));
        ed.setOptions(h ? {minLines: null, maxLines: null} : auto); box.style.height = h ? h + "px" : "";
        this.root.style.setProperty("--qs-more", h ? Math.max(0, h - was) + "px" : "0px");
        ed.resize(true); said(); return h;
      };
      let from = null;
      g.addEventListener("pointerdown", (e) => { if (e.button) return; e.preventDefault(); g.focus(); g.setPointerCapture(e.pointerId); from = {y: e.clientY, h: box.offsetHeight, to: 0}; });
      g.addEventListener("pointermove", (e) => { if (from) from.to = set(from.h + e.clientY - from.y); });
      for (const ev of ["pointerup", "pointercancel"]) g.addEventListener(ev, () => { if (from && from.to) keep(from.to); from = null; });
      g.addEventListener("dblclick", () => { set(0); keep(0); });
      g.addEventListener("keydown", (e) => {
        const by = {ArrowUp: -24, ArrowDown: 24, PageUp: -120, PageDown: 120}[e.key];
        if (by) { e.preventDefault(); keep(set(box.offsetHeight + by)); }
        else if (e.key === "Home" || e.key === "End") { e.preventDefault(); keep(set(e.key === "Home" ? least : most())); }
      });
      let h = 0; try { h = +localStorage.getItem(key) || 0; } catch (e) { /* no storage */ }
      g.classList.add("ready"); if (h) set(h); else said();
    }

    // ── running ──
    busy(on) {
      const run = $("[data-qs=run]", this.root), stop = $("[data-qs=stop]", this.root), note = $(".qs-busy", this.root);
      clearInterval(this.tick);
      if (on) {
        const t0 = Date.now();
        run.disabled = true; stop.hidden = false; note.textContent = "Running…";
        this.tick = setInterval(() => { note.textContent = `Running… ${Math.round((Date.now() - t0) / 1000)} s`; }, 1000);
      } else { run.disabled = false; stop.hidden = true; note.textContent = ""; }
    }
    async stop() {
      if (!this.run_) return;
      const {id, abort} = this.run_;
      this.run_ = null; this.busy(false);
      const fd = new FormData(); fd.set("run", id);
      try { const r = await call(`/w/${this.pid}/sql-stop`, fd); toast(r.stopped ? "Stopped." : "It had finished already."); } catch (e) { toast(e.message, "error"); }
      abort.abort();
    }
    toRun(scope) {
      const ed = this.ta._ace, all = this.text();
      if (!ed || scope === "all") return "";
      const sel = ed.getSelectedText();
      if (sel.trim()) return sel;
      if (scope !== "statement") return "";
      const parts = statements(all);
      if (parts.length < 2) return "";
      const pos = ed.session.doc.positionToIndex(ed.getCursorPosition());
      const hit = parts.find(([a, b]) => pos >= a && pos <= b + 1) || parts.filter(([a]) => a <= pos).pop() || parts[0];
      return all.slice(hit[0], hit[1]).trim();
    }
    async run(scope, limit) {
      if (this.lens !== "sql") return this.preview(this.sel, limit);
      if (this.run_) return;
      const fd = new FormData();
      for (const sel of (this.d.include || "").split(",").filter(Boolean))
        for (const f of $$(sel)) {
          if (f.tagName === "FORM") new FormData(f).forEach((v, k) => fd.append(k, v));
          else if (f.name) fd.set(f.name, f.value);
        }
      fd.set(this.d.field || "sql", this.text());
      fd.set("only", limit || scope === "again" ? (this.lastRunText || "") : this.toRun(scope));
      if (!limit && scope !== "again") this.lastRunText = fd.get("only");
      if (this.d.targetFrom) fd.set("target", this.target());
      if (limit) fd.set("limit", limit);
      await this.go(this.d.runUrl, fd);
    }
    async go(url, body) {
      if (this.run_) this.cancel(this.run_);
      const id = rid(), abort = new AbortController(), mine = {id, abort};
      this.run_ = mine;
      if (body instanceof FormData) body.set("run", id); else body.run = id;
      this.busy(true);
      try {
        const html = await call(url, body, {html: true, signal: abort.signal});
        this.showResult(html);
        const bad = $(".sql-part.failed .notice.error", this.results);
        this.ran(bad ? bad.textContent.trim() : "");
      } catch (e) {
        if (e.name !== "AbortError") { toast(e.message, "error"); this.ran(e.message); }
      } finally { if (this.run_ === mine) { this.run_ = null; this.busy(false); } }
    }
    cancel(run) {                                    // (a run that's replaced: stopped in the engine too, not only here)
      run.abort.abort();
      const fd = new FormData(); fd.set("run", run.id);
      call(`/w/${this.pid}/sql-stop`, fd).catch(() => {});
    }
    ran(error) { if (this.lens === "sql") document.dispatchEvent(new CustomEvent("sql-ran", {detail: {error}})); }     // (sql-ai.js: Fix knows what went wrong)
    showResult(html) {
      this.results.innerHTML = html;
      if (window.htmx) window.htmx.process(this.results);
      enhance(this.results, this);
      for (const r of $$(".results", this.results)) if (r.scrollHeight - r.clientHeight <= 120) r.style.maxHeight = "none";     // (little is left: no box that scrolls)
      if (this.lens !== "sql" && this.shownAt !== null && this.shownAt !== undefined) this.results.prepend(this.shownLabel(this.shownAt));
    }
    shownLabel(k) {                                  // (which rows these are: a block shows the rows it gives)
      const n = this.spec.steps.length, cap = (this.info && this.info.captions[k]) || "";
      const what = k === 0 ? "The source, before any step" : k === n ? `The result: after the last step (${k})` : `After step ${k} of ${n}`;
      return el("p", {class: "qs-shown"}, el("b", {text: what}), cap && k ? el("span", {class: "muted", text: ` · ${cap}`}) : null,
        k && k < n ? el("button", {type: "button", class: "small secondary", text: "Show the result", onclick: () => this.preview(n)}) : null);
    }
    async format() {
      const fd = new FormData(); fd.set("sql", this.text()); fd.set("target", this.target());
      try { const r = await call(`/w/${this.pid}/sql-format`, fd); if (r.sql !== this.text()) this.setText(r.sql); } catch (e) { toast(e.message, "error"); }
    }
    async plan() {
      const fd = new FormData(); fd.set("sql", this.text()); fd.set("only", this.toRun("statement")); fd.set("target", this.target());
      this.busy(true);
      try { this.showResult(await call(`/w/${this.pid}/sql-explain`, fd, {html: true})); } catch (e) { toast(e.message, "error"); } finally { this.busy(false); }
    }

    // ── a click on a profile or a column ──
    reorder(names) {                                 // (columns dragged into a new order: a step, or the reorder step shown changed)
      const cur = this.spec.steps[this.sel - 1];
      if (cur && cur.op === "select" && cur.reorder) { cur.columns = names; this.flash = this.sel; this.changed(this.sel); }
      else this.insertStep(this.sel, {op: "select", columns: names, reorder: true});
    }
    async refine(a) {
      if (this.lens !== "sql") {
        let st;
        if (a.sort) st = {op: "sort", columns: [{column: a.sort, desc: !!a.desc}]};
        else if (a.op === "between") st = {op: "filter", match: "all", conditions: [{column: a.column, compare: ">=", value: String(a.low)}, {column: a.column, compare: a.last ? "<=" : "<", value: String(a.high)}]};
        else st = {op: "filter", conditions: [{column: a.column, compare: a.op, value: a.value === null ? "" : String(a.value)}]};
        if (a.remove) st = {op: "remove", columns: [a.remove]};
        if (a.group) { this.insertStep(this.sel, {op: "group", by: [a.group], measures: [{fn: "count", as: "rows"}]}, true); return; }
        this.insertStep(this.sel, st);
        return;
      }
      const fd = new FormData(), src = a.sql;
      fd.set("sql", src);
      for (const k of ["column", "op", "low", "high", "type", "sort"]) if (a[k] !== undefined && a[k] !== null) fd.set(k, a[k]);
      if (a.value !== undefined && a.value !== null) fd.set("value", a.value);
      if (a.last) fd.set("last", "1");
      if (a.desc) fd.set("desc", "1");
      try {
        const r = await call(`/w/${this.pid}/sql-refine`, fd), all = this.text();
        if (all.trim() === src.trim()) this.setText(r.sql);
        else if (all.includes(src)) { const ed = this.ta._ace, i = all.indexOf(src), doc = ed.session.doc;
          const range = new (window.ace.require("ace/range").Range)(); const s = doc.indexToPosition(i), en = doc.indexToPosition(i + src.length);
          range.setStart(s.row, s.column); range.setEnd(en.row, en.column); ed.session.replace(range, r.sql); }
        else this.setText(r.sql);
        this.lastRunText = r.sql;                    // (only that statement runs again: not the rest of a script)
        this.run("again");
      } catch (e) { toast(e.message, "error"); }
    }

    // ── views ──
    async setLens(l) {
      const box = $(".qs-sqlask", this.root);
      if (this.lens === "sql" && (l === "ask" && box || l === "sql")) { this.showAsk(l === "ask" && box.hidden); return; }   // (in SQL, Ask is a box above the query)
      if (l === this.lens) { if (l !== "ask") return; l = "visual"; }
      const from = this.lens;
      if (from === "sql") {                          // the SQL as steps (what the blocks can't show stays SQL)
        const sql = this.text();
        if (sql.trim() && sql !== this.lastGen && !/^\s*(select\s+1|show\s+schemas)\s*;?\s*$/i.test(sql)) {
          try {
            const r = await call(`/w/${this.pid}/qs/from-sql`, {target: this.target(), sql, spec: this.spec.source && this.spec.source.kind ? this.spec : null});
            this.spec = r.spec; this.sel = this.spec.steps.length;
            if (r.notes && r.notes.length) toast(r.notes.join(" "), "ok");
          } catch (e) { toast(e.message, "error"); return; }
        }
      } else if (l === "sql" && this.spec.source && this.spec.source.kind) {
        if (!this.info || this.stale) await this.refresh(false);
        if (this.info && this.info.error) { toast((this.info.error_at ? `Step ${this.info.error_at} doesn't work yet` : "The query doesn't work yet") + ": fix or remove it first, then switch to SQL.", "error"); return; }
        if (this.info && this.info.sql && this.text() !== this.info.sql) this.setText(this.info.sql);
        this.lastGen = this.text();                  // (back to Visual without editing: the same steps)
      }
      this.showLens(l);
      if (l !== "sql" && from === "sql") this.refresh(true);
      const fd = new FormData(); fd.set("lens", l === "sql" ? "sql" : "visual");
      call("/me/query-lens", fd).catch(() => {});
    }
    showAsk(on) {
      const box = $(".qs-sqlask", this.root);
      if (!box) return;
      box.hidden = !on;
      $$("[data-lens=ask]", this.root).forEach(b => b.setAttribute("aria-pressed", String(!!on)));
      if (on) $("input", box).focus(); else if (this.ta._ace) this.ta._ace.focus();
    }
    hint() {                                         // (where the rows come, until there are some)
      const h = $(".qs-hint", this.results), empty = !this.results.childNodes.length;
      if (this.lens === "sql" && empty) this.results.append(el("p", {class: "qs-hint", text: "The rows show here, right under the query. Ctrl+Enter runs it."}));
      else if (this.lens !== "sql" && h) h.remove();
    }

    showLens(l, first) {
      this.lens = l;
      $$("[data-lens]", this.root).forEach(b => b.setAttribute("aria-pressed", String(b.dataset.lens === l)));
      $$(".qs-lens", this.root).forEach(p => { p.hidden = !(p.dataset.for === l || (l === "ask" && p.dataset.for === "visual")); });
      $$(".qs-sqlonly", this.root).forEach(x => { x.hidden = l !== "sql"; });
      if (this.d.modeField) { const m = $(this.d.modeField); if (m) m.value = l === "sql" ? "sql" : "visual"; }
      const box = $(".qs-sqlask", this.root); if (box) box.hidden = true;
      this.hint();
      this.syncSpec();
      if (!first && this.ta._ace && l === "sql") this.ta._ace.resize();
    }
    syncSpec() { if (this.d.specField) { const f = $(this.d.specField); if (f) f.value = JSON.stringify(this.spec); } this.dirtyNow(); }

    // ── saving: nothing saves by itself; the bar says when there's something to save, and leaving asks first ──
    state() { return JSON.stringify({source: this.spec.source || {}, steps: this.spec.steps || []}) + "\u0001" + (this.ta ? this.ta.value : ""); }
    dirtyNow() {
      if (this.saved === undefined || !this.d.save) return;
      const [steps, sql] = this.saved.split("\u0001"), [steps2, sql2] = this.state().split("\u0001");
      this.dirty = (this.formSaved !== undefined && this.formState() !== this.formSaved) || (this.lens === "sql" ? sql !== sql2 : steps !== steps2);
      const btn = $(this.d.saveButton || "nothing-here");
      if (btn) { btn.disabled = !this.dirty; btn.title = this.dirty ? "Save your changes (Ctrl+S)" : "Nothing to save: no changes since it was saved"; }
      const note = $(".qs-dirty-note");
      if (note) note.hidden = !this.dirty;
    }
    formState() {                                    // (the save form's own fields; the query's SQL, steps and values for a run aside)
      if (!this.form) return "";
      return JSON.stringify([...new FormData(this.form)].filter(([k]) => !["sql", "query", "spec", "mode", "df_id"].includes(k) && !k.startsWith("pvalue.")).map(([k, v]) => [k, String(v)]));
    }
    saveButton() {                                   // (the page's own Save: greyed out until there's something to save)
      const target = $(this.d.save), btn = $(this.d.saveButton || "nothing-here");
      if (!target) return;
      const form = target.tagName === "FORM" ? target : target.form;
      const go = () => { if (!this.dirty) return; this.saving = true; setTimeout(() => { this.saving = false; }, 4000);
        if (target.tagName === "FORM") target.requestSubmit(); else target.click(); };
      if (btn) {
        btn.before(el("span", {class: "qs-dirty-note", hidden: true, text: "Unsaved changes"}));
        if (btn !== target && btn.type !== "submit") btn.addEventListener("click", go);     // (a submit button submits by itself)
      }
      // the name, destination, schedule or parameters: compared with what they were (changed and changed back: nothing to save)
      this.form = form;
      this.formSaved = this.formState();
      const mark = () => setTimeout(() => this.dirtyNow());   // (any change, after the field's own handlers: a schedule picker fills its value then)
      document.addEventListener("input", mark); document.addEventListener("change", mark);
      document.addEventListener("submit", (e) => { if (e.target === form) this.saving = true; }, true);
      window.addEventListener("beforeunload", (e) => { if (this.dirty && !this.saving) { e.preventDefault(); e.returnValue = ""; } });
      document.addEventListener("keydown", (e) => { if ((e.ctrlKey || e.metaKey) && e.key === "s" && this.root.isConnected) { e.preventDefault(); go(); } });
      this.dirtyNow();
    }

    // ── Visual ──
    async refresh(withPreview) {
      this.stale = false;
      this.syncSpec();
      if (!this.spec.source || !this.spec.source.kind) { this.info = null; this.draw(); this.results.replaceChildren(); return; }
      try { this.info = await call(`/w/${this.pid}/qs/check`, this.body()); }
      catch (e) { this.info = {captions: [], cols: [], error: e.message, error_at: 0}; }
      this.counts = null;
      this.draw();
      if (this.info.error_at === 0 && this.info.error) return;
      if (withPreview) this.preview(this.sel);
      const ver = (this.ver = (this.ver || 0) + 1);
      call(`/w/${this.pid}/qs/counts`, this.body({spec: this.okSpec()})).then(c => {
        if (ver !== this.ver) return;
        this.counts = c;
        if (!this.editing && !$(".qs-menu", this.root)) this.draw();       // (else when it closes: typing isn't interrupted)
      }).catch(() => {});
    }
    okSpec() { const at = this.info && this.info.error_at; return at ? {...this.spec, steps: this.spec.steps.slice(0, at - 1)} : this.spec; }
    async preview(at, limit) {
      if (!this.spec.source || !this.spec.source.kind) { toast("Choose a table to start from first."); return; }
      const ok = this.info && this.info.error_at ? this.info.error_at - 1 : this.spec.steps.length;
      at = Math.max(0, Math.min(at, ok));
      this.sel = at; this.shownAt = at; this.draw();
      await this.go(`/w/${this.pid}/qs/preview`, this.body({at, limit: limit || undefined}));
    }
    changed(sel) { if (sel !== undefined) this.sel = sel; this.stale = true; this.editing = null; this.refresh(true); }
    insertStep(after, st, edit) {
      if (edit) {                                    // (a new step joins the query only when it's added: a half-filled one breaks nothing)
        this.editing = {at: after + 1, after, step: JSON.parse(JSON.stringify(st)), isNew: true};
        this.draw();
        const f = $(".qs-edit input, .qs-edit select, .qs-edit textarea", this.root); if (f) f.focus();
        return;
      }
      this.spec.steps.splice(after, 0, st);
      this.flash = after + 1; this.changed(after + 1);
    }

    draw() {
      const v = $(".qs-visual", this.root);
      if (!v) return;
      const info = this.info || {captions: [], cols: []}, counts = this.counts, steps = this.spec.steps;
      const out = [];
      if (!this.spec.source || !this.spec.source.kind) { out.push(this.sourcePicker()); if (this.editing) out.push(this.editor()); v.replaceChildren(...out); return; }
      const strip = el("div", {class: "qs-flow", role: "list", "aria-label": "Steps"});
      const block = (k) => {
        const st = k ? steps[k - 1] : null, err = info.error_at === k && info.error, off = st && st.off;
        const label = k ? `${k} · ${st.op === "select" && st.reorder ? "Reorder columns" : KINDS[st.op] || st.op}` : (this.spec.source.kind === "sql" ? "Source · SQL" : "Source");
        const rows = counts && counts.rows ? counts.rows[k] : null, before = k && counts && counts.rows ? counts.rows[k - 1] : null;
        const b = el("div", {class: "qs-step" + (k === this.sel ? " on" : "") + (err ? " bad" : "") + (off ? " off" : "") + (this.flash === k ? " flash" : ""),
          role: "listitem", tabindex: "0", dataset: {k: String(k)}, title: err || ""},
          el("div", {class: "qs-k", title: label}, el("span", {text: label})), el("span", {class: "qs-tools", role: "group", "aria-label": `Step ${k}`},
            el("button", {type: "button", class: "qs-t", title: "Change this step", "aria-label": `Change step ${k}`, text: "✎", onclick: (e) => { e.stopPropagation(); this.edit(k); }}),
            k ? el("button", {type: "button", class: "qs-t", title: off ? "Switch on" : "Switch off (keep it, skip it)", "aria-label": (off ? "Switch on" : "Switch off") + ` step ${k}`, text: off ? "○" : "◉",
              onclick: (e) => { e.stopPropagation(); st.off = !st.off; if (!st.off) delete st.off; this.changed(k); }}) : null,
            k > 1 ? el(
              "button",
              {
                type: "button",
                class: "qs-t",
                title: "Move left",
                "aria-label": `Move step ${k} left`,
                text: "←",
                onclick: (e) => { e.stopPropagation(); steps.splice(k - 2, 0, steps.splice(k - 1, 1)[0]); this.changed(k - 1); }
              }
            ) : null,
            k && k < steps.length ? el(
              "button",
              {
                type: "button",
                class: "qs-t",
                title: "Move right",
                "aria-label": `Move step ${k} right`,
                text: "→",
                onclick: (e) => { e.stopPropagation(); steps.splice(k, 0, steps.splice(k - 1, 1)[0]); this.changed(k + 1); }
              }
            ) : null,
            k ? el(
              "button",
              {
                type: "button",
                class: "qs-t",
                title: "Remove",
                "aria-label": `Remove step ${k}`,
                text: "✕",
                onclick: (e) => {
                  e.stopPropagation();
                  steps.splice(k - 1, 1);
                  this.changed(Math.min(this.sel, steps.length));
                  toast(`Removed step ${k}. Ctrl+Z doesn't bring it back: Save only when you're happy.`);
                }
              }
            ) : null),
          el("div", {class: "qs-cap", text: info.captions[k] || "", title: info.captions[k] || ""}),
          k && counts && counts.joins && counts.joins[k] ? this.joinChips(k, counts.joins[k]) : null,
          el(
            "div",
            {class: "qs-rc"},
            el(
              "span",
              {
                text: rows === null || rows === undefined ? (counts ? "" : "…") : (
                  k && before !== null ? `${fmtN(before)} → ${fmtN(rows)} row${rows === 1 ? "" : "s"}` : `${fmtN(rows)} row${rows === 1 ? "" : "s"}`
                )
              }
            ),
            k && rows !== null && before !== null && rows !== before && !off ? el("span", {class: rows < before ? "qs-drop" : "qs-grow", text: (rows > before ? "+" : "") + fmtN(rows - before)}) : null));
        b.addEventListener("click", () => this.preview(k));
        b.addEventListener("dblclick", () => this.edit(k));
        b.addEventListener("keydown", (e) => { if (e.key === "Enter" || e.key === " ") { e.preventDefault(); this.preview(k); } });
        return b;
      };
      for (let k = 0; k <= steps.length; k++) {
        if (k) strip.append(el("span", {class: "qs-link"}, el("button", {type: "button", class: "qs-ins", title: "Add a step here", "aria-label": `Add a step between step ${k - 1} and step ${k}`, text: "+",
          onclick: (e) => this.addMenu(e.currentTarget, k - 1)})));
        strip.append(block(k));
      }
      strip.append(el("span", {class: "qs-link end", "aria-hidden": "true"}), el("button", {type: "button", class: "small secondary qs-addend", text: "+ Step", onclick: (e) => this.addMenu(e.currentTarget, steps.length)}));
      out.push(strip);
      if (info.error) out.push(el("p", {class: "notice error qs-note", role: "alert", text: info.error_at ? `Step ${info.error_at} doesn't work: ${info.error.replace(/^Step \d+ \([^)]*\):\s*/, "")}` : info.error}));
      if (this.editing) out.push(this.editor());
      v.replaceChildren(...out);
      this.flash = null;
    }
    joinChips(k, j) {
      const box = el("div", {class: "qs-diag"});
      if (j.unmatched) box.append(el("span", {class: "chip warn", title: j.kind === "inner" ? "Rows here whose key isn't in the other table: the join drops them" : "Rows here whose key isn't in the other table: their new columns are empty",
        text: `${fmtN(j.unmatched)} unmatched`}));
      if (j.doubled) {
        box.append(el("span", {class: "chip bad", title: `Keys that appear more than once in the other table (e.g. ${(j.examples || []).join(", ")}): these rows come out more than once`, text: `${fmtN(j.doubled)} doubled`}),
          el("button", {type: "button", class: "small qs-fix", text: "Fix: one row per key", title: "Keep one row of the other table per key, so no row is counted twice",
            onclick: (e) => { e.stopPropagation(); this.spec.steps[k - 1].dedupe = true; this.changed(k); toast("The join now takes one row per key of the other table."); }}));
      }
      if (j.deduped) box.append(el("span", {class: "chip ok", text: "one row per key"}));
      return box;
    }
    addMenu(anchor, after) {
      const old = $(".qs-menu", this.root);
      if (old) { old.remove(); if (old.dataset.after === String(after)) return; }
      const cols = (this.info && this.info.cols[after]) || [];
      const m = el("div", {class: "qs-menu", role: "menu", dataset: {after: String(after)}},
        el("div", {class: "qs-menu-h", text: after === this.spec.steps.length ? "Add a step at the end" : `Between step ${after} and step ${after + 1}`}));
      for (const [op, label] of ADD) m.append(el("button", {type: "button", role: "menuitem", text: label, onclick: () => { m.remove(); this.insertStep(after, blank(op, cols), true); }}));
      m.append(el("div", {class: "qs-menu-h", text: "Or click a value in a column's profile below."}));
      const lens = $(".qs-visual", this.root), r = anchor.getBoundingClientRect(), L = lens.getBoundingClientRect();
      m.style.left = Math.max(0, Math.min(r.left + r.width / 2 - L.left - 120, L.width - 250)) + "px";
      m.style.top = (r.bottom - L.top + 6) + "px";
      lens.append(m);
      m.querySelector("button").focus();
      const close = (e) => { if (!m.contains(e.target) && e.target !== anchor) { m.remove(); document.removeEventListener("click", close, true); } };
      setTimeout(() => document.addEventListener("click", close, true));
      m.addEventListener("keydown", (e) => { if (e.key === "Escape") { m.remove(); anchor.focus(); } });
    }
    edit(k) {
      if (k === 0) { this.editing = {at: 0, step: JSON.parse(JSON.stringify(this.spec.source)), source: true}; this.draw(); return; }
      this.editing = {at: k, step: JSON.parse(JSON.stringify(this.spec.steps[k - 1]))};
      this.draw();
      const f = $(".qs-edit input, .qs-edit select, .qs-edit textarea", this.root); if (f) f.focus();
    }

    // ── the source ──
    sourcePicker() {
      const tree = !!document.getElementById("lh-tree") && !this.d.dataflow;
      const box = el("div", {class: "qs-start"}, el("h2", {}, "Start from a table", tree ? el("small", {class: "muted", text: " or click one in the list at the left"}) : null));
      const list = el("div", {class: "qs-pick"}), find = el("input", {type: "search", placeholder: "Find a table", "aria-label": "Find a table"});
      box.append(find, list);
      if (this.d.dataflow) box.append(el("p", {}, el("small", {class: "muted", text: "Or start from "}),
        ...[["file", "a file in Files"], ["connection", "a database or REST connection"], ["sql", "SQL"]].map(([k, label]) => el("button", {type: "button", class: "small secondary", text: label,
          onclick: () => { this.spec.source = {kind: k, lakehouse: this.lakehouse()}; this.editing = {at: 0, step: {...this.spec.source}, source: true}; this.draw(); }}))));
      else box.append(el("p", {class: "muted"}, el("small", {text: "Or start from SQL: write it in the SQL view and come back here. Parts the blocks can't show stay as SQL."})));
      schemaOf(this.pid, this.target()).then(s => {
        const st = s.start || {main: [], products: [], other: []}, open = {products: false, other: false};
        const names = Object.keys(s.tables || {}).filter(t => !/^(dataflow_staging|information_schema)\./.test(t)).sort();
        const pick = (t, shown, version, certified) => el("button", {type: "button", class: "secondary small", title: t, onclick: () => this.startFrom(t)}, shown,
          version ? el("small", {class: "muted", text: " " + version}) : null, certified ? el("span", {class: "badge cert", text: "Certified"}) : null);
        const groups = (gs) => gs.map(g => el("div", {class: "qs-pick-g", role: "group", "aria-label": g.schema}, el("div", {class: "qs-x-schema", text: g.schema}), ...g.tables.map(t => pick(t.name, t.shown, t.version, t.certified))));
        const count = (gs) => gs.reduce((n, g) => n + g.tables.length, 0);
        const show = () => {
          const q = find.value.trim().toLowerCase();
          if (q) {                                   // (every table, a product's older versions too)
            const hit = names.filter(t => t.toLowerCase().includes(q));
            list.replaceChildren(el("div", {class: "qs-pick-g"}, ...hit.slice(0, 80).map(t => pick(t, t)),
              hit.length ? (hit.length > 80 ? el("small", {class: "muted", text: `and ${hit.length - 80} more: type more of the name`}) : null) : el("small", {class: "muted", text: "No table has that in its name."})));
            return;
          }
          const n = {products: count(st.products), other: count(st.other)};
          const more = (k, text) => n[k] && !open[k] ? el("button", {type: "button", class: "link-btn", text, onclick: () => { open[k] = true; show(); const f = $(`[data-part=${k}] button`, list); if (f) f.focus(); }}) : null;
          list.replaceChildren(...groups(st.main), ...["products", "other"].filter(k => open[k]).map(k => el("div", {dataset: {part: k}}, ...groups(st[k]))),
            el("div", {class: "qs-mores"}, more("products", `Show ${n.products} table${n.products === 1 ? "" : "s"} of data products (newest version)`), more("other", `Show ${n.other} other table${n.other === 1 ? "" : "s"}`)));
        };
        find.addEventListener("input", show); show();
        if (!names.length) list.append(el("small", {class: "muted", text: "No tables in this lakehouse yet."}));
      });
      return box;
    }
    startFrom(t) { this.spec.source = {kind: "table", lakehouse: this.tablesLakehouse(), table: t}; this.spec.steps = []; this.changed(0); }
    explorerPick(b) {
      const name = b.dataset.qsInsert, kind = b.dataset.kind;
      if (this.lens === "sql") { if (this.ta._ace) { this.ta._ace.insert(name); this.ta._ace.focus(); } return; }
      if (kind === "table") {
        if (!this.spec.source || !this.spec.source.kind) { this.spec.source = {kind: "table", lakehouse: this.tablesLakehouse(), table: name}; this.changed(0); return; }
        this.insertStep(this.sel, {op: "join", kind: "left", lakehouse: this.tablesLakehouse(), table: name, on: [], columns: []}, true);
      } else if (kind === "measure") {
        const g = this.spec.steps.findIndex(s => s.op === "group");
        const m = {fn: "measure", model: b.dataset.model, measure: name, as: name};
        if (g >= 0) { this.spec.steps[g].measures = [...(this.spec.steps[g].measures || []), m]; this.changed(g + 1); }
        else this.insertStep(this.sel, {op: "group", by: [], measures: [m]}, true);
      } else if (kind === "column") {
        this.refine({group: name});
      }
    }

    // ── the step editor ──
    editor() {
      const ed = this.editing, st = ed.step, at = ed.at;
      const cols = ed.source ? [] : ((this.info && this.info.cols[ed.isNew ? ed.after : at - 1]) || []);
      const names = cols.map(c => c[0]);
      const form = el("form", {class: "qs-edit card", "aria-label": ed.source ? "The source" : `Step ${at}`});
      const head = el("div", {class: "qs-edit-h"}, el("b", {text: ed.source ? "Source" : `${ed.isNew ? "New step" : "Step " + at} · ${KINDS[st.op] || st.op}`}),
        el("small", {class: "muted", text: ed.source ? "" : `Columns here: ${names.join(", ") || "…"}`}));
      form.append(head);
      const body = el("div", {class: "qs-edit-b"});
      (ed.source ? this.sourceForm : FORMS[st.op] || FORMS.sql).call(this, body, st, names, cols);
      form.append(body, el("div", {class: "qs-edit-f"},
        el("button", {type: "submit", text: ed.isNew ? "Add" : "Apply"}),
        el("button", {type: "button", class: "secondary", text: "Cancel", onclick: () => { this.editing = null; this.draw(); }}),
        st.op && !ed.source ? el("small", {class: "muted", text: HELP[st.op] || ""}) : null));
      form.addEventListener("submit", (e) => {
        e.preventDefault();
        if (ed.source) { this.spec.source = st; this.changed(0); return; }
        if (ed.isNew) this.spec.steps.splice(ed.after, 0, st); else this.spec.steps[at - 1] = st;
        this.flash = at; this.changed(at);
      });
      form.addEventListener("keydown", (e) => { if (e.key === "Escape") { e.preventDefault(); $("button.secondary", form).click(); } });
      return form;
    }
    sourceForm(body, st) {
      const kinds = this.d.dataflow ? ["table", "sql", "file", "connection"] : ["table", "sql"];
      const kind = sel(kinds, st.kind, (v) => { st.kind = v; this.draw(); }, {table: "a table", sql: "SQL", file: "a file in Files", connection: "a connection"});
      body.append(row("Start from", kind));
      if (st.kind === "sql") body.append(row("SQL", area(st, "sql", "SELECT … FROM schema.table", 6)));
      else if (st.kind === "file") {
        st.lakehouse = st.lakehouse || this.lakehouse();
        body.append(row("Lakehouse", sel(this.list("lakehouses"), st.lakehouse, (v) => { st.lakehouse = v; })), row("File", inp(st, "path", "Files/sales/2026.csv")),
          el("small", {class: "muted", text: "CSV, Parquet, JSON or Excel. The preview reads the file; each run copies it in first."}));
      } else if (st.kind === "connection") {
        const cs = this.list("connections");
        if (!st.connection && cs.length) st.connection = cs[0];
        body.append(row("Connection", sel(cs, st.connection, (v) => { st.connection = v; })), row("Query", area(st, "sql", "SELECT * FROM orders", 3)),
          el("small", {class: "muted", text: "The preview shows its first rows; each run copies all of them into the lakehouse it writes to."}));
      } else {
        const pick = el("select", {"aria-label": "Table"});
        schemaOf(this.pid, this.target()).then(s => { for (const t of Object.keys(s.tables || {}).sort()) pick.append(el("option", {value: t, text: t, selected: t === st.table})); });
        pick.addEventListener("change", () => { st.table = pick.value; st.lakehouse = this.tablesLakehouse(); });
        body.append(row("Table", pick));
        st.lakehouse = st.lakehouse || this.tablesLakehouse();
      }
    }
  }

  // ── step kinds: names, blank steps, forms ────────────────────────────────
  const KINDS = {filter: "Filter", select: "Keep columns", remove: "Remove columns", rename: "Rename", type: "Change type", add: "New column",
    fill: "Fill empty", replace: "Replace values", sort: "Sort", top: "Keep top rows", distinct: "Remove duplicates", group: "Group",
    join: "Join", append: "Append", pivot: "Pivot", unpivot: "Unpivot", split: "Split column", sql: "SQL"};
  const ADD = [["filter", "Filter rows"], ["select", "Keep columns"], ["remove", "Remove columns"], ["add", "New column (formula)"], ["group", "Group and summarize"],
    ["join", "Join a table"], ["sort", "Sort"], ["top", "Keep top rows"], ["distinct", "Remove duplicates"], ["rename", "Rename columns"],
    ["type", "Change a type"], ["fill", "Fill empty values"], ["replace", "Replace values"], ["append", "Append a table"], ["pivot", "Pivot"],
    ["unpivot", "Unpivot"], ["split", "Split a column"], ["sql", "SQL step"]];
  const HELP = {sql: "A SELECT that reads the step before as input, e.g. SELECT *, rank() OVER (ORDER BY amount DESC) AS r FROM input. Kept as written.",
    add: "An expression on the columns here, e.g. amount * 1.21, upper(name), date_trunc('month', order_date).",
    join: "Unmatched rows and keys that match more than once show on the block once it's added.",
    group: "Measures of a semantic model are listed in the table list: click one to add it."};
  function blank(op, cols) {
    const first = (cols[0] || [""])[0];
    return ({filter: {op, match: "all", conditions: [{column: first, compare: "=", value: ""}]}, select: {op, columns: []}, remove: {op, columns: []},
      rename: {op, columns: {}}, type: {op, column: first, to: "text"}, add: {op, name: "", expression: ""}, fill: {op, column: first, value: ""},
      replace: {op, column: first, find: "", with: ""}, sort: {op, columns: [{column: first, desc: false}]}, top: {op, n: 100}, distinct: {op, columns: []},
      group: {op, by: [], measures: [{fn: "count", as: "rows"}]}, join: {op, kind: "left", source: "table", lakehouse: "", table: "", on: [], columns: []},
      append: {op, source: "table", lakehouse: "", table: ""}, pivot: {op, column: first, values: [], fn: "sum", value: ""},
      unpivot: {op, columns: [], name: "attribute", value_name: "value"}, split: {op, column: first, delimiter: ",", into: "columns", n: 2},
      sql: {op, sql: "SELECT * FROM input"}})[op];
  }
  function row(label, ...ctl) { return el("label", {class: "qs-row"}, el("span", {text: label}), ...ctl); }
  function sel(opts, value, on, words) {
    const s = el("select", {});
    for (const o of opts) s.append(el("option", {value: o, text: (words && words[o]) || o, selected: o === value}));
    s.addEventListener("change", () => on(s.value));
    return s;
  }
  function inp(obj, key, ph, type) { const i = el("input", {type: type || "text", value: obj[key] === undefined || obj[key] === null ? "" : String(obj[key]), placeholder: ph || ""});
    i.addEventListener("input", () => { obj[key] = type === "number" ? (i.value === "" ? "" : Number(i.value)) : i.value; }); return i; }
  function area(obj, key, ph, rows) { const t = el("textarea", {rows: String(rows || 3), placeholder: ph || "", spellcheck: "false", class: "code"}); t.value = obj[key] || "";
    t.addEventListener("input", () => { obj[key] = t.value; }); return t; }
  function colSel(names, value, on, empty) { return sel((empty ? [""] : []).concat(names.includes(value) || !value ? names : [value].concat(names)), value, on, {"": empty || ""}); }
  function checks(names, chosen, on) {
    const box = el("div", {class: "qs-checks"}), set = new Set(chosen || []);
    for (const n of names) {
      const c = el("input", {type: "checkbox", checked: set.has(n)});
      c.addEventListener("change", () => { c.checked ? set.add(n) : set.delete(n); on(names.filter(x => set.has(x))); });
      box.append(el("label", {class: "check"}, c, " ", n));
    }
    if (!names.length) box.append(el("small", {class: "muted", text: "No columns here."}));
    return box;
  }
  function list(items, draw, add, addLabel) {
    const box = el("div", {class: "qs-list"});
    const redraw = () => { box.replaceChildren(...items.map((it, i) => el("div", {class: "qs-li"}, ...draw(it, i),
      el("button", {type: "button", class: "small secondary", text: "✕", "aria-label": "Remove", onclick: () => { items.splice(i, 1); redraw(); }}))),
      el("button", {type: "button", class: "small secondary", text: addLabel, onclick: () => { items.push(add()); redraw(); }})); };
    redraw();
    return box;
  }
  const COMPARES = ["=", "!=", ">", ">=", "<", "<=", "contains", "starts with", "ends with", "is empty", "is not empty", "in"];
  const FNS = ["count", "count distinct", "sum", "avg", "min", "max", "expression"];
  const TYPES = ["text", "integer", "decimal", "double", "date", "timestamp", "boolean"];
  const FORMS = {
    filter(body, st, names) {
      st.conditions = st.conditions || [{column: st.column, compare: st.compare || "=", value: st.value}];
      body.append(row("Keep rows where", sel(["all", "any"], st.match || "all", (v) => { st.match = v; }, {all: "all of these hold", any: "any of these holds"})),
        list(st.conditions, (c) => c.expression !== undefined ? [el("span", {class: "muted", text: "SQL condition"}), inp(c, "expression", "amount > 100 AND status <> 'x'")] :
          [colSel(names, c.column, (v) => { c.column = v; }), sel(COMPARES, c.compare || "=", (v) => { c.compare = v; }), inp(c, "value", "value (for in: a, b, c)")],
        () => ({column: names[0] || "", compare: "=", value: ""}), "+ Condition"),
        el("button", {type: "button", class: "small secondary", text: "+ SQL condition", onclick: (e) => { st.conditions.push({expression: ""}); e.target.closest("form").replaceWith(this.editor()); }}));
    },
    select(body, st, names) { body.append(row("Columns", checks(names, st.columns, (v) => { st.columns = v; }))); },
    remove(body, st, names) { body.append(row("Columns", checks(names, st.columns, (v) => { st.columns = v; }))); },
    distinct(body, st, names) { body.append(row("Duplicates by (none: whole rows)", checks(names, st.columns, (v) => { st.columns = v; }))); },
    rename(body, st, names) {
      const pairs = Object.entries(st.columns || {}).map(([a, b]) => ({from: a, to: b}));
      if (!pairs.length) pairs.push({from: names[0] || "", to: ""});
      const sync = () => { st.columns = Object.fromEntries(pairs.filter(p => p.from && p.to).map(p => [p.from, p.to])); };
      body.append(list(pairs, (p) => [colSel(names, p.from, (v) => { p.from = v; sync(); }), el("span", {text: "→"}), (() => { const i = inp(p, "to", "new_name"); i.addEventListener("input", sync); return i; })()],
        () => ({from: names[0] || "", to: ""}), "+ Rename"));
    },
    type(body, st, names) { body.append(row("Column", colSel(names, st.column, (v) => { st.column = v; })), row("Becomes", sel(TYPES, st.to, (v) => { st.to = v; }))); },
    add(body, st) { body.append(row("Name", inp(st, "name", "total_with_tax")), row("Expression", inp(st, "expression", "amount * 1.21"))); },
    fill(body, st, names) { body.append(row("Column", colSel(names, st.column, (v) => { st.column = v; })), row("Empty values become", inp(st, "value", "0"))); },
    replace(body, st, names) { body.append(row("Column", colSel(names, st.column, (v) => { st.column = v; })), row("Find", inp(st, "find")), row("Replace with", inp(st, "with"))); },
    sort(body, st, names) {
      st.columns = st.columns || [{column: st.column, desc: st.desc}];
      body.append(list(st.columns, (k) => [colSel(names, k.column, (v) => { k.column = v; }), sel(["asc", "desc"], k.desc ? "desc" : "asc", (v) => { k.desc = v === "desc"; }, {asc: "ascending", desc: "descending"})],
        () => ({column: names[0] || "", desc: false}), "+ Then by"));
    },
    top(body, st) { body.append(row("Rows", inp(st, "n", "100", "number"))); },
    group(body, st, names) {
      st.measures = st.measures || [];
      body.append(row("Group by (none: one row)", checks(names, st.by, (v) => { st.by = v; })),
        list(st.measures, (m) => m.fn === "measure" ? [el("span", {class: "muted", text: `measure ${m.measure}`}), inp(m, "as", "name")] :
          [sel(FNS, m.fn || "count", (v) => { m.fn = v; }), m.fn === "expression" ? inp(m, "expression", "sum(amount) - sum(cost)") : colSel(names, m.column || "", (v) => { m.column = v; }, "(rows)"), inp(m, "as", "name")],
        () => ({fn: "sum", column: names.find(n => /amount|total|price|qty|quantity|revenue|count/.test(n)) || "", as: ""}), "+ Measure"));
    },
    join(body, st, names) {
      st.on = st.on || []; st.lakehouse = st.lakehouse || this.tablesLakehouse(); st.source = "table";
      const right = el("div"), tbl = el("select", {"aria-label": "Table to join"});
      const drawRight = (s) => {
        const rc = ((s.tables || {})[st.table] || []).map(c => c[0]);
        if (!st.on.length && rc.length) { const same = names.find(n => rc.includes(n) && /(_id|id|key|code)$/.test(n)) || names.find(n => rc.includes(n)); if (same) st.on.push({left: same, right: same}); }
        right.replaceChildren(
          row("Match", list(st.on, (p) => [colSel(names, p.left, (v) => { p.left = v; }), el("span", {text: "="}), colSel(rc, p.right, (v) => { p.right = v; })], () => ({left: names[0] || "", right: rc[0] || ""}), "+ Key")),
          row("Take columns (none: all)", checks(rc.filter(c => !st.on.some(p => p.right === c)), st.columns, (v) => { st.columns = v; })),
          row(
            "",
            (
              () => {
                const c = el("input", {type: "checkbox", checked: !!st.dedupe});
                c.addEventListener("change", () => { st.dedupe = c.checked; });
                return el("label", {class: "check"}, c, " One row per key of this table (no row counted twice)");
              }
            )()
          ));
      };
      schemaOf(this.pid, this.target()).then(s => {
        tbl.append(el("option", {value: "", text: "a table…"}));
        for (const t of Object.keys(s.tables || {}).sort()) tbl.append(el("option", {value: t, text: t, selected: t === st.table}));
        tbl.addEventListener("change", () => { st.table = tbl.value; st.on = []; st.columns = []; drawRight(s); });
        drawRight(s);
      });
      body.append(row("Table", tbl), row("Kind", sel(["inner", "left", "right", "full"], st.kind || "inner", (v) => { st.kind = v; },
        {inner: "only rows that match", left: "all rows here, matches where there are", right: "all rows of that table", full: "all rows of both"})), right);
    },
    append(body, st) {
      st.lakehouse = st.lakehouse || this.tablesLakehouse(); st.source = "table";
      const tbl = el("select", {"aria-label": "Table to append"});
      schemaOf(this.pid, this.target()).then(s => { tbl.append(el("option", {value: "", text: "a table…"}));
        for (const t of Object.keys(s.tables || {}).sort()) tbl.append(el("option", {value: t, text: t, selected: t === st.table})); });
      tbl.addEventListener("change", () => { st.table = tbl.value; });
      body.append(row("Table", tbl), el("small", {class: "muted", text: "Its rows go under these, by column name; columns it lacks stay empty."}));
    },
    pivot(body, st, names) {
      const vals = {v: Array.isArray(st.values) ? st.values.join(", ") : (st.values || "")};
      const vi = inp(vals, "v", "north, south, east"); vi.addEventListener("input", () => { st.values = vals.v.split(",").map(x => x.trim()).filter(Boolean); });
      body.append(row("Each value of", colSel(names, st.column, (v) => { st.column = v; })), row("Values that become columns", vi),
        row("Holding", sel(FNS.slice(0, 6), st.fn || "sum", (v) => { st.fn = v; })), row("Of", colSel(names, st.value || "", (v) => { st.value = v; }, "(rows)")));
    },
    unpivot(body, st, names) {
      const mode = st.keep ? "keep" : "columns";
      body.append(row("Which", sel(["columns", "keep"], mode, (v) => { if (v === "keep") { st.keep = st.columns || []; delete st.columns; } else { st.columns = st.keep || []; delete st.keep; } this.draw(); },
        {columns: "these become rows", keep: "all but these become rows"})),
      row("Columns", checks(names, st.columns || st.keep, (v) => { if (st.keep) st.keep = v; else st.columns = v; })),
      row("Name column", inp(st, "name", "attribute")), row("Value column", inp(st, "value_name", "value")));
    },
    split(body, st, names) {
      body.append(row("Column", colSel(names, st.column, (v) => { st.column = v; })), row("At", inp(st, "delimiter", ",")),
        row("Into", sel(["columns", "rows"], st.into || "columns", (v) => { st.into = v; })), row("How many columns", inp(st, "n", "2", "number")));
    },
    sql(body, st) { body.append(row("SQL", area(st, "sql", "SELECT * FROM input WHERE …", 6))); },
  };

  // ── results: sort, filter, copy, more rows, profiles ─────────────────────
  function enhance(box, studio) {
    for (const res of $$(".results[data-qs]", box)) {
      if (res.dataset.done) continue;
      res.dataset.done = "1";
      let qs; try { qs = JSON.parse(res.dataset.qs); } catch (e) { continue; }
      const table = $("table", res); if (!table) continue;
      const heads = $$("thead th", table), body = $("tbody", table);
      const rows = () => $$("tr", body);
      heads.forEach((th, i) => {
        const name = th.textContent, typ = (qs.types || [])[i] || "";
        th.dataset.col = name; th.textContent = "";
        const btn = el("button", {type: "button", class: "qs-colh", title: "Sort here (click again: the other way)" + (studio && studio.lens !== "sql" ? "" : ""), text: name});
        btn.addEventListener("click", () => sortBy(i, btn));
        const menu = studio ? el("button", {type: "button", class: "qs-colm", text: "⋯", "aria-label": `${name}: more`, title: "Sort, filter, group…", onclick: (e) => colMenu(e.currentTarget, name, typ, studio, qs)}) : null;
        th.append(el("div", {class: "qs-colhead"}, btn, typ ? el("span", {class: "qs-typ", text: typ}) : null, menu), el("div", {class: "qs-prof"}));
      });
      let sortedBy = -1, asc = true;
      function sortBy(i, btn) {
        asc = sortedBy === i ? !asc : true; sortedBy = i;
        const num = /^(tinyint|smallint|integer|int|bigint|real|double|decimal|numeric)/i.test((qs.types || [])[i] || "");
        const all = rows().filter(r => !r.classList.contains("qs-moreinfo"));
        all.sort((a, b) => { const x = a.children[i].textContent, y = b.children[i].textContent;
          if (x === "None" || x === "") return 1; if (y === "None" || y === "") return -1;
          const c = num ? Number(x) - Number(y) : x.localeCompare(y, undefined, {numeric: true}); return asc ? c : -c; });
        body.append(...all);
        heads.forEach(h => h.removeAttribute("aria-sort")); heads[i].setAttribute("aria-sort", asc ? "ascending" : "descending");
      }
      for (const r of rows()) for (const td of r.children) { if (td.textContent === "None") td.classList.add("qs-null"); }
      // a toolbar: find in these rows, copy, more rows, the rules that limit them
      const find = el("input", {type: "search", placeholder: "Find in these rows", "aria-label": "Find in these rows", class: "qs-find"});
      find.addEventListener("input", () => { const q = find.value.toLowerCase(); let n = 0;
        for (const r of rows()) { const hit = !q || r.textContent.toLowerCase().includes(q); r.hidden = !hit; n += hit; }
        shown.textContent = q ? `${n} of these rows have “${find.value}”` : ""; });
      const shown = el("small", {class: "muted"});
      const copy = el("button", {type: "button", class: "small secondary", text: "Copy", title: "These rows as tab-separated text (paste into Excel)",
        onclick: () => { const tsv = [heads.map(h => h.dataset.col).join("\t"), ...rows().filter(r => !r.hidden).map(r => [...r.children].map(td => td.textContent).join("\t"))].join("\n");
          navigator.clipboard.writeText(tsv).then(() => { copy.textContent = "Copied"; setTimeout(() => { copy.textContent = "Copy"; }, 1500); }, () => toast("The browser didn't allow copying.", "error")); }});
      const bar = el("div", {class: "qs-resbar"}, find, shown, el("span", {style: "flex:1"}), copy);
      if (qs.more && studio && rows().length >= qs.limit) bar.append(el("button", {type: "button", class: "small secondary", text: `Show ${Math.min(qs.limit * 4, 10000).toLocaleString()} rows`,
        title: "Run it again for more rows (at most 10,000 here; download for more)", onclick: () => studio.run("more", Math.min(qs.limit * 4, 10000))}));
      res.prepend(bar);
      if (studio && studio.lens !== "sql") {          // drag a column to reorder (a "Reorder columns" step)
        const names = () => heads.map(h => h.dataset.col);
        let from = -1;
        heads.forEach((th, i) => {
          th.draggable = true;
          th.title = "Drag to reorder the columns";
          th.addEventListener("dragstart", (e) => { from = i; th.classList.add("qs-drag"); e.dataTransfer.effectAllowed = "move"; e.dataTransfer.setData("text/plain", th.dataset.col); });
          th.addEventListener("dragend", () => { th.classList.remove("qs-drag"); heads.forEach(h => h.classList.remove("qs-drop-before", "qs-drop-after")); });
          th.addEventListener("dragover", (e) => { if (from < 0) return; e.preventDefault();
            const after = e.offsetX > th.offsetWidth / 2; heads.forEach(h => h.classList.remove("qs-drop-before", "qs-drop-after")); th.classList.add(after ? "qs-drop-after" : "qs-drop-before"); });
          th.addEventListener("drop", (e) => { e.preventDefault(); if (from < 0) return;
            const order = names(), moved = order.splice(from, 1)[0]; let to = i + (e.offsetX > th.offsetWidth / 2 ? 1 : 0); if (from < to) to--;
            order.splice(to, 0, moved); from = -1;
            if (order.join("\u0001") !== names().join("\u0001")) studio.reorder(order); });
        });
      }
      for (const t of qs.limits || []) res.prepend(el("p", {class: "qs-limit", text: "🔒 " + t}));
      if (qs.profile) profile(res, qs, heads, studio);
    }
  }
  function colMenu(anchor, name, typ, studio, qs) {
    const old = $(".qs-menu.col"); if (old) { old.remove(); if (old.dataset.col === name) return; }
    const visual = studio.lens !== "sql";
    const m = el("div", {class: "qs-menu col", role: "menu", dataset: {col: name}});
    const item = (label, fn) => m.append(el("button", {type: "button", role: "menuitem", text: label, onclick: () => { m.remove(); fn(); }}));
    item("Sort ascending", () => studio.refine({sort: name, desc: false, sql: qs.sql}));
    item("Sort descending", () => studio.refine({sort: name, desc: true, sql: qs.sql}));
    item("Keep rows where it's empty", () => studio.refine({column: name, op: "is empty", type: typ, sql: qs.sql}));
    item("Keep rows where it isn't empty", () => studio.refine({column: name, op: "is not empty", type: typ, sql: qs.sql}));
    if (visual) {
      const cols = [...anchor.closest("tr").querySelectorAll("th")].map(h => h.dataset.col), i = cols.indexOf(name);
      const move = (d) => { const o = cols.slice(); o.splice(i, 1); o.splice(i + d, 0, name); studio.reorder(o); };
      if (i > 0) item("Move left", () => move(-1));
      if (i < cols.length - 1) item("Move right", () => move(1));
      item("Group by it (count rows)", () => studio.refine({group: name}));
      item("Remove this column", () => studio.refine({remove: name}));
    }
    document.body.append(m);
    const r = anchor.getBoundingClientRect();
    m.style.position = "fixed"; m.style.left = Math.min(r.left, innerWidth - 240) + "px"; m.style.top = (r.bottom + 4) + "px";
    m.querySelector("button").focus();
    const close = (e) => { if (!m.contains(e.target)) { m.remove(); document.removeEventListener("click", close, true); } };
    setTimeout(() => document.addEventListener("click", close, true));
    m.addEventListener("keydown", (e) => { if (e.key === "Escape") { m.remove(); anchor.focus(); } });
  }
  async function profile(res, qs, heads, studio, exact) {
    const note = el("small", {class: "muted qs-profnote", text: "Profiling the columns…"});
    $(".qs-resbar", res).append(note);
    const fd = new FormData(); fd.set("sql", qs.sql); fd.set("target", qs.target); if (exact) fd.set("exact", "1");
    let p;
    try { p = await call(`/w/${qs.pid}/sql-profile`, fd); }
    catch (e) { note.textContent = "No profile: " + e.message; return; }
    note.textContent = `${fmtN(p.rows)} row${p.rows === 1 ? "" : "s"} in all` + (p.sample ? `, profiled from a ${p.sample < 1 ? p.sample.toFixed(2) : Math.round(p.sample)}% sample ` : "");
    if (p.sample) note.append(el("button", {type: "button", class: "small secondary", text: "Profile all rows", onclick: () => { note.remove(); profile(res, qs, heads, studio, true); }}));
    const by = Object.fromEntries(p.columns.map(c => [c.name, c]));
    for (const th of heads) {
      const c = by[th.dataset.col], box = $(".qs-prof", th);
      if (!c || !box) continue;
      const total = c.valid + c.empty, pct = total ? c.valid / total : 1;
      const refine = (a) => studio && studio.refine({...a, column: c.name, type: c.type, sql: qs.sql});
      box.replaceChildren(
        el("div", {class: "qs-qual", title: `${Math.round(pct * 100)}% have a value, ${fmtN(c.empty)} empty`}, el("i", {style: `width:${pct * 100}%`})),
        el("div", {class: "qs-pstat", text: `${Math.round(pct * 100)}% valid` + (c.distinct !== null ? ` · ${fmtN(c.distinct)} distinct` : "")}));
      if (c.empty && studio) box.lastChild.append(" ", el("button", {type: "button", class: "qs-link-b", text: "empty", title: "Keep the rows where it's empty", onclick: () => refine({op: "is empty"})}));
      if (c.histogram) {
        const mx = Math.max(1, ...c.histogram.map(b => b[2]));
        box.append(el("div", {class: "qs-hist"}, ...c.histogram.map((b, k) => el("button", {type: "button", class: "qs-bucket", style: `height:${Math.max(3, b[2] / mx * 100)}%`,
          title: `${fmtN(b[2])} rows from ${fmtN(+b[0].toPrecision(6))} to ${fmtN(+b[1].toPrecision(6))}: click to keep only these`, "aria-label": `${b[2]} rows from ${b[0]} to ${b[1]}`,
          onclick: () => refine({op: "between", low: +b[0].toPrecision(12), high: +b[1].toPrecision(12), last: k === c.histogram.length - 1})}))),
          el("div", {class: "qs-pstat", text: `${fmtN(c.min)} – ${fmtN(c.max)}`}));
      } else if (c.top && c.top.length) {
        const mx = c.top[0][1] || 1;
        box.append(el("div", {class: "qs-tops"}, ...c.top.slice(0, 3).map(([v, n]) => el("button", {type: "button", class: "qs-top", title: `${fmtN(n)} rows: click to keep only ${v === null ? "empty" : v}`,
          onclick: () => refine(v === null ? {op: "is empty"} : {op: "=", value: v})}, el("i", {style: `width:${n / mx * 100}%`}), el("span", {text: v === null ? "(empty)" : v}), el("em", {text: fmtN(n)})))));
        if (c.kind === "time" && c.min) box.append(el("div", {class: "qs-pstat", text: `${String(c.min).slice(0, 10)} – ${String(c.max).slice(0, 10)}`}));
      }
    }
  }

  // ── the Ask view ─────────────────────────────────────────────────────────
  document.addEventListener("click", async (e) => {
    const b = e.target.closest("[data-qs-ask]");
    if (!b) return;
    const root = b.closest(".qstudio"), st = root && root._studio;
    if (!st) return;
    const box = $(".qs-ask", root), out = $(".qs-ask-out", box), q = $("textarea", box);
    if (b.dataset.qsAsk === "go") {
      if (!q.value.trim()) return;
      if (!st.spec.source || !st.spec.source.kind) { toast("Start from a table first (Visual).", "error"); return; }
      out.replaceChildren(el("small", {class: "muted", text: "Working out the changes…"}));
      b.disabled = true;
      try {
        const r = await call(`/w/${st.pid}/qs/ask`, st.body({ask: q.value}));
        st.proposal = r.spec;
        const sign = {add: "+", change: "~", remove: "−"};
        out.replaceChildren(el("div", {class: "qs-diff"}, ...r.changes.map(c => el("div", {class: "qs-diff-r " + c.do},
          el("b", {class: "qs-diff-m", text: sign[c.do] || "?"}),
          el("div", {}, el("div", {text: (c.do === "add" ? `After step ${c.after}: ` : `Step ${c.step}: `) + (c.caption || "")}), el("small", {class: "muted", text: c.why || ""}))))),
          el("p", {}, el("button", {type: "button", dataset: {qsAsk: "accept"}, text: r.changes.length > 1 ? `Accept all ${r.changes.length}` : "Accept"}), " ",
            el("button", {type: "button", class: "secondary", dataset: {qsAsk: "discard"}, text: "Discard"}),
            el("small", {class: "muted", text: " Checked against the columns; nothing changes until you accept."})));
      } catch (err) { out.replaceChildren(el("p", {class: "notice error", text: err.message})); }
      finally { b.disabled = false; }
    } else if (b.dataset.qsAsk === "accept" && st.proposal) {
      st.spec = st.proposal; st.proposal = null; out.replaceChildren(); q.value = "";
      st.showLens("visual"); st.changed(st.spec.steps.length); toast("Accepted: the steps are changed. Save to keep them.");
    } else if (b.dataset.qsAsk === "discard") { st.proposal = null; out.replaceChildren(); }
  });

  // the lakehouse's own list, while the query has no table yet: a click there starts from it
  document.addEventListener("click", (e) => {
    const a = e.target.closest && e.target.closest('#lh-tree a[hx-get*="/table?"]'), box = a && !e.ctrlKey && !e.metaKey && $("#pane .qs-visual:not([hidden]) .qs-start");
    if (!box) return;
    const p = new URL(a.getAttribute("hx-get"), location.origin).searchParams;
    e.preventDefault(); e.stopImmediatePropagation();
    box.closest(".qstudio")._studio.startFrom(`${p.get("schema")}.${p.get("table")}`);
  }, true);

  // ── start ────────────────────────────────────────────────────────────────
  function boot(scope) {
    const all = (sel) => (scope.matches && scope.matches(sel) ? [scope] : []).concat($$(sel, scope));   // (htmx hands over the swapped element itself)
    for (const root of all(".qstudio")) if (!root._studio) root._studio = new Studio(root);
    for (const ta of all("textarea[data-sql-editor]").filter(t => !t.closest(".qstudio"))) {     // other SQL boxes: the editor only
      const pid = ta.dataset.pid; if (!pid) continue;
      setupEditor(ta, {pid, target: () => ta.dataset.target || "eventhouse", run: () => { const f = ta.form || ta.closest("form"); if (f) f.requestSubmit(); }});
    }
  }
  // (deferred: htmx's first load event may have passed; boot what's there, then whatever htmx swaps in)
  if (document.readyState === "loading") document.addEventListener("DOMContentLoaded", () => boot(document)); else boot(document);
  if (window.htmx) window.htmx.onLoad((n) => { if (n && n.querySelectorAll) boot(n); });
  window.poldrixStudio = {enhance, boot};
})();

/* Promote (templates/_qstudio.html, main.qs_promote): the query as it is in the editor (its steps in Visual, else the
 * selection or the statement at the cursor) made into a view, lake view, table, dataflow, pipeline step, chart or code. */
(function () {
  "use strict";
  const WHAT = {view: "Made as you, SECURITY INVOKER: each reader sees what they may read.", mlv: "Stored and refreshed: set when under the lakehouse's Lake views.",
    table: "The rows as they are now; it doesn't change when the tables do.", dataflow: "Runs as the workspace identity, on its schedule or when you run it.",
    chart: "The query becomes a view; you pick the chart next.", pipeline: "A step that writes the table each time the pipeline runs.",
    notebook: "Code to paste into a notebook: the same steps in PySpark."};
  function show(form) {
    const k = form.kind.value;
    form.querySelectorAll("[data-for]").forEach(l => { l.hidden = !l.dataset.for.split(" ").includes(k); });
    form.querySelector(".qs-promote-what").textContent = WHAT[k] || "";
    form.querySelector("button[type=submit]").textContent = k === "notebook" ? "Show the code" : "Make it";
  }
  document.addEventListener("change", (e) => { const f = e.target.closest("[data-qs-promote]"); if (f && e.target.name === "kind") show(f); });
  document.addEventListener("toggle", (e) => { const f = e.target.querySelector && e.target.querySelector("[data-qs-promote]"); if (f && e.target.open) show(f); }, true);
  document.addEventListener("submit", async (e) => {
    const form = e.target.closest("[data-qs-promote]");
    if (!form) return;
    e.preventDefault();
    const root = form.closest(".qstudio"), st = root && root._studio;
    if (!st) return;
    const visual = st.lens !== "sql" && st.spec.source && st.spec.source.kind;
    const fd = new FormData(form), kind = fd.get("kind");
    fd.set("mode", visual ? "visual" : "sql"); fd.set("spec", JSON.stringify(st.spec)); fd.set("target", st.target());
    fd.set("sql", visual ? "" : (st.toRun("statement") || st.text()));
    if (kind === "dataflow") fd.set("name", fd.get("title") || "");
    const btn = form.querySelector("button[type=submit]"); btn.disabled = true;
    try {
      if (kind === "chart") {                       // the existing path: a view, then the report's chart picker
        let sql = fd.get("sql");
        if (visual) { const info = await (await fetch(`/w/${st.pid}/qs/check`, {method: "POST", credentials: "same-origin", headers: {"Content-Type": "application/json"}, body: JSON.stringify({spec: st.spec})})).json(); sql = info.query; }
        const f = document.createElement("form"); f.method = "post"; f.action = `/w/${st.pid}/sql-report`; f.hidden = true;
        for (const [k, v] of [["query", sql], ["target", st.target()], ["name", fd.get("name")], ["report", fd.get("report")]]) { const i = document.createElement("textarea"); i.name = k; i.value = v || ""; f.append(i); }
        document.body.append(f); f.submit(); return;
      }
      const r = await fetch(`/w/${st.pid}/qs/promote`, {method: "POST", credentials: "same-origin", headers: {"HX-Request": "true"}, body: fd});
      const trig = r.headers.get("HX-Trigger");
      if (trig) { const t = JSON.parse(trig).toast; if (t && t.kind === "error") throw new Error(t.text); }
      const d = await r.json();
      if (d.code !== undefined) {
        const pre = form.querySelector(".qs-promote-code"); pre.hidden = false; pre.textContent = d.code;
        navigator.clipboard.writeText(d.code).then(() => document.body.dispatchEvent(new CustomEvent("toast", {detail: {text: "The code is copied: paste it into a notebook.", kind: "ok"}})), () => {});
      } else {
        document.body.dispatchEvent(new CustomEvent("toast", {detail: {text: d.text, kind: "ok"}}));
        setTimeout(() => { location.href = d.url; }, 900);
      }
    } catch (err) { document.body.dispatchEvent(new CustomEvent("toast", {detail: {text: err.message, kind: "error"}})); }
    finally { btn.disabled = false; }
  });
})();
