/* The pipeline editor (pipeline_edit.html): the graph on top, below it a view made for the selected
 * box. Every step has the same frame (name, move, duplicate, remove; on the right how it connects,
 * its reliability and the values it can use) around a work area of its own kind. The steps stay
 * plain objects, saved as JSON; Studio (pipelines.py) validates them. */
(function () {
  const D = JSON.parse(document.getElementById("pe-data").textContent);
  const canvas = document.getElementById("pe-canvas"), pane = document.getElementById("pe-pane");
  const icons = document.getElementById("pe-icons").content;
  const ICON = {notebook: "notebook", sql: "query", script: "file", copy: "lakehouse", alert: "alert", mirror: "mirror",
                web: "connection",
                  lookup: "query",
                  set: "environment",
                  if: "pipeline",
                  foreach: "pipeline",
                  fail: "alert",
                  wait: "trigger",
                  refresh: "view",
                  email: "alert",
                  approval: "governance",
                  pipeline: "pipeline",
                  until: "trigger",
                  switch: "pipeline",
                  function: "function",
                  quality: "query",
                  delete: "alert",
                  eventhouse: "eventhouse",
                  dataflow: "dataflow",
                  semantic: "semantic",
                  ai: "function"};
  // (Copy and Mirror steps may also use connections other workspaces share with this one: c.shared_by; SQL steps only its own)
  const DB = D.connections.filter(c => ["postgres", "mysql", "mssql"].includes(c.kind)).map(c => c.name);
  const DB_OWN = D.connections.filter(c => !c.shared_by && ["postgres", "mysql", "mssql"].includes(c.kind)).map(c => c.name);
  const opts = (names) => names.map(n => { const c = D.connections.find(x => x.name === n) || {}; return c.shared_by ? [n, `${n} · shared by ${c.shared_by}`] : n; });
  const API = D.connections.filter(c => c.kind === "rest").map(c => c.name), SFTP = D.connections.filter(c => c.kind === "sftp").map(c => c.name);
  const connKind = (name) => (D.connections.find(c => c.name === name) || {}).kind || "";
  const sqlOnDb = new WeakSet();            // (a SQL step switched to a database before a connection was picked)
  const chosenSrc = new WeakMap();          // (a source picked before there's a connection of that kind: shown, not saved)
  const srcOf = (s) => !s.connection ? (chosenSrc.get(s) || "url") : connKind(s.connection) === "rest" ? "api" : connKind(s.connection) === "sftp" ? "sftp" : "db";
  const SRC_NAME = {db: "database", api: "REST API", sftp: "SFTP"};
  const SECRETS = D.connections.filter(c => c.kind === "secret");
  let name = D.name, schedules = (D.schedules || []).map(x => ({...x})), steps = D.steps.map(load), sel = steps.length ? 1 : 0;
  let innerSel = 0;                  // For each: the inner step shown (or "add")
  function load(s) {                 // a For each's inner steps are a list here, JSON text when saved
    const c = {...s};
    if (c.kind === "foreach" || c.kind === "until") { try { c.inner = JSON.parse(c.inner || "[]"); } catch (e) { c.inner = []; } }
    return c;
  }
  let moreOpen = false;              // "More settings", as they left it
  let addTo = null;                  // "+ Add step" from a step's branch: {step, on}
  const settings = {parameters: (D.settings.parameters || []).map(p => ({...p})), notify: {...(D.settings.notify || {})},
    parallel: D.settings.parallel || 2, triggers: (D.settings.triggers || []).map(t => ({...t})),
    overlap: D.settings.overlap || "skip", memory_gb: D.settings.memory_gb || null};

  const el = (tag, attrs = {}, ...kids) => {
    const e = document.createElement(tag);
    for (const [k, v] of Object.entries(attrs)) {
      if (v === undefined || v === null || v === false) continue;
      if (k === "class") e.className = v;
      else if (k.startsWith("on") && typeof v === "function") e.addEventListener(k.slice(2), v);
      else e.setAttribute(k, v === true ? "" : v);
    }
    for (const k of kids.flat(Infinity)) if (k !== null && k !== undefined && k !== false) e.append(k);
    return e;
  };
  const icon = (t) => { const i = icons.querySelector(`[data-t="${t}"]`); return i ? i.firstElementChild.cloneNode(true) : ""; };
  const label = (s) => D.labels[s.kind] || s.kind;
  const oneLine = (t, n) => (t || "").replace(/\s+/g, " ").trim().slice(0, n || 60);

  // ── the graph ────────────────────────────────────────────────────────────
  function summary(s) {
    const u = s.source_url || "";
    switch (s.kind) {
      case "notebook": return [(s.notebook || "pick a notebook").replace(/\.ipynb$/, ""), "notebook"];
      case "sql": return s.connection ? ["SQL on " + s.connection, oneLine(s.sql) || (s.target ? "EXEC " + s.target : "write a statement")] : ["SQL on " + (s.lakehouse || "?"), oneLine(s.sql) || "write a statement"];
      case "script": return [s.script || "pick a script", "Python script"];
      case "mirror": return ["Mirror " + (s.connection || "?"), `${u || "default schema"}${s.tables ? ` (${s.tables.split(",").length} tables)` : ""} → ${s.lakehouse || "?"}.${s.target || "?"}`];
      case "alert": return ["Alert on " + (s.lakehouse || "?"), "→ " + u.slice(0, 50)];
      case "foreach": return ["For each " + (oneLine(s.items, 40) || "item"), `${s.inner.length} step${s.inner.length === 1 ? "" : "s"} per item${s.at_once > 1 ? `, ${s.at_once} at a time` : ""}`];
      case "delete": return [(u.startsWith("Files/") ? "Delete " : "Empty ") + (u || "?"), "in " + (s.lakehouse || "?")];
      case "eventhouse": return ["SQL on the eventhouse", oneLine(s.sql) || "write a statement"];
      case "ai": return ["AI " + (s.mode || "?") + " " + (u || "?").slice(0, 40), "into " + (s.target || "?") + " in " + (s.lakehouse || "?")];
      case "quality": return ["Check " + (s.target || "all tables with checks"), "in " + (s.lakehouse || "?")];
      case "refresh": return ["Refresh " + (s.target || "lake views"), "in " + (s.lakehouse || "?")];
      case "dataflow": { const d = D.dataflows.find(x => String(x.id) === String(s.target)); return ["Dataflow " + (d ? d.name : "?"), "inside this run"]; }
      case "semantic": { const m = D.models.find(x => String(x.id) === String(s.target)); return ["Refresh " + (m ? m.name : "a semantic model"), m && m.published ? "views in " + m.published : "publish it once first"]; }
      case "function": return [(String(s.target || "").split(".")[1] || "?") + "()", "in " + (String(s.target || "").split(".")[0] || "?")];
      case "email": return ["Email " + (oneLine(s.to, 40) || "?"), oneLine(s.subject) || "write a subject"];
      case "approval": return ["Approval by " + (oneLine(s.to, 40) || "admins, members"), oneLine(s.subject) || `waits up to ${s.value || 24} h`];
      case "pipeline": { const o = D.others.find(o => String(o.id) === String(s.target)) || {}; return ["Run " + (o.name || "a pipeline"), o.other ? "a run of its own there" : "inside this run"]; }
      case "until": return ["Until " + (oneLine(s.condition, 40) || "…"), `${s.inner.length} step${s.inner.length === 1 ? "" : "s"}, up to ${s.tries || 10} times`];
      case "switch": return ["Switch on " + (oneLine(s.condition, 40) || "…"), casesOf(s).join(", ") || "add cases"];
      case "if": return ["If", oneLine(s.condition) || "set a condition"];
      case "fail": return ["Fail", oneLine(s.value)];
      case "wait": return [`Wait ${waitText(s.value) || "?"}`, ""];
      case "lookup": return ["Lookup on " + (s.lakehouse || "?"), oneLine(s.sql) || "write a query"];
      case "set": return ["Set " + (s.variable || "?"), oneLine(s.value)];
      case "web": return [`${s.method || "GET"} ${u.replace(/^https?:\/\/([^/?]+).*$/, "$1") || "set a URL"}`, u.replace(/^https?:\/\/[^/]+/, "").slice(0, 60) || "/"];
      case "copy": {
        if (s.connection && srcOf(s) === "api") return [`Copy from ${s.connection} ${(s.source_url || "").split("?")[0] || "/?"}`, `→ ${s.lakehouse || "?"}.${s.target || "?"}`];
        if (s.connection && srcOf(s) === "sftp") return [`Copy ${s.source_url || "?"} from ${s.connection}`, `→ ${(s.target || "").startsWith("Files/") ? s.target : (s.lakehouse || "?") + "." + (s.target || "?")}`];
        if (s.connection && s.target) return [s.target, "copied from " + s.connection];
        if (s.connection) return ["Copy from " + s.connection, `→ ${s.lakehouse || "?"}.${s.target || "?"}`];
        if (srcOf(s) !== "url") return [`Copy from ${{db: "a database", api: "an API", sftp: "SFTP"}[srcOf(s)]}`, "add a connection"];
        const parts = u.replace(/^https?:\/\/[^/]+/, "").split("/").filter(Boolean), t = s.target || "?";
        const nm = u.endsWith("/") ? parts.slice(-2).join("/") + "/" : (parts.pop() || "set a source");
        return ["Copy " + nm, `→ ${t.startsWith("Files/") ? t : (s.lakehouse || "?") + "." + t}`];
      }
    }
    return [s.kind, ""];
  }
  const stepName = (s, i) => s.name || `step${i}`;
  const isDefault = (s) => s.after === undefined || s.after === "";
  function depsOf(s, i) {
    if (isDefault(s)) return i > 1 ? [{step: stepName(steps[i - 2], i - 1), on: "success"}] : [];
    try { return JSON.parse(s.after); } catch (e) { return []; }
  }
  const dependents = (n) => steps.map((s, k) => [s, k + 1]).flatMap(([s, i]) =>
    depsOf(s, i).filter(d => d.step === n).map(d => ({i, name: stepName(s, i), on: d.on})));
  function layout() {           // columns: one right of the furthest step a step runs after
    const lvl = {}, idx = {};
    steps.forEach((s, k) => { idx[stepName(s, k + 1)] = k + 1; });
    steps.forEach((s, k) => { lvl[k + 1] = 1 + Math.max(0, ...depsOf(s, k + 1).map(d => lvl[idx[d.step]] || 0)); });
    const cols = [];
    Object.entries(lvl).forEach(([i, l]) => { (cols[l - 1] = cols[l - 1] || []).push(+i); });
    return cols.filter(Boolean);
  }
  function drawGraph() {
    const x = canvas.scrollLeft;
    canvas.replaceChildren();
    canvas.classList.add("pl-graph");
    const node = (attrs, ic, kind, t, d) => el("button", {type: "button", ...attrs},
      el("span", {class: "pl-ico"}, icon(ic)),
      el("span", {class: "pl-text"}, el("span", {class: "pl-kind", title: kind}, kind), el("span", {class: "pl-title", title: t}, t),
        el("span", {class: "pl-detail", title: d}, d)));
    canvas.append(el("div", {class: "pl-col"}, node({"data-step": "0", "aria-pressed": String(sel === 0), "aria-controls": "pe-pane", class: "pl-node trigger" + (sel === 0 ? " selected" : ""),
      onclick: () => pick(0)}, "trigger", "Trigger", ...triggerText())));
    for (const col of layout()) {
      canvas.append(el("div", {class: "pl-col"}, col.map(i => {
        const s = steps[i - 1], [t, d] = summary(s);
        return node({"data-step": i, "data-name": stepName(s, i), "data-after": JSON.stringify(depsOf(s, i)), "aria-pressed": String(sel === i), "aria-controls": "pe-pane",
          class: "pl-node" + (sel === i ? " selected" : ""), onclick: () => pick(i)}, ICON[s.kind] || "notebook", `${i} · ${label(s)}${s.name ? " · " + s.name : ""}`, t, d);
      })));
    }
    canvas.append(el("div", {class: "pl-col"},
      el("button", {type: "button", "data-step": "add", "aria-pressed": String(sel === "add"), "aria-controls": "pe-pane", class: "pl-node pl-add" + (sel === "add" ? " selected" : ""), onclick: () => { addTo = null; pick("add"); }},
        el("span", {class: "pl-text"}, el("span", {class: "pl-title"}, "+ Add step")))));
    canvas.scrollLeft = x;
    if (window.poldrixPipelineGraph) requestAnimationFrame(() => window.poldrixPipelineGraph(canvas));
  }
  // Everything is drawn anew: the focus stays where the person was (a box, a field of a new step, or the box of what's shown)
  let wantField = false;
  function render() {
    const a = document.activeElement, inPane = pane.contains(a), onBox = canvas.contains(a);
    // the same place in the pane: by position among what can take the focus (a change on Tab: focus is on the next one already)
    const FOCUSABLE = "input, select, textarea, button:not([disabled]), [tabindex]:not([tabindex='-1'])";
    const at = inPane ? [...pane.querySelectorAll(FOCUSABLE)].indexOf(a) : -1;
    drawGraph(); renderPane();
    if (at >= 0 && !wantField) { const b = [...pane.querySelectorAll(FOCUSABLE)][at]; if (b) { b.focus({preventScroll: true}); return; } }
    if (wantField) { wantField = false; const f = pane.querySelector(".pe-main input:not([type=hidden]), .pe-main textarea, .pe-main select, .pe-main button"); if (f) { f.focus(); return; } }
    if (onBox || (!inPane && (a === document.body || !a || !document.contains(a))) || (inPane && !pane.contains(document.activeElement))) {
      const b = canvas.querySelector(`.pl-node[data-step="${sel}"]`);
      if (b && (onBox || inPane || a === document.body || !document.contains(a))) b.focus({preventScroll: true});
    }
  }
  function pick(i) { if (i !== sel) innerSel = 0; sel = i; render(); }
  function triggerText() {
    const lines = [...schedules.map(x => ((window.poldrixSchedule && window.poldrixSchedule.words ? window.poldrixSchedule.words(x.cron) : x.cron) || "schedule") + (x.on === false ? " (off)" : "")), ...settings.triggers.map(t => t.kind === "pipeline"
      ? "after " + ((D.others.find(o => o.id === t.pipeline) || {}).name || "?") : t.kind === "stream" ? "events in " + (t.stream || "?") : "files in " + (t.lakehouse || "?"))];
    return [!lines.length ? "On demand" : lines.length > 1 ? lines.length + " triggers" : schedules.length ? "Schedule" : "Event", lines[0] || "Run now / API"];
  }
  function refreshBox() {       // the selected box's text, without rebuilding the pane (keeps focus)
    const box = canvas.querySelector(`.pl-node[data-step="${sel}"]`);
    if (!box) return;
    const [t, d] = sel === 0 ? triggerText() : summary(steps[sel - 1]);
    box.querySelector(".pl-title").textContent = t; box.querySelector(".pl-detail").textContent = d;
    const s = steps[sel - 1], chip = pane.querySelector(".pe-inner-chip.on small");
    if (s && s.inner && s.inner[innerSel] && chip) chip.textContent = summary(s.inner[innerSel])[0];
  }

  // ── changing the list: default names (step2) are positions, so a step others refer to keeps its
  // current name before anything moves; a rename follows into "runs after" and templates ────────
  const TEXT_KEYS = ["sql", "source_url", "subject", "body", "headers", "value", "parameters", "condition", "items"];
  const everyStep = () => steps.flatMap(s => [s, ...(s.inner || [])]);
  const taken = (n) => steps.some((x, k) => stepName(x, k + 1) === n) || everyStep().some(x => x.name === n);
  function fresh(base) { if (!taken(base)) return base; let n = 2; while (taken(`${base}_${n}`)) n++; return `${base}_${n}`; }
  const refRe = (n) => new RegExp(`(\\bsteps\\.)${n}(?![A-Za-z0-9_])`, "g");
  function pin() {
    steps.forEach((s, k) => {
      const n = stepName(s, k + 1);
      if (s.name) return;
      const used = steps.some((x, j) => (!isDefault(x) && depsOf(x, j + 1).some(d => d.step === n)) ||
        [x, ...(x.inner || [])].some(y => TEXT_KEYS.some(t => y[t] && refRe(n).test(y[t]))));
      if (used) s.name = n;
    });
  }
  function rename(s, i, to) {
    const old = stepName(s, i), now = to || `step${i}`;
    if (old === now) return;
    steps.forEach((x, k) => {
      if (!isDefault(x)) x.after = JSON.stringify(depsOf(x, k + 1).map(d => d.step === old ? {...d, step: now} : d));
    });
    followRename(old, now);
    s.name = to;
    render();                        // (fields on screen show what followRename changed; render keeps the place)
  }
  function followRename(old, now) {
    everyStep().forEach(x => TEXT_KEYS.forEach(t => { if (x[t]) x[t] = x[t].replace(refRe(old), `$1${now}`); }));
  }
  function remove(i) {
    pin();
    const gone = stepName(steps[i - 1], i);
    steps.splice(i - 1, 1);
    steps.forEach((x, k) => { if (!isDefault(x)) x.after = JSON.stringify(depsOf(x, k + 1).filter(d => d.step !== gone)); });
    pick(Math.min(i, steps.length));
  }
  function move(i, by) {
    pin();
    const j = i + by;
    [steps[i - 1], steps[j - 1]] = [steps[j - 1], steps[i - 1]];
    pick(j);
  }
  function duplicate(i) {
    pin();
    const copy = JSON.parse(JSON.stringify(steps[i - 1]));
    if (copy.name) copy.name = fresh(copy.name);
    steps.splice(i, 0, copy);
    (copy.inner || []).forEach(x => { const old = x.name; x.name = ""; x.name = fresh(old);
      copy.inner.forEach(y => TEXT_KEYS.forEach(t => { if (y[t]) y[t] = y[t].replace(refRe(old), `$1${x.name}`); })); });
    pick(i + 1);
  }
  function newStep(kind) {
    const s = {kind};
    if (kind === "copy") s.mode = "overwrite";
    if (kind === "lookup") s.mode = "first";
    if (kind === "web") s.method = "GET";
    if (kind === "wait") s.value = "60";
    if (kind === "ai") Object.assign(s, {mode: "summarize", source_url: "Files/", target: "dbo."});
    if (["sql", "copy", "lookup", "refresh", "quality", "delete", "ai"].includes(kind) && D.lakehouses.length) s.lakehouse = D.lakehouses[0];
    if (kind === "sql" && !D.lakehouses.length && DB_OWN.length) s.connection = DB_OWN[0];
    if (kind === "notebook") s.notebook = D.notebooks[0];
    if (kind === "script") s.script = D.scripts[0];
    if (kind === "until") Object.assign(s, {inner: [], tries: "10", value: "30", condition: ""});
    if (kind === "switch") Object.assign(s, {cases: "[]", condition: ""});
    if (kind === "function" && fnames().length) s.target = fnames()[0];
    if (kind === "pipeline" && runnable().length) s.target = String(runnable()[0].id);
    if (kind === "dataflow" && D.dataflows.length) s.target = String(D.dataflows[0].id);
    if (kind === "semantic" && D.models.length) s.target = String((D.models.find(x => x.published) || D.models[0]).id);
    if (kind === "foreach") {
      const l = steps.map((x, k) => [x, stepName(x, k + 1)]).filter(([x]) => x.kind === "lookup" && x.mode === "all").pop();
      Object.assign(s, {inner: [], on_error: "stop", items: l ? `steps.${l[1]}.rows` : ""});
    }
    return s;
  }
  function addStep(kind) {
    pin();
    const s = newStep(kind);
    if (s.inner) innerSel = "add";
    if (addTo) s.after = JSON.stringify([addTo]);
    steps.push(s);
    addTo = null;
    sel = steps.length; wantField = true; render();
    pane.scrollIntoView({block: "nearest"});
  }

  // ── building blocks ──────────────────────────────────────────────────────
  let lastField = null;              // where "insert a value" goes: the templated field used last
  pane.addEventListener("focusin", (e) => { if (e.target.dataset && e.target.dataset.tpl) lastField = e.target; });
  function fit(t) { t.style.height = "auto"; t.style.height = Math.min(Math.max(t.scrollHeight + 2, +t.dataset.min || 0), 620) + "px"; }
  function text(key, s, o = {}) {    // a text field of the step (o: area, min, mono, tpl, placeholder, get, set)
    const e = el(o.area ? "textarea" : "input", {placeholder: o.placeholder, class: o.mono || o.area ? "code" : undefined,
      "data-tpl": o.tpl, "data-min": o.min, spellcheck: "false", "aria-label": o.label, ...(o.attrs || {})});
    e.value = (o.get ? o.get() : s[key]) || "";
    e.addEventListener("input", () => { o.set ? o.set(e.value) : (s[key] = e.value); if (o.area) fit(e); refreshBox(); });
    if (o.area) {
      e.addEventListener("keydown", (ev) => {          // Tab indents (Escape first leaves the field)
        if (ev.key === "Escape") e.dataset.esc = "1";
        else if (ev.key === "Tab" && !ev.shiftKey && !e.dataset.esc) {
          ev.preventDefault(); e.setRangeText("  ", e.selectionStart, e.selectionEnd, "end"); e.dispatchEvent(new Event("input"));
        } else if (ev.key !== "Tab") delete e.dataset.esc;
      });
      requestAnimationFrame(() => fit(e));
    }
    return e;
  }
  // a field of people's e-mail addresses (comma-separated), picked from the workspace's members by name (people-pick.js: only
  // they can be mailed)
  let pickN = 0;
  function people(input) {
    const id = `pe-people-${++pickN}`;
    Object.assign(input, {autocomplete: "off"});
    for (const [k, v] of Object.entries({role: "combobox", "aria-autocomplete": "list", "aria-expanded": "false", "aria-controls": `${id}-list`,
      "data-people-pick": `/people/suggest?ws=${encodeURIComponent(D.base.split("/")[2])}`, "data-people-multi": "",
      "data-people-only": "Only members of this workspace can be mailed.", spellcheck: "false"})) input.setAttribute(k, v);
    input.placeholder = (input.placeholder || "").replace(/^name@example\.com, …/, "Type names");
    return el("div", {class: "people-pick"}, input, el("div", {id: `${id}-list`, class: "people-pick-list", role: "listbox", "aria-label": "People", hidden: true}));
  }
  function choose(value, options, on, attrs = {}) {
    const e = el("select", {...attrs, onchange: (ev) => on(ev.target.value)});
    for (const o of options) { const [v, l] = Array.isArray(o) ? o : [o, o]; e.append(el("option", {value: v, selected: v === value}, l)); }
    if (value && !options.some(o => (Array.isArray(o) ? o[0] : o) === value)) e.prepend(el("option", {value, selected: true}, `${value} (missing)`));
    return e;
  }
  const pickKey = (s, key, options, attrs) => choose(s[key], options, (v) => { s[key] = v; refreshBox(); }, attrs);
  function segmented(value, options, on, aria) {      // a radio group: one Tab stop, arrow keys move (and choose)
    const cur = Math.max(0, options.findIndex(([v]) => v === value));
    const g = el("div", {class: "pe-seg", role: "radiogroup", "aria-label": aria}, options.map(([v, l], i) =>
      el("button", {type: "button", role: "radio", "aria-checked": String(v === value), tabindex: i === cur ? "0" : "-1", class: v === value ? "on" : "", onclick: () => on(v)}, l)));
    g.addEventListener("keydown", (ev) => {
      const step = {ArrowRight: 1, ArrowDown: 1, ArrowLeft: -1, ArrowUp: -1}[ev.key];
      if (!step) return;
      ev.preventDefault();
      const i = (cur + step + options.length) % options.length;
      on(options[i][0]);
      requestAnimationFrame(() => document.querySelector(`.pe-seg[aria-label="${CSS.escape(aria || "")}"] [tabindex="0"]`)?.focus());
    });
    return g;
  }
  const field = (l, input, hint) => el("label", {class: "pe-f"}, el("span", {}, l, hint ? el("small", {}, hint) : null), input);
  const card = (title, ...kids) => el("section", {class: "pe-card"}, title ? el("h2", {}, title) : null, kids);
  const note = (t) => el("p", {class: "pe-note"}, t);
  const envField = (s) => (D.environments.length || s.environment) && field("Python environment",
    choose(s.environment || "", [["", s.kind === "notebook" ? "The notebook's own choice" : "The workspace's"], ...D.environments.map(n => [n, n])],
      (v) => { if (v) s.environment = v; else delete s.environment; render(); }));
  const open = (href, t) => el("a", {href, target: "_blank", rel: "noopener", class: "pe-open"}, t + " ↗");
  const lhHref = (lh) => `${D.base}/lh/${encodeURIComponent(lh)}`;
  const btn = (t, on, cls) => el("button", {type: "button", class: "small " + (cls || "secondary"), onclick: on}, t);

  // name / value rows. rows: [[key, value], …]; every change hands the full list back
  function pairs(rows, o) {
    const box = el("div", {class: "pe-pairs"});
    const emit = () => o.change(rows);
    function draw(focusLast) {
      box.replaceChildren(...rows.map((r, i) => {
        const k = el("input", {placeholder: o.keyHint, "aria-label": o.keyLabel || "Name", list: o.list, spellcheck: "false"}); k.value = r[0];
        k.addEventListener("input", () => { r[0] = k.value.trim(); emit(); });
        const v = el("input", {placeholder: o.valueHint, "aria-label": o.valueLabel || "Value", "data-tpl": o.tpl, spellcheck: "false"}); v.value = r[1];
        v.addEventListener("input", () => { r[1] = v.value; emit(); });
        return el("div", {class: "pe-pair"}, k, v,
          el("button", {type: "button", class: "pe-x", "aria-label": `Remove ${r[0] || "row"}`, onclick: () => { rows.splice(i, 1); emit(); draw(); }}, "✕"));
      }), btn(o.add || "+ Add", () => { rows.push(["", ""]); draw(true); }));
      if (focusLast) { const p = box.querySelectorAll(".pe-pair"); p[p.length - 1]?.querySelector("input").focus(); }
    }
    draw();
    return box;
  }

  // ── the side column: connections between steps, reliability, values ──────
  const casesOf = (s) => { try { const l = JSON.parse(s.cases || "[]"); return Array.isArray(l) ? l.map(String) : []; } catch (e) { return String(s.cases || "").split(",").map(x => x.trim()).filter(Boolean); } };
  const onWord = (on) => ON[on] || (String(on).startsWith("case:") ? "is " + on.slice(5) : on === "default" ? "is anything else" : on);
  const onClass = (on) => "on-" + String(on).split(":")[0];
  const branches = (x) => x && x.kind === "if" ? ["true", "false"] : x && x.kind === "switch" ? casesOf(x).map(c => "case:" + c).concat("default") : [];
  const ON = {success: "succeeds", failure: "fails", completion: "finishes", true: "is true", false: "is false"};
  function flowCard(s, i) {
    const set = (list) => { pin(); s.after = JSON.stringify(list); render(); };
    const earlier = steps.slice(0, i - 1).map((x, k) => [stepName(x, k + 1), x.kind, x]);
    const c = card("Runs after");
    const list = depsOf(s, i);
    if (!list.length) c.append(note("Starts with the run."));
    list.forEach((d, k) => {
      const ons = ["success", "failure", "completion"].concat(branches((earlier.find(([n]) => n === d.step) || [])[2]));
      c.append(el("div", {class: "pe-dep " + onClass(d.on)},
        choose(d.step, earlier.map(([n]) => n), (v) => { list[k] = {step: v, on: ["success", "failure", "completion"].includes(d.on) ? d.on : "success"}; set(list); }, {"aria-label": "Step"}),
        choose(d.on, ons.map(v => [v, onWord(v)]), (v) => { list[k] = {...d, on: v}; set(list); }, {"aria-label": "Condition"}),
        el("button", {type: "button", class: "pe-x", "aria-label": `Don't run after ${d.step}`, onclick: () => { list.splice(k, 1); set(list); }}, "✕")));
    });
    const left = earlier.filter(([n]) => !list.some(d => d.step === n));
    const row = el("div", {class: "pe-row-btns"});
    if (left.length) row.append(btn("+ Another step", () => {
      const [n, , x] = left[left.length - 1]; list.push({step: n, on: branches(x)[0] || "success"}); set(list); }));
    if (!isDefault(s) && i > 1) row.append(btn("After the previous step", () => { delete s.after; render(); }));
    if (row.children.length) c.append(row);
    if (list.length > 1) c.append(note("All must hold, or this step is skipped."));
    return c;
  }
  function nextCard(s, i) {
    const n = stepName(s, i), next = dependents(n);
    const c = card("Then");
    if (next.length) c.append(el("div", {class: "pe-links"}, next.map(d => el("button", {type: "button", class: "pe-link " + onClass(d.on), onclick: () => pick(d.i)},
      el("b", {}, d.name), el("small", {}, d.on === "success" ? "" : ` when it ${onWord(d.on)}`)))));
    else c.append(note("Nothing runs after this step."));
    const row = el("div", {class: "pe-row-btns"});
    (["if", "switch"].includes(s.kind) ? [] : [["success", "+ On success"], ["failure", "+ On failure"]]).forEach(([on, l]) =>
      row.append(btn(l, () => { pin(); addTo = {step: n, on}; s.name = s.name || n; pick("add"); })));
    if (row.children.length) c.append(row);
    if (next.some(d => d.on === "failure" || d.on === "completion")) c.append(note("Its failure is handled, so it doesn't fail the run."));
    return c;
  }
  function reliabilityCard(s) {
    const num = (key, l, unit, min, max, ph) => {
      const e = el("input", {type: "number", min, max, placeholder: ph, "aria-label": l}); e.value = s[key] ?? "";
      e.addEventListener("input", () => { s[key] = e.value; });
      return el("label", {class: "pe-num"}, el("span", {}, l), el("span", {class: "pe-unit"}, e, el("small", {}, unit)));
    };
    // statements are retried by themselves after a passing engine error when that's safe (poldrix_pipelines/transient.py);
    // an INSERT / UPDATE / MERGE only when the step says running it twice does no harm
    const again = ["sql", "eventhouse", "lookup"].includes(s.kind) ? (() => {
      const e = el("input", {type: "checkbox"}); e.checked = s.idempotent === true || String(s.idempotent || "").toLowerCase() === "true";
      e.addEventListener("change", () => { if (e.checked) s.idempotent = "true"; else delete s.idempotent; });
      return el("div", {}, el("label", {class: "check"}, e, " Safe to run again"),
        note(
          "A statement that fails on a passing engine error (a dropped connection, a reader closed, a busy queue) is tried twice more by itself: reads, refreshes and deletes always; inserts, updates and merges only when this is on, so only tick it when running a statement twice leaves the same result."
        ));
    })() : null;
    return card("If it fails or hangs", el("div", {class: "pe-nums"}, num("retries", "Retries", "times", 0, 5, "0"),
      num("retry_wait", "Wait between", "s", 0, 3600, "30"), num("timeout", "Time limit", "min", 0, 1440, "none")), again);
  }
  const OUT = {
    lookup: ["value", "count", "row", "rows"],
    web: ["status", "json", "body"],
    sql: ["rows", "value", "row", "count", "changed"],
    notebook: ["exit_value"],
    set: ["value"],
    if: ["result"],
    foreach: ["count", "results"],
    copy: ["rows"],
    email: ["sent"],
    approval: ["approved", "by", "comment"],
    quality: ["failing", "warnings", "tables", "quarantined"],
    delete: ["deleted"],
    ai: ["files", "rows", "errors", "left"],
    eventhouse: ["value", "count", "row", "rows"],
    pipeline: ["vars"],
    until: ["tries"],
    switch: ["result", "value"],
    function: ["result"],
    dataflow: ["ran"],
    semantic: ["views", "dropped"]
  };
  const BUILTIN = {run_date: "the run's date, 2026-11-23", run_time: "the run's time", run_datetime: "date and time", pipeline: "this pipeline's name", workspace: "this workspace's name",
                   trigger: "manual, schedule, pipeline, file or stream",
                     trigger_events: "the events that started the run (a list, for a For each)",
                     trigger_event: "the first of them",
                     trigger_files: "the files that started the run (a list, for a For each)",
                     trigger_file: "the first of them",
                     run_id: "the run's id"};
  function insert(expr) {
    let f = lastField && pane.contains(lastField) ? lastField : pane.querySelector("[data-tpl]");
    if (!f) return;
    const put = f.dataset.tpl === "expr" ? expr : `{{ ${expr} }}`;
    f.focus();
    f.setRangeText(put, f.selectionStart ?? f.value.length, f.selectionEnd ?? f.value.length, "end");
    f.dispatchEvent(new Event("input", {bubbles: true}));
  }
  function valuesCard(s, i, each) {          // each: {outer, k}: an inner step of a For each
    const c = card("Insert a value");
    c.classList.add("pe-insert");
    const group = (title, items) => items.length ? c.append(el("div", {class: "pe-vals"}, el("small", {title}, title), el("span", {},
      items.map(([expr, tip, shown]) => el("button", {type: "button", class: "pe-val", title: tip, onmousedown: (e) => e.preventDefault(),
        onclick: () => insert(expr)}, shown || expr))))) : null;
    group("Parameters", settings.parameters.filter(p => p.name).map(p => [p.name, `default: ${p.default || "(empty)"}`]));
    if (each) {
      const m = /steps\.(\w+)\.rows/.exec(each.outer.items || "");
      if (each.outer.kind === "until") group("Each try", [["index", "its number, from 1"]]);
      else group("Each item", [["item", "the item itself"], ["index", "its number, from 1"]].concat(m ? [["item.column", "a column of the row: replace “column” with its name", "item.<column>"]] : []));
      each.outer.inner.slice(0, each.k).forEach(x => group(`${x.name} (${label(x)})`, (OUT[x.kind] || []).map(o => [`steps.${x.name}.${o}`, `steps.${x.name}.${o}`, o])));
    }
    steps.slice(0, i - 1).forEach((x, k) => {
      const n = stepName(x, k + 1);
      group(`${n} (${label(x)})`, (OUT[x.kind] || []).map(o => [`steps.${n}.${o}`, `steps.${n}.${o}`, o]).concat(
        depsOf(s, i).some(d => d.step === n && d.on === "failure") ? [[`steps.${n}.error`, "its error message", "error"]] : []));
    });
    group(
      "Variables",
      [
        ...new Set(
          steps.slice(0, i - 1).flatMap(x => [x, ...(x.inner || [])]).concat(each ? each.outer.inner.slice(0, each.k) : []).filter(
            x => x.kind === "set" && x.variable
          ).map(x => x.variable)
        )
      ].map(v => [`vars.${v}`, `vars.${v}`, v])
    );
    group("This run", Object.entries(BUILTIN).map(([k, t]) => [k, t]));
    if (s.kind === "web") group("Secrets", SECRETS.map(x => [`secret('${x.name}')`, `sent only to ${x.host}`, x.name]));
    c.append(note(["if", "foreach", "switch"].includes(s.kind) ? "Click to add it to the expression." : "Click to add it where you're typing. In SQL, add | sql to quote it: {{ region | sql }}."));
    return c;
  }

  // ── the work area of each kind ───────────────────────────────────────────
  const lakehousePick = (s) => field("Lakehouse", el("span", {class: "pe-with"}, pickKey(s, "lakehouse", D.lakehouses), s.lakehouse ? open(lhHref(s.lakehouse), "Open") : null));
  const gives = (n, outs) => el("div", {class: "pe-gives"}, el("small", {}, "Later steps can use"), outs.map(([o, t]) =>
    el("span", {}, el("code", {}, `steps.${n}.${o}`), el("small", {}, t))));
  const parseObj = (t) => { try { const o = JSON.parse(t || "{}"); return o && typeof o === "object" && !Array.isArray(o) ? o : null; } catch (e) { return null; } };
  // quotes inside {{ }} must be single: the headers are JSON text and templates are filled in there
  const jsonSafe = (v) => v.replace(/\{\{.*?\}\}/g, m => m.replace(/"/g, "'"));
  const WAITS = [["30", "30 s"], ["60", "1 min"], ["300", "5 min"], ["900", "15 min"], ["3600", "1 h"]];
  function waitText(v) {
    const n = +v; if (!n) return v;
    return n % 3600 === 0 ? `${n / 3600} h` : n % 60 === 0 ? `${n / 60} min` : `${n} s`;
  }
  function innerSteps(s, i, heading) {      // For each / Until: the row of inner steps and the selected one's editor
      const inner = s.inner;
      if (innerSel !== "add" && !inner[innerSel]) innerSel = inner.length ? 0 : "add";
      const go = (k) => { innerSel = k; render(); };
      const swap = (k, by) => { [inner[k], inner[k + by]] = [inner[k + by], inner[k]]; go(k + by); };
      const chips = el("div", {class: "pe-inner-list", role: "group", "aria-label": "Steps for each item"}, inner.flatMap((x, k) => [
        k ? el("span", {class: "pe-inner-arrow", "aria-hidden": "true"}, "→") : null,
        el("button", {type: "button", "aria-pressed": String(innerSel === k), class: "pe-inner-chip" + (innerSel === k ? " on" : ""), onclick: () => go(k)},
          icon(ICON[x.kind]), el("span", {}, el("b", {}, x.name), el("small", {}, summary(x)[0])))]),
        inner.length ? el("span", {class: "pe-inner-arrow", "aria-hidden": "true"}, "→") : null,
        el("button", {type: "button", class: "pe-inner-chip add" + (innerSel === "add" ? " on" : ""), onclick: () => go("add")}, "+ Add step"));
      let body;
      if (innerSel === "add") {
        const none = missing();
        body = el("div", {class: "pe-inner-add"}, INNER.map(([k, l, help]) => el("button", {type: "button", class: "pe-add", disabled: !!none[k],
          onclick: () => { const x = newStep(k); x.name = fresh(`each_${k}`); inner.push(x); go(inner.length - 1); }}, icon(ICON[k]), el("span", {}, el("b", {}, l), el("small", {}, none[k] ? `No ${none[k]} in this workspace yet` : help)))));
      } else {
        const k = innerSel, x = inner[k];
        const nm = el("input", {class: "pe-name code", "aria-label": "Inner step name", spellcheck: "false"}); nm.value = x.name;
        nm.addEventListener("change", () => { const to = nm.value.trim(); if (to && to !== x.name) { followRename(x.name, to); x.name = to; } render(); });
        body = el("div", {class: "pe-inner-body"},
          el("div", {class: "pe-inner-head"}, icon(ICON[x.kind]), el("b", {}, label(x)), nm, el("span", {class: "pe-head-act"},
            el("button", {type: "button", class: "small secondary", disabled: !k, "aria-label": "Move inner step earlier", onclick: () => swap(k, -1)}, "←"),
            el("button", {type: "button", class: "small secondary", disabled: k === inner.length - 1, "aria-label": "Move inner step later", onclick: () => swap(k, 1)}, "→"),
            btn("Remove", () => { inner.splice(k, 1); go(Math.max(0, k - 1)); }, "danger"))),
          VIEW[x.kind](x, 0), ["set", "wait", "fail"].includes(x.kind) ? null : reliabilityCard(x), x.kind === "script" ? null : valuesCard(x, i, {outer: s, k}));
      }
      return el("section", {class: "pe-inner"}, el("h2", {}, heading), chips, body);
  }
  const VIEW = {
    sql: (s, i) => {
      const onDb = !!s.connection || sqlOnDb.has(s);
      const where = el("div", {class: "pe-f"}, el("span", {}, "Runs on"), segmented(onDb ? "db" : "lh", [["lh", "A lakehouse"], ["db", "A database connection"]], (v) => {
        if (v === "db") { sqlOnDb.add(s); s.lakehouse = ""; s.connection = DB_OWN[0] || ""; }
        else { sqlOnDb.delete(s); s.connection = ""; s.target = ""; s.parameters = ""; s.mode = ""; s.lakehouse = s.lakehouse || D.lakehouses[0] || ""; }
        render(); }, "Runs on"));
      if (!onDb) return [el("div", {class: "pe-bar"}, where, lakehousePick(s), note("Trino SQL. Several statements: separate them with ;")),
        text("sql", s, {area: true, min: 240, tpl: "text", label: "SQL", placeholder: "CREATE OR REPLACE TABLE dbo.daily AS\nSELECT …"})];
      const prm = Object.entries(parseObj(s.parameters) || {}).map(([k, v]) => [k, typeof v === "string" ? v : JSON.stringify(v)]);
      const kind = connKind(s.connection);
      return [el("div", {class: "pe-bar"}, where, field("Connection", el("span", {class: "pe-with"}, choose(s.connection, DB_OWN, (v) => { s.connection = v; render(); }), open(`${D.base}/connections`, "Manage"))),
          field("Statements", choose(s.mode || "", [["", "split at ;"], ["batch", "one batch, as written"]], (v) => { s.mode = v; }), "one batch: T-SQL, a DO block")),
        DB_OWN.length ? null : el("p", {class: "notice error"}, "Add a Postgres, MySQL/MariaDB or SQL Server connection to this workspace first."),
        el(
          "p",
          {class: "notice"},
          "This changes data in the outside database, with the connection's login, in one transaction: committed when everything succeeds, rolled back when a statement fails. Put values in with {{ x | sql }} (a quoted literal)."
        ),
        text(
          "sql",
          s,
          {
            area: true,
            min: 180,
            tpl: "text",
            label: "SQL",
            placeholder: kind === "mssql" ? "UPDATE Sales.Customers SET IsOnCreditHold = 1\nWHERE CustomerID = {{ item.customerid }}" : "UPDATE customers SET on_hold = true WHERE id = {{ item.id }}"
          }
        ),
        card("Then call a stored procedure (optional)",
          field(
            "Procedure",
            text(
              "target",
              s,
              {
                mono: true,
                label: "Procedure",
                placeholder: kind === "mssql" ? "Integration.RecalculateReorderLevels" : "schema.procedure",
                set: (v) => { s.target = v.trim(); }
              }
            ),
            "schema.name; runs after the statements"
          ),
          s.target ? pairs(prm, {keyHint: kind === "mysql" ? "1st, 2nd… (in order)" : "name", valueHint: "value, {{ … }} allowed", add: "+ Add parameter", tpl: "text",
            change: (r) => { const o = Object.fromEntries(r.filter(x => x[0]).map(([k, v]) => [k, v])); s.parameters = Object.keys(o).length ? JSON.stringify(o) : ""; }}) : null,
          s.target ? note(kind === "mysql" ? "MySQL takes them in this order (the names are for you). Values are sent as parameters: no quoting needed." : "Passed by name, as parameters: no quoting needed.") : null),
        gives(stepName(s, i), [["rows", "rows of the last query (to 1,000)"], ["value", "first value of the first row"], ["row.<column>", "any column"], ["count", "how many rows"], ["changed", "rows changed"]])];
    },
    lookup: (s, i) => [el("div", {class: "pe-bar"}, lakehousePick(s), el("div", {class: "pe-f"}, el("span", {}, "Returns"),
        segmented(s.mode || "first", [["first", "First row"], ["all", "All rows (to 1,000)"]], (v) => { s.mode = v; renderPane(); }, "Returns"))),
      text("sql", s, {area: true, min: 180, tpl: "text", label: "Query", placeholder: "SELECT max(order_date) AS last_date FROM dbo.orders"}),
      gives(stepName(s, i), s.mode === "all" ? [["rows", "list of rows"], ["count", "how many"], ["value", "first value of the first row"]]
                                             : [["value", "the first column"], ["row.<column>", "any column"], ["count", "0 or 1"]])],
    web: (s, i) => {
      const obj = parseObj(s.headers);
      const raw = obj === null;
      const rows = raw ? [] : Object.entries(obj).map(([k, v]) => [k, String(v)]);
      const hosts = SECRETS.map(x => `${x.name} → ${x.host}`).join(", ");
      return [el("div", {class: "pe-request"},
          choose(s.method || "GET", ["GET", "POST", "PUT", "PATCH", "DELETE"], (v) => { s.method = v; render(); }, {"aria-label": "Method", class: "pe-method m-" + (s.method || "GET")}),
          text("source_url", s, {mono: true, tpl: "text", label: "URL", placeholder: "https://api.example.com/refresh?date={{ run_date }}"})),
        el("div", {class: "pe-cols"},
          card("Headers", raw ? [text("headers", s, {area: true, min: 120, tpl: "text", label: "Headers (JSON)"}), note("This isn't a plain JSON object, so it's shown as text.")]
            : pairs(rows, {keyHint: "Authorization", valueHint: "Bearer {{ secret('…') }}", add: "+ Add header", tpl: "text", list: "pe-headers",
                change: (r) => { const o = Object.fromEntries(r.filter(x => x[0]).map(([k, v]) => [k, jsonSafe(v)])); s.headers = Object.keys(o).length ? JSON.stringify(o) : ""; }}),
            el("datalist", {id: "pe-headers"}, ["Authorization", "Content-Type", "Accept", "X-Api-Key", "User-Agent"].map(h => el("option", {value: h}))),
            note(SECRETS.length ? `Secrets in this workspace: ${hosts}.` : "Keep API keys in a secret connection rather than here."),
            SECRETS.length ? null : open(`${D.base}/connections`, "Add a secret")),
          ["GET", "DELETE"].includes(s.method || "GET") && !s.body
            ? card("Body", note(`A ${s.method || "GET"} request usually has none.`), btn("Add a body", () => { s.body = "{}"; renderPane(); }))
            : card("Body", text("body", s, {area: true, min: 150, tpl: "text", label: "Body", placeholder: '{"date": "{{ run_date }}"}'}))),
        gives(stepName(s, i), [["status", "HTTP status"], ["json.<field>", "from a JSON answer"], ["body", "the answer as text"]])];
    },
    mirror: (s) => {
      if (s.mode === "open") return [note(`Open mirroring: the tables whose change files arrive in ${s.source_url || "its landing zone"} go into ${s.lakehouse || "?"}.${s.target || "?"}.`)];
      const stream = s.mode === "stream", fromDb = !s.connection || DB.includes(s.connection);
      const tables = el("input", {class: "code", spellcheck: "false", placeholder: "every table of the schema", "aria-label": "Tables"});
      tables.value = (s.tables || "").split(",").filter(Boolean).join(", ");
      tables.addEventListener("input", () => { const v = tables.value.split(",").map(x => x.trim()).filter(Boolean).join(","); if (v) s.tables = v; else delete s.tables; refreshBox(); });
      const schema = (key, label, ph) => text(key, s, {mono: true, label, placeholder: ph, set: (v) => { s[key] = v.trim(); }});
      return [el("div", {class: "pe-bar"},
          field("Connection", el("span", {class: "pe-with"}, choose(s.connection, opts(stream && !fromDb ? [s.connection] : DB), (v) => { s.connection = v; render(); }), open(`${D.base}/connections`, "Manage"))),
          field(stream && !fromDb ? "From" : "Source schema", schema("source_url", "Source schema", "public"), stream && !fromDb ? "" : "public (Postgres), dbo (SQL Server), the database (MySQL) when empty")),
        fromDb ? field("Tables", tables, "names in the source schema, separated by commas; empty: every table") : null,
        stream ? note(`Its changes go to the eventstream ${s.target || "?"} as events.`)
          : el("div", {class: "pe-bar"}, lakehousePick(s), field("Into schema", schema("target", "Into schema", "mirror")),
              el("div", {class: "pe-f"}, el("span", {}, "Each time"),
                segmented(s.mode || "overwrite", [["overwrite", "Copy every table again"], ["cdc", "Only what changed"]], (v) => { s.mode = v; renderPane(); }, "Mode")))];
    },
    copy: (s, i) => {
      // (an API: the request and how its records come; options are kept as JSON in s.parameters)
      const apiSource = (s) => {
        const o = parseObj(s.parameters) || {};
        const save = () => { Object.keys(o).forEach(k => { if (o[k] === "" || o[k] === undefined) delete o[k]; }); s.parameters = Object.keys(o).length ? JSON.stringify(o) : ""; };
        const inp = (key, ph, label, num) => { const e = el("input", {placeholder: ph, "aria-label": label, class: "code", spellcheck: "false", ...(num ? {type: "number", min: "1", step: "1"} : {})});
          e.value = o[key] ?? ""; e.addEventListener("input", () => { const v = e.value.trim(); o[key] = num ? (v === "" || !(parseInt(v, 10) >= 1) ? undefined : parseInt(v, 10)) : v; save(); }); return e; };
        const paging = o.paging || "none", post = (s.method || "GET") === "POST";
        const c = D.connections.find(x => x.name === s.connection) || {};
        const base = `${c.plain ? "http" : "https"}://${c.host || "…"}${c.port && ![80, 443].includes(+c.port) ? ":" + c.port : ""}${c.database || ""}`;
        const calls = el("small", {}, `Calls ${base}${s.source_url || "/"}`);
        const path = text("source_url", s, {tpl: "text", label: "Path", placeholder: "/orders?status=open"});
        path.addEventListener("input", () => { calls.textContent = `Calls ${base}${s.source_url || "/"}`; });
        // (the body: raw text, {{ }} allowed as in a Web step; checked as typed, kept while GET hides it)
        const bodyErr = el("small", {class: "pe-err", role: "alert"});
        const body = text("body", s, {area: true, min: 70, tpl: "text", label: "Body (JSON)", placeholder: '{"since": "{{ run_date }}"}'});
        const checkBody = () => { const t = (s.body || "").replace(/\{\{[^}]*\}\}/g, "0").trim();
          let msg = ""; if (t) try { JSON.parse(t); } catch (e) { msg = "Not valid JSON: " + e.message; }
          bodyErr.textContent = msg; body.setAttribute("aria-invalid", msg ? "true" : "false"); };
        body.addEventListener("input", checkBody); checkBody();
        return [field("Connection", el("span", {class: "pe-with"}, choose(s.connection, opts(API), (v) => { s.connection = v; render(); }), open(`${D.base}/connections`, "Manage"))),
          el("label", {class: "pe-f"}, el("span", {}, "Request", calls),
            el("div", {class: "pe-request"}, choose(s.method || "GET", ["GET", "POST"], (v) => { s.method = v; renderPane(); }, {"aria-label": "Method"}), path)),
          post ? el("label", {class: "pe-f"}, el("span", {}, "Body (JSON)"), body, bodyErr) : null,
          el("h3", {class: "pe-sub"}, "Answer"),
          field("Records at", inp("records", "data.items", "Records at"), "dotted path to the list of records; leave empty when the answer is the list"),
          field("Paging", choose(paging, [["none", "One request (no paging)"], ["page", "Page numbers (?page=2)"], ["offset", "Offset and limit (?offset=100)"],
            ["cursor", "Cursor from the answer"], ["link", "Link header (next URL)"]], (v) => { o.paging = v === "none" ? undefined : v; save(); renderPane(); }, {"aria-label": "Paging"})),
          paging === "page" ? el("div", {class: "pe-row"}, field("Page parameter", inp("page_param", "page", "Page parameter")), field("Size parameter", inp("size_param", "per_page", "Size parameter"))) : null,
          paging === "offset" ? el("div", {class: "pe-row"}, field("Offset parameter", inp("offset_param", "offset", "Offset parameter")), field("Size parameter", inp("size_param", "limit", "Size parameter"))) : null,
          paging === "cursor" ? el("div", {class: "pe-row"}, field("Cursor parameter", inp("cursor_param", "cursor", "Cursor parameter")), field("Next cursor at", inp("cursor_from", "meta.next_cursor", "Next cursor in the answer"))) : null,
          paging === "link" ? note("Follows the Link header's next page, on the same host only: the connection's credentials never go anywhere else. Put the page size in the Path (e.g. ?per_page=100).") : null,
          paging !== "none" ? el("div", {class: "pe-row"}, ["page", "offset", "cursor"].includes(paging) ? field("Page size", inp("size", "100", "Page size", true)) : null,
            field("Stop after", inp("max_pages", "1000", "Stop after pages", true), "pages (default 1,000)")) : null,
          note("Records become rows: nested fields as a_b columns, lists as JSON text. At most 500,000 records a run.")];
      };
  // How the files of a copy are written (file_options) and the headers a URL is asked with: closed unless one is set.
  const openFileOptions = new WeakSet();
  function fileOptions(s, table, url) {
    let o = {}, h = s.headers || "";
    try { o = JSON.parse(s.file_options || "{}"); } catch (e) { o = {}; }
    if (typeof s.file_options === "object" && s.file_options) o = {...s.file_options};
    if (typeof h === "object") h = JSON.stringify(h);
    const put = (k, v) => { if (v === "" || v === undefined || v === null) delete o[k]; else o[k] = v; if (Object.keys(o).length) s.file_options = JSON.stringify(o); else delete s.file_options; };
    const box = (k, ph, label, read) => { const e = el("input", {placeholder: ph, "aria-label": label, class: "code", spellcheck: "false"});
      e.value = o[k] === undefined ? "" : Array.isArray(o[k]) ? o[k].join(", ") : String(o[k]); e.addEventListener("input", () => put(k, read ? read(e.value) : e.value)); return e; };
    const tick = (k, when, label) => { const e = el("input", {type: "checkbox"}); e.checked = k === "header" ? o.header !== false : !!o[k];
      e.addEventListener("change", () => put(k, e.checked === when ? when : undefined)); return el("label", {class: "check"}, e, " " + label); };
    const heads = el("input", {placeholder: '{"User-Agent": "our-team"}', "aria-label": "Request headers", class: "code", spellcheck: "false"});
    heads.value = h; heads.addEventListener("input", () => { if (heads.value.trim()) s.headers = heads.value.trim(); else delete s.headers; });
    const enc = el("select", {"aria-label": "Encoding"}, ...[["", "UTF-8"], ["latin-1", "Latin-1 (Windows, older files)"], ["utf-16", "UTF-16"]].map(([v, l]) => { const x = el("option", {value: v}, l); x.selected = (o.encoding || "") === v; return x; }));
    enc.addEventListener("change", () => put("encoding", enc.value));
    const d = el("details", {class: "pe-fileopts"}, el("summary", {}, table ? "File format and request" : "Request"),
      ...(table ? [
        field("Separator", box("delimiter", ", (or tab)", "Separator", (v) => v.length > 1 ? v.trim() : v)),
        field("Comment lines start with", box("comment", "#", "Comment lines start with", (v) => v.trim()), "column names on such a first line are still used"),
        field("Lines to skip at the top", box("skip_rows", "0", "Lines to skip at the top", (v) => /^\d+$/.test(v.trim()) ? Number(v.trim()) || "" : v.trim())),
        field("Written for no value", box("null", "-, NA", "Written for no value", (v) => { const l = v.split(",").map((x) => x.trim()).filter(Boolean); return l.length > 1 ? l : l[0] || ""; })),
        field("File in a .zip", box("file", "*.csv", "File in a .zip", (v) => v.trim()), "only when it holds several"),
        field("Encoding", enc),
        tick("header", false, "The first line has the column names"), tick("all_text", true, "Keep every column as text")] : []),
      ...(url ? [field("Request headers", heads, "some public sources ask for a User-Agent; credentials go in an API connection")] : []),
      table ? note(".gz and .zip files are unpacked by themselves.") : null);
    d.open = !!(s.file_options || s.headers) || openFileOptions.has(s);
    d.addEventListener("toggle", () => { if (d.open) openFileOptions.add(s); else openFileOptions.delete(s); });
    return d;
  }
      const sftpSource = (s) => [field("Connection", el("span", {class: "pe-with"}, choose(s.connection, opts(SFTP), (v) => { s.connection = v; render(); }), open(`${D.base}/connections`, "Manage"))),
        field("Path", text("source_url", s, {tpl: "text", label: "Path on the server", placeholder: "/outgoing/*.csv", attrs: {required: true}}), "one file, or a wildcard in one folder (*.csv, orders-*.parquet)")];
      const src = srcOf(s), filesOk = src === "url" || src === "sftp";
      const files = filesOk && (s.target || "").startsWith("Files/");
      const [schema, table] = files ? ["", ""] : [(s.target || "").split(".")[0] || "", (s.target || "").split(".").slice(1).join(".")];
      const u = (s.source_url || "").split("?")[0].toLowerCase();
      const what = u.endsWith("/") ? "a folder: every data file in it" : /\.parquet$/.test(u) ? "a Parquet file" : /\.csv$/.test(u) ? "a CSV file" : /\.jsonl?$/.test(u) ? "a JSON file" : "";
      const part = (ph, v, on) => { const e = el("input", {placeholder: ph, "aria-label": ph, class: "code", spellcheck: "false"}); e.value = v; e.addEventListener("input", () => { on(e.value.trim()); refreshBox(); }); return e; };
      let sc = schema, tb = table;
      const join = () => { s.target = sc || tb ? `${sc}.${tb}` : ""; };
      return [el("div", {class: "pe-copy"},
        card("Source",
          segmented(src, [["url", "URL"], ["db", "Database"], ["api", "API"], ["sftp", "SFTP"]], (v) => {
            const pick = {db: DB, api: API, sftp: SFTP}[v];
            chosenSrc.set(s, v);
            delete s.watermark; delete s.deleted; if (v === "db" || v === "api") { delete s.leading_zeros; delete s.file_options; }
            if (v !== "url") delete s.headers;
            if (v !== "db") delete s.sql;
            if (v !== "api") { delete s.parameters; delete s.method; delete s.body; }
            s.source_url = v === "api" ? "/" : "";
            if (pick) s.connection = pick[0] || ""; else delete s.connection;
            if (!s.connection) delete s.connection;
            if ((s.target || "").startsWith("Files/") && v !== "sftp" && v !== "url") s.target = "";
            render();
          }, "Source"),
          ({db: DB, api: API, sftp: SFTP}[src] || [1]).length === 0
            ? el("p", {class: "pe-note"}, `No ${SRC_NAME[src]} connections in this workspace yet. `, open(`${D.base}/connections`, "Add one"))
          : src === "api" ? apiSource(s) : src === "sftp" ? sftpSource(s)
          : s.connection ? [field("Connection", el("span", {class: "pe-with"}, choose(s.connection, opts(DB), (v) => { s.connection = v; render(); }), open(`${D.base}/connections`, "Manage"))),
              field("Query", text("sql", s, {area: true, min: 130, tpl: "text", label: "Source query", placeholder: "SELECT * FROM public.orders"}))]
            : [field("URL", text("source_url", s, {area: true, min: 62, tpl: "text", label: "Source URL", placeholder: "https://…/data.parquet, a folder ending in /, or Files/landing/x.csv"})),
               note(what ? `Reads ${what}.` : "A .parquet, .csv or .json file, an Azure Blob folder ending in /, or a file of this lakehouse: Files/…")],
          null),
        el("div", {class: "pe-copy-arrow", "aria-hidden": "true"}, "→"),
        card("Destination", lakehousePick(s),
          !filesOk ? null : segmented(
            files ? "files" : "table",
            [["table", "A table"], ["files", "Files"]],
            (v) => {
              s.target = v === "files" ? "Files/" : "";
              if (v === "files" && s.mode === "upsert") s.mode = "overwrite";
              if (v === "files") { delete s.leading_zeros; delete s.file_options; }
              render();
            },
            "Destination"
          ),
          files ? field("Folder", el("span", {class: "pe-joined"}, el("span", {}, "Files/"), part("raw/sales", s.target.slice(6), (v) => { s.target = "Files/" + v.trim().replace(/^\/?(?:Files\/+)+/, ""); })), "files are copied as they are")
            : field("Table", el("span", {class: "pe-joined"}, part("schema", schema, (v) => { sc = v; join(); }), el("span", {}, "."), part("table", table, (v) => { tb = v; join(); }))),
          el("div", {class: "pe-f"}, el("span", {}, "If it already has data"),
            segmented(s.mode || "overwrite", [["overwrite", "Replace it"], ["append", "Add to it"]].concat(files ? [] : [["upsert", "Update rows"]]),
              (v) => { s.mode = v; if (v === "overwrite" && s.connection) delete s.watermark; if (v !== "upsert") delete s.deleted; renderPane(); }, "Mode")),
          s.mode === "upsert" && !files ? keysField(s) : null,
          (src === "url" || src === "sftp") && !files ? el("div", {class: "pe-f"}, el("span", {}, "CSV values with leading zeros (007)"),
            segmented(s.leading_zeros || "", [["", "Keep as text"], ["number", "Read as numbers"]], (v) => { if (v) s.leading_zeros = v; else delete s.leading_zeros; renderPane(); }, "Values with leading zeros"),
            note(s.leading_zeros === "number" ? "Zero-padded numbers (01, 0042) become numbers, as Fabric reads them. A table that exists keeps its column types."
              : "Codes such as postcodes keep their zeros: those columns become text.")) : null,
          src === "url" || (src === "sftp" && !files) ? fileOptions(s, !files, src === "url") : null,
          src === "sftp" ? note(!files && (s.mode || "overwrite") === "overwrite"
              ? "When any file is new or changed, the table is rebuilt from all matching files; otherwise the run does nothing."
              : "Only new or changed files (by size and time) are copied each run; the others stay as they are.")
          : src !== "url" ? null : el(
            "label",
            {class: "check"},
            (
              () => {
                const e = el("input", {type: "checkbox"});
                e.checked = s.watermark === "new";
                e.addEventListener("change", () => { if (e.checked) s.watermark = "new"; else delete s.watermark; });
                return e;
              }
            )(),
            files ? " Only new or changed files (others stay)" : " Only what's new: skip files that were loaded before and didn't change; the source may then be a folder, Files/landing/"),
          src === "db" && (s.mode === "append" || s.mode === "upsert") ? field(
            "Only what's new",
            (
              () => {
                const e = el(
                  "input",
                  {
                    placeholder: "all rows, or a column such as updated_at",
                    "aria-label": "Column that tells what's new",
                    class: "code",
                    spellcheck: "false"
                  }
                );
                e.value = s.watermark || "";
                e.addEventListener("input", () => { s.watermark = e.value.trim(); });
                return e;
              }
            )(),
            "a number, date or time that only goes up: rows above the table's highest value are copied; the first run copies everything.") : null,
          src === "db" && s.mode === "upsert" ? el("div", {class: "pe-f"}, el("span", {}, "Rows deleted at the source"),
            segmented(s.deleted || "", [["", "Leave"], ["mark", "Mark"], ["delete", "Delete"]], (v) => { if (v) s.deleted = v; else delete s.deleted; renderPane(); }, "Deleted rows"),
            s.deleted ? note((s.deleted === "mark" ? "They get a time in the column deleted_at. " : "They are deleted from the table. ") + "The query must return all current rows: a row it leaves out counts as deleted.") : null) : null)),
        gives(stepName(s, i), src === "api" ? [["rows", "rows written"], ["pages", "pages read"]].concat(s.mode === "upsert" ? [["changed", "updated or new"]] : [])
          : src === "sftp" ? [["files", "files copied"], ["rows", "rows loaded (into a table)"]]
          : [["rows", "rows read"]].concat(s.mode === "upsert" ? [["changed", "updated or new"]] : [], s.deleted ? [["deleted", "gone from the source"]] : []))];
    },
    notebook: (s, i) => {
      const box = el("div", {class: "pe-nbparams"}, note("Reading the notebook's parameters…"));
      const own = parseObj(s.parameters);
      const draw = (found) => {
        const cur = parseObj(s.parameters) || {};
        const names = new Set(found.map(p => p.name));
        const save = () => { s.parameters = Object.keys(cur).length ? JSON.stringify(cur) : ""; };
        const show = (v) => typeof v === "string" ? v : JSON.stringify(v);
        const typed = (t, kind, was) => {
          if (kind === "str" || t.includes("{{") || (kind === undefined && typeof was === "string")) return t;
          try { const v = JSON.parse(t); return typeof v === "object" && v !== null && !Array.isArray(v) ? t : v; } catch (e) { return t; }
        };
        box.replaceChildren();
        if (found.length) box.append(el("div", {class: "pe-ptable"}, el("small", {}, "Parameter"), el("small", {}, "Value for this step"), el("small", {}, "Notebook's default"),
          found.flatMap(p => {
            const e = el("input", {placeholder: p.text || "(empty)", "data-tpl": "text", "aria-label": p.name, class: "code", spellcheck: "false"});
            e.value = p.name in cur ? show(cur[p.name]) : "";
            e.addEventListener("input", () => { if (e.value === "") delete cur[p.name]; else cur[p.name] = typed(e.value, p.kind); save(); });
            return [el("code", {}, p.name), e, el("small", {class: "muted"}, `${p.text} · ${p.kind}`)];
          })), note("Leave a value empty to keep the notebook's default."));
        else box.append(note("This notebook has no parameters cell. In the notebook, select a cell and choose “Parameters cell” to make its values settable here."));
        const extra = Object.entries(cur).filter(([k]) => !names.has(k)).map(([k, v]) => [k, show(v)]);
        if (extra.length || !found.length) {
          const was = {...cur};
          box.append(el("h3", {}, found.length ? "Other values" : "Values"), pairs(extra, {keyHint: "name", valueHint: "value", tpl: "text", change: (r) => {
            Object.keys(cur).forEach(k => { if (!names.has(k)) delete cur[k]; });
            r.filter(x => x[0]).forEach(([k, v]) => { cur[k] = typed(v, undefined, was[k]); }); save(); }}));
        }
      };
      if (own === null) box.replaceChildren(text("parameters", s, {area: true, min: 120, tpl: "text", label: "Parameters (JSON)"}));
      else if (s.notebook) {
        const asked = s.notebook;
        fetch(`${D.base}/nb/${encodeURIComponent(asked)}/parameters.json`).then(r => r.ok ? r.json() : []).catch(() => [])
          .then(found => { if (s.notebook === asked && box.isConnected) draw(found); });
      } else draw([]);
      return [el("div", {class: "pe-bar"}, field("Notebook", el("span", {class: "pe-with"},
          choose(s.notebook, D.notebooks.map(n => [n, n.replace(/\.ipynb$/, "")]), (v) => { s.notebook = v; render(); }), s.notebook ? open(`${D.base}/nb/${encodeURIComponent(s.notebook)}`, "Open") : null)), envField(s) || null,
          note("Runs the saved notebook; the executed copy is kept with the run.")),
        card("Parameters", box), gives(stepName(s, i), [["exit_value", "from notebookutils.notebook.exit(…)"]])];
    },
    script: (s) => [el("div", {class: "pe-bar"}, field("Script", pickKey(s, "script", D.scripts)), envField(s) || null, note("A Python file from the workspace, run as the workspace identity."))],
    foreach: (s, i) => {
      const lists = steps.slice(0, i - 1).map((x, k) => [x, stepName(x, k + 1)]).filter(([x]) => x.kind === "lookup");
      return [el("label", {class: "pe-cond"}, el("span", {}, "For each item in"), text("items", s, {mono: true, tpl: "expr", label: "List", placeholder: "steps.regions.rows"})),
        el("div", {class: "pe-row-btns"}, lists.map(([x, n]) => btn(`Rows of ${n}`, () => { x.mode = "all"; s.items = `steps.${n}.rows`; pin(); render(); })),
          el(
            "span",
            {class: "pe-note"},
            lists.length ? "or a list such as " : "A Lookup returning all rows, or a list such as ",
            el("code", {}, "['EU', 'US']"),
            lists.length ? null : ", or a text parameter split: ",
            lists.length ? null : el("code", {}, "regions.split(',')")
          )),
        el("div", {class: "pe-f"}, el("span", {}, "When an item fails"), segmented(s.on_error || "stop", [["stop", "Stop there"], ["continue", "Do the rest, then fail"]], (v) => { s.on_error = v; renderPane(); }, "When an item fails")),
        el(
          "div",
          {class: "pe-f"},
          el("span", {}, "Items at the same time"),
          segmented(
            String(s.at_once || "1"),
            [["1", "One"], ["2", "Two"], ["3", "Three"], ["4", "Four"]],
            (v) => { s.at_once = v === "1" ? "" : v; renderPane(); refreshBox(); },
            "Items at the same time"
          )
        ),
        el(
          "div",
          {},
          s.at_once && s.inner.some(x => ["set", "notebook", "script", "pipeline"].includes(x.kind)) ? note(
            "Notebooks, scripts and other pipelines run one at a time, and items would overwrite each other's variables: choose One, or take those steps out."
          ) : null
        ),
        innerSteps(s, i, "For every item, in order")];
    },
    until: (s, i) => {
      const num = (key, l, min, max, unit) => { const e = el("input", {type: "number", min, max, "aria-label": l}); e.value = s[key] || ""; e.addEventListener("input", () => { s[key] = e.value; refreshBox(); });
        return el("label", {class: "pe-num"}, el("span", {}, l), el("span", {class: "pe-unit"}, e, el("small", {}, unit))); };
      const first = s.inner.find(x => (OUT[x.kind] || []).length);
      const eg = first ? `steps.${first.name}.${OUT[first.kind][0]}${first.kind === "web" ? " == 200" : first.kind === "lookup" ? " > 0" : " == '…'"}` : "steps.check.json.status == 'done'";
      return [innerSteps(s, i, "Again and again, in order"),
        el("label", {class: "pe-cond"}, el("span", {}, "Until"), text("condition", s, {mono: true, tpl: "expr", label: "Condition", placeholder: eg})),
        el("p", {class: "pe-note"}, "Checked after each round, for example ", el("code", {}, eg), "."),
        el("div", {class: "pe-nums"}, num("tries", "Tries at most", 1, 100, "times"), num("value", "Wait between", 0, 3600, "s")),
        note("If it still doesn't hold after the last try, the step fails. An inner step that fails ends it at once; give it retries if that's normal.")];
    },
    switch: (s, i) => {
      const n = stepName(s, i), next = dependents(n), list = casesOf(s);
      const e = el("input", {class: "code", "aria-label": "Cases", placeholder: "EU, US", spellcheck: "false"}); e.value = list.join(", ");
      e.addEventListener("change", () => { s.cases = JSON.stringify(e.value.split(",").map(x => x.trim()).filter(Boolean)); render(); });
      const branch = (on, title) => el("section", {class: "pe-card pe-branch " + onClass(on)}, el("h2", {}, title),
        el("div", {class: "pe-links"}, next.filter(d => d.on === on).map(d => el("button", {type: "button", class: "pe-link", onclick: () => pick(d.i)}, el("b", {}, d.name), el("small", {}, label(steps[d.i - 1]))))),
        next.some(d => d.on === on) ? null : note("Nothing runs on this branch yet."),
        btn("+ Add step here", () => { pin(); s.name = s.name || n; addTo = {step: n, on}; pick("add"); }));
      return [el("label", {class: "pe-cond"}, el("span", {}, "Switch on"), text("condition", s, {mono: true, tpl: "expr", label: "Value", placeholder: "steps.kind.value"})),
        field("Cases", e, "separated by commas; compared as text"),
        el("div", {class: "pe-cols"}, list.map(c => branch("case:" + c, "When " + c)), branch("default", "Anything else"))];
    },
    function: (s, i) => {
      const [item, name] = String(s.target || "").split("."), x = D.functions.find(y => y.item === item), f = x && x.functions.find(y => y.name === name), cur = parseObj(s.parameters) || {};
      const save = () => { s.parameters = Object.keys(cur).length ? JSON.stringify(cur) : ""; };
      const names = fnames();
      return [
        el(
          "div",
          {class: "pe-bar"},
          field(
            "Function",
            el(
              "span",
              {class: "pe-with"},
              choose(
                s.target || "",
                (names.includes(s.target) || !s.target ? names : [s.target, ...names]).map(n => [n, n]),
                (v) => { s.target = v; s.parameters = ""; render(); }
              ),
            x ? open(`${D.base}/functions/${x.id}`, "Open") : null)), note("It runs as the workspace identity. The step fails when the function does.")),
        card("Parameters", f && f.params.length ? el("div", {class: "pe-ptable"}, el("small", {}, "Parameter"), el("small", {}, "Value"), el("small", {}, "Default"),
          f.params.flatMap(
            p => {
              const old = cur[p.name],
              e = el(
                "input",
                {
                  placeholder: p.required ? "needed" : JSON.stringify(p.default),
                  "data-tpl": "text",
                  "aria-label": p.name,
                  class: "code",
                  spellcheck: "false"
                }
              );
              e.value = old === undefined ? "" : typeof old === "string" ? old : JSON.stringify(old);
            e.addEventListener("input", () => { if (e.value === "") delete cur[p.name]; else cur[p.name] = e.value; save(); });
            return [el("code", {}, p.name + (p.type ? ": " + p.type : "")), e, el("small", {class: "muted"}, p.required ? "" : JSON.stringify(p.default))]; })) : note(f ? "That function has no parameters." : "That function isn't here any more.")),
        gives(stepName(s, i), [["result", "what it returned"]])];
    },
    pipeline: (s, i) => {
      const o = D.others.find(x => String(x.id) === String(s.target)), cur = parseObj(s.parameters) || {};
      const save = () => { s.parameters = Object.keys(cur).length ? JSON.stringify(cur) : ""; };
      return [el("div", {class: "pe-bar"}, field("Pipeline", el("span", {class: "pe-with"}, choose(String(s.target || ""), runnable().map(x => [String(x.id), x.name]), (v) => { s.target = v; s.parameters = ""; s.mode = ""; render(); }),
            o && !o.other ? open(`${D.base}/pipelines/${o.id}`, "Open") : null)),
          o && o.other ? field("This step", choose(s.mode || "", [["", "starts it and goes on"], ["wait", "waits until it ends"]], (v) => { s.mode = v; })) : null,
          note(o && o.other ? `It's ${o.other}'s, which lets this workspace start it: a run of its own there, as that workspace's identity. Only its run id and how it ended come back.`
            : "Its steps run inside this run, one after another, and this step ends when they have. It fails when they fail.")),
        card("Parameters", o && o.parameters.length ? el("div", {class: "pe-ptable"}, el("small", {}, "Parameter"), el("small", {}, "Value"), el("small", {}, "Default"),
          o.parameters.flatMap(p => { const e = el("input", {placeholder: p.default || "(empty)", "data-tpl": "text", "aria-label": p.name, class: "code", spellcheck: "false"}); e.value = cur[p.name] ?? "";
            e.addEventListener("input", () => { if (e.value === "") delete cur[p.name]; else cur[p.name] = e.value; save(); });
            return [el("code", {}, p.name), e, el("small", {class: "muted"}, p.default || "(empty)")]; })) : note("That pipeline has no parameters.")),
        o && o.other ? gives(stepName(s, i), [["run_id", "the run it started there"], ["status", "started, or success when it waited"]]) : gives(stepName(s, i), [["vars.<name>", "a variable it set"]])];
    },
    if: (s, i) => {
      const n = stepName(s, i), next = dependents(n);
      const branch = (on, title) => el("section", {class: "pe-card pe-branch on-" + on}, el("h2", {}, title),
        el("div", {class: "pe-links"}, next.filter(d => d.on === on).map(d => el("button", {type: "button", class: "pe-link", onclick: () => pick(d.i)}, el("b", {}, d.name), el("small", {}, label(steps[d.i - 1]))))),
        next.some(d => d.on === on) ? null : note("Nothing runs on this branch yet."),
        btn("+ Add step here", () => { pin(); s.name = s.name || n; addTo = {step: n, on}; pick("add"); }));
      return [el("label", {class: "pe-cond"}, el("span", {}, "If"), text("condition", s, {mono: true, tpl: "expr", label: "Condition", placeholder: "steps.check.value > 0"})),
        el("p", {class: "pe-note"}, "For example ", el("code", {}, "steps.check.count == 0"), ", ", el("code", {}, "vars.mode == 'full'"), ", ", el("code", {}, "region in ['EU', 'NL']")),
        el("div", {class: "pe-cols"}, branch("true", "When true"), branch("false", "When false"))];
    },
    delete: (s, i) => [
      el(
        "div",
        {class: "pe-bar"},
        lakehousePick(s),
        field(
          "What",
          text(
            "source_url",
            s,
            {
              mono: true,
              tpl: "text",
              label: "What to delete",
              placeholder: "Files/incoming/*.csv",
              set: (v) => { s.source_url = v.trim(); }
            }
          ),
          "Files/<file>, Files/<folder>/, Files/<folder>/*.csv, or schema.table"
        ),
        field("Older than", text("value", s, {label: "Older than (days)", placeholder: "all", set: (v) => { s.value = v.trim(); }}), "days, for files; empty: all")),
      note("Files are gone for good (no recycle bin), 10,000 at most per step. A table is emptied; its Table history can bring the rows back. Shortcuts' data is never deleted."),
      gives(stepName(s, i), [["deleted", "files or rows deleted"]])],
    ai: (s, i) => {
      let cur = {}; try { cur = JSON.parse(s.parameters || "{}"); } catch (e) { cur = {}; }
      const save = () => { Object.keys(cur).forEach(k => { if (cur[k] === "" || cur[k] === undefined || (Array.isArray(cur[k]) && !cur[k].length)) delete cur[k]; }); s.parameters = Object.keys(cur).length ? JSON.stringify(cur) : ""; refreshBox(); };
      const list = (v) => v.split(",").map(x => x.trim()).filter(Boolean);
      const opt = (key, lbl, ph, isList) => { const e = el("input", {placeholder: ph, "aria-label": lbl}); e.value = isList ? (cur[key] || []).join(", ") : (cur[key] || "");
        e.addEventListener("input", () => { cur[key] = isList ? list(e.value) : e.value; save(); }); return field(lbl, e); };
      const what = {classify: opt("labels", "Labels", "question, complaint, praise", true), extract: opt("fields", "Fields", "city, product, amount", true),
                    translate: opt("to", "To language", "Dutch"), generate: opt("prompt", "What to do with each text", "Write a one-sentence reply."),
                    summarize: opt("instructions", "Instructions (optional)", "Mention the order number.")}[s.mode || "summarize"];
      return [el("div", {class: "pe-bar"}, lakehousePick(s),
          field("Files", text("source_url", s, {mono: true, label: "Files", placeholder: "Files/inbox/", set: (v) => { s.source_url = v.trim(); }}), "Files/<folder>/ (its new files, also a shortcut's) or Files/<file>"),
          field("Into table", text("target", s, {mono: true, label: "Into table", placeholder: "dbo.inbox_summaries", set: (v) => { s.target = v.trim(); }}), "schema.table")),
        el(
          "div",
          {class: "pe-bar"},
          field(
            "AI function",
            choose(
              s.mode || "summarize",
              [
                ["summarize", "summarize"],
                ["classify", "classify"],
                ["sentiment", "sentiment"],
                ["extract", "extract fields"],
                ["translate", "translate"],
                ["fix_grammar", "fix grammar"],
                ["generate", "generate (your prompt)"]
              ],
              (v) => { s.mode = v; renderPane(); }
            )
          ),
          what || null
        ),
        el("div", {class: "pe-bar"}, opt("column", "Text column (optional)", "body"), opt("keep", "Keep columns", "id, customer", true)),
        note(
          "Each new or changed file once: a whole text file (.txt, .md, .eml, .log, .html, .xml, .json) is one text; with a text column, every row of a CSV, JSON lines, Parquet or Excel file (300 a file at most). Texts are cut at 8,000 characters; at most 1,000 texts a run, the rest next run; the workspace identity's 5,000 a day. Under a blocking private data policy, e-mail addresses, phone numbers, IBANs, card numbers and IP addresses are replaced before a text goes to the model."
        ),
        gives(stepName(s, i), [["files", "files done"], ["rows", "rows written"], ["errors", "rows without an answer"], ["left", "files left for the next run"]])];
    },
    eventhouse: (s, i) => [note("RisingWave SQL on this workspace's eventhouse. Several statements: separate them with ;"),
      text("sql", s, {area: true, min: 200, tpl: "text", label: "SQL", placeholder: "SELECT count(*) FROM orders"}),
      gives(stepName(s, i), [["value", "first value of the first row"], ["rows", "list of rows (to 1,000)"], ["row.<column>", "any column"], ["count", "how many"]])],
    quality: (s, i) => [el("div", {class: "pe-bar"}, lakehousePick(s), field("Table", text("target", s, {mono: true, label: "Table", placeholder: "all with checks", set: (v) => { s.target = v.trim(); }}), "schema.table, or empty for all"),
        field("If a check fails", choose(s.mode || "", [["", "the step fails"], ["warn", "go on"], ["quarantine", "move failing rows aside"]], (v) => { s.mode = v; }))),
      note(
        "Runs the checks made on the tables' Quality tabs. Checks that only warn never fail the step. Quarantine (one table): rows failing a check on each row move to <table>_quarantine, so what flows on passes; checks over groups or other tables still fail the step."
      ),
      gives(stepName(s, i), [["failing", "serious checks that fail"], ["warnings", "checks that warn"], ["tables", "tables checked"], ["quarantined", "rows moved to quarantine"]])],
    dataflow: (s, i) => {
      const d = D.dataflows.find(x => String(x.id) === String(s.target));
      return [el("div", {class: "pe-bar"}, field("Dataflow", el("span", {class: "pe-with"}, choose(String(s.target || ""), D.dataflows.map(x => [String(x.id), x.name]), (v) => { s.target = v; render(); }),
          d ? open(`${D.base}/dataflows/${d.id}`, "Open") : null))),
        note("Runs the dataflow's steps inside this run (stage its sources, then write its table), as the workspace identity. The step fails when the dataflow does."),
        gives(stepName(s, i), [["ran", "how many of its steps ran"]])];
    },
    semantic: (s, i) => {
      const m = D.models.find(x => String(x.id) === String(s.target));
      return [
        el(
          "div",
          {class: "pe-bar"},
          field(
            "Semantic model",
            el(
              "span",
              {class: "pe-with"},
              choose(
                String(s.target || ""),
                D.models.map(x => [String(x.id), x.name + (x.published ? "" : " (not published yet)")]),
                (v) => { s.target = v; render(); }
              ),
          m ? open(`${D.base}/models/${m.id}`, "Open") : null))),
        m && !m.published ? el("p", {class: "notice error"}, "Publish this model once on its page; this step then publishes it there again.") : null,
        note("Publishes the model again" + (m && m.published ? ` in ${m.published}` : "") + ": its views follow its definition and the tables' columns as they are now, and reports get its measures. " +
          "The data itself is never copied: the views read the tables live, so there's no cache to refresh."),
        gives(stepName(s, i), [["views", "views it published"], ["dropped", "views it no longer has"]])];
    },
    refresh: (s) => [el("div", {class: "pe-bar"}, lakehousePick(s), field("Lake view", text("target", s, {mono: true, label: "Lake view", placeholder: "all of them", set: (v) => { s.target = v.trim(); }}), "schema.name, or empty for all")),
      note("Refreshes materialized lake views, in lineage order. The step fails if a view fails.")],
    email: (s, i) => [D.mail ? null : el("p", {class: "notice error"}, "Email isn't set up on this platform yet."),
      field("To", people(text("to", s, {label: "To", placeholder: "name@example.com, …"})), "members of this workspace only"),
      field("Subject", text("subject", s, {tpl: "text", label: "Subject", placeholder: "Sales loaded for {{ run_date }}"})),
      field("Message", text("body", s, {area: true, min: 150, tpl: "text", label: "Message", placeholder: "{{ steps.load.rows }} rows were loaded."}), "plain text; a link to the run is added")],
    approval: (s, i) => [
      el(
        "p",
        {class: "pe-note"},
        "The run waits here until somebody approves (it goes on) or rejects (this step fails: steps on failure can handle it). It's asked on the run's page",
        D.mail ? ", and by email to whom you name." : "."
      ),
      field("Who answers", people(text("to", s, {label: "Who answers", placeholder: "name@example.com, … (empty: the workspace's admins and members)"})), "members of this workspace"),
      field("Question", text("subject", s, {tpl: "text", label: "Question", placeholder: "Publish the sales for {{ run_date }}?"})),
      field("Details", text("body", s, {area: true, min: 110, tpl: "text", label: "Details", placeholder: "{{ steps.load.rows }} rows were loaded; the check found {{ steps.check.failing }} problems."}), "plain text"),
      field("Wait at most", text("value", s, {label: "Hours to wait", placeholder: "24", attrs: {inputmode: "decimal"}}), "hours, up to 168 (a week); then this step fails"),
      gives(stepName(s, i), [["approved", "true"], ["by", "who approved"], ["comment", "their comment"]])],
    set: (s) => [el("div", {class: "pe-assign"}, text("variable", s, {mono: true, label: "Variable name", placeholder: "label", set: (v) => { s.variable = v.trim(); }}),
        el("span", {}, "="), text("value", s, {mono: true, tpl: "text", label: "Value", placeholder: "orders-{{ run_date }}"})),
      el("p", {class: "pe-note"}, "Later steps use it as ", el("code", {}, `{{ vars.${s.variable || "name"} }}`), ". Setting it again replaces it.")],
    wait: (s) => [el("div", {class: "pe-bar"}, field("Seconds", text("value", s, {tpl: "text", label: "Seconds", placeholder: "60", attrs: {inputmode: "numeric"}}), "1 to 21600"),
        el("div", {class: "pe-f"}, el("span", {}, "Or"), segmented(String(s.value || ""), WAITS, (v) => { s.value = v; render(); }, "Wait")))],
    fail: (s) => [field("Message", text("value", s, {area: true, min: 90, tpl: "text", label: "Message", placeholder: "No new orders for {{ run_date }}"}), "shown on the run and in notifications"),
      note("Stops here as a failure. The run fails unless a later step runs after this one on failure.")],
  };
  function keysField(s) {             // the columns that identify a row; the target's columns offered when it exists
    const e = text("keys", s, {mono: true, label: "Key columns", placeholder: "order_id"});
    const cols = el("div", {class: "pe-row-btns"});
    const list = () => (s.keys || "").split(",").map(x => x.trim()).filter(Boolean);
    const draw = (names) => cols.replaceChildren(...names.map(n => el("button", {type: "button", class: "pe-val" + (list().includes(n) ? " on" : ""), "aria-pressed": String(list().includes(n)),
      onclick: () => { const l = list(); s.keys = (l.includes(n) ? l.filter(x => x !== n) : [...l, n]).join(", "); e.value = s.keys; draw(names); }}, n)));
    if (s.lakehouse && s.target) {
      fetch(`${D.base}/lh/${encodeURIComponent(s.lakehouse)}/columns.json?table=${encodeURIComponent(s.target)}`).then(r => r.ok ? r.json() : []).catch(() => [])
        .then(names => { if (names.length && cols.isConnected) { draw(names.slice(0, 60)); e.addEventListener("input", () => draw(names.slice(0, 60))); } });
    }
    return el("div", {class: "pe-keys"}, field("Rows are the same when these match", e, "key columns"), cols,
      note("Matching rows are updated, the others added; rows missing from the source stay. Each key must be unique in the source and never empty."));
  }
  function alertNote() {
    const e = document.getElementById("pe-error"); e.textContent = "Add a connection of that kind to this workspace first (Connections: a database, a REST API or an SFTP server)."; e.hidden = false;
  }

  // ── the pane ─────────────────────────────────────────────────────────────
  function renderPane() {
    lastField = null;
    pane.replaceChildren();
    if (sel === 0) return triggerPane();
    if (sel === "add") return addPane();
    const i = sel, s = steps[i - 1], n = stepName(s, i);
    const nm = el("input", {class: "pe-name code", placeholder: `step${i}`, "aria-label": "Step name", "aria-describedby": "pe-name-hint", title: "The step's name, used in {{ steps.name.… }}", spellcheck: "false"});
    nm.value = s.name || "";
    const hint = el("small", {class: "pe-name-hint", id: "pe-name-hint", role: "status"});
    const fix = (v) => v.trim().replace(/\s+/g, "_");                 // (spaces become _: the name is used as steps.<name>)
    nm.addEventListener("input", () => { const v = fix(nm.value), ok = !v || /^[A-Za-z_]\w{0,62}$/.test(v);
      nm.setAttribute("aria-invalid", String(!ok)); hint.textContent = ok ? (v !== nm.value.trim() ? `Saved as ${v}` : "") : "Letters, digits and _ only, not starting with a digit"; });
    nm.addEventListener("change", () => { const v = fix(nm.value); if (v && !/^[A-Za-z_]\w{0,62}$/.test(v)) return; rename(s, i, v); });
    pane.append(el("header", {class: "pe-head"}, icon(ICON[s.kind]), el("b", {}, label(s)), nm, hint,
      el("span", {class: "pe-head-act"},
        el("button", {type: "button", class: "small secondary", disabled: i === 1, title: "Earlier in the list", "aria-label": "Move earlier", onclick: () => move(i, -1)}, "←"),
        el("button", {type: "button", class: "small secondary", disabled: i === steps.length, title: "Later in the list", "aria-label": "Move later", onclick: () => move(i, 1)}, "→"),
        btn("Duplicate", () => duplicate(i)), btn("Remove", () => remove(i), "danger"))));
    const view = VIEW[s.kind];
    const main = el("div", {class: "pe-main"}, view ? view(s, i) : note(`${label(s)} steps are edited from their own page.`),
      view && s.kind !== "script" && !s.inner ? valuesCard(s, i) : null);
    const side = el("div", {class: "pe-side"}, flowCard(s, i), ["if", "switch"].includes(s.kind) ? null : nextCard(s, i),
      view && !["if", "switch", "set", "wait", "fail"].includes(s.kind) ? reliabilityCard(s) : null);
    pane.append(el("div", {class: "pe-body"}, main, side));
  }
  function triggerPane() {
    const n = el("input", {id: "pe-name", placeholder: "nightly refresh", required: true}); n.value = name;
    n.addEventListener("input", () => { name = n.value; });
    const sched = (e0, k) => {
      const sc = document.getElementById("pe-sched").content.firstElementChild.cloneNode(true);
      sc.querySelector("[data-sched-out]").value = e0.cron || "";
      sc.dataset.tz = e0.tz || D.tz;
      sc.addEventListener("schedule-change", (e) => { e0.cron = e.detail; refreshBox(); });
      const tz = el("input", {placeholder: D.tz, list: "pe-tz", "aria-label": "Time zone", spellcheck: "false"}); tz.value = e0.tz || "";
      tz.addEventListener("change", () => { e0.tz = tz.value.trim(); render(); });
      const day = (key, l) => { const d = el("input", {type: "date", "aria-label": l}); d.value = e0[key] || ""; d.addEventListener("input", () => { e0[key] = d.value; }); return field(l, d); };
      // On/Off: switched off it keeps its settings and runs nothing; switched on again, it runs from then on
      const on = el("input", {type: "checkbox", role: "switch", "aria-label": `Schedule ${k + 1} on`}); on.checked = e0.on !== false;
      on.addEventListener("change", () => { if (on.checked) delete e0.on; else e0.on = false; render(); });
      return el("div", {class: "pe-trig" + (e0.on === false ? " pe-off" : "")}, el("button", {type: "button", class: "pe-x", "aria-label": `Remove schedule ${k + 1}`, onclick: () => { schedules.splice(k, 1); render(); }}, "✕"),
        el("label", {class: "check"}, on, e0.on === false ? " Schedule off: runs nothing until switched on" : " On"),
        sc, el("details", {open: !!(e0.tz || e0.start || e0.end)}, el("summary", {}, "Time zone, first and last day"),
          el("div", {class: "pe-nums"}, field("Time zone", tz), day("start", "First day"), day("end", "Last day"))));
    };
    const trig = (t, k) => {
      const x = el("button", {type: "button", class: "pe-x", "aria-label": `Remove trigger ${k + 1}`, onclick: () => { settings.triggers.splice(k, 1); render(); }}, "✕");
      if (t.kind === "pipeline") return el("div", {class: "pe-trig"}, x, field("After pipeline", choose(String(t.pipeline), D.others.filter(o => !o.other).map(o => [String(o.id), o.name]), (v) => { t.pipeline = +v; refreshBox(); })),
        field("When it", choose(t.on || "success", [["success", "succeeds"], ["failure", "fails"], ["completion", "finishes"]], (v) => { t.on = v; })));
      if (t.kind === "stream") {
        const secs = (key, min, max, d, l) => {
          const e = el("input", {type: "number", min, max, "aria-label": l});
          e.value = t[key] || d;
          e.addEventListener("input", () => { t[key] = +e.value || d; });
          return field(l, el("span", {class: "pe-unit"}, e, el("small", {}, "seconds")));
        };
        return el("div", {class: "pe-trig"}, x, field("New events in", choose(t.stream, D.streams, (v) => { t.stream = v; refreshBox(); })),
          el("div", {class: "pe-nums"}, secs("quiet", 5, 3600, 30, "When no event came for"), secs("wait", 30, 86400, 300, "Or the first has waited")),
          note("Steps get up to 1,000 events as trigger_events, for example in a For each: {{ item.id }}. Events from before you save don't count. Don't let the pipeline send events into the stream it watches."));
      }
      const inp = (key, ph, l) => { const e = el("input", {placeholder: ph, "aria-label": l, spellcheck: "false", class: "code"}); e.value = t[key] || ""; e.addEventListener("input", () => { t[key] = e.value.trim(); }); return e; };
      const deep = el("input", {type: "checkbox"}); deep.checked = !!t.subfolders; deep.addEventListener("change", () => { t.subfolders = deep.checked; });
      const q = el("input", {type: "number", min: 10, max: 3600, "aria-label": "Quiet seconds"}); q.value = t.quiet || 60; q.addEventListener("input", () => { t.quiet = +q.value || 60; });
      return el("div", {class: "pe-trig"}, x, el("div", {class: "pe-nums"}, field("New files in", choose(t.lakehouse, D.lakehouses, (v) => { t.lakehouse = v; refreshBox(); })),
          field("Folder", el("span", {class: "pe-joined"}, el("span", {}, "Files/"), inp("folder", "landing", "Folder"))), field("File names", inp("pattern", "*", "File name pattern"))),
        el("label", {class: "check"}, deep, " Sub-folders too"),
        el("div", {class: "pe-f"}, el("span", {}, "Start"), segmented(t.runs || "batch", [["batch", "One run per batch"], ["each", "One run per file"]], (v) => { t.runs = v; renderPane(); }, "Runs")),
        (t.runs || "batch") === "batch" ? field("When no file came for", el("span", {class: "pe-unit"}, q, el("small", {}, "seconds"))) : null,
        note("Steps get the files as trigger_files. Files already there when you save don't count. Don't let the pipeline write into the folder it watches."));
    };
    const zones = typeof Intl.supportedValuesOf === "function" ? Intl.supportedValuesOf("timeZone") : [];
    const starts = card("Starts", schedules.map(sched), settings.triggers.map(trig), schedules.length || settings.triggers.length ? null : note("Only when someone runs it."),
      el("div", {class: "pe-row-btns"}, btn("+ Schedule", () => { schedules.push({cron: "0 6 * * *", tz: "", start: "", end: ""}); render(); }),
        btn("+ After a pipeline", () => { settings.triggers.push({kind: "pipeline", pipeline: D.others.filter(o => !o.other)[0].id, on: "success"}); render(); }),
        btn("+ Files arrive", () => { settings.triggers.push({kind: "file", lakehouse: D.lakehouses[0], folder: "", pattern: "*", runs: "batch", quiet: 60}); render(); }),
        btn("+ Events arrive", () => { settings.triggers.push({kind: "stream", stream: D.streams[0], quiet: 30, wait: 300}); render(); })),
      el("datalist", {id: "pe-tz"}, zones.map(z => el("option", {value: z}))));
    const [, plusPipe, plusFile, plusStream] = starts.querySelectorAll(":scope > .pe-row-btns button");
    plusPipe.disabled = !D.others.filter(o => !o.other).length; plusFile.disabled = !D.lakehouses.length; plusStream.disabled = !D.streams.length;
    const memIn = el("input", {type: "number", min: "1", max: String(D.memory.max), step: "0.5", placeholder: String(D.memory.default), "aria-label": "Memory (GB)"});
    memIn.value = settings.memory_gb || "";
    memIn.addEventListener("change", () => { settings.memory_gb = memIn.value ? +memIn.value : null; });
    const note_ = settings.notify;
    const url = el("input", {placeholder: "https://ntfy.sh/my-topic", "aria-label": "Webhook"}); url.value = note_.url || "";
    url.addEventListener("input", () => { note_.url = url.value.trim(); });
    const mails = el("input", {placeholder: "name@example.com, …", "aria-label": "Email"}); mails.value = [].concat(note_.emails || []).join(", ");
    mails.addEventListener("input", () => { note_.emails = mails.value; });
    const out = el("span", {role: "status"});
    const test = btn("Send a test", async () => {
      if (!note_.url) { out.textContent = "Enter a webhook first."; return; }
      out.textContent = "Sending…";
      const r = await fetch(D.notifyTest, {method: "POST", body: new URLSearchParams({url: note_.url, name: name || "pipeline", id: D.id})});
      out.innerHTML = await r.text();
    });
    const brief = el("small", {}), tell = () => {
      const m = settings.parameters.filter(p => p.name).length;
      brief.textContent = `${settings.parallel} step${settings.parallel === 1 ? "" : "s"} at a time, ${{skip: "skips a run while one is going", queue: "a run waits while one is going", allow: "runs may go side by side"}[settings.overlap || "skip"]}, `
        + `${settings.memory_gb || D.memory.default} GB, ${m ? m + " parameter" + (m === 1 ? "" : "s") : "no parameters"}`;
    };
    tell();
    memIn.addEventListener("change", tell);
    const more = el("details", {class: "pe-card pe-more pe-wide"}, el("summary", {}, el("b", {}, "More settings "), brief),
      el("div", {class: "pe-f"}, el("span", {}, "Steps at the same time"), segmented(String(settings.parallel), [["1", "1"], ["2", "2"], ["3", "3"], ["4", "4"]], (v) => { settings.parallel = +v; renderPane(); }, "Steps at the same time")),
      note(`Steps that don't run after one another start together. They share the run's ${settings.memory_gb || D.memory.default} GB of memory; notebooks and scripts run one at a time.`),
      el("div", {class: "pe-f"}, el("span", {}, "When a run is still going"), segmented(settings.overlap || "skip", [["skip", "Skip"], ["queue", "Wait"], ["allow", "Run anyway"]],
        (v) => { settings.overlap = v; renderPane(); }, "When a run is still going")),
      note({skip: "Schedules, other pipelines and alerts don't start a run while one is going (it's noted); runs by hand, files and events wait their turn.",
            queue: "Every new run waits until the one going has ended.", allow: "Runs go side by side: a long load can then process the same data twice."}[settings.overlap || "skip"]),
      field("Memory (GB)", memIn, `a run's memory, Spark's included: ${D.memory.default} GB unless set, at most ${D.memory.max}`),
      card("Parameters", note("Values each run can set; a schedule uses the defaults. Use one in a step as {{ name }}."),
        pairs(settings.parameters.map(p => [p.name, p.default]), {keyHint: "region", valueHint: "default value", add: "+ Add parameter",
          change: (r) => { settings.parameters = r.map(([a, b]) => ({name: a, default: b})); tell(); }})));
    more.open = moreOpen;
    more.addEventListener("toggle", () => { moreOpen = more.open; });
    pane.append(el("header", {class: "pe-head"}, icon("trigger"), el("b", {}, "Pipeline")),
      el("div", {class: "pe-start"}, el("div", {class: "pe-wide pe-named"}, card("Pipeline", field("Name", n), note("Runs as the workspace identity. You can always run it by hand."))), starts,
        card("Notify", field("Webhook", url, "ntfy, Slack, Discord, Teams or any URL"),
          D.mail ? field("Email", people(mails), "members of this workspace") : note("This platform has no email set up (an admin sets it), so there are no emails: use a webhook."),
          el("div", {class: "pe-f"}, el("span", {}, "Send"), segmented(note_.on === "always" ? "always" : "failure", [["failure", "When a run fails"], ["always", "After every run"]],
            (v) => { note_.on = v; renderPane(); }, "When")), el("div", {class: "pe-row-btns"}, test, out), note("Webhooks: public addresses only.")), more));
    if (window.poldrixSchedule) window.poldrixSchedule.init(pane);     // else schedule.js does it on load
  }
  const GROUPS = [
    ["Move and transform", [["copy", "Copy data", "From a URL, a database, an API or SFTP into a table or Files"], ["notebook", "Notebook", "Run a workspace notebook, with parameters"],
      ["sql", "SQL", "Statements on a lakehouse or a database connection; a stored procedure"],
        ["pipeline", "Run pipeline", "Another pipeline, with parameters (also one another workspace lets this one start)"],
        ["refresh", "Refresh lake views", "All of a lakehouse's, or one"],
        ["dataflow", "Dataflow", "Run a dataflow of this workspace"],
        ["semantic", "Refresh semantic model", "Publish a model's views and measures again"],
        ["quality", "Quality checks", "Check tables before going on"],
        ["delete", "Delete data", "Files, or a table's rows"],
        ["eventhouse", "Eventhouse SQL", "Statements on the streaming database"],
        ["ai", "AI transform", "Files through an AI function (summarize, classify, extract…) into a table"],
        ["function", "Function", "Call a user data function"],
        ["script", "Script", "A Python file from the workspace"]]],
    ["Read and decide", [["lookup", "Lookup", "A query's result for later steps"], ["set", "Set variable", "Keep a value for later steps"],
      ["if", "If", "Choose a branch by a condition"], ["switch", "Switch", "Choose a branch by a value"], ["foreach", "For each", "Repeat steps for every item of a list"], ["until", "Until", "Repeat steps until a condition holds"]]],
    [
      "Call out and control",
      [
        ["web", "Web", "Call an API or a webhook"],
        ["email", "Email", "To members of this workspace"],
        ["approval", "Approval", "Wait for somebody's yes"],
        ["wait", "Wait", "Pause for a while"],
        ["fail", "Fail", "Stop with a message"]
      ]
    ]];
  const INNER = GROUPS.flatMap(([, k]) => k).filter(([k]) => !["if", "switch", "foreach", "until", "ai"].includes(k));
  const fnames = () => D.functions.flatMap(x => x.functions.map(f => x.item + "." + f.name));
  const runnable = () => D.others.filter(o => o.runnable);
  const missing = () => ({notebook: !D.notebooks.length && "notebooks", script: !D.scripts.length && "scripts", sql: !D.lakehouses.length && !DB.length && "lakehouses or databases",
                  copy: !D.lakehouses.length && "lakehouses",
                    lookup: !D.lakehouses.length && "lakehouses",
                    refresh: !D.lakehouses.length && "lakehouses",
                    quality: !D.lakehouses.length && "lakehouses",
                    delete: !D.lakehouses.length && "lakehouses",
                    ai: !D.lakehouses.length && "lakehouses",
                    function: !fnames().length && "user data functions",
                    pipeline: !runnable().length && "other pipelines",
                  dataflow: !D.dataflows.length && "dataflows", semantic: !D.models.length && "semantic models"});
  function addPane() {
    const none = missing();
    pane.append(el("header", {class: "pe-head"}, el("b", {}, "Add a step"),
      addTo ? el("span", {class: "pe-note"}, `It will run after ${addTo.step} when it ${onWord(addTo.on)}.`) : null),
      el("div", {class: "pe-three"}, GROUPS.map(([t, kinds]) => card(t, kinds.map(([k, l, help]) =>
        el("button", {type: "button", class: "pe-add", disabled: !!none[k], onclick: () => addStep(k)}, icon(ICON[k]),
          el("span", {}, el("b", {}, l), el("small", {}, none[k] ? `No ${none[k]} in this workspace yet` : help))))))));
  }

  // what's saved, to know what isn't
  const now = () => JSON.stringify([name, schedules, steps, settings]);
  let saved = null;
  const dirty = () => saved !== null && now() !== saved;
  addEventListener("beforeunload", (e) => { if (dirty()) { e.preventDefault(); e.returnValue = ""; } });
  const cancel = document.getElementById("pe-cancel");
  if (cancel) cancel.addEventListener("click", async (e) => { if (!dirty()) return; e.preventDefault();
    if (await window.poldrixConfirm("Leave without saving? Your changes are lost.", "Leave without saving", "Keep editing")) { saved = now(); location.href = cancel.href; } });
  // an error goes once something is changed
  const errBox = document.getElementById("pe-error");
  for (const t of [pane, canvas]) for (const ev of ["input", "change"]) t.addEventListener(ev, () => { if (!errBox.hidden) errBox.hidden = true; });
  let sameName = false, breaksOk = false;
  document.getElementById("pe-save").addEventListener("click", async function save() {
    const err = document.getElementById("pe-error");
    err.hidden = true;
    const clean = steps.map(s => Object.fromEntries(Object.entries(s).filter(([, v]) => v !== undefined && v !== "")
      .map(([k, v]) => [k, k === "inner" ? JSON.stringify(v) : v])));
    let r, j = {};
    try {
      r = await fetch(D.save, {method: "POST", headers: {"Content-Type": "application/json"},
        body: JSON.stringify(
          {
            same_name: sameName,
            breaks_ok: breaksOk,
            name,
            schedule: schedules.length ? schedules[0].cron : "",
            steps: clean,
            settings: {
              parallel: settings.parallel,
              schedules,
              triggers: settings.triggers,
              parameters: settings.parameters.filter(p => p.name),
              notify: settings.notify,
          overlap: settings.overlap || "skip", memory_gb: settings.memory_gb || null}})});
      j = await r.json();
    } catch (e) {}
    if (r && r.ok && j.url) { saved = now(); location.href = j.url; return; }
    if (j.same_name) {
      if (await window.poldrixConfirm(j.error + " Save it anyway?", "Save anyway", "Change the name")) { sameName = true; return save(); }
      pick(0); const f = pane.querySelector("input"); if (f) f.focus(); return;
    }
    if (j.breaks) {                                 // something used goes away: said once, saved when they say so
      if (await window.poldrixConfirm(j.breaks.join("\n") + "\n\nSave it anyway?", "Save anyway", "Keep editing")) { breaksOk = true; await save(); breaksOk = false; }
      return;
    }
    const at = j.step ?? (/^Step (\d+)\b/.exec(j.error || "") || [])[1];
    if (/parameter|memory/i.test(j.error || "")) moreOpen = true;
    if (at !== undefined && +at <= steps.length) pick(+at);
    err.textContent = j.error || (r ? `Couldn't save (${r.status}).` : "Couldn't save: the server can't be reached. Your changes are still here; try again.");
    err.hidden = false;
    err.scrollIntoView({block: "nearest"}); err.focus({preventScroll: true});
  });
  render();
  saved = now();
})();
