/* The semantic model builder: pick tables, take or drop what was found, then a diagram with its tree, properties and Ask, or the
 * same model as YAML. A made model opens on the list of its measures. What's shown is asked from the server (modeling.py) as the person; only Save changes what others use.
 * Everything from data and names goes in as text, never as HTML.
 * The short names used throughout: X = the page's data (#mb-data), P = the workspace's address, S = the model being edited
 * ({name, d: its definition}), V = what the screen shows (view state), h = makes an element, svgE = an SVG element,
 * T / M / D = a table / measure / dimension of S by name. */
(() => {
"use strict";
const root = document.getElementById("mb"), X = JSON.parse(document.getElementById("mb-data").textContent);
const P = `/w/${X.pid}`, EMPTY = () => ({tables: [], relationships: [], dimensions: [], measures: [], views: [], hierarchies: []});
const copy = (x) => JSON.parse(JSON.stringify(x)),
  h = (t, a = {}, ...k) => {
    const e = document.createElement(t);
    for (const [n, v] of Object.entries(a)) if (n.startsWith("on")) e.addEventListener(n.slice(2), v);
    else if (v === true) e.setAttribute(n, "");
    else if (v !== false && v != null) e.setAttribute(n, v);
    e.append(...k.flat(9).filter(x => x != null && x !== false));
    return e;
  };
const $ = (q) => root.querySelector(q),
  svgE = (n, a, txt) => {
    const e = document.createElementNS("http://www.w3.org/2000/svg", n);
    for (const k in a) e.setAttribute(k, a[k]);
    if (txt) e.textContent = txt;
    return e;
  };
const post = async (what, body, url) => {
  let r;
  try {
    r = await fetch(
      url || `${P}/modeling/${what}`,
      {method: "POST", headers: {"Content-Type": "application/json"}, body: JSON.stringify(body)}
    );
  } catch (e) { throw Error("The server can't be reached. Try again in a moment."); }
  const d = await r.json().catch(() => ({}));
  if (!r.ok) throw Object.assign(
    Error(d.error || (typeof d.detail === "string" && d.detail) || `It didn't work (${r.status}).`),
    {data: d, status: r.status}
  );
  return d;
};
const over = h("div", {class: "mb"}),
  says = h("div", {class: "mb-toast", role: "status", hidden: true});
over.append(says);
document.body.append(over);          // (not redrawn)
let tt;
const toast = (t) => {
  says.hidden = false;
  says.textContent = t;
  clearTimeout(tt);
  tt = setTimeout(() => { says.hidden = true; says.textContent = ""; }, 7000);
};
// what's wrong with a field, beside it; what was typed stays
const wrong = (e, t) => {
  e.parentNode.querySelector(".mb-wrong")?.remove();
  e.setAttribute("aria-invalid", "true");
  const n = h("div", {class: "mb-ev mb-b mb-wrong", role: "alert", id: (e.id || "f") + "-wrong"}, t);
  e.setAttribute("aria-describedby", n.id);
  e.after(n);
};
const pref = (k, v) => {
  try { if (v === undefined) return localStorage.getItem("poldrix-mb-" + k); localStorage.setItem("poldrix-mb-" + k, v); } catch (e) {
    return null;
  }
};

// ── what's being made ──
const norm = (d) => ({...EMPTY(), ...(d || {}), tables: d && d.tables || []});
X.times = Object.fromEntries(X.times);
let cols = Object.fromEntries(Object.entries(X.columns).map(([t, c]) => [t, Object.fromEntries(c)])),
  base = X.base,
  mid = X.mid,
  undo = [],
  saved = "",
  sug = [],
  rows = {};
let S = {name: X.name, d: norm(X.definition)};
const state = () => JSON.stringify([S.name, S.d]), pending = () => codeText !== codeWas, dirty = () => state() !== saved || pending();
let codeText = "", codeWas = "", keepFail = "";
const V = {
  screen: X.definition ? "work" : "pick",
  tab: ["measures", "model", "code"].includes(pref("view")) ? pref("view") : "measures",      // (model: the diagram)
  sel: {k: "sug"},
  pick: new Set(),
  open: {},
  wide: {},
  zoom: 1,
  hot: "",
  busy: "",
  ask: {m: [], by: [], time: [""], f: []},
  props: true,
  asking: false
};
// properties stand beside the work when something is picked; a measure's stand in its own row of the list
const beside = () => V.props && !(V.tab === "measures" && V.sel.k === "m" && M(V.sel.id)) && (V.sel.k !== "sug" || sug.length > 0);
const T = (n) => S.d.tables.find(t => t.name === n),
  M = (n) => S.d.measures.find(m => m.name === n),
  D = (n) => S.d.dimensions.find(x => x.name === n),
  time = () => (S.d.time || {}).date || "",
  offer = () => time() ? (S.d.time.offer || Object.keys(X.times)) : [];
const hidden = (f) => (S.d.hidden || []).includes(f),
  isNum = (t) => /^(tinyint|smallint|integer|bigint|real|double|decimal)/.test(t || ""),
  isDate = (t) => /^(date|timestamp)/.test(t || ""),
  icon = (t) => isDate(t) ? "▦" : /^(tinyint|smallint|integer|bigint)/.test(t || "") ? "12" : isNum(t) ? "1.2" : /^bool/.test(t || "") ? "✓" : "Aa";
const ident = (c) => /^[a-z_][a-z0-9_]*$/.test(c) ? c : '"' + c.replaceAll('"', '""') + '"';
const snap = () => JSON.stringify({S, sug, cols, rows, at: V.sel, ask: V.ask}),
  back = (u) => { u = JSON.parse(u); V.sel = u.at; V.ask = u.ask; S = u.S; sug = u.sug; cols = u.cols; rows = u.rows; },
  change = (f) => { undo.push(snap()); if (undo.length > 60) undo.shift(); f(S.d); draw(); later(); };
let dt; const later = () => { clearTimeout(dt); if (X.write) dt = setTimeout(keep, 1500); };
const keep = async (last) => {
  clearTimeout(dt);
  dt = 0;
  if (!X.write) return;
  const body = JSON.stringify(
    (dirty() || sug.length) && (S.d.tables.length || pending()) ? {
      mid,
      name: S.name,
      definition: S.d,
      base,
      suggestions: sug,
      yaml: pending() ? codeText : null
    } : {mid, discard: true}
  );
  try {
    const r = await fetch(
      `${P}/modeling/draft`,
      {method: "POST", headers: {"Content-Type": "application/json"}, body, keepalive: !!last && body.length < 60000}
    );
    keepFail = r.ok ? "" : (await r.json().catch(() => ({}))).error || `error ${r.status}`;
  } catch (e) { keepFail = "the server can't be reached"; }
  if (!last) { badge(); if (keepFail && dirty()) dt = setTimeout(keep, 8000); }
};
addEventListener("pagehide", () => { if (dt) keep(true); });

// ── drawing ──
// Everything is drawn anew after a change. Never in the middle of a click (the button under it would be gone before the click arrives) or while the focus
// is on its way to the next field; then the focus, the scrolling and what's unfolded are put back.
let down = false,
  due = 0;
addEventListener("pointerdown", () => down = true, true);
for (const n of ["pointerup", "pointercancel"]) addEventListener(
  n,
  () => { down = false; if (due === 1) setTimeout(() => { if (due === 1) drawNow(); }); },
  true
);
function draw() {
  if (down) { due = 1; return; }
  const t = window.event && window.event.type;
  if (t === "change" || t === "blur" || t === "focusout") { if (!due) { due = 2; setTimeout(() => { if (due) drawNow(); }); } return; }
  drawNow();
}
let shownSel = "";
function drawNow() {
  due = 0;
  const a = document.activeElement,
    id = a && root.contains(a) && a.id,
    next = a && root.contains(a) && a.dataset.next,
    pos = id && "selectionStart" in a ? [a.selectionStart, a.selectionEnd] : null,
    c = $(".mb-canvas"),
    sc = c && [c.scrollLeft, c.scrollTop],
    ts = $(".mb-tree")?.scrollTop,
    rs = $(".mb-right")?.scrollTop,
    top = scrollY,
    same = JSON.stringify(V.sel) === shownSel;
  shownSel = JSON.stringify(V.sel);
  root.closest(".content")?.classList.toggle("mb-page", V.screen !== "pick");
  root.replaceChildren(
    ...(
      V.screen === "pick" ? [pick()] : [
        head(),
        V.tab === "code" ? code() : h(
          "div",
          {class: "mb-box"},
          h(
            "div",
            {class: "mb-ws" + (beside() ? "" : " mb-noprops")},
            tree(),
            V.tab === "measures" ? h("div", {class: "mb-mid"}, measures(), M(V.sel.k === "m" && V.sel.id) ? null : askBox()) : h("div", {class: "mb-mid"}, diagram(), askBox()),
            beside() ? right() : null
          )
        )
      ]
    )
  );
  const seen = {};
  for (const e of root.querySelectorAll("button, input, select, textarea, summary, [tabindex]")) if (!e.id) {
    const k = "z-" + e.tagName + "-" + (e.getAttribute("aria-label") || e.textContent || "").slice(0, 50).replace(/\s+/g, "_");
    seen[k] = (seen[k] || 0) + 1;
    e.id = k + "-" + seen[k];
  }
  if (V.screen === "work" && V.tab !== "code") {
    if (V.tab === "model") edges();
    rove();
    const n = $(".mb-canvas");
    if (sc && n) n.scrollTo(sc[0], sc[1]);
    if (ts) $(".mb-tree").scrollTop = ts;
    if (rs && same && $(".mb-right")) $(".mb-right").scrollTop = rs;
    answer();
  }
  if (scrollY !== top) scrollTo(scrollX, top);
  if (id) {
    const e = document.getElementById(id) || (next && document.getElementById(next)) || document.getElementById("mb-props-head");
    if (e) {
      e.focus({preventScroll: true});
      if (pos && "setSelectionRange" in e) try { e.setSelectionRange(pos[0], pos[1]); } catch (x) {}
    }
  }
}
const sel = (s) => {
  if (V.tab === "measures" && !is(s) && s.k === "m") V.asking = false;      // (what was asked of another measure doesn't stand under this one)
  V.sel = s;
  V.props = true;
  const mf = s.k === "m" && (M(s.id) || {}).folder;
  if (mf) mf.split("/").forEach((_, i, a) => { V.open["f:" + a.slice(0, i + 1).join("/")] = true; });
  if (s.k === "c" || s.k === "d") V.open[s.k === "c" ? s.id.split(".")[0] : (D(s.id) || {}).table] = true;
  draw();
  setTimeout(reveal);
},
  is = (s) => JSON.stringify(V.sel) === JSON.stringify(s);
// what's chosen comes into view in the tree and the diagram, and its properties do when they're below
function reveal() {
  const t = V.sel.k === "t" ? V.sel.id : V.sel.k === "c" ? V.sel.id.split(".")[0] : "",
  c = $(".mb-canvas"),
  n = root.querySelector(".mb-tree .mb-sel"),
  tr = $(".mb-tree"),
  pr = $(".mb-right") || $(".mb-meas .mb-open");
  if (t && c && T(t)) {
    const [x, y] = at(t),
    z = V.zoom;
    if (x * z < c.scrollLeft || (x + BOX) * z > c.scrollLeft + c.clientWidth) c.scrollLeft = Math.max(0, x * z - 20);
    if (y * z < c.scrollTop || y * z + 60 > c.scrollTop + c.clientHeight) c.scrollTop = Math.max(0, y * z - 20);
  }
  if (n && tr) {
    const a = n.getBoundingClientRect(),
    b = tr.getBoundingClientRect();
    if (a.top < b.top || a.bottom > b.bottom) tr.scrollTop += a.top - b.top - b.height / 3;
  }
  if (pr) { const b = pr.getBoundingClientRect(); if (b.top > innerHeight - 120 || b.bottom < 60) pr.scrollIntoView({block: "center"}); } }
const badge = () => {
  const b = $("#mb-badge");
  if (!b) return;
  b.textContent = dirty() ? (mid ? "Changed, not saved" : "Not saved yet") : "Saved";
  b.className = "mb-badge" + (dirty() ? " mb-dirty" : "");
  if (pending()) b.textContent = "Text not applied yet";
  if (dirty() && keepFail) b.textContent = "Couldn't keep your changes";
  b.title = dirty() ? (
    keepFail ? `Not kept: ${keepFail}. It's tried again.` : "Your changes are kept for you. Reports, agents and SQL use the saved model."
  ) : "";
  const s = $("#mb-save");
  if (s) s.disabled = !dirty();
};

// ── 1: tables ──
function tableList(chosen, upd, skip = []) {
  const sure = new Set(X.certified || []);                     // (certified ones only, until the switch is off)
  if (V.sure === undefined) V.sure = sure.size > 0;
  const old = new Set(X.older || []), shown = V.older ||= new Set();   // (a data product's older versions, and the schemas that show them)
  let q = "";
  const box = h("div", {class: "mb-list", tabindex: "0", role: "region", "aria-label": "Tables"}),
    fill = () => {
      const groups = {}, older = {};
      for (const t of X.tables) if (!skip.includes(t) && t.toLowerCase().includes(q) && (!V.sure || sure.has(t) || chosen.has(t))) {
        const g = t.split(".").slice(0, 2).join("."), rows = groups[g] ||= [];
        if (old.has(t) && !chosen.has(t)) { older[g] = (older[g] || 0) + 1; if (!shown.has(g)) continue; }
        rows.push(t);
      }
      box.replaceChildren(
        ...Object.entries(groups).flatMap(
          ([g, ts]) => [
            h("b", {}, g),
            ...ts.map(
              t => h(
                "label",
                {},
                h(
                  "input",
                  {
                    type: "checkbox",
                    id: "pk-" + t,
                    value: t,
                    checked: chosen.has(t),
                    onchange: (e) => { e.target.checked ? chosen.add(t) : chosen.delete(t); upd(); }
                  }
                ),
                t.split(".")[2],
                sure.has(t) ? h("span", {class: "badge success"}, (X.by_product || []).includes(t) ? "in a certified product" : "Certified") : null
              )
            ),
            older[g] ? h("div", {class: "mb-older"}, h("button", {type: "button", class: "mb-link", "data-older": g, "aria-expanded": String(shown.has(g)), onclick: () => {
              shown.has(g) ? shown.delete(g) : shown.add(g); fill();
              [...box.querySelectorAll("[data-older]")].find(b => b.dataset.older === g)?.focus();
            }}, shown.has(g) ? "Hide older versions" : `Show ${older[g]} older version${older[g] === 1 ? "" : "s"}`)) : null
          ].filter(Boolean)
        )
      );
      if (!box.children.length) box.append(
        h(
          "p",
          {class: "muted", style: "padding:10px;margin:0"},
          X.tables.length ? (V.sure ? "No certified table like that: turn the switch off to pick from everything." : "No table like that.") : "This workspace has no tables yet: load or make some in a lakehouse first."
        )
      );
    };
  fill();
  return [
    sure.size ? h(
      "label",
      {class: "pick-sure"},
      h("input", {type: "checkbox", id: "pk-sure", checked: V.sure, onchange: (e) => { V.sure = e.target.checked; fill(); }}),
      h("span", {}, h("strong", {}, "Certified tables only"), " ", h("small", {class: "muted"}, "turn it off to pick from everything"))
    ) : null,
    X.tables.length > 8 ? h(
      "input",
      {
        type: "search",
        id: "pk-q",
        "aria-label": "Find a table",
        placeholder: "Find a table",
        oninput: (e) => { q = e.target.value.trim().toLowerCase(); fill(); }
      }
    ) : null,
    box
  ];
}
function pick() {
  const b = h("button", {class: "mb-main", id: "mb-draft", onclick: make}),
    note = h("p", {class: "muted", role: "status", style: "margin:0"}),
    count = h("h2", {id: "mb-picked", tabindex: "-1"}), picked = h("ul", {"aria-labelledby": "mb-picked"}),
    drop = (t, i) => {
      V.pick.delete(t);
      const c = document.getElementById("pk-" + t);
      if (c) c.checked = false;
      upd();
      (picked.querySelectorAll("button")[Math.min(i, V.pick.size - 1)] || count).focus();
    },
    upd = () => {
      const n = V.pick.size;
      count.textContent = `Picked (${n})`;
      picked.replaceChildren(...[...V.pick].map((t, i) => h("li", {},
        h("div", {}, t.split(".")[2], h("small", {class: "muted"}, t.split(".").slice(0, 2).join("."))),
        h("button", {class: "mb-unpick", "aria-label": `Leave out ${t}`, title: "Leave out", disabled: !!V.busy, onclick: () => drop(t, i)}, "×"))));
      if (!n) picked.append(h("li", {class: "muted"}, "Nothing yet: tick tables in the list."));
      b.textContent = V.busy || `Make a draft from ${n} table${n === 1 ? "" : "s"}`;
      b.disabled = !n || n > 30 || !!V.busy;
      note.textContent = V.busy ? "Looking at the columns and the data…" : n > 30 ? "At most 30 tables." : "";
    };
  const list = tableList(V.pick, upd); upd();
  return h(
    "section",
    {class: "mb-card mb-pick"},
    h("div", {class: "mb-head"}, h("h1", {}, "New semantic model"), h("span", {class: "mb-sp"}), menus.share),
    h(
      "p",
      {class: "muted"},
      "Pick the tables. Poldrix looks at their columns and their data, and proposes how they relate and what to measure. You decide what stays."
    ),
    h(
      "label",
      {},
      "Name",
      h(
        "input",
        {
          id: "mb-name",
          value: S.name,
          placeholder: "sales",
          maxlength: "63",
          style: "max-width:24ch",
          oninput: (e) => S.name = clean(e.target.value),
          onchange: (e) => e.target.value = S.name
        }
      ),
      h("small", {class: "muted", style: "font-weight:400"}, "Small letters, digits and _")
    ),
    list[0], h("div", {class: "mb-pick2"}, h("div", {}, list.slice(1)), h("div", {class: "mb-picked"}, count, picked,
    V.error ? h("div", {class: "mb-ev mb-b", role: "alert"}, V.error) : null,
    b, note,
    h(
      "button",
      {class: "mb-link", disabled: !!V.busy, onclick: () => { V.screen = "work"; V.tab = "code"; codeText = ""; draw(); loadCode(); }},
      "Write it as YAML"
    )))
  );
}
async function make() {
  V.busy = "Making a draft…"; V.error = ""; draw();
  try {
    const r = await post("columns", {tables: [...V.pick], taken: []});
    S.d = {...EMPTY(), tables: r.tables};
    cols = r.columns;
    const g = await post("suggest", {definition: S.d});
    sug = g.suggestions;
    rows = g.rows;
    V.error = "";
    if (g.problems.length) toast(g.problems[0]);
    lay(true);
    V.screen = "work";
    V.tab = "model";                                 // (what was found is mostly how the tables relate)
    V.sel = {k: "sug"};
    if (S.d.tables.length) V.open[S.d.tables[0].name] = true;
    later();
  } catch (e) { V.error = e.message; }
  V.busy = ""; drawNow(); fit(); if (!V.error) { $("#mb-props-head")?.focus({preventScroll: true}); later(); }
}
async function find() {
  if (V.busy) return;
  V.busy = "find";
  draw();
  try {
    const g = await post("suggest", {definition: S.d});
    sug = g.suggestions;
    rows = {...rows, ...g.rows};
    V.sel = {k: "sug"};
    if (!sug.length) toast("Nothing new found");
    lay();
    later();
  } catch (e) { toast(e.message); }
  V.busy = "";
  draw();
}

// ── the header ──
const menus = {share: document.getElementById("mb-share"), more: document.getElementById("mb-more"), used: document.querySelector(".mb-used")};      // (the page's own: templates/semantic.html)
function head() {
  const tab = (k, l) => h(
    "button",
    {
      id: "mb-tab-" + k,
      "aria-pressed": String(V.tab === k),
      onclick: async () => {
        if (V.tab === k) return;
        if (V.tab === "code" && !await applyCode()) return;
        V.tab = k;
        pref("view", k);
        draw();
        if (k === "code") loadCode();
        else if (k === "model" && !V.byHand) fit();
      }
    },
    l
  );
  const e = h(
    "div",
    {class: "mb-head"},
    h("h1", {}, mid ? "Semantic model" : "New semantic model"),
    h(
      "input",
      {
        id: "mb-name",
        "aria-label": "Name",
        value: S.name,
        placeholder: "name, e.g. sales",
        maxlength: "63",
        disabled: !X.write,
        onchange: (v) => change(() => S.name = clean(v.target.value))
      }
    ),
    X.write ? h("span", {id: "mb-badge", class: "mb-badge"}) : h("span", {class: "mb-badge"}, "You can ask it"),
    menus.used,
    h("span", {class: "mb-sp"}),
    h("span", {class: "mb-seg", role: "group", "aria-label": "How it's shown"}, tab("measures", "Measures"), tab("model", "Diagram"), tab("code", "Code")),
    h(
      "span",
      {class: "mb-head-acts"},
      X.write ? [
        h("button", {id: "mb-undo", disabled: !undo.length, onclick: undoOne}, "Undo"),
        h("button", {id: "mb-save", onclick: () => save()}, "Save")
      ] : null,
      menus.share,
      X.write ? h("button", {class: "mb-main", id: "mb-publish", onclick: publish}, "Save and publish") : null,
      menus.more
    ));
  queueMicrotask(badge); return e;
}
const undoOne = () => { if (!undo.length) return; back(undo.pop()); draw(); later(); };
addEventListener(
  "keydown",
  (e) => {
    if (!X.write || V.screen !== "work" || !(e.ctrlKey || e.metaKey) || e.altKey || over.querySelector("dialog")) return;
    const k = e.key.toLowerCase();
    if (k === "s") { e.preventDefault(); if (dirty()) save(); } else if (
      k === "z" && !e.shiftKey && !e.target.closest?.("input, textarea, select")
    ) { e.preventDefault(); undoOne(); }
  }
);
async function save(force, stay) {
  if (!await applyCode()) { if (V.tab !== "code") { V.tab = "code"; draw(); applyCode(); } return false; } document.activeElement?.blur?.();
  const empty = S.d.measures.find(m => !m.expression.trim());
  if (empty) {
    unfinished(
      `${empty.name} has no formula yet.`,
      {k: "m", id: empty.name},
      d => d.measures = d.measures.filter(m => m.name !== empty.name)
    );
    return false;
  }
  if (!S.name.trim()) { toast("Give the model a name first"); $("#mb-name")?.focus(); return false; }
  const b = $("#mb-save"); if (b) { b.disabled = true; b.textContent = "Checking…"; } clearTimeout(dt); dt = 0;
  try {
    const was = state(),
    r = await post("", {name: S.name, definition: S.d, base: force ? 0 : base}, `${P}/models${mid ? "/" + mid : ""}`);
    const fresh = !mid;
    mid = r.id;
    base = r.base;
    saved = was;
    draw();
    later();
    if (fresh) {
      history.replaceState(history.state, "", r.url);
      if (!stay) {
        try { sessionStorage.setItem("poldrix-mb-ask", JSON.stringify([mid, V.ask, V.sel])); } catch (e) {}
        if (!dirty()) { if (sug.length) await keep(); location.replace(r.url); return true; }
      }
    }
    toast("Saved. Reports, agents and SQL use it from now on.");
    return true;
  }
  catch (e) {
    if (b) { b.textContent = "Save"; b.disabled = false; }
    later();
    if (e.data && e.data.conflict) {
      ask2("Somebody else saved it", e.message + " Saving yours replaces what they made.", "Replace it with mine", () => save(true));
      return false;
    }
    const m = /^(Measure|Dimension|View) ([a-z0-9_]+):/.exec(e.message);
    if (m) unfinished(e.message, {k: {Measure: "m", Dimension: "d", View: "v"}[m[1]], id: m[2]});
    else problem(e.message);
    return false;
  }
}
function unfinished(t, where, remove) {
  const d = dialog(
    h(
      "form",
      {
        onsubmit: (e) => {
          e.preventDefault();
          d.close();
          V.tab = where.k === "m" ? "measures" : "model";
          V.sel = where;
          V.props = true;
          drawNow();
          document.getElementById("mb-fx")?.focus();
          reveal();
        }
      },
      h("h1", {}, "It wasn't saved"),
      h("div", {class: "mb-ev mb-b"}, t),
      h("small", {class: "muted"}, "Your changes are kept."),
      h(
        "div",
        {class: "mb-row"},
        h("button", {class: "mb-main"}, "Go to it"),
        remove ? h(
          "button",
          {type: "button", onclick: () => { d.close(); change(d2 => { remove(d2); V.sel = {k: "sug"}; }); }},
          "Remove it"
        ) : null,
        h("button", {type: "button", onclick: () => d.close()}, "Close")
      )
    )
  );
}
function problem(t) {
  dialog(
    h(
      "form",
      {method: "dialog"},
      h("h1", {}, "It wasn't saved"),
      h("div", {class: "mb-ev mb-b"}, t),
      h("small", {class: "muted"}, "Your changes are kept."),
      h("div", {class: "mb-row"}, h("button", {class: "mb-main"}, "OK"))
    )
  );
}
function dialog(content) {
  over.querySelector("dialog")?.remove();
  const from = document.activeElement,
  d = h(
    "dialog",
    {
      class: "mb",
      "aria-labelledby": "mb-dialog-head",
      onclose: () => { d.remove(); (from && from.isConnected ? from : from && from.id && document.getElementById(from.id))?.focus?.(); }
    },
    content
  );
  d.querySelector("h1").id = "mb-dialog-head";
  over.append(d);
  d.showModal();
  return d;
}
function ask2(t, text, yes, fn) {
  const d = dialog(
    h(
      "form",
      {onsubmit: (e) => { e.preventDefault(); d.close(); fn(); }},
      h("h1", {}, t),
      h("p", {style: "margin:0"}, text),
      h("div", {class: "mb-row"}, h("button", {class: "mb-main"}, yes), h("button", {type: "button", onclick: () => d.close()}, "Cancel"))
    )
  );
}
async function publish() {
  if (!await applyCode()) return;
  const facts = [...new Set(S.d.measures.filter(m => m.table).map(m => m.table))];
  const d = dialog(
    h(
      "form",
      {
        onsubmit: async (e) => {
          e.preventDefault();
          const lh = d.querySelector("#pb-l").value,
          sc = d.querySelector("#pb-s").value;
          const b = d.querySelector(".mb-main");
          b.disabled = true;
          b.textContent = "Saving…";
          d.close();
          if ((dirty() || !mid) && !await save(false, true)) return;
          const f = h(
            "form",
            {method: "post", action: `${P}/models/${mid}/publish`},
            h("input", {name: "lakehouse", value: lh}),
            h("input", {name: "schema", value: sc})
          );
          f.hidden = true;
          document.body.append(f);
          f.submit();
        }
      },
    h("h1", {}, "Save and publish"),
      h("p", {class: "muted", style: "margin:0"}, "Saving always comes first. Then these views are made, for reports and SQL:"),
      h(
        "ul",
        {style: "margin:0"},
        facts.map(t => h("li", {}, h("code", {}, `${S.name || "model"}_${t}`), " with the measures of " + t)),
        S.d.views.map(v => h("li", {}, h("code", {}, v.name)))
      ),
    h(
      "label",
      {},
      "Lakehouse",
      h(
        "select",
        {id: "pb-l"},
        X.lakehouses.map(
          l => h("option", {selected: l === (X.published.lakehouse || (S.d.tables[0] || {table: ""}).table.split(".")[0])}, l)
        )
      )
    ),
      h("label", {}, "Schema", h("input", {id: "pb-s", required: true, pattern: "[a-z][a-z0-9_]*", value: X.published.schema || "models"})),
      h(
        "div",
        {class: "mb-row"},
        h("button", {class: "mb-main", id: "mb-publish-go"}, "Save and publish"),
        h("button", {type: "button", onclick: () => d.close()}, "Cancel")
      )));
}

// ── the tree ──
// display folders: the items without one first, then each folder (Revenue/Margins nests), open while finding
function byFolder(items, node, path = "") {      // (Revenue/Margins is Margins inside Revenue)
  const here = items.filter(x => (x.folder || "") === path), deeper = {};
  for (const x of items) {
    const f = x.folder || "";
    if (f !== path && (path === "" || f.startsWith(path + "/"))) {
      const name = f.slice(path ? path.length + 1 : 0).split("/")[0];
      (deeper[name] = deeper[name] || []).push(x);
    }
  }
  return [here.map(node), Object.keys(deeper).sort().map(name => { const full = path ? path + "/" + name : name;
    return h(
      "details",
      {class: "mb-folder", open: !!V.open["f:" + full] || !!V.find, ontoggle: (e) => { if (!V.find) V.open["f:" + full] = e.target.open; }},
      h("summary", {}, h("i", {"aria-hidden": "true"}, "▸"), name, h("small", {class: "muted"}, ` (${deeper[name].length})`)),
        byFolder(deeper[name], node, full));
      })];
}
const H = (n) => (S.d.hierarchies || []).find(x => x.name === n);
function newHier() {
  let name = "hierarchy",
  i = 2;
  while (H(name)) name = "hierarchy_" + i++;
  change(d => { d.hierarchies = [...(d.hierarchies || []), {name, levels: []}]; V.sel = {k: "hh", id: name}; V.props = true; });
}
function pHier(id) {
  const x = H(id); if (!x) return pSug(); const fl = fields().filter(f => !x.levels.includes(f));
  const elsewhere = (f) => (S.d.hierarchies || []).filter(y => y !== x && y.levels.includes(f)).map(y => y.name);
  const lvl = (f, i) => h(
    "li",
    {class: "mb-row"},
    h("span", {style: "flex:1"}, f, elsewhere(f).length ? h("small", {class: "muted"}, ` also in ${elsewhere(f).join(", ")}`) : null),
    h(
      "button",
      {
        class: "mb-link mb-tiny",
        "aria-label": "Move " + f + " up",
        disabled: i === 0,
        onclick: () => change(() => { x.levels.splice(i - 1, 0, x.levels.splice(i, 1)[0]); })
      },
      "↑"
    ),
    h(
      "button",
      {
        class: "mb-link mb-tiny",
        "aria-label": "Move " + f + " down",
        disabled: i === x.levels.length - 1,
        onclick: () => change(() => { x.levels.splice(i + 1, 0, x.levels.splice(i, 1)[0]); })
      },
      "↓"
    ),
    h("button", {class: "mb-link mb-tiny", "aria-label": "Remove " + f, onclick: () => change(() => { x.levels.splice(i, 1); })}, "×"));
  const named = fl.filter(f => !f.includes(".")),
    byTable = S.d.tables.map(t => [t.name, fl.filter(f => f.startsWith(t.name + "."))]).filter(([, l]) => l.length);
  return [
    h("h2", {}, "Hierarchy"),
    lbl(
      "Name",
      h(
        "input",
        {
          id: "hh-n",
          value: id,
          onchange: (e) => {
            const v = clean(e.target.value);
            if (v === id) return draw();
            if (!v || H(v)) return wrong(e.target, v ? "There's a hierarchy called that already." : "Give it a name.");
            change(() => { x.name = v; V.sel = {k: "hh", id: v}; });
          }
        }
      )
    ),
    h("small", {class: "muted"}, "Broadest level first. In Ask, click a value to see the next level down."),
    x.levels.length ? h("ol", {class: "mb-levels"}, x.levels.map(lvl)) : null,
    lbl(
      "Add a level",
      h(
        "select",
        {
          id: "hh-add",
          disabled: x.levels.length >= 6,
          onchange: (e) => { if (e.target.value) change(() => x.levels.push(e.target.value)); }
        },
      h("option", {value: ""}, x.levels.length >= 6 ? "Six levels at most" : "a field…"),
      named.length ? h("optgroup", {label: "Fields"}, named.map(f => h("option", {}, f))) : null,
        byTable.map(([t, l]) => h("optgroup", {label: t}, l.map(f => h("option", {value: f}, f.slice(t.length + 1))))))),
    x.levels.length < 2 ? h("small", {class: "muted"}, "Add at least two levels, broadest first: e.g. region, then country, then city.") : null,
    h(
      "button",
      {
        id: "hh-ask",
        disabled: x.levels.length < 2,
        onclick: () => {
          V.ask.by = [x.levels[0]];
          V.ask.drill = [];
          toAsk();
          toast(`Ask now groups by ${x.levels[0]}. Click a value to drill down.`);
        }
      },
      "Open in Ask"
    ),
    gone(d => d.hierarchies = d.hierarchies.filter(y => y !== x))];
}
// drilling: a stack of steps (column, hierarchy, the field and value it came from, the filter it added); Up undoes the last step
// of that column only: filters typed by hand stay. A column drilled once keeps to its hierarchy.
const stack = () => (V.ask.drill = (V.ask.drill || []).filter(d => V.ask.by[d.i] === d.to));
const hierOf = (i, f) => { const st = stack().filter(d => d.i === i).pop(); const hs = S.d.hierarchies || [];
  return (st && hs.find(x => x.name === st.hier)) || hs.find(
    x => { const k = x.levels.indexOf(f); return k >= 0 && k < x.levels.length - 1; }
  );
  };
const nextLevel = (f, i = -1) => {
  const x = hierOf(i, f);
  if (!x) return "";
  const k = x.levels.indexOf(f),
  to = k >= 0 && k < x.levels.length - 1 ? x.levels[k + 1] : "";
  return to && !V.ask.by.includes(to) ? to : "";
};
function drillDown(i, value, shown) {
  const a = V.ask, f = a.by[i], x = hierOf(i, f), to = nextLevel(f, i); if (!to) return;
  const filter = {field: f, op: "=", value: String(value), drill: true};
  a.f = a.f.concat([filter]);
  a.by[i] = to;
  a.drill = [...stack(), {i, hier: x.name, from: f, to, value: String(value), shown: String(shown ?? value)}];
  V.status = `${shown ?? value}, by ${to}`; V.focus = "drill-up"; draw();
}
function drillUp(i) {
  const st = stack().filter(d => d.i === i).pop(); if (!st) return; const a = V.ask;
  a.by[i] = st.from; const k = a.f.findIndex(y => y.drill && y.field === st.from && y.value === st.value); if (k >= 0) a.f.splice(k, 1);
  a.drill = a.drill.filter(d => d !== st); V.status = `By ${st.from}`; V.focus = "drill-first"; draw();
}
function tree() {
  const n = (s, i, t, extra = {}, flat = true) => h(
    "button",
    {
      class: "mb-node" + (flat ? " mb-flat" : "") + (is(s) ? " mb-sel" : "") + (extra.hid ? " mb-hid" : ""),
      "aria-current": is(s) ? "true" : null,
      id: "n-" + s.k + "-" + (s.id || ""),
      draggable: extra.drag ? "true" : null,
      ondragstart: extra.drag ? (e) => e.dataTransfer.setData("text/plain", extra.drag) : () => {},
      oncontextmenu: extra.menu || (() => {}),
      onclick: () => sel(s)
    },
    h("i", {"aria-hidden": "true"}, i),
    t
  );
  const colN = (t, c, ty) => {
    const f = t + "." + c;
    return n({k: "c", id: f}, icon(ty), c, {hid: hidden(f), drag: "c:" + f, menu: (e) => menu(e, f)}, false);
  };
  const many = S.d.tables.length > 5 || S.d.measures.length > 15, hit = (x) => !many || !V.find || x.toLowerCase().includes(V.find);
  return h(
    "nav",
    {class: "mb-card mb-side mb-tree", "aria-label": "Model", onkeydown: treeKey},
    many ? h(
      "input",
      {
        type: "search",
        id: "mb-find-in",
        "aria-label": "Find in the model",
        placeholder: "Find in the model",
        value: V.find || "",
        oninput: (e) => { V.find = e.target.value.trim().toLowerCase(); drawNow(); }
      }
    ) : null,
    sug.length ? n({k: "sug"}, "✦", `${sug.length} suggestion${sug.length > 1 ? "s" : ""} to review`) : X.write ? h(
      "button",
      {class: "mb-link", id: "mb-find", disabled: !!V.busy || !S.d.tables.length, onclick: find},
      V.busy === "find" ? "Looking…" : "✦ Find suggestions"
    ) : null,
    h(
      "h2",
      {},
      "Measures",
      X.write ? h("button", {class: "mb-link", id: "mb-new-measure", onclick: () => newMeasure(facts()[0] || "", "")}, "+ New") : null
    ),
      S.d.measures.length ? byFolder(
        S.d.measures.filter(m => hit(m.name)),
        (m) => n(
          {k: "m", id: m.name},
          m.expression.trim() ? "fx" : "!",
          m.expression.trim() ? m.name : m.name + " (no formula yet)",
          {drag: "m:" + m.name}
        )
      ) : h("small", {class: "muted"}, "None yet"),
    h("h2", {}, "Tables", X.write ? h("button", {class: "mb-link", id: "mb-add-tables", onclick: addTables}, "+ Add") : null),
      S.d.tables.filter(
        t => hit(t.name) || Object.keys(cols[t.name] || {}).some(hit) || S.d.dimensions.some(x => x.table === t.name && hit(x.name))
      ).map(
        t => h(
          "details",
          {open: !!V.open[t.name] || !!V.find, ontoggle: (e) => { if (!V.find) V.open[t.name] = e.target.open; }},
          h("summary", {id: "sum-" + t.name}, t.name),
          n({k: "t", id: t.name}, "›", "About this table", {}, false),
          S.d.dimensions.filter(x => x.table === t.name && (hit(x.name) || hit(t.name))).map(
            x => n({k: "d", id: x.name}, "ƒ", x.name, {drag: "c:" + x.name}, false)
          ),
          Object.entries(cols[t.name] || {}).filter(([c]) => hit(c) || hit(t.name)).map(([c, ty]) => colN(t.name, c, ty))
        )
      ),
    h("h2", {}, "Relationships"),
      S.d.relationships.length ? S.d.relationships.map(
        r => {
          const btn = n({k: "r", id: r.from + ">" + r.to}, r.inactive ? "┄" : "—", `${r.from} → ${r.to.split(".")[0]}`);
          if (r.inactive) btn.append(h("span", {class: "mb-in-pill"}, "inactive"));
          return btn;
        }
      ) : h("small", {class: "muted"}, "None yet"),
    h("h2", {}, "Hierarchies", X.write ? h("button", {class: "mb-link", id: "mb-new-hier", onclick: newHier}, "+ New") : null),
    (S.d.hierarchies || []).length ? S.d.hierarchies.map(x => n({k: "hh", id: x.name}, "≡", x.name)) : h(
      "small",
      {class: "muted"},
      X.write ? "Drill paths, e.g. year → quarter → month" : "None"
    ),
    h("h2", {}, "Views"),
      S.d.views.length ? S.d.views.map(v => n({k: "v", id: v.name}, "▤", v.name)) : h(
        "small",
        {class: "muted"},
        "Ask something, then keep it as a view"
      ));
}
// one stop for Tab in the tree; the arrows move in it
const treeItems = () => [...root.querySelectorAll(".mb-tree .mb-node, .mb-tree summary")].filter(e => e.offsetParent !== null);
function rove() {
  const all = treeItems(),
  on = all.find(e => e === document.activeElement) || all.find(e => e.classList.contains("mb-sel")) || all[0];
  all.forEach(e => e.tabIndex = e === on ? 0 : -1);
}
function treeKey(e) {
  const all = treeItems(),
  i = all.indexOf(e.target.closest(".mb-node, summary"));
  if (i < 0) return;
  const d = e.target.closest("details");
  let to = {ArrowDown: all[i + 1], ArrowUp: all[i - 1], Home: all[0], End: all[all.length - 1]}[e.key];
  if (e.target.tagName === "SUMMARY" && (e.key === "ArrowRight" || e.key === "ArrowLeft")) {
    e.preventDefault();
    d.open = e.key === "ArrowRight";
    setTimeout(rove);
    return;
  }
  if (e.key === "ArrowLeft" && d) to = d.querySelector("summary");
  if (to) { e.preventDefault(); all.forEach(x => x.tabIndex = -1); to.tabIndex = 0; to.focus(); } }
const facts = () => {
  const to = new Set(S.d.relationships.map(r => r.to.split(".")[0])),
  from = new Set(S.d.relationships.map(r => r.from.split(".")[0])),
  f = S.d.tables.map(t => t.name).filter(t => !to.has(t) && (from.has(t) || !S.d.relationships.length));
  return f.length ? f : S.d.tables.map(t => t.name);
};
const free = (n) => { let x = n.slice(0, 55), i = 2; while (M(x) || D(x)) x = n.slice(0, 55) + "_" + i++; return x; },
  clean = (n) => { const x = n.trim().toLowerCase().replace(/[^a-z0-9_]+/g, "_"); return /^[a-z]/.test(x) ? x : x ? "m_" + x : ""; };
function newMeasure(t, e, n = "new_measure", f = ",.2f", use) {
  const name = free(clean(n));
  change(
    d => {
      d.measures.push({name, table: e.includes("[") ? "" : t, expression: e, format: f, description: "", ...(use ? {use: [use]} : {})});
      V.sel = {k: "m", id: name};
      V.props = true;
    }
  );
  if (!e) document.getElementById("mb-fx")?.focus();
  setTimeout(reveal);
}
function newField(t, e, n) {
  const name = free(clean(n));
  change(
    d => {
      d.dimensions.push({name, table: t, expression: e, description: ""});
      V.sel = {k: "d", id: name};
      V.props = true;
      V.open[t] = true;
    }
  );
}
const hide = (f) => change(d => d.hidden = hidden(f) ? d.hidden.filter(x => x !== f) : [...(d.hidden || []), f]);
const acts = (f) => {
  const i = f.indexOf("."),
  t = f.slice(0, i),
  c = f.slice(i + 1),
  ty = (cols[t] || {})[c],
  q = ident(c);
  return [
    isNum(ty) ? ["Measure: sum", () => newMeasure(t, `sum(${q})`, "total_" + c, /int/.test(ty) ? ",.0f" : ",.2f")] : null,
    isNum(ty) ? ["Measure: average", () => newMeasure(t, `avg(${q})`, "average_" + c)] : null,
    ["Measure: count distinct", () => newMeasure(t, `count(DISTINCT ${q})`, "distinct_" + c, ",.0f")],
    isDate(ty) ? ["Field: its month", () => newField(t, `date_trunc('month', ${q})`, c + "_month")] : null,
    isDate(ty) ? ["Field: its year", () => newField(t, `year(${q})`, c + "_year")] : null,
    ["Field made of it", () => newField(t, q, c + "_field")],
    [hidden(f) ? "Show in field lists" : "Hide from field lists", () => hide(f)]
  ].filter(Boolean);
};
function menu(e, f) {
  if (!X.write) return;
  e.preventDefault();
  over.querySelector(".mb-menu")?.remove();
  const from = e.currentTarget,
  close = () => { m.remove(); (from.isConnected ? from : document.getElementById(from.id))?.focus?.(); },
  m = h(
    "div",
    {
      class: "mb-menu",
      role: "menu",
      onkeydown: (v) => {
        const all = [...m.children],
        i = all.indexOf(document.activeElement);
        if (v.key === "Escape" || v.key === "Tab") { v.preventDefault(); v.stopPropagation(); close(); } else if (
          v.key === "ArrowDown" || v.key === "ArrowUp"
        ) { v.preventDefault(); all[(i + (v.key === "ArrowDown" ? 1 : all.length - 1)) % all.length].focus(); }
      },
      style: `left:${Math.min(e.clientX, innerWidth - 210)}px;top:${Math.min(e.clientY, innerHeight - 250)}px`
    },
    [...acts(f), ["Group by it in Ask", () => addBy(f)]].map(
      ([l, fn]) => h("button", {role: "menuitem", onclick: () => { m.remove(); fn(); }}, l)
    )
  );
  over.append(m);
  m.querySelector("button").focus();
}
addEventListener("click", (e) => { if (!e.target.closest(".mb-menu")) over.querySelector(".mb-menu")?.remove(); });
function addTables() {
  const chosen = new Set(),
    b = h("button", {class: "mb-main", disabled: true}, "Add"),
    upd = () => { b.disabled = !chosen.size || chosen.size + S.d.tables.length > 30; b.textContent = `Add ${chosen.size || ""}`.trim(); };
  const d = dialog(
    h(
      "form",
      {
        onsubmit: async (e) => {
          e.preventDefault();
          b.disabled = true;
          try {
            const r = await post("columns", {tables: [...chosen], taken: S.d.tables.map(t => t.name)});
            cols = {...cols, ...r.columns};
            d.close();
            change(m => { m.tables.push(...r.tables); lay(); });
            find();
          } catch (x) { d.close(); toast(x.message); }
        }
      },
      h("h1", {}, "Add tables"),
      tableList(chosen, upd),
      h("div", {class: "mb-row"}, b, h("button", {type: "button", onclick: () => d.close()}, "Cancel"))
    )
  );
}

// ── the diagram ──
const BOX = 184, MAXC = 14;
function shownCols(t) {
  const all = Object.keys(cols[t] || {});
  if (V.wide[t] || all.length <= MAXC) return all;
  const used = new Set(
    [...S.d.relationships, ...sug.filter(s => s.kind === "rel").map(s => s.item)].flatMap(r => [r.from, r.to]).filter(
      f => f.startsWith(t + ".")
    ).map(f => f.slice(t.length + 1))
  );
  const out = all.filter((c, i) => used.has(c) || i < MAXC - 4);
  return out;
}
const tall = (t) => 32 + shownCols(t).length * 24 + (Object.keys(cols[t] || {}).length > MAXC ? 22 : 0);
function lay(all) {          // a place for the boxes that have none: what's counted in the middle, the rest around it
  if (all) S.d.layout = {};
  const L = S.d.layout ||= {},
    rel = [...S.d.relationships, ...sug.filter(s => s.kind === "rel").map(s => s.item)],
    to = new Set(rel.map(r => r.to.split(".")[0])),
    todo = S.d.tables.map(t => t.name).filter(t => !L[t]);
  if (!todo.length) return;
  const fs = todo.filter(t => !to.has(t) && rel.some(r => r.from.startsWith(t + "."))),
    rest = todo.filter(t => !fs.includes(t)),
    gap = 46 + 8 * Math.min(6, rel.length > 8 ? 6 : 0),
    W = BOX + gap,
    wings = Math.max(1, Math.ceil(rest.length / 8)),
    xs = {left: [], right: []};
  for (let i = 0; i < wings; i++) { xs.left.unshift(16 + i * W); xs.right.push(16 + (wings + 1 + i) * W); }
  const mid = 16 + wings * W,
    y = {};
  const floor = (x) => y[x] ??= Math.max(
    16,
    ...Object.entries(L).filter(([t, p]) => T(t) && p[0] < x + BOX && p[0] + BOX > x).map(([t, p]) => p[1] + tall(t) + 22)
  );
  const put = (t, x) => { L[t] = [x, floor(x)]; y[x] += tall(t) + 22; };
  for (const t of fs) put(t, mid);
  for (const t of rest) {
    const c = [...xs.left, ...xs.right].sort((a, b) => (floor(a) + Math.abs(a - mid) / 8) - (floor(b) + Math.abs(b - mid) / 8));
    put(t, c[0]);
  }
}
let sized = false;
function fit() {
  const c = $(".mb-canvas");
  if (!c) return;
  const [w, hh] = bounds();
  V.zoom = Math.max(.55, Math.min(1, (c.clientWidth - 6) / w, hh > 900 ? 1 : (c.clientHeight - 6) / hh));
  drawNow();
}
function whole() {
  const c = $(".mb-canvas"),
  [w, hh] = bounds();
  V.zoom = Math.max(.3, Math.min(1, (c.clientWidth - 6) / w, (c.clientHeight - 6) / hh));
  V.byHand = true;
  drawNow();
}
let rt;
new ResizeObserver(
  () => {
    clearTimeout(rt);
    rt = setTimeout(
      () => {
        if (!V.byHand && V.screen === "work" && V.tab === "model") {
          const c = $(".mb-canvas");
          if (c && Math.abs(c.clientWidth - (V.lastW || 0)) > 30) { V.lastW = c.clientWidth; fit(); }
        }
      },
      200
    );
  }
).observe(root);
const at = (t) => (S.d.layout || {})[t] || [0, 0];
function bounds() {
  let w = 300,
  hh = 120;
  for (const t of S.d.tables) { const [x, y] = at(t.name); w = Math.max(w, x + BOX + 20); hh = Math.max(hh, y + tall(t.name) + 20); }
  return [w, hh];
}
function diagram() {
  if (S.d.tables.some(t => !(S.d.layout || {})[t.name])) { const was = state() === saved; lay(); if (was) saved = state(); }
  const [w, hh] = bounds(),
    st = h("div", {class: "mb-stage", style: `width:${w}px;height:${hh}px;transform:scale(${V.zoom})`});
  st.append(svgE("svg", {"aria-hidden": "true"}));
  for (const {name: t} of S.d.tables) {
    const all = Object.entries(cols[t] || {}),
    vis = shownCols(t);
    st.append(
      h(
        "div",
        {class: "mb-tbl" + (is({k: "t", id: t}) ? " mb-sel" : ""), style: `left:${at(t)[0]}px;top:${at(t)[1]}px`},
        h(
          "header",
          {onpointerdown: (e) => move(e, t)},
          h("span", {title: T(t).table}, t),
          h("small", {}, time().startsWith(t + ".") ? "dates" : rows[t] != null ? rows[t].toLocaleString("en-US") : "")
        ),
        all.filter(([c]) => vis.includes(c)).map(
          ([c, ty]) => h(
            "div",
            {
              class: "mb-col" + (hidden(t + "." + c) ? " mb-hid" : ""),
              "data-f": t + "." + c,
              title: ty,
              onpointerdown: (e) => link(e, t + "." + c),
              oncontextmenu: (e) => menu(e, t + "." + c)
            },
            h("span", {}, c),
            h("small", {}, icon(ty))
          )
        ),
        all.length > MAXC ? h(
          "button",
          {id: "w-" + t, onclick: () => { V.wide[t] = !V.wide[t]; draw(); }},
          vis.length < all.length ? `${all.length - vis.length} more` : "Fewer"
        ) : null
      )
    );
  }
  const z = (v) => { V.zoom = Math.max(.3, Math.min(1.4, v)); V.byHand = true; drawNow(); };
  return h(
    "section",
    {class: "mb-card mb-dia", "aria-label": "Diagram"},
    h(
      "div",
      {
        class: "mb-canvas",
        tabindex: "0",
        role: "region",
        "aria-label": "Diagram of the tables",
        style: `height:${V.high || Math.round(Math.max(260, Math.min(Math.max(460, innerHeight - 250), hh * V.zoom + 16)))}px`,
        onpointerdown: pan,
        onpointerup: (e) => { if (Math.abs(e.currentTarget.offsetHeight - (V.drawn || 0)) > 2) V.high = e.currentTarget.offsetHeight; },
        onwheel: (e) => {
          if (!(e.ctrlKey || e.metaKey)) return;
          e.preventDefault();
          V.byHand = true;
          z(V.zoom * (e.deltaY < 0 ? 1.08 : .93));
        }
      },
      h("div", {class: "mb-size", style: `width:${w * V.zoom}px;height:${hh * V.zoom}px`}, st)
    ),
    h(
      "div",
      {class: "mb-legend"},
      X.write ? h("span", {}, "Drag a column onto another to relate them") : null,
      h("span", {}, "— active"),
      h("span", {}, "- - inactive"),
      sug.some(s => s.kind === "rel") ? h("span", {}, "··· suggested") : null,
      h("span", {}, "∗ many, 1 one"),
      h("span", {style: "flex:1"}),
      h(
        "span",
        {class: "mb-zoom"},
        X.write ? h(
          "button",
          {class: "mb-tiny", id: "z-lay", title: "Give every table a place", onclick: () => change(() => lay(true))},
          "Arrange"
        ) : null,
        h("button", {class: "mb-tiny", id: "z-out", "aria-label": "Smaller", onclick: () => z(V.zoom - .15)}, "−"),
        h("button", {class: "mb-tiny", id: "z-fit", onclick: whole}, "Fit"),
        h("button", {class: "mb-tiny", id: "z-in", "aria-label": "Larger", onclick: () => z(V.zoom + .15)}, "+")
      )
    )
  );
}
function anchor(f, other) {
  const i = f.indexOf("."),
  t = f.slice(0, i),
  c = f.slice(i + 1),
  [x, y] = at(t),
  r = at(other.split(".")[0])[0] > x,
  n = shownCols(t).indexOf(c);
  return [x + (r ? BOX : 0), y + (n < 0 ? 16 : 31 + n * 24 + 12), r ? 1 : -1];
}
const curve = (a, b) => {
  const d = Math.max(40, Math.abs(a[0] - b[0]) / 2);
  return `M${a[0]} ${a[1]} C${a[0] + d * a[2]} ${a[1]} ${b[0] + d * b[2]} ${b[1]} ${b[0]} ${b[1]}`;
};
function edges() { const svg = $(".mb-stage svg"); if (!svg) return; svg.replaceChildren();
  for (const [r, p] of [...S.d.relationships.map(r => [r, 0]), ...sug.filter(s => s.kind === "rel").map(s => [s.item, s])]) {
    if (!T(r.from.split(".")[0]) || !T(r.to.split(".")[0])) continue;
    const a = anchor(r.from, r.to),
    b = anchor(r.to, r.from),
    d = curve(a, b),
    on = p ? V.hot === p.title : is({k: "r", id: r.from + ">" + r.to}),
    far = S.d.relationships.length > 8 && (
      (V.sel.k === "t" && r.from.split(".")[0] !== V.sel.id && r.to.split(".")[0] !== V.sel.id) || (V.sel.k === "r" && !on)
    );
    svg.append(
      svgE("path", {d, class: "mb-rel" + (p ? " mb-prop" : r.inactive ? " mb-in" : "") + (on ? " mb-sel" : "") + (far ? " mb-far" : "")})
    );
    const hit = svgE("path", {d, class: "mb-hit"});
    hit.addEventListener(
      "click",
      () => {
        if (p) { V.hot = p.title; sel({k: "sug"}); root.querySelector(".mb-sug.mb-sel")?.scrollIntoView({block: "nearest"}); } else sel(
          {k: "r", id: r.from + ">" + r.to}
        );
      }
    );
    svg.append(hit, svgE("text", {x: a[0] + a[2] * 8 - 3, y: a[1] - 5}, "∗"), svgE("text", {x: b[0] + b[2] * 9 - 3, y: b[1] - 5}, "1"));
  } }
function drag(mv, up) {
  const end = (v, off) => {
    removeEventListener("pointermove", mv);
    removeEventListener("pointerup", ok);
    removeEventListener("pointercancel", no);
    removeEventListener("keydown", esc, true);
    up(off);
  },
  ok = (v) => end(v, false),
  no = (v) => end(v, true),
  esc = (v) => { if (v.key === "Escape") { v.preventDefault(); end(v, true); } };
  addEventListener("pointermove", mv);
  addEventListener("pointerup", ok);
  addEventListener("pointercancel", no);
  addEventListener("keydown", esc, true);
}
function pan(e) {
  if (e.button || e.pointerType === "touch" || e.target.closest(".mb-tbl, .mb-hit")) return;
  const c = e.currentTarget,
  b = c.getBoundingClientRect();
  if (e.clientX > b.left + c.clientWidth || e.clientY > b.top + c.clientHeight - 16) { V.drawn = c.offsetHeight; return; }
  V.drawn = c.offsetHeight;
  const s = [e.clientX, e.clientY, c.scrollLeft, c.scrollTop];
  drag((v) => c.scrollTo(s[2] - v.clientX + s[0], s[3] - v.clientY + s[1]), () => {});
}
function move(e, t) {
  if (e.button) return;
  e.preventDefault();
  const s = [e.clientX, e.clientY],
  o = [...at(t)],
  was = snap(),
  el = e.currentTarget.parentNode;
  let m = 0;
  drag(
    (v) => {
      if (!X.write || (!m && Math.hypot(v.clientX - s[0], v.clientY - s[1]) < 4)) return;
      m = 1;
      S.d.layout[t] = [
        Math.max(0, Math.round(o[0] + (v.clientX - s[0]) / V.zoom)),
        Math.max(0, Math.round(o[1] + (v.clientY - s[1]) / V.zoom))
      ];
      el.style.left = at(t)[0] + "px";
      el.style.top = at(t)[1] + "px";
      edges();
    },
    (off) => {
      if (off) { if (m) { S.d.layout[t] = o; draw(); } return; }
      if (!m) return sel({k: "t", id: t});
      undo.push(was);
      draw();
      later();
    }
  );
}
function link(e, f) {
  if (e.button) return;
  if (e.pointerType === "touch") {
    const el = e.currentTarget;
    el.addEventListener("click", () => sel({k: "c", id: f}), {once: true});
    return;
  }
  e.preventDefault();
  const me = e.currentTarget.getBoundingClientRect(),
  st = $(".mb-stage"),
  p = svgE("path", {class: "mb-rel mb-sel"}),
  start = [e.clientX, e.clientY];
  let m = 0,
  over = null;
  drag(
    (v) => {
      if (!X.write || (!m && Math.hypot(v.clientX - start[0], v.clientY - start[1]) < 5)) return;
      if (!m) { m = 1; $(".mb-stage svg").append(p); }
      const r = st.getBoundingClientRect(),
      z = V.zoom;
      p.setAttribute(
        "d",
        `M${((v.clientX > me.left + me.width / 2 ? me.right : me.left) - r.left) / z} ${(me.top + me.height / 2 - r.top) / z} L${(v.clientX - r.left) / z} ${(v.clientY - r.top) / z}`
      );
      over?.classList.remove("mb-drop");
      over = document.elementFromPoint(v.clientX, v.clientY)?.closest(".mb-col");
      over?.classList.add("mb-drop");
    },
    (off) => {
      over?.classList.remove("mb-drop");
      p.remove();
      if (off) return;
      if (!m) return sel({k: "c", id: f});
      if (over) relate(f, over.dataset.f);
    }
  );
  }
async function relate(a, b) {
  const t = (f) => f.split(".")[0],
    ref = (f) => T(t(f)).table + f.slice(f.indexOf("."));
  if (t(a) === t(b)) return toast("A table can't be related to itself. Add it twice, under another name.");
  if (S.d.relationships.some(r => (r.from === a && r.to === b) || (r.from === b && r.to === a))) return toast("They're related already");
  toast("Looking at the data…");
  try {
    const g = await post("evidence", {a: ref(a), b: ref(b)});
    if (g.swapped) [a, b] = [b, a];
    const off = S.d.relationships.some(r => !r.inactive && t(r.from) === t(a) && t(r.to) === t(b));
    proof[a + ">" + b] = g;
    change(
      d => {
        d.relationships.push({from: a, to: b, ...(off ? {inactive: true} : {})});
        sug = sug.filter(s => !(s.kind === "rel" && (s.item.from === a || s.item.from === b) && (s.item.to === b || s.item.to === a)));
        V.sel = {k: "r", id: a + ">" + b};
        V.props = true;
      }
    );
    toast(off ? "Made inactive: these two tables have an active relationship already" : g.text);
  } catch (e) { toast(e.message); }
}
const proof = {};

// ── properties ──
function right() {
  const s = V.sel,
  b = ({sug: pSug, m: pMeasure, r: pRel, t: pTable, c: pCol, v: pView, d: pField, hh: pHier}[s.k] || pSug)(s.id);
  const e = h("aside", {class: "mb-card mb-side mb-right", "aria-label": "Properties"},
    h("button", {class: "mb-link mb-x", id: "mb-props-x", "aria-label": "Close the properties", onclick: () => { V.props = false; if (!sug.length) V.sel = {k: "sug"}; draw(); }}, "×"),
    h("fieldset", {disabled: !X.write}, b)),
  t = e.querySelector("h2");
  if (t) { t.id = "mb-props-head"; t.tabIndex = -1; }
  return e;
}
const ev = (t, k = "") => h("div", {class: "mb-ev" + (k ? " mb-" + k : "")}, t),
  lbl = (t, e) => h("label", {}, t, e),
  gone = (f, t = "Remove") => h("button", {class: "mb-bad", id: "p-rm", onclick: () => change(d => { f(d); V.sel = {k: "sug"}; })}, t);
const desc = (x, id) => lbl(
  "What it is",
  h("input", {id, value: x.description || "", maxlength: "500", onchange: (e) => change(() => x.description = e.target.value)})
);
function accept(s, d) {
  const x = copy(s.item);
  if (s.kind === "rel") {
    const t = (f) => f.split(".")[0];
    if (d.relationships.some(r => !r.inactive && t(r.from) === t(x.from) && t(r.to) === t(x.to))) x.inactive = true;
    d.relationships.push(x);
  } else if (s.kind === "date") d.time = x;
  else if (s.kind === "measure") { x.name = free(x.name); d.measures.push(x); } else d.hidden = [...new Set([...(d.hidden || []), ...x])];
}
function pSug() {
  if (!sug.length) return [
    h("h2", {}, "Nothing selected"),
    h(
      "small",
      {class: "muted"},
      X.write ? "Click a measure, table, column or line to change it." : "Click a measure, table, column or line to see what it is."
    )
  ];
  const left = () => toast(sug.length ? `${sug.length} left` : "All suggestions are done"),
    drop = (s) => { change(() => sug = sug.filter(y => y !== s)); left(); },
    one = (s) => { change(d => { accept(s, d); sug = sug.filter(y => y !== s); }); left(); },
    light = (s, on) => { const t = on ? s.title : ""; if (V.hot !== t && s.kind === "rel") { V.hot = t; edges(); } };
  return [
    h(
      "div",
      {class: "mb-row"},
      h("h2", {}, `${sug.length} suggestion${sug.length > 1 ? "s" : ""}`),
      h("span", {style: "flex:1"}),
      h(
        "button",
        {
          class: "mb-main",
          id: "mb-accept",
          onclick: () => change(
            d => {
              sug.forEach(s => accept(s, d));
              sug = [];
              const m = d.measures[0];
              if (m) { V.sel = {k: "m", id: m.name}; if (!V.ask.m.length) V.ask.m = [m.name]; }
            }
          )
        },
        "Accept all"
      )
    ),
    h("small", {class: "muted"}, "Found by looking at names, types and the data. No AI."),
    sug.map(
      (s, i) => h(
        "div",
        {
          class: "mb-sug" + (V.hot === s.title ? " mb-sel" : ""),
          onmouseenter: () => light(s, true),
          onmouseleave: () => light(s, false),
          onfocusin: () => light(s, true),
          onfocusout: () => light(s, false)
        },
        h("b", {}, {rel: "Relationship", date: "Dates", measure: "Measure", hide: "Tidy up"}[s.kind]),
        h("code", {}, s.title),
        h("small", {class: s.sure ? "muted" : "mb-ev mb-w"}, s.why),
        h(
          "div",
          {class: "mb-row"},
          h(
            "button",
            {
              id: "s-y-" + i,
              "data-next": "s-y-" + Math.max(0, i - 1),
              class: "mb-tiny",
              "aria-label": "Accept " + s.title,
              onclick: () => one(s)
            },
            "Accept"
          ),
          h(
            "button",
            {
              id: "s-n-" + i,
              "data-next": "s-n-" + Math.max(0, i - 1),
              class: "mb-link",
              "aria-label": "Drop " + s.title,
              onclick: () => drop(s)
            },
            "Drop"
          )
        )
      )
    )
  ];
}
function pRel(id) {
  const r = S.d.relationships.find(x => x.from + ">" + x.to === id);
  if (!r) return pSug();
  const t = (f) => f.split(".")[0],
    out = h("div", {}),
    used = S.d.measures.filter(m => (m.use || []).includes(r.from)).map(m => m.name),
    say = (g) => out.replaceChildren(
      ev(g.text + (g.rows && g.found < g.rows ? " The rest have no match, and come as empty." : ""), g.rows && g.found < g.rows ? "w" : "")
    );
  if (proof[id]) say(proof[id]);
  else if (X.write) {
    out.append(h("small", {class: "muted"}, "Looking at the data…"));
    post("evidence", {a: T(t(r.from)).table + r.from.slice(r.from.indexOf(".")), b: T(t(r.to)).table + r.to.slice(r.to.indexOf("."))}).then(
      g => {
        proof[id] = g;
        say(g);
        if (g.swapped) out.replaceChildren(ev(`${r.to} has duplicates: rows would be counted twice. Turn it around or remove it.`, "b"));
      }
    ).catch(e => out.replaceChildren(ev(e.message, "b")));
  }
  return [
    h("h2", {}, "Relationship"),
    h("div", {}, "Many ", h("code", {}, r.from)),
    h("div", {}, "One ", h("code", {}, r.to)),
    out,
    h(
      "label",
      {class: "mb-ck"},
      h(
        "input",
        {
          type: "checkbox",
          id: "r-act",
          checked: !r.inactive,
          onchange: (e) => {
            if (e.target.checked && S.d.relationships.some(x => x !== r && !x.inactive && t(x.from) === t(r.from) && t(x.to) === t(r.to))) {
              e.target.checked = false;
              return toast("Make the other relationship between these tables inactive first");
            }
            if (e.target.checked && used.length) {
              e.target.checked = false;
              return toast(`${used.join(", ")} choose it as an inactive one`);
            }
            change(() => { if (e.target.checked) delete r.inactive; else r.inactive = true; });
          }
        }
      ),
      "Active: followed by itself"
    ),
    r.inactive ? [
      h("small", {class: "muted"}, "Only measures that choose it count along it."),
      h(
        "button",
        {
          id: "r-m",
          onclick: () => {
            const c = r.from.split(".")[1],
            of = S.d.measures.filter(m => m.table === t(r.from) && !m.use),
            t0 = of.find(m => V.ask.m.includes(m.name) && /[.]2f/.test(m.format)) || of.find(m => /[.]2f/.test(m.format)) || of[0];
            newMeasure(
              t(r.from),
              t0 ? t0.expression : "count(*)",
              (t0 ? t0.name : "rows") + "_by_" + c.replace(/_?(key|id|date)$/, "") ,
              t0 ? t0.format : ",.0f",
              r.from
            );
          }
        },
        "New measure that uses it"
      )
    ] : null,
    used.length ? h("small", {class: "muted"}, "Used by " + used.join(", ")) : gone(
      d => d.relationships = d.relationships.filter(x => x !== r)
    )
  ];
}
const inFormula = (e, t) => new RegExp(`\\b${t}\\.`).test(e);
function pTable(n) {
  const t = T(n);
  if (!t) return pSug();
  const deps = [...S.d.measures.filter(m => m.table === n || inFormula(m.expression, n)), ...S.d.dimensions.filter(x => x.table === n)].map(
    x => x.name
  ),
    dcols = Object.entries(cols[n] || {}).filter(([, ty]) => isDate(ty)).map(([c]) => n + "." + c),
    mine = dcols.includes(time()) || (D(time()) || {}).table === n;
  const rename = (v) => {
    const x = clean(v);
    if (x === n) return draw();
    if (!x || T(x)) return wrong($("#t-n"), x ? "There's a table called that already." : "Give it a name.");
    const f = (s) => s.startsWith(n + ".") ? x + s.slice(n.length) : s,
    rx = new RegExp(`(^|[^\\w."])${n}\\.`, "g");
    change(
      d => {
        t.name = x;
        for (const r of d.relationships) { r.from = f(r.from); r.to = f(r.to); }
        for (const m of [...d.measures, ...d.dimensions]) {
          if (m.table === n) m.table = x;
          m.expression = m.expression.replace(rx, `$1${x}.`);
          if (m.use) m.use = m.use.map(f);
        }
        if (d.time) d.time.date = f(d.time.date);
        d.hidden = (d.hidden || []).map(f);
        d.views.forEach(w => w.by = w.by.map(f));
        (d.hierarchies || []).forEach(hh => hh.levels = hh.levels.map(f));
        if (d.layout && d.layout[n]) { d.layout[x] = d.layout[n]; delete d.layout[n]; }
        cols[x] = cols[n];
        rows[x] = rows[n];
        delete cols[n];
        V.ask.by = V.ask.by.map(f);
        V.ask.f.forEach(y => y.field = f(y.field));
        sug = [];
        V.open[x] = V.open[n];
        V.sel = {k: "t", id: x};
      }
    );
  };
  return [
    h("h2", {}, "Table"),
    lbl("Called", h("input", {id: "t-n", value: n, onchange: (e) => rename(e.target.value)})),
    h("small", {class: "muted"}, t.table, rows[n] != null ? ` · ${rows[n].toLocaleString("en-US")} rows` : ""),
    desc(t, "t-d"),
    dcols.length ? h(
      "div",
      {class: "mb-sug", id: "mb-time"},
      h(
        "label",
        {class: "mb-ck"},
        h(
          "input",
          {
            type: "checkbox",
            id: "t-on",
            checked: mine,
            onchange: (e) => change(
              d => { if (e.target.checked) d.time = {date: dcols[0], offer: ["ytd", "py", "yoy"]}; else delete d.time; V.ask.time = [""]; }
            )
          }
        ),
        h("b", {}, "Its dates are the model's dates")
      ),
      mine ? [
        dcols.length > 1 ? lbl(
          "Date",
          h(
            "select",
            {id: "t-dc", onchange: (e) => change(d => d.time.date = e.target.value)},
            dcols.map(c => h("option", {selected: c === time()}, c))
          )
        ) : null,
        h("small", {class: "muted"}, "Offer every measure as:"),
        h(
          "div",
          {class: "mb-row"},
          Object.entries(X.times).map(
            ([k, l]) => h(
              "button",
              {
                class: "mb-tog",
                id: "o-" + k,
                "aria-pressed": String(offer().includes(k)),
                onclick: () => change(
                  d => {
                    d.time.offer = offer().includes(k) ? offer().filter(x => x !== k) : [...offer(), k];
                    V.ask.time = V.ask.time.filter(x => !x || d.time.offer.includes(x));
                    if (!V.ask.time.length) V.ask.time = [""];
                  }
                )
              },
              l
            )
          )
        )
      ] : h("small", {class: "muted"}, "Every measure can then be asked over time.")
    ) : null,
    h(
      "div",
      {class: "mb-row"},
      h("small", {class: "muted"}, "Move its box"),
      [["←", -40, 0, "left"], ["→", 40, 0, "right"], ["↑", 0, -40, "up"], ["↓", 0, 40, "down"]].map(
        ([a, x, y, w]) => h(
          "button",
          {
            class: "mb-tiny",
            id: "mv-" + w,
            "aria-label": "Move its box " + w,
            onclick: () => { change(d => { const p = at(n); d.layout[n] = [Math.max(0, p[0] + x), Math.max(0, p[1] + y)]; }); reveal(); }
          },
          a
        )
      )
    ),
      h(
        "div",
        {class: "mb-row"},
        h("button", {id: "t-m", onclick: () => newMeasure(n, "", "new_measure")}, "New measure"),
        h("button", {id: "t-f", onclick: () => newField(n, Object.keys(cols[n] || {}).map(ident)[0] || "", "new_field")}, "New field")
      ),
      h("h2", {}, "Columns"),
      h("small", {class: "muted"}, "Ticked ones are in the field lists, also for data agents."),
      Object.keys(cols[n] || {}).map(
        c => h(
          "label",
          {class: "mb-ck"},
          h("input", {type: "checkbox", id: "s-" + n + "." + c, checked: !hidden(n + "." + c), onchange: () => hide(n + "." + c)}),
          c
        )
      ),
      deps.length ? h("small", {class: "muted"}, "Can't be removed: used by " + deps.slice(0, 6).join(", ")) : gone(
        d => {
          d.tables = d.tables.filter(x => x.name !== n);
          d.relationships = d.relationships.filter(r => r.from.split(".")[0] !== n && r.to.split(".")[0] !== n);
          d.hidden = (d.hidden || []).filter(x => !x.startsWith(n + "."));
      d.hierarchies = (d.hierarchies || []).map(
        hh => ({...hh, levels: hh.levels.filter(v => !v.startsWith(n + ".") && (d.dimensions.find(y => y.name === v) || {}).table !== n)})
      ).filter(hh => hh.levels.length >= 2);
      if (d.layout) delete d.layout[n];
      if (time().startsWith(n + ".")) delete d.time;
      d.measures.forEach(
        m => {
          if (m.use) { m.use = m.use.filter(u => d.relationships.some(r => r.from === u && r.inactive)); if (!m.use.length) delete m.use; }
        }
      );
      d.views.forEach(v => v.by = v.by.filter(b => !b.startsWith(n + ".")));
      V.ask.by = V.ask.by.filter(b => !b.startsWith(n + "."));
      V.ask.f = V.ask.f.filter(y => !y.field.startsWith(n + "."));
      sug = sug.filter(s => !JSON.stringify(s.item).includes(`"${n}.`) && s.item.table !== n && s.kind !== "hide");
      },
        "Remove from the model")];
}
const peeks = {},
  likelyTo = (f) => {
    const t = f.split(".")[0],
    c = f.slice(t.length + 1).replace(/_/g, ""),
    score = (x) => {
      const d = x.slice(x.indexOf(".") + 1).replace(/_/g, "");
      return c === d ? 0 : d.length > 2 && (c.endsWith(d) || d.endsWith(c)) ? 1 : c.includes(
        x.split(".")[0].replace(/_/g, "").replace(/^dim|s$/g, "")
      ) && /^(id|key)$/.test(d) ? 1 : 2;
    };
    return S.d.tables.filter(u => u.name !== t).flatMap(u => Object.keys(cols[u.name] || {}).map(d => u.name + "." + d)).sort(
      (a, b) => score(a) - score(b)
    );
  };
function pCol(f) {
  const i = f.indexOf("."),
    t = f.slice(0, i),
    c = f.slice(i + 1),
    ty = (cols[t] || {})[c];
  if (!T(t) || !ty) return pSug();
  const out = h("div", {}),
    ref = T(t).table,
    k = ref + "." + c,
    say = (p) => {
      const dist = Math.min(p.distinct, p.rows);
      out.replaceChildren(
        h(
          "small",
          {class: "muted"},
          `About ${dist.toLocaleString("en-US")} different values in ${p.rows.toLocaleString("en-US")} rows${p.filled < p.rows ? `, ${(p.rows - p.filled).toLocaleString("en-US")} empty` : ""}.`
        ),
        h(
          "div",
          {},
          h("small", {class: "muted"}, "For example "),
          ...p.values.slice(0, 6).flatMap((v, idx) => [idx ? ", " : "", h("span", {class: "mb-nowrap"}, String(v))])
        )
      );
    };
  if (peeks[k]) say(peeks[k]);
  else if (X.write) post("peek", {table: ref, column: c}).then(p => say(peeks[k] = p)).catch(e => out.replaceChildren(ev(e.message, "b")));
  return [
    h("h2", {}, c),
    h("small", {class: "muted"}, `${t} · ${ty}`),
    out,
    lbl(
      "What it is",
      h(
        "input",
        {
          id: "c-d",
          value: (T(t).columns || {})[c] || "",
          maxlength: "300",
          onchange: (e) => change(
            () => { T(t).columns = {...(T(t).columns || {}), [c]: e.target.value}; if (!e.target.value.trim()) delete T(t).columns[c]; }
          )
        }
      )
    ),
    h(
      "div",
      {class: "mb-row"},
      acts(f).map(([l, fn], n) => h("button", {class: "mb-tiny", id: l === "Field: its month" ? "a-month" : "a-" + n, onclick: fn}, l)),
      h("button", {class: "mb-tiny", id: "a-by", onclick: () => addBy(f)}, "Group by it in Ask")
    ),
    lbl(
      "Relate to",
      h(
        "select",
        {id: "c-rel", onchange: (e) => { const v = e.target.value; e.target.value = ""; if (v) relate(f, v); }},
        h("option", {value: ""}, "choose a column"),
        likelyTo(f).map(x => h("option", {}, x))
      )
    )
  ];
}
function pField(id) {
  const x = D(id);
  if (!x) return pSug();
  const out = h("div", {"aria-live": "polite"}),
    used = S.d.views.filter(v => v.by.includes(id)).map(v => v.name).concat(
      time() === id ? ["the model's date"] : [],
      (S.d.hierarchies || []).filter(x => x.levels.includes(id)).map(x => "hierarchy " + x.name)
    ),
    fx = h("textarea", {id: "mb-fx", spellcheck: "false", "aria-label": "Formula"}, x.expression);
  let n = 0,
    first = true;
  const live = async () => {
    const me = ++n;
    const d = copy(S.d);
    (d.dimensions.find(y => y.name === id) || {}).expression = fx.value;
    try {
      const r = await post("field", {definition: d, name: id});
      if (me === n) out.replaceChildren(ev(`${r.type}. For example ${r.values.join(", ") || "nothing"}`));
    } catch (e) { if (me === n) out.replaceChildren(ev(e.message, "b")); }
  };
  let lt;
  fx.addEventListener(
    "input",
    () => {
      clearTimeout(lt);
      lt = setTimeout(live, 500);
      if (first) { undo.push(snap()); first = false; }
      x.expression = fx.value;
      later();
      badge();
      const u = $("#mb-undo");
      if (u) u.disabled = false;
      answer();
    }
  );
  if (X.write) live();
  return [
    h("h2", {}, "Field"),
    lbl(
      "Name",
      h(
        "input",
        {
          id: "d-n",
          value: id,
          onchange: (e) => {
            const v = clean(e.target.value);
            if (v === id) return draw();
            if (!v || M(v) || D(v)) return wrong(e.target, v ? "There's a measure or field called that already." : "Give it a name.");
            change(
              d => {
                x.name = v;
                d.views.forEach(w => w.by = w.by.map(b => b === id ? v : b));
                (d.hierarchies || []).forEach(hh => hh.levels = hh.levels.map(l => l === id ? v : l));
                if (time() === id) d.time.date = v;
                V.ask.by = V.ask.by.map(b => b === id ? v : b);
                V.ask.f.forEach(y => { if (y.field === id) y.field = v; });
                V.sel = {k: "d", id: v};
              }
            );
          }
        }
      )
    ),
    lbl(
      "Of table",
      h(
        "select",
        {id: "d-t", onchange: (e) => change(() => x.table = e.target.value)},
        S.d.tables.map(t => h("option", {selected: t.name === x.table}, t.name))
      )
    ),
    lbl("Formula", h("div", {class: "mb-fx"}, fx)),
    out,
    desc(x, "d-d"),
    h("button", {id: "a-by", onclick: () => addBy(id)}, "Group by it in Ask"),
    used.length ? h("small", {class: "muted"}, "Used by " + used.join(", ")) : gone(
      d => {
        d.dimensions = d.dimensions.filter(y => y !== x);
        V.ask.by = V.ask.by.filter(b => b !== id);
        V.ask.f = V.ask.f.filter(y => y.field !== id);
      }
    )
  ];
}
function pView(n) {
  const v = S.d.views.find(x => x.name === n);
  if (!v) return pSug();
  return [
    h("h2", {}, "View"),
    lbl(
      "Name",
      h(
        "input",
        {
          id: "v-n",
          value: n,
          onchange: (e) => {
            const x = clean(e.target.value);
            if (x === n) return draw();
            if (!x || S.d.views.some(y => y.name === x)) return wrong(
              e.target,
              x ? "There's a view called that already." : "Give it a name."
            );
            change(() => { v.name = x; V.sel = {k: "v", id: x}; });
          }
        }
      )
    ),
    h("div", {}, h("small", {class: "muted"}, "Measures "), v.measures.map(label).join(", ")),
    h("div", {}, h("small", {class: "muted"}, "By "), v.by.join(", ") || "nothing"),
    h(
      "div",
      {class: "mb-row"},
      h(
        "button",
        {
          id: "v-o",
          onclick: () => {
            V.ask = {
              m: [...new Set(v.measures.map(x => x.split("@")[0]))],
              by: [...v.by],
              time: [...new Set(v.measures.map(x => x.split("@")[1] || ""))],
              f: []
            };
            toAsk();
          }
        },
        "Open in Ask"
      ),
      h(
        "button",
        {id: "v-u", disabled: !tokens().length, onclick: () => change(() => { v.measures = tokens(); v.by = [...V.ask.by]; })},
        "Make it what's in Ask"
      )
    ),
    gone(d => d.views = d.views.filter(x => x !== v))
  ];
}
const tableOf = {},
  FORMATS = [[",.2f", "1,234.56"], [",.0f", "1,235"], [".1%", "12.3%"], ["$,.2f", "$1,234.56"], ["$,.0f", "$1,235"], ["", "as it is"]],
  FN = ["sum(", "avg(", "count(", "count(DISTINCT ", "min(", "max(", "nullif(", "coalesce(", "round(", "approx_distinct("];
function sample(f) {                    // a number as this format writes it; one that isn't known shows its code
  const known = FORMATS.find(x => x[0] === (f || "")), m = /^(\$?)(,?)(?:\.(\d))?([df%])$/.exec(f || "");
  if (known || !m) return known ? known[1] : f;
  const pct = m[4] === "%", places = m[4] === "d" ? 0 : m[3] === undefined ? 6 : +m[3];
  return m[1] + (pct ? 12.3456 : 1234.56).toLocaleString("en-US", {minimumFractionDigits: places, maximumFractionDigits: places, useGrouping: !!m[2]}) + (pct ? "%" : "");
}
function folderBox(x, id) {
  const known = [...new Set(S.d.measures.map(y => y.folder).filter(Boolean))].sort();
  return [
    lbl(
      "Display folder",
      h("input", {id, value: x.folder || "", placeholder: "e.g. Revenue", list: id + "-l", maxlength: "130", "aria-describedby": id + "-h",
    onchange: (e) => {
      const v = e.target.value.split("/").map(p => p.trim()).filter(Boolean).join("/");
      change(() => { if (v) x.folder = v; else delete x.folder; });
    }})),
    h(
      "small",
      {class: "muted", id: id + "-h"},
      "Leave it empty to list it at the top. Use / for a folder inside a folder (Revenue/Margins)."
    ),
    h("datalist", {id: id + "-l"}, known.map(f => h("option", {value: f})))];
}
function pMeasure(id, wide) {      // (wide: in its row of the list, else beside the diagram)
  const m = M(id);
  if (!m) return pSug();
  const ed = (k, v) => change(() => m[k] = v),
    out = h("div", {"aria-live": "polite"}),
    ac = h("div", {class: "mb-ac", id: "mb-ac", role: "listbox", "aria-label": "Suggestions", hidden: true});
  let list = [],
    on = 0,
    n = 0,
    lt;
  const fx = h(
    "textarea",
    {
      id: "mb-fx",
      spellcheck: "false",
      "aria-label": "Formula",
      role: "combobox",
      "aria-autocomplete": "list",
      "aria-controls": "mb-ac",
      "aria-expanded": "false",
      placeholder: "sum(amount) or [sales] - [cost]"
    },
    m.expression
  ),
    isCalc = () => /\[[^\]]+\]/.test(fx.value);
  const live = async () => {
    const me = ++n;
    if (!fx.value.trim()) return out.replaceChildren(
      h("small", {class: "muted"}, "Write a formula" + (X.ai ? ", or describe it below." : "."))
    );
    const d = copy(S.d),
    x = d.measures.find(y => y.name === id);
    if (!x) return;
    x.expression = fx.value;
    if (isCalc()) { x.table = ""; delete x.use; } else if (!x.table) x.table = tableOf[id] || "";
    if (!isCalc() && !x.table) return out.replaceChildren(ev("Choose a table under Counts rows of.", "b"));
    if (/\w\s*\[[^\]]+\]/.test(fx.value)) return out.replaceChildren(
      ev("[square brackets] name measures. Write a column by its name only: sum(salesamount), not SUM(Sales[Amount]).", "b")
    );
    out.style.opacity = .55;
    try {
      const r = await post("value", {definition: d, name: id});
      if (me !== n) return;
      const mx = Math.max(...r.years.map(y => Math.abs(y.value || 0)), 0) || 1;
      out.replaceChildren(
        h("small", {style: "color:var(--ok)"}, "Valid. Now:"),
        h("div", {class: "mb-live"}, r.value),
        ...r.years.map(
          y => h(
            "div",
            {class: "mb-row"},
            h("small", {class: "muted", style: "width:38px"}, String(y.year)),
            h("span", {class: "mb-bar", style: `width:${Math.max(2, 110 * Math.abs(y.value || 0) / mx)}px`}),
            h("small", {}, y.shown)
          )
        )
      );
    } catch (e) {
      if (me === n) {
        const bare = /^\s*("?[a-z_][\w$]*"?)\s*$/i.exec(fx.value);
        out.replaceChildren(
          ev(e.message, "b"),
          ...(
            bare && /added up/.test(e.message) ? [
              h(
                "button",
                {class: "mb-tiny", id: "m-sum", onclick: () => { fx.value = `sum(${bare[1]})`; commit(); live(); }},
                `Use sum(${bare[1]})`
              )
            ] : []
          )
        );
      }
    }
    if (me === n) out.style.opacity = 1;
    };
  let first = true;
  const commit = () => {
    if (fx.value === m.expression) return;
    if (first) { undo.push(snap()); first = false; }
    m.expression = fx.value;
    if (isCalc()) { if (m.table) tableOf[id] = m.table; m.table = ""; delete m.use; } else if (!m.table && tableOf[id]) m.table = tableOf[
      id
    ];
    later();
    badge();
    answer();
    const u = $("#mb-undo");
    if (u) u.disabled = false;
    const t = $("#m-t"), cur = $("#mb-cur-fx");
    if (t) t.value = m.table;
    if (cur) cur.replaceChildren(written(m));
  };
  const popup = (w) => {
    ac.hidden = !list.length;
    ac._w = w;
    fx.setAttribute("aria-expanded", String(!ac.hidden));
    if (list.length) fx.setAttribute("aria-activedescendant", "ac-" + on);
    else fx.removeAttribute("aria-activedescendant");
    ac.replaceChildren(
      ...list.map(
        (x, i) => h(
          "button",
          {
            type: "button",
            tabindex: "-1",
            role: "option",
            id: "ac-" + i,
            "aria-selected": String(i === on),
            class: i === on ? "mb-on" : "",
            onmousedown: (e) => { e.preventDefault(); ins(x[0], w); }
          },
          x[0],
          h("small", {class: "muted"}, x[1])
        )
      )
    );
  };
  const ins = (t, w) => {
    const p = fx.selectionStart;
    fx.setRangeText(t, p - w.length, p, "end");
    if (t[0] === "[" && fx.value[fx.selectionStart] === "]") fx.setRangeText("", fx.selectionStart, fx.selectionStart + 1, "end");
    list = [];
    popup("");
    commit();
    live();
  };
  const words = () => {
    const w = fx.value.slice(0, fx.selectionStart).match(/\[?[a-z_0-9]*$/i)[0],
    q = w.replace("[", "").toLowerCase();
    list = w ? [
      ...S.d.measures.filter(x => x.name !== id).map(x => ["[" + x.name + "]", "measure"]),
      ...(
        w[0] === "[" ? [] : [
          ...FN.map(x => [x, "function"]),
          ...(m.table ? Object.keys(cols[m.table] || {}).map(c => [ident(c), "column"]) : [])
        ]
      )
    ].filter(x => x[0].replace(/[["]/, "").toLowerCase().startsWith(q) && x[0] !== w).slice(0, 8) : [];
    on = 0;
    popup(w);
  };
  fx.addEventListener("input", () => { clearTimeout(lt); lt = setTimeout(live, 500); commit(); words(); });
  fx.addEventListener("blur", () => { list = []; popup(""); commit(); });
  fx.addEventListener(
    "keydown",
    (e) => {
      if (ac.hidden) return;
      if (e.key === "ArrowDown" || e.key === "ArrowUp") {
        e.preventDefault();
        on = (on + (e.key === "ArrowDown" ? 1 : list.length - 1)) % list.length;
        popup(ac._w);
      } else if (e.key === "Enter") { e.preventDefault(); ins(list[on][0], ac._w); } else if (e.key === "Escape") { list = []; popup(""); }
    }
  );
  const ai = h("input", {id: "m-ai", placeholder: "e.g. average order value", maxlength: "500"}),
    aiOut = h("div", {"aria-live": "polite"});
  let thinking = false;
  const think = async () => {
    if (thinking || !ai.value.trim()) return;
    thinking = true;
    aiOut.replaceChildren(h("small", {class: "muted"}, "Writing a formula…"));
    try {
      const r = await post("words", {definition: S.d, words: ai.value, name: id, current: fx.value});
      aiOut.replaceChildren(
        h(
          "div",
          {class: "mb-sug"},
          h("code", {}, r.expression),
          h("small", {class: "muted"}, `Gives ${r.value}. Nothing changes until you use it; check that it says what you mean.`),
          h(
            "div",
            {class: "mb-row"},
            h(
              "button",
              {onclick: () => change(() => { m.expression = r.expression; m.table = r.table; m.format = r.format; delete m.use; })},
              "Use this formula"
            )
          )
        )
      );
    } catch (e) { aiOut.replaceChildren(ev(e.message, "b")); }
    thinking = false;
  };
  ai.addEventListener("keydown", (e) => { if (e.key === "Enter") { e.preventDefault(); think(); } });
  if (X.write) live();
  else out.append(h("small", {class: "muted"}, "Ask it for its value."));
  const inact = S.d.relationships.filter(r => r.inactive && r.from.split(".")[0] === m.table),
    used = [
      ...S.d.measures.filter(x => x.expression.toLowerCase().includes(`[${id}]`)).map(x => x.name),
      ...S.d.views.filter(v => v.measures.some(x => x.split("@")[0] === id)).map(v => v.name)
    ],
    fm = FORMATS.some(f => f[0] === (m.format || "")) ? FORMATS : [...FORMATS, [m.format, sample(m.format)]];
  const name = lbl(
      "Name",
      h(
        "input",
        {
          id: "m-n",
          value: id,
          onchange: (e) => {
            const v = clean(e.target.value);
            if (!v || (v !== id && (M(v) || D(v)))) return wrong(
              e.target,
              v ? "There's a measure or field called that already." : "Give it a name."
            );
            if (v === id) return draw();
            change(
              d => {
                d.measures.forEach(x => x.expression = x.expression.replaceAll(`[${id}]`, `[${v}]`));
                m.name = v;
                d.views.forEach(w => w.measures = w.measures.map(x => x.split("@")[0] === id ? v + x.slice(id.length) : x));
                V.ask.m = V.ask.m.map(x => x === id ? v : x);
                V.sel = {k: "m", id: v};
              }
            );
            if (used.length) toast("Renamed in " + used.join(", ") + " too");
          }
        }
      )
    ),
    settings = [
      lbl(
        "Counts rows of",
        h(
          "select",
          {id: "m-t", onchange: (e) => change(() => { m.table = e.target.value; delete m.use; if (m.table) tableOf[id] = m.table; })},
          h("option", {value: ""}, "(made of other measures)"),
          S.d.tables.map(t => h("option", {value: t.name, selected: m.table === t.name}, t.name))
        )
      ),
      lbl(
        "Shown as",
        h(
          "select",
          {id: "m-f", onchange: (e) => ed("format", e.target.value)},
          fm.map(([k, x]) => h("option", {value: k, selected: (m.format || "") === k}, x))
        )
      ),
    m.table && inact.length ? lbl(
      "Follows",
      h(
        "select",
        {id: "m-u", onchange: (e) => change(() => { if (e.target.value) m.use = [e.target.value]; else delete m.use; })},
        h("option", {value: ""}, "the active relationships"),
        inact.map(
          r => h(
            "option",
            {value: r.from, selected: (m.use || []).includes(r.from)},
            `${r.from.split(".")[1]} → ${r.to.split(".")[0]} (inactive)`
          )
        )
      )
    ) : null
    ],
    words_ = X.ai ? [
        lbl(
          "Describe it in words",
          h("div", {class: "mb-row", style: "flex-wrap:nowrap"}, ai, h("button", {type: "button", id: "m-w", onclick: think}, "Write"))
        ),
        aiOut
      ] : null,
    usedBy = used.length ? h("small", {class: "muted"}, "Used by " + used.join(", ")) : null,
    rm = used.length ? null : gone(d => { d.measures = d.measures.filter(x => x !== m); V.ask.m = V.ask.m.filter(x => x !== id); }),
    useBadge = (m.use || []).length ? h(
      "div",
      {class: "mb-use-rel"},
      "⤳ Uses inactive relationship: ",
      ...m.use.map(u => {
        const rel = S.d.relationships.find(r => r.from === u);
        return h("code", {}, rel ? `${rel.from} → ${rel.to.split(".")[0]}` : u);
      })
    ) : null,
    formula = lbl("Formula", h("div", {class: "mb-fx"}, fx, ac));
  if (!wide) return [
    h("h2", {}, "Measure"),
    name,
    useBadge,
    formula,
    out,
    settings,
    desc(m, "m-d"),
    folderBox(m, "m-fo"),
    words_,
    usedBy,
    h("div", {class: "mb-row"}, h("button", {id: "m-a", onclick: () => { if (!V.ask.m.includes(id)) V.ask.m.push(id); toAsk(); }}, "Ask it"), rm)
  ];
  const fl = fields(),
    by = h(
      "select",
      {id: "try-by", "aria-label": "Try it by", onchange: (e) => { V.tryBy = e.target.value; }},
      h("option", {value: ""}, "nothing (the total)"),
      fl.map(f => h("option", {selected: f === (V.tryBy ?? S.d.dimensions[0]?.name)}, f))
    ),
    off = (...k) => h("fieldset", {disabled: !X.write}, k);
  return [
    useBadge,
    h(
      "div",
      {class: "mb-wide"},
      off(formula, out),
      h(
        "div",
        {},
        off(lbl(
          "What it means",
          h("input", {id: "m-d", value: m.description || "", maxlength: "500", placeholder: "One-line business meaning", onchange: (e) => ed("description", e.target.value)})
        ), words_),
        h(
          "div",
          {class: "mb-row"},
          h("b", {}, "Try it"),
          h("span", {class: "muted"}, "by"),
          by,
          h("button", {id: "m-a", onclick: () => { V.ask = {m: [id], by: by.value ? [by.value] : [], time: [""], f: []}; toAsk(); }}, "Ask")
        )
      )
    ),
    h(
      "details",
      {class: "mb-more", open: !!V.open["m-more"] || !m.expression.trim() || m.name.startsWith("new_measure") || (!m.table && !isCalc()), ontoggle: (e) => { V.open["m-more"] = e.target.open; }},
      h("summary", {}, "Name, table, format and folder"),
      off(h("div", {class: "mb-grid"}, name, settings, h("div", {}, folderBox(m, "m-fo"))), rm)
    ),
    usedBy,
    V.asking ? askBox() : null
  ];
}

// ── the list of measures ──
const written = (m) => m.expression.trim() ? h("code", {}, m.expression) : h("span", {class: "mb-ev mb-w"}, "no formula yet");
function measures() {
  const many = S.d.tables.length > 5 || S.d.measures.length > 15,
    open = V.sel.k === "m" && V.sel.id,
    list = S.d.measures.filter(m => !many || !V.find || m.name === open || m.name.includes(V.find)),
    shown = (f) => sample(f);
  if (!list.length) return h(
    "section",
    {class: "mb-card mb-meas"},
    h("p", {class: "muted mb-none"}, S.d.measures.length ? "No measure is called that." : X.write ? "No measures yet. Make one with + New at the left, or let Find suggestions propose some." : "No measures yet.")
  );
  return h(
    "section",
    {class: "mb-card mb-meas", "aria-label": "Measures"},
    h(
      "table",
      {},
      h("thead", {}, h("tr", {}, ["Measure", "What it means", "Formula", "From", "Shown as"].map(t => h("th", {scope: "col"}, t)))),
      h("tbody", {}, list.map(m => {
        const on = m.name === open,
          turn = () => { if (on) { V.sel = {k: "sug"}; draw(); } else sel({k: "m", id: m.name}); };
        return [
          h(
            "tr",
            {class: "mb-mrow" + (on ? " mb-open" : ""), onclick: (e) => { if (!e.target.closest("button") && !String(getSelection())) turn(); }},
            h("td", {}, h("button", {class: "mb-link mb-mname", id: "mr-" + m.name, "aria-expanded": String(on), "aria-controls": on ? "mb-mopen" : null, draggable: "true",
              ondragstart: (e) => e.dataTransfer.setData("text/plain", "m:" + m.name), onclick: turn}, m.name), m.folder ? h("small", {class: "muted"}, m.folder) : null),
            h("td", {"data-l": "What it means"}, m.description || h("span", {class: "muted"}, "not described yet")),
            h("td", {"data-l": "Formula", id: on ? "mb-cur-fx" : null}, written(m)),
            h("td", {"data-l": "From"}, m.table || h("span", {class: "muted"}, "other measures")),
            h("td", {"data-l": "Shown as"}, shown(m.format))
          ),
          on ? h("tr", {class: "mb-mopen", id: "mb-mopen"}, h("td", {colspan: "5"}, pMeasure(m.name, true))) : null
        ];
      }))
    )
  );
}

// ── ask ──
const toAsk = () => { V.asking = true; V.props = false; draw(); setTimeout(() => $("#mb-ask")?.scrollIntoView({block: "nearest"})); };
function addBy(f) { if (!V.ask.by.includes(f)) V.ask.by = [...V.ask.by, f].slice(-4); toAsk(); }
const fields = () => [
  ...S.d.dimensions.map(x => x.name),
  ...S.d.tables.flatMap(t => Object.keys(cols[t.name] || {}).map(c => t.name + "." + c)).filter(f => !hidden(f))
],
  tokens = () => V.ask.m.flatMap(m => V.ask.time.map(t => m + (t ? "@" + t : "")));
const label = (tok) => { const [n, t] = tok.split("@"); return n + (t ? " · " + (X.times[t] || t).toLowerCase() : ""); };
function askBox() {
  if (!V.asking) return S.d.measures.length ? h(
    "p",
    {class: "mb-askopen"},
    h("button", {id: "mb-t-ask", onclick: toAsk}, "Ask the model"),
    h("small", {class: "muted"}, " several measures at once, by any field, with filters")
  ) : null;
  const a = V.ask;
  a.m = a.m.filter(M);
  const ok = new Set(fields().concat(S.d.tables.flatMap(t => Object.keys(cols[t.name] || {}).map(c => t.name + "." + c))));
  a.by = a.by.filter(f => ok.has(f));
  a.f = a.f.filter(f => ok.has(f.field));
  const dateTbl = (time() || "").split(".")[0];
  const hasDateBy = a.by.some(f => {
    const dim = D(f);
    if (dim) return dim.table === dateTbl || /date|year|month|quarter/i.test(dim.name);
    const [tb, col] = f.split(".");
    return tb === dateTbl || isDate((cols[tb] || {})[col] || "");
  });
  a.time = hasDateBy ? a.time.filter(t => !t || offer().includes(t)) : [""];
  if (!a.time.length) a.time = [""];
  const chip = (t, rm, next) => h(
    "span",
    {class: "mb-chip"},
    t,
    h("button", {"aria-label": "Remove " + t, "data-next": next, onclick: () => { rm(); draw(); }}, "×")
  ),
    slot = (l, kind, kids, opts, add) => {
      const e = h(
        "div",
        {
          class: "mb-slot",
          ondragover: (v) => { v.preventDefault(); e.classList.add("mb-drop"); },
          ondragleave: () => e.classList.remove("mb-drop"),
          ondrop: (v) => {
            v.preventDefault();
            const d = v.dataTransfer.getData("text/plain");
            e.classList.remove("mb-drop");
            if (d.startsWith(kind + ":")) add(d.slice(2));
            else toast(kind === "m" ? "Drop a measure here" : "Drop a column or field here");
          }
        },
        h("b", {}, l),
        kids,
        h(
          "select",
          {id: "ask-" + kind, "aria-label": "Add to " + l, onchange: (v) => v.target.value && add(v.target.value)},
          h("option", {value: ""}, "add…"),
          opts.map(o => h("option", {}, o))
        )
      );
      return e;
    };
  const fl = fields();
  return h(
    "section",
    {class: "mb-card mb-ask", id: "mb-ask", "aria-label": "Ask"},
    h(
      "div",
      {class: "mb-row"},
      h("h2", {}, "Ask"),
      h(
        "small",
        {class: "muted"},
        "Drag measures and fields from the left, or add them here" + (
          (S.d.hierarchies || []).length ? "; click a ⇣ value to drill down" : ""
        ) + (X.write && dirty() ? ". It answers as the model is here, saved or not" : "")
      ),
      h("span", {class: "mb-sp"}),
      h("button", {class: "mb-link", id: "mb-ask-x", "aria-label": "Close Ask", "data-next": "mb-t-ask", onclick: () => { V.asking = false; draw(); }}, "×")
    ),
    h(
      "div",
      {class: "mb-slots"},
      slot(
        "Measures",
        "m",
        a.m.map(x => chip(x, () => a.m = a.m.filter(y => y !== x), "ask-m")),
        S.d.measures.map(m => m.name).filter(x => !a.m.includes(x)),
        (x) => { if (!a.m.includes(x)) a.m.push(x); draw(); }
      ),
      slot("By", "c", a.by.map(x => chip(x, () => a.by = a.by.filter(y => y !== x), "ask-c")), fl.filter(f => !a.by.includes(f)), addBy),
    h(
      "div",
      {class: "mb-slot"},
      h("b", {}, "Where"),
      a.f.map(
        (f, i) => [
          h(
            "span",
            {class: "mb-chip"},
            f.field,
            h(
              "button",
              {"aria-label": "Remove the filter on " + f.field, "data-next": "ask-f", onclick: () => { a.f.splice(i, 1); draw(); }},
              "×"
            )
          ),
          h(
            "select",
            {id: "fo-" + i, "aria-label": "Comparison", onchange: (e) => { f.op = e.target.value; draw(); }},
            X.ops.map(o => h("option", {selected: o === f.op}, o))
          ),
          f.op.includes("null") ? null : h(
            "input",
            {
              id: "fv-" + i,
              "aria-label": "Value",
              value: f.value,
              placeholder: /in$|between/.test(f.op) ? "a, b" : "value",
              list: "fl-" + i,
              onfocus: () => values(f.field, "fl-" + i),
              onchange: (e) => { f.value = e.target.value; draw(); }
            }
          ),
          h("datalist", {id: "fl-" + i}, (peeks[pk(f.field)] || {values: []}).values.map(v => h("option", {value: v})))
        ]
      ),
      h(
        "select",
        {
          id: "ask-f",
          "aria-label": "Add a filter",
          onchange: (e) => {
            if (e.target.value) {
              a.f.push({field: e.target.value, op: "=", value: ""});
              drawNow();
              document.getElementById("fv-" + (a.f.length - 1))?.focus();
            }
          }
        },
        h("option", {value: ""}, a.f.length ? "and…" : "everything"),
        fl.map(f => h("option", {}, f))
      )
    )),
    time() && offer().length ? h(
      "div",
      {class: "mb-row"},
      h("small", {class: "muted"}, "Over time"),
      [["", "As it is"], ...offer().map(t => [t, X.times[t]])].map(
        ([k, l]) => h(
          "button",
          {
            class: "mb-tog",
            id: "ot-" + k,
            disabled: Boolean(k && !hasDateBy),
            title: k && !hasDateBy ? "Add a date field under By for time comparisons" : "",
            "aria-pressed": String(a.time.includes(k)),
            onclick: () => {
              if (k && !hasDateBy) return;
              a.time = a.time.includes(k) ? a.time.filter(x => x !== k) : [...a.time, k];
              if (!a.time.length) a.time = [""];
              draw();
            }
          },
          l
        )
      ),
      !hasDateBy ? h("small", {class: "muted mb-inline-hint"}, "Add a date field under By for time comparisons") : null
    ) : null,
      h("div", {id: "mb-status", class: "mb-sr", "aria-live": "polite"}),
      h("div", {id: "mb-out"}));
}
const pk = (f) => { const t = f.split(".")[0]; return f.includes(".") && T(t) ? T(t).table + f.slice(t.length) : "field:" + f; };
async function values(f, id) {
  const k = pk(f);
  if (!X.write || (peeks[k] && peeks[k].many) || k.startsWith("field:")) return;
  try {
    const i = k.lastIndexOf(".");
    peeks[k] = await post("peek", {table: k.slice(0, i), column: k.slice(i + 1), many: true});
    peeks[k].many = true;
    document.getElementById(id)?.replaceChildren(...peeks[k].values.map(v => h("option", {value: v})));
  } catch (e) {}
}
let asked = 0, last = {}, at_;
function answer() {
  const out = $("#mb-out");
  if (!out) return;
  const a = V.ask,
  tk = tokens(),
  me = ++asked;
  clearTimeout(at_);
  if (!tk.length) {
    out.replaceChildren(
      h(
        "small",
        {class: "muted"},
        S.d.measures.length ? "Add a measure to see its answer." : "Accept a measure, or make one, to ask for it."
      )
    );
    return;
  }
  const flt = a.f.filter(f => f.op.includes("null") || String(f.value).trim()).map(
    f => ({field: f.field, op: f.op, value: /in$|between/.test(f.op) ? String(f.value).split(",").map(s => s.trim()) : f.value})
  ),
    body = {measures: tk, by: a.by, filters: flt, limit: 200, order: a.by[0] || "", desc: false};
  const key = JSON.stringify([body, S.d.tables, S.d.relationships, S.d.dimensions, S.d.measures, time()]);
  if (last.key === key && last.r) return table(out, last.r, tk);
  if (last.r) { table(out, last.r, last.tk); out.style.opacity = .55; } else out.replaceChildren(h("small", {class: "muted"}, "Asking…")); 
  at_ = setTimeout(
    async () => {
      let r;
      try { r = X.write ? await post("run", {definition: S.d, ...body}) : await post("", body, `${P}/models/${mid}/ask`); } catch (e) {
        r = {error: e.message};
      }
      if (me !== asked) return;
      last = {key, r, tk};
      const o = $("#mb-out");
      if (o) table(o, r, tk);
    },
    350
  );
  }
function table(out, r, tk) {
  out.style.opacity = 1;
  if (r.error) return out.replaceChildren(ev(r.error, "b"));
  const n = r.by,
  mx = Math.max(...r.rows.map(x => Math.abs(x[n] || 0)), 0) || 1,
  a = V.ask;
  setTimeout(
    () => {
      const st = document.getElementById("mb-status");
      if (st && V.status) { st.textContent = `${V.status}: ${r.rows.length} row${r.rows.length === 1 ? "" : "s"}`; V.status = ""; }
    if (V.focus) {
      (V.focus === "drill-up" ? document.getElementById("drill-up") : document.querySelector(".mb-drill"))?.focus();
      V.focus = "";
    } });
  const crumbs = stack();
  out.replaceChildren(
    ...(crumbs.length ? [h("div", {class: "mb-crumbs mb-row"}, crumbs.map(d => h("span", {}, `${d.from}: ${d.shown} › ${d.to}`)),
      h(
        "button",
        {class: "mb-link", id: "drill-up", onclick: () => drillUp(crumbs[crumbs.length - 1].i)},
        `⇡ Up to ${crumbs[crumbs.length - 1].from}`
      ))] : []),
    h(
      "div",
      {class: "mb-res", tabindex: "0", role: "region", "aria-label": "Answer"},
      h(
        "table",
        {},
        h(
          "thead",
          {},
          h(
            "tr",
            {},
            r.columns.map(
              (c, i) => h(
                "th",
                {
                  class: i < n ? "mb-k" : "",
                  title: i < n && nextLevel(a.by[i], i) ? `Click a ${a.by[i]} to see it by ${nextLevel(a.by[i], i)}` : null
                },
      i < n ? [c, nextLevel(a.by[i], i) ? h("span", {class: "muted", "aria-hidden": "true"}, " ⇣") : null] : label(tk[i - n] || c))))),
        h(
          "tbody",
          {},
          r.rows.map(
            (x, j) => h(
              "tr",
              {},
              x.map(
                (v, i) => h(
                  "td",
                  {class: i < n ? "mb-k" : ""},
                  i === n && n && typeof v === "number" ? h(
                    "span",
                    {class: "mb-bar", style: `width:${Math.round(60 * Math.abs(v) / mx)}px`}
                  ) : null,
                  i < n && v == null ? "(no match)" : i < n && nextLevel(a.by[i], i) && v != null ? h(
                    "button",
                    {
                      class: "mb-link mb-drill",
                      "aria-label": `Drill into ${r.shown[j][i]}: show it by ${nextLevel(a.by[i], i)}`,
                      title: `Show ${r.shown[j][i]} by ${nextLevel(a.by[i], i)}`,
                      onclick: () => drillDown(i, v, r.shown[j][i])
                    },
                    r.shown[j][i],
                    h("span", {"aria-hidden": "true"}, " ⇣")
                  ) : r.shown[j][i]
                )
              )
            )
          )
        ))),
    h(
      "div",
      {class: "mb-row", style: "margin-top:8px"},
      h(
        "small",
        {class: "muted", style: "flex:1"},
        r.rows.length >= 200 ? "The first 200 rows" : r.rows.length ? `${r.rows.length} row${r.rows.length === 1 ? "" : "s"}` : a.f.length ? "No rows match. Is the filter written as it is in the data, capitals too?" : "No rows"
      ),
      X.write ? [
        !n ? h("small", {class: "muted mb-inline-hint"}, "Pick a field under By to keep as a view") : null,
        h(
          "button",
          {
            id: "mb-save-view",
            disabled: !n,
            title: n ? "" : "Add a field under By first",
            onclick: () => {
              const base_ = (a.m[0] + "_by_" + a.by.map(f => f.split(".").pop()).join("_")).slice(0, 58);
              let x = base_,
              i = 2;
              while (S.d.views.some(v => v.name === x)) x = base_ + "_" + i++;
              change(d => { d.views.push({name: x, measures: tokens(), by: [...a.by]}); V.sel = {k: "v", id: x}; V.props = true; });
              toast(a.f.length ? "Kept as a view, without the filter. Rename it on the right." : "Kept as a view. Rename it on the right.");
            }
          },
          "Keep as a view"
        ),
        h(
          "button",
          {
            id: "mb-ratio",
            disabled: a.m.length !== 2,
            title: a.m.length === 2 ? "" : "Needs exactly two measures",
            onclick: () => newMeasure("", `[${a.m[0]}] / nullif([${a.m[1]}], 0)`, a.m[0] + "_per_" + a.m[1])
          },
          "Ratio as a measure"
        )
      ] : null
    ),
      h(
        "details",
        {},
        h("summary", {}, h("small", {}, "SQL")),
        h("pre", {tabindex: "0", style: "white-space:pre-wrap;overflow-wrap:anywhere"}, r.sql)
      ));
    }

// ── code ──
async function loadCode() {
  if (pending()) return;
  try {
    const r = X.write ? await post("code", {definition: S.d, name: S.name}) : {yaml: X.yaml};
    codeText = codeWas = r.yaml;
    const t = $("#mb-yaml");
    if (t) t.value = r.yaml;
  } catch (e) { toast(e.message); }
}
function code() {
  return h(
    "section",
    {class: "mb-card mb-code"},
    h("p", {class: "muted"}, "The same model as text. " + (X.write ? "Change it here and the diagram follows. Comments aren't kept." : "")),
    h("div", {id: "mb-yerr"}),
    h(
      "textarea",
      {
        id: "mb-yaml",
        "aria-label": "Model as YAML",
        spellcheck: "false",
        readonly: !X.write,
        oninput: (e) => { codeText = e.target.value; badge(); later(); }
      },
      codeText
    ),
    X.write ? h(
      "div",
      {class: "mb-row", style: "padding:10px 14px"},
      h(
        "button",
        {id: "mb-apply", onclick: async () => { if (await applyCode()) { toast("The model is what the text says"); loadCode(); } }},
        "Apply"
      )
    ) : null
  );
}
async function applyCode() {
  if (!X.write || codeText === codeWas) return true;
  try {
    const r = await post("code", {yaml: codeText});
    cols = {...cols, ...r.columns};
    undo.push(snap());
    S = {name: r.name || S.name, d: norm(r.definition)};
    sug = [];
    codeWas = codeText;
    later();
    badge();
    const n = $("#mb-name");
    if (n) n.value = S.name;
    $("#mb-yerr")?.replaceChildren();
    badge();
    return true;
  } catch (e) { $("#mb-yerr")?.replaceChildren(ev(e.message, "b")); return false; }
}

// ── start ──
saved = state(); if (!X.definition) saved = "";
if (X.draft && X.write && X.draft.definition && Array.isArray(X.draft.definition.tables)) {
  const was = X.definition ? {name: X.name, d: norm(X.definition)} : null;
  S = {name: X.draft.name, d: norm(X.draft.definition)};
  sug = X.draft.suggestions || [];
  V.screen = "work";
  base = X.draft.base || base;
  const when = new Date(X.draft.at * 1000).toLocaleString();
  if (X.draft.yaml != null) { codeText = X.draft.yaml; codeWas = ""; V.tab = "code"; }
  const n = h(
    "div",
    {class: "notice", role: "status"},
    X.draft.yaml != null ? `The text you were writing on ${when} is back; it isn't applied yet. ` : `Your changes of ${when} that weren't saved are back. `,
    X.base && X.draft.base && X.base > X.draft.base + .001 ? "Somebody saved the model since then. " : "",
    h(
      "button",
      {
        class: "small secondary",
        id: "mb-discard",
        onclick: async () => {
          clearTimeout(dt);
          dt = 0;
          try { await post("draft", {mid, discard: true}); } catch (e) { return toast(e.message); }
          n.remove();
          undo = [];
          sug = [];
          codeText = codeWas = "";
          V.tab = "measures";
          if (was) { S = was; base = X.base; } else { S = {name: "", d: EMPTY()}; V.screen = "pick"; }
          draw();
        }
      },
      "Discard them"
    )
  );
  if (dirty()) root.before(n);
}
if (S.d.tables[0]) V.open[facts()[0] || S.d.tables[0].name] = true;
if (S.d.measures[0]) { V.ask.m = [S.d.measures[0].name]; }
if (X.definition && state() === saved) { if (!S.d.layout) lay(); saved = state(); }
try {
  const k = JSON.parse(sessionStorage.getItem("poldrix-mb-ask") || "null");
  sessionStorage.removeItem("poldrix-mb-ask");
  if (k && k[0] === mid) { V.ask = k[1]; V.sel = k[2]; toast("Saved. Reports, agents and SQL use it from now on."); }
} catch (e) {}
drawNow();
fit();
if (V.screen === "work" && V.tab === "code") loadCode();
})();
