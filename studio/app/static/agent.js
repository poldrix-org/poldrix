/* A data agent's conversation (agents.py): the question goes out with the conversation so far; the
 * queries it ran and their results come back with the answer. Built with textContent only: answers
 * come from a model and results from tables. Nothing is kept: closing the page ends it. Up and down
 * in the question box go through the questions asked on this page, like a shell's history. */
(function () {
  const box = document.getElementById("agent");
  if (!box) return;
  const log = box.querySelector(".agent-log"), form = box.querySelector("form"), input = form.querySelector("input"), state = box.querySelector(".sql-ai-state"),
    stop = box.querySelector("[data-stop]"), talk = box.querySelector(".agent-talk"), start = box.querySelector(".agent-start");
  const toEnd = () => { talk.scrollTop = talk.scrollHeight; };
  const el = (tag, text, cls) => { const e = document.createElement(tag); if (text !== undefined && text !== null) e.textContent = text; if (cls) e.className = cls; return e; };
  let history = [], abort = null;
  const past = []; let at = 0, draft = "";     // questions asked on this page; `at` = the one shown (past.length = the draft being typed)

  function inline(into, text) {
    for (const p of text.split(/(\*\*[^*]+\*\*|`[^`]+`)/)) {
      if (/^\*\*[^*]+\*\*$/.test(p)) into.append(el("b", p.slice(2, -2)));
      else if (/^`[^`]+`$/.test(p)) into.append(el("code", p.slice(1, -1)));
      else if (p) into.append(p);
    }
  }
  function draw(into, text) {
    const out = [];
    let ul = null;
    text.split(/^```[^\n]*\n?/m).forEach((block, k) => {
      if (k % 2) { out.push(el("pre", block.replace(/\n$/, ""), "code")); return; }
      ul = null;
      for (const line of block.split("\n")) {
        const li = /^\s*(?:[-*]|\d+\.)\s+(.*)$/.exec(line);
        if (li) { if (!ul) { ul = el("ul"); out.push(ul); } const e = el("li"); inline(e, li[1]); ul.append(e); continue; }
        ul = null;
        if (line.trim()) { const p = el("p"); inline(p, line.replace(/^#+\s*/, "")); out.push(p); }
      }
    });
    into.replaceChildren(...out);
  }
  // a chart of a result: the first column against each number column (three at most), one small chart each
  const NS = "http://www.w3.org/2000/svg";
  const svg = (tag, attrs, text) => { const e = document.createElementNS(NS, tag); for (const [k, v] of Object.entries(attrs)) e.setAttribute(k, v); if (text !== undefined) e.textContent = text; return e; };
  const isDate = (v) => typeof v === "string" && /^\d{4}-\d\d(-\d\d)?([ T]|$)/.test(v);
  const short = (n) => Math.abs(n) >= 1e6 ? (n / 1e6).toLocaleString(undefined, {maximumFractionDigits: 1}) + " M" : n.toLocaleString(undefined, {maximumFractionDigits: 2});
  function chartable(q) {
    if (!q.rows || q.more || q.rows.length < 2 || q.rows.length > 60 || q.columns.length < 2) return null;
    const num = q.columns.map((_, i) => q.rows.every(r => r[i] === null || typeof r[i] === "number" || (typeof r[i] === "string" && /^-?\d+(\.\d+)?$/.test(r[i]))) && q.rows.some(r => r[i] !== null));
    if (num[0] && !isDate(String(q.rows[0][0]))) return null;
    const cols = q.columns.map((_, i) => i).filter(i => i && num[i]).slice(0, 3);
    if (!cols.length || q.columns.length - cols.length > 1 || new Set(q.rows.map(r => r[0])).size !== q.rows.length) return null;     // (one label per row)
    const line = q.rows.every(r => isDate(r[0])) && q.rows.length > 2;
    return line || q.rows.length <= 25 ? {cols, line} : null;
  }
  function chart(q, i, line) {
    const pts = q.rows.map(r => [String(r[0] ?? "(none)"), r[i] === null ? null : +r[i]]), box = el("figure", null, "agent-chart"), tip = el("span", null, "cap-tip"), name = q.columns[i].replace(/_/g, " ");
    if (line) pts.sort((a, b) => a[0] < b[0] ? -1 : 1);
    const vals = pts.map(p => p[1]).filter(v => v !== null), top = Math.max(0, ...vals), low = Math.min(0, ...vals), span = top - low || 1;
    tip.hidden = true;
    box.append(el("figcaption", name));
    const label = (s) => line ? s.slice(0, /00:00/.test(s) || s.length <= 10 ? 10 : 16) : s;
    if (line) {
      const W = 600, H = 130, x = (k) => k / (pts.length - 1) * W, y = (v) => H - 2 - (v - low) / span * (H - 6);
      const g = svg("svg", {viewBox: `0 0 ${W} ${H}`, preserveAspectRatio: "none", role: "img", "aria-label": `${name}: ${pts.map(p => `${label(p[0])} ${p[1] === null ? "none" : short(p[1])}`).join(", ")}`});
      let d = "", pen = false;
      pts.forEach((p, k) => { if (p[1] === null) { pen = false; return; } d += `${pen ? "L" : "M"}${x(k).toFixed(1)},${y(p[1]).toFixed(1)}`; pen = true; });
      const cross = svg("line", {class: "cross", y1: 0, y2: H, visibility: "hidden"});
      g.append(svg("line", {class: "axis", x1: 0, x2: W, y1: y(0), y2: y(0)}), svg("path", {d}), cross);
      const plot = el("div", null, "cap-plot");
      plot.append(el("span", short(top), "cap-top muted"), g, tip);
      const show = (k) => { const p = pts[k]; cross.setAttribute("x1", x(k)); cross.setAttribute("x2", x(k)); cross.setAttribute("visibility", "visible"); tip.textContent = `${label(p[0])}: ${p[1] === null ? "none" : short(p[1])}`; tip.hidden = false; tip.style.left = `${Math.min(78, Math.max(0, x(k) / W * 100 - 8))}%`; };
      let at = pts.length - 1;
      plot.tabIndex = 0; plot.setAttribute("role", "group"); plot.setAttribute("aria-label", `${name}: left and right arrow keys`);
      plot.addEventListener("pointermove", (e) => { const r = g.getBoundingClientRect(); at = Math.round(Math.min(1, Math.max(0, (e.clientX - r.left) / r.width)) * (pts.length - 1)); show(at); });
      plot.addEventListener("pointerleave", () => { cross.setAttribute("visibility", "hidden"); tip.hidden = true; });
      plot.addEventListener("keydown", (e) => { if (e.key === "ArrowLeft" || e.key === "ArrowRight") { e.preventDefault(); at = Math.min(pts.length - 1, Math.max(0, at + (e.key === "ArrowLeft" ? -1 : 1))); show(at); } });
      const ends = el("p", null, "cap-ends muted");
      ends.append(el("small", label(pts[0][0])), el("small", label(pts[pts.length - 1][0])));
      box.append(plot, ends);
    } else {
      const list = el("div", null, "agent-bars");
      pts.forEach(p => { const row = el("div", null, "agent-bar"), bar = el("i"), v = p[1] ?? 0; bar.style.width = `${Math.abs(v) / Math.max(Math.abs(top), Math.abs(low), 1e-9) * 100}%`; if (v < 0) bar.className = "neg";
        const track = el("span"); track.append(bar); row.append(el("span", p[0]), track, el("b", p[1] === null ? "none" : short(p[1]))); row.title = `${p[0]}: ${p[1] === null ? "none" : p[1]}`; list.append(row); });
      box.append(list);
    }
    return box;
  }
  function ran(q) {
    const d = el("details", null, "agent-query");
    const n = q.rows ? `${q.rows.length}${q.more ? "+" : ""} row${q.rows.length === 1 ? "" : "s"}` : "failed";
    const sum = el("summary", q.asked ? `${q.asked}: ${n}` : `Query: ${n}`);
    if (q.certified === true) { sum.append(" ", el("span", "Certified", "badge success")); }
    else if (q.certified === false && !q.error) { sum.append(" ", el("span", "Uncertified source", "badge warning")); }
    d.append(sum, el("pre", q.sql, "code"));
    if (q.drill_through && q.drill_through.url && !q.error) {
      const p = el("p", null, "agent-drill");
      const a = el("a", "Inspect underlying rows →", "small");
      a.href = q.drill_through.url; a.target = "_blank"; a.rel = "noopener";
      p.append(a);
      d.append(p);
    }
    if (q.error) d.append(el("p", q.error, "notice error"));
    else {
      const t = el("table", null, "items"), h = el("tr"), wrap = el("div", null, "table-scroll"), body = el("tbody"), head = el("thead");
      q.columns.forEach(c => h.append(el("th", c)));
      head.append(h);
      q.rows.forEach(r => { const tr = el("tr"); r.forEach(v => tr.append(el("td", v === null ? "" : String(v)))); body.append(tr); });
      t.append(head, body); wrap.append(t); d.append(wrap);
      const c = chartable(q);
      if (c) { const row = el("div", null, "agent-charts"); c.cols.forEach(i => row.append(chart(q, i, c.line))); const out = el("div"); out.append(row, d); d.open = false; return out; }
      if (q.rows.length > 1 || (q.columns || []).length > 1) d.open = q.rows.length <= 20;
    }
    return d;
  }
  function provenanceBar(p) {
    if (!p || !p.queries_count) return null;
    const bar = el("div", null, "agent-provenance");
    bar.style.cssText = "display:flex;flex-wrap:wrap;gap:8px;align-items:center;margin-top:8px;font-size:.85em;";
    if (p.certified === true) bar.append(el("span", "✓ Certified sources", "badge success"));
    else if (p.certified === false) bar.append(el("span", `⚠ Uncertified source: ${(p.uncertified_tables || []).join(", ")}`, "badge warning"));
    const bits = [];
    if (p.sources && p.sources.length) bits.push(`Tables: ${p.sources.map(s => s.name).join(", ")}`);
    const flt = (p.assumptions && p.assumptions.filters) || [];
    if (flt.length) bits.push(`Filters: ${flt.slice(0, 3).join(" AND ")}`);
    const dc = (p.assumptions && p.assumptions.date_columns) || [];
    if (dc.length) bits.push(`Dates: ${dc.join(", ")}`);
    bits.push(`${p.rows_returned} row${p.rows_returned === 1 ? "" : "s"}`);
    bar.append(el("small", bits.join(" · "), "muted"));
    if (p.drill_through && p.drill_through.length && p.drill_through[0].url) {
      const a = el("a", "Inspect underlying rows →", "small");
      a.href = p.drill_through[0].url; a.target = "_blank"; a.rel = "noopener";
      bar.append(a);
    }
    return bar;
  }
  async function ask(question) {
    if (abort || !question.trim()) return;
    abort = new AbortController();
    if (past[past.length - 1] !== question.trim()) past.push(question.trim());
    at = past.length; draft = "";
    input.value = "";
    stop.hidden = false;
    state.classList.remove("error");
    const q = el("p", question, "sql-ai-q"), a = el("div", null, "sql-ai-a"), queries = el("div"), words = el("div");
    a.append(queries, words);
    start.hidden = true;
    log.append(q, a);
    toEnd();
    const asked = [];
    let text = "", error = "", doing = "Working", buf = "";
    const began = Date.now(), tick = setInterval(() => { state.textContent = `${doing}… ${Math.round((Date.now() - began) / 1000)} s`; }, 1000);
    state.textContent = "Working…";
    const handle = (line) => {
      if (!line.trim()) return;
      const low = talk.scrollHeight - talk.scrollTop - talk.clientHeight < 80;      // (follows the answer, unless someone scrolled up to read)
      const d = JSON.parse(line);
      if (d.t === "text") { text += d.v; doing = "Answering"; draw(words, text); }
      else if (d.t === "tool") { doing = "Querying"; text = ""; words.replaceChildren(); }
      else if (d.t === "replace") { text = d.v; draw(words, text); }
      else if (d.t === "query") { queries.append(ran(d)); if (d.rows) asked.push({sql: d.sql, columns: d.columns, rows: d.rows.slice(0, 15)}); doing = "Reading the result"; }
      else if (d.t === "done" && d.provenance) { const bar = provenanceBar(d.provenance); if (bar) a.append(bar); }
      else if (d.t === "error") error = d.v;
      if (low) toEnd();
    };
    try {
      const r = await fetch(box.dataset.url, {method: "POST", credentials: "same-origin", signal: abort.signal, headers: {"Content-Type": "application/json"},
        body: JSON.stringify({question, messages: history})});
      if (!r.ok || !r.body) throw new Error(r.status === 403 ? "AI is off for you." : `It didn't answer (${r.status}).`);
      const rd = r.body.getReader(), dec = new TextDecoder();
      for (;;) {
        const {done, value} = await rd.read();
        if (done) break;
        buf += dec.decode(value, {stream: true});
        const lines = buf.split("\n"); buf = lines.pop();
        lines.forEach(handle);
      }
      handle(buf);
      if (!text && !error) error = "The model gave no answer.";
    } catch (e) { error = e.name === "AbortError" ? "Stopped." : e.message; }
    clearInterval(tick);
    if (text) history.push({role: "user", content: question}, {role: "assistant", content: text, queries: asked.slice(-4)});
    history = history.slice(-8);
    state.textContent = error;
    state.classList.toggle("error", !!error && error !== "Stopped.");
    stop.hidden = true;
    abort = null;
    if (a.offsetHeight < talk.clientHeight) toEnd(); else q.scrollIntoView({block: "start"});       // (a long answer: from its question)
  }
  form.addEventListener("submit", (e) => { e.preventDefault(); ask(input.value); });
  input.addEventListener("keydown", (e) => {
    if ((e.key !== "ArrowUp" && e.key !== "ArrowDown") || e.altKey || e.ctrlKey || e.metaKey || e.shiftKey || e.isComposing) return;
    const to = at + (e.key === "ArrowUp" ? -1 : 1);
    if (to < 0 || to > past.length) return;
    e.preventDefault();
    if (at === past.length) draft = input.value;
    at = to;
    input.value = at === past.length ? draft : past[at];
    input.setSelectionRange(input.value.length, input.value.length);
  });
  stop.addEventListener("click", () => abort && abort.abort());
  box.querySelectorAll("[data-example]").forEach(b => b.addEventListener("click", () => ask(b.textContent)));
  box.querySelector("[data-clear]").addEventListener("click", () => { if (!abort) { history = []; log.replaceChildren(); start.hidden = false; state.textContent = ""; } });
})();
