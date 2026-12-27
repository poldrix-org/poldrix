/* "✦ Ask" of the SQL editors (_macros.html: sql_ai), opened above the query by its button: a question becomes SQL, or the query in
 * the editor is explained or fixed (with the error of the last run). Answers come from a model:
 * built with textContent only. SQL in them gets buttons; nothing runs without the person. */
(function () {
  const el = (tag, text, cls) => { const e = document.createElement(tag); if (text) e.textContent = text; if (cls) e.className = cls; return e; };
  const state = new WeakMap();             // per box: {history, busy, abort}
  const of = (box) => { if (!state.has(box)) state.set(box, {history: [], busy: false}); return state.get(box); };
  const editor = (box) => document.getElementById(box.dataset.editor) || document.querySelector(box.dataset.editor);
  let lastError = "";

  // the error of the last run: a toast, or a notice in the results
  document.addEventListener("toast", (e) => { if (e.detail && e.detail.kind === "error" && document.querySelector(".sql-ai")) setError(e.detail.text); });
  document.addEventListener("htmx:beforeRequest", (e) => { if (/\/sql$|\/queries\/\d+\/run$/.test(e.detail.pathInfo.requestPath)) setError(""); });
  document.addEventListener("htmx:afterSwap", (e) => {
    const bad = e.target.querySelector && e.target.querySelector(".sql-part.failed .notice.error");
    if (bad) setError(bad.textContent.trim());
  });
  function setError(t) {
    lastError = t;
    document.querySelectorAll(".sql-ai [data-sqlai=fix]").forEach(b => { b.textContent = t ? "Fix the error" : "Fix"; b.classList.toggle("attention", !!t); });
    document.querySelectorAll("[data-ask-fix]").forEach(b => { b.hidden = !t; });
  }
  // Query Studio says how each run ended ("" when it worked)
  document.addEventListener("sql-ran", (e) => setError(e.detail.error || ""));
  // the box stands above the query once asked for: its button (data-ask: the box), or Query Studio's Ask
  function open(b, on) {
    const st = b.closest(".qstudio") && b.closest(".qstudio")._studio;
    if (st) { st.showAsk(on); return b.closest(".qstudio").querySelector(".sql-ai"); }
    const wrap = document.querySelector(b.dataset.ask || b.dataset.askFix);
    if (!wrap) return null;
    wrap.hidden = on === undefined ? !wrap.hidden : !on;
    document.querySelectorAll("[data-ask]").forEach(x => { if (document.querySelector(x.dataset.ask) === wrap) x.setAttribute("aria-expanded", String(!wrap.hidden)); });
    if (!wrap.hidden) wrap.querySelector("input").focus();
    return wrap.querySelector(".sql-ai");
  }

  function inline(into, text) {
    for (const p of text.split(/(\*\*[^*]+\*\*|`[^`]+`)/)) {
      if (/^\*\*[^*]+\*\*$/.test(p)) into.append(el("b", p.slice(2, -2)));
      else if (/^`[^`]+`$/.test(p)) into.append(el("code", p.slice(1, -1)));
      else if (p) into.append(p);
    }
  }
  function put(box, code, replace) {       // through execCommand, so the editor's own undo works
    const t = editor(box);
    if (!t) return;
    if (window.poldrixSql && window.poldrixSql.set(t, code, replace)) return;      // (Query Studio's Ace editor)
    t.focus();
    if (replace) t.select();
    if (!document.execCommand || !document.execCommand("insertText", false, code)) {
      if (replace) t.value = code; else t.setRangeText(code, t.selectionStart, t.selectionEnd, "end");
    }
    t.dispatchEvent(new Event("input", {bubbles: true}));
  }
  function draw(box, into, text, done) {
    const out = [];
    const parts = text.split(/^```[^\n]*\n?/m);
    parts.forEach((block, k) => {
      if (k % 2) {
        const code = block.replace(/\n$/, ""), wrap = el("div", "", "sql-ai-code");
        wrap.append(el("pre", code, "code"));
        if ((done || k < parts.length - 1) && code.trim()) {
          const row = el("div", "", "sql-ai-act"), b = (label, fn, title) => { const x = el("button", label, "small secondary"); x.type = "button"; x.title = title; x.onclick = fn; row.append(x); };
          b("Use this", () => put(box, code, true), "Replace what's in the editor (Ctrl+Z brings it back)");
          b("Insert", () => put(box, code, false), "Insert where the cursor is");
          b("Copy", (e) => { navigator.clipboard.writeText(code).then(() => { e.target.textContent = "Copied"; }); }, "Copy");
          wrap.append(row);
        }
        out.push(wrap);
        return;
      }
      let ul = null;
      for (const line of block.split("\n")) {
        const li = /^\s*(?:[-*]|\d+\.)\s+(.*)$/.exec(line);
        if (li) { if (!ul) { ul = el("ul"); out.push(ul); } const e = el("li"); inline(e, li[1]); ul.append(e); continue; }
        ul = null;
        if (line.trim()) { const p = el("p"); inline(p, line.replace(/^#+\s*/, "")); out.push(p); }
      }
    });
    into.replaceChildren(...out);
  }
  async function ask(box, question) {
    const st = of(box), log = box.querySelector(".sql-ai-log"), note = box.querySelector(".sql-ai-state"), t = editor(box);
    if (st.busy || !question.trim() || !t) return;
    st.busy = true;
    const stop = box.querySelector("[data-sqlai=stop]");
    st.abort = new AbortController();
    stop.hidden = false;
    box.querySelector("input").value = "";
    note.classList.remove("error");
    let text = "", error = "";
    const began = Date.now();
    let doing = "Working";
    const tick = setInterval(() => { if (!text && !error) note.textContent = `${doing}… ${Math.round((Date.now() - began) / 1000)} s`; }, 1000);
    note.textContent = "Working…";
    const q = el("p", question, "sql-ai-q"), a = el("div", "", "sql-ai-a");
    log.hidden = false; log.append(q, a);
    let buf = "";
    const handle = (line) => {
      if (!line.trim()) return;
      const d = JSON.parse(line);
      if (d.t === "text") { text += d.v; note.textContent = ""; draw(box, a, text, false); }
      else if (d.t === "tool") doing = `Looking up (${d.name})`;
      else if (d.t === "error") error = d.v;
    };
    const from = box.dataset.targetFrom && document.querySelector(box.dataset.targetFrom);
    const fixing = question.startsWith("Fix");
    try {
      const r = await fetch(box.dataset.url, {method: "POST", credentials: "same-origin", signal: st.abort.signal,
        headers: {"Content-Type": "application/json"},
        body: JSON.stringify({target: from ? from.value : box.dataset.target, question, sql: t.value,
          selection: (window.poldrixSql && window.poldrixSql.selection(t)) ?? t.value.slice(t.selectionStart, t.selectionEnd), error: fixing ? lastError : "", messages: st.history})});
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
    draw(box, a, text, true);
    if (text) st.history.push({role: "user", content: question}, {role: "assistant", content: text});
    st.history = st.history.slice(-8);
    note.textContent = error; note.classList.toggle("error", !!error && error !== "Stopped.");
    stop.hidden = true;
    st.busy = false;
  }
  document.addEventListener("click", (e) => {
    const o = e.target.closest && e.target.closest("[data-ask], [data-ask-fix]");
    if (!o) return;
    const fix = o.dataset.askFix !== undefined, box = open(o, fix ? true : undefined);
    if (fix && box) box.querySelector("[data-sqlai=fix]").click();
  });
  document.addEventListener("click", (e) => {
    const b = e.target.closest && e.target.closest("[data-sqlai]");
    if (!b) return;
    const box = b.closest(".sql-ai"), st = of(box), sql = (editor(box) || {}).value || "";
    const note = box.querySelector(".sql-ai-state");
    switch (b.dataset.sqlai) {
      case "ask": return ask(box, box.querySelector("input").value);
      case "explain": return sql.trim() ? ask(box, "Explain the query in the editor.") : (note.textContent = "Write a query first.");
      case "fix": return sql.trim() ? ask(box, lastError ? "Fix the query in the editor: it failed." : "Fix the query in the editor: find what's wrong with it.") : (note.textContent = "Write a query first.");
      case "stop": return st.abort && st.abort.abort();
      case "clear": if (!st.busy) { st.history = []; const l = box.querySelector(".sql-ai-log"); l.replaceChildren(); l.hidden = true; note.textContent = ""; }
    }
  });
  // "Use" in the query history: into the editor, undoable
  document.addEventListener("click", (e) => {
    const b = e.target.closest && e.target.closest("[data-use-sql]");
    if (!b) return;
    const t = document.querySelector(b.dataset.useSql);
    if (!t) return;
    const menu = b.closest("details.qh-box"); if (menu) menu.open = false;
    if (window.poldrixSql && window.poldrixSql.set(t, b.nextElementSibling.value, true)) return;
    t.focus(); t.select();
    if (!document.execCommand || !document.execCommand("insertText", false, b.nextElementSibling.value)) t.value = b.nextElementSibling.value;
    t.dispatchEvent(new Event("input", {bubbles: true}));
    t.scrollIntoView({block: "nearest"});
  });
  document.addEventListener("keydown", (e) => {
    if (e.key === "Enter" && e.target.matches && e.target.matches(".sql-ai:not(.agent) input")) { e.preventDefault(); ask(e.target.closest(".sql-ai"), e.target.value); }
  });
})();
