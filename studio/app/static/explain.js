/* "Explain with AI" on failed runs (Monitor, run pages): streams the answer under the button.
 * The answer is model text about untrusted logs: built with textContent only, no links, no HTML. */
(function () {
  const el = (tag, text, cls) => { const e = document.createElement(tag); if (text) e.textContent = text; if (cls) e.className = cls; return e; };
  function inline(into, text) {
    for (const part of text.split(/(\*\*[^*]+\*\*|`[^`]+`)/)) {
      if (/^\*\*[^*]+\*\*$/.test(part)) into.append(el("b", part.slice(2, -2)));
      else if (/^`[^`]+`$/.test(part)) into.append(el("code", part.slice(1, -1)));
      else if (part) into.append(part);
    }
  }
  function draw(box, text) {
    const out = [];
    text.split(/^```[^\n]*\n?/m).forEach((block, k) => {
      if (k % 2) { out.push(el("pre", block.replace(/\n$/, ""), "code")); return; }
      let ul = null;
      for (const line of block.split("\n")) {
        const li = /^\s*(?:[-*]|\d+\.)\s+(.*)$/.exec(line);
        if (li) { if (!ul) { ul = el("ul"); out.push(ul); } const e = el("li"); inline(e, li[1]); ul.append(e); continue; }
        ul = null;
        if (line.trim()) { const p = el("p"); inline(p, line.replace(/^#+\s*/, "")); out.push(p); }
      }
    });
    box.replaceChildren(...out);
  }
  document.addEventListener("click", async (ev) => {
    const b = ev.target.closest && ev.target.closest("[data-explain]");
    if (!b || b.disabled) return;
    const wrap = b.closest(".ai-explain"), box = wrap.querySelector(".ai-answer"), state = wrap.querySelector(".ai-state");
    b.disabled = true; box.hidden = false; box.replaceChildren(); state.textContent = "Reading the log…";
    let text = "", buf = "", error = "";
    const handle = (line) => {
      if (!line.trim()) return;
      const d = JSON.parse(line);
      if (d.t === "text") { text += d.v; state.textContent = ""; draw(box, text); }
      else if (d.t === "tool") state.textContent = `Looking up (${d.name})…`;
      else if (d.t === "error") error = d.v;
    };
    try {
      const r = await fetch(b.dataset.explain, {method: "POST", credentials: "same-origin"});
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
    } catch (e) { error = e.message; }
    state.textContent = error; state.classList.toggle("error", !!error);
    b.disabled = false; b.textContent = "✦ Explain again";
  });
})();
