// "Made from" on a data product's new major version (_product_draft.html, madefrom.py): a builder for the expression. What's
// built goes in the same field that held the SQL (now under Advanced), and is kept with "Save what changed".
// Values come from tables and answers may come from a model: built with textContent only.
(() => {
  const el = (tag, cls, text) => { const e = document.createElement(tag); if (cls) e.className = cls; if (text !== undefined) e.textContent = text; return e; };
  const btn = (cls, text, on, label) => { const b = el("button", cls, text); b.type = "button"; if (label) { b.title = label; b.setAttribute("aria-label", label); } b.addEventListener("click", on); return b; };
  const shown = (t) => t === " " ? "space" : t.trim() ? t.trim() : t ? "spaces" : "nothing";

  document.querySelectorAll("[data-made-from]").forEach((row) => {
    const column = row.dataset.madeFrom, radios = [...row.querySelectorAll("input[type=radio]")];
    const radio = radios.find((r) => r.value === "expr"), sql = row.querySelector('input[name^="expr:"]');
    const to = row.querySelector('input[name^="to:"]'), toRadio = radios.find((r) => r.value === "to");
    if (!radio || !sql) return;
    const box = el("div", "cb"), suggest = el("div", "cb-suggest"), modes = el("div", "cb-modes"), body = el("div"), note = el("small", "muted");
    const error = el("p", "notice error"), preview = el("div", "cb-preview"), adv = el("details");
    note.setAttribute("role", "status"); error.setAttribute("role", "alert");
    box.hidden = suggest.hidden = error.hidden = true;
    adv.append(el("summary", "", "Advanced: the SQL it makes"), sql);
    sql.setAttribute("aria-label", `SQL for ${column}`);
    box.append(suggest, modes, body, note, error, preview, adv);
    row.append(box);
    const st = {info: null, mode: "combine", parts: [], formula: "", words: "", picked: -1, turn: 0};
    let timer = 0;

    const ask = async (data) => {
      const r = await fetch(row.dataset.url, {method: "POST", headers: {"Content-Type": "application/json"}, body: JSON.stringify({column, ...data})});
      if (!r.ok) return {error: r.status === 403 ? "You may not change this draft." : "Studio didn't answer: try again."};
      return r.json();
    };
    const fail = (t) => { error.textContent = t || ""; error.hidden = !t; };

    // what's built, sent for its SQL and a preview; only the last answer counts
    const send = (data, then) => {
      const turn = ++st.turn;
      clearTimeout(timer);
      note.textContent = "Comparing…";
      timer = setTimeout(async () => {
        let a;
        try { a = await ask({...data, key: st.info.key, src: st.info.src}); } catch { a = {error: "Studio can't be reached: try again."}; }
        if (turn !== st.turn) return;
        fail(a.error);
        note.textContent = "";
        if (a.error) { preview.replaceChildren(); return; }
        if (data.how !== "sql") sql.value = a.sql;
        if (then) then(a);
        table(a.preview);
      }, data.how === "words" ? 0 : 350);
    };
    const changed = () => {
      if (st.mode === "combine") { if (st.parts.some((x) => x.col)) send({how: "combine", parts: st.parts}); else clear(); }
      if (st.mode === "calc") { if (st.formula.trim()) send({how: "calc", formula: st.formula}); else clear(); }
    };
    const clear = () => { st.turn++; clearTimeout(timer); sql.value = ""; note.textContent = ""; fail(""); preview.replaceChildren(); };

    const table = (p) => {
      preview.replaceChildren();
      if (!p || !p.rows.length) { note.textContent = "No rows to show."; return; }
      const t = el("table"), head = el("tr"), tb = el("tbody"), lined = p.key.length > 0;
      const cells = lined ? [...p.key, `${st.info.column} in ${st.info.version}`, "Built from the new version", ""] : ["Built from the new version"];
      cells.forEach((c) => { const th = el("th", "", c); th.scope = "col"; head.append(th); });
      p.rows.forEach((r) => {
        const tr = el("tr");
        r.key.forEach((k) => tr.append(el("td", "", k)));
        if (lined) tr.append(el("td", "", r.old));
        tr.append(r.new === null ? el("td", "muted", "no value") : el("td", "", r.new));
        if (lined) tr.append(el("td", r.same ? "same" : "differs", r.same ? "Same" : "Differs"));
        tb.append(tr);
      });
      const th = el("thead"); th.append(head); t.append(th, tb); preview.append(t);
      note.textContent = lined ? `Matches ${p.hits} of ${p.of} sample rows.` : st.info.why || "";
    };

    // ── combine
    const drawParts = (focus) => {
      const wrap = el("div", "cb-parts");
      const redo = (i) => { st.picked = i; drawParts(i); changed(); };
      st.parts.forEach((x, i) => {
        if (x.col) {
          const b = btn("cb-col", x.col, () => { st.picked = st.picked === i ? -1 : i; drawParts(i); });
          b.setAttribute("aria-pressed", String(st.picked === i)); b.dataset.i = i;
          wrap.append(b);
          if (st.picked === i) {
            const mv = el("span", "cb-move"), cols = st.parts.map((y, j) => y.col ? j : -1).filter((j) => j >= 0), at = cols.indexOf(i);
            const swap = (j) => { [st.parts[i], st.parts[j]] = [st.parts[j], st.parts[i]]; redo(j); };
            if (at > 0) mv.append(btn("small secondary", "‹", () => swap(cols[at - 1]), `Move ${x.col} earlier`));
            if (at < cols.length - 1) mv.append(btn("small secondary", "›", () => swap(cols[at + 1]), `Move ${x.col} later`));
            mv.append(btn("small secondary", "×", () => {
              const text = (k) => st.parts[k] && "text" in st.parts[k];
              if (text(i - 1)) st.parts.splice(i - 1, 2); else st.parts.splice(i, text(i + 1) ? 2 : 1);
              redo(-1);
            }, `Take out ${x.col}`));
            wrap.append(mv);
          }
        } else {
          const b = btn("cb-text", shown(x.text), () => {
            const f = el("input", "cb-text"); f.value = x.text; f.setAttribute("aria-label", "Text between the columns"); f.maxLength = 200;
            const done = () => { if (!f.isConnected) return; if (f.value) x.text = f.value; else st.parts.splice(i, 1); redo(-1); };
            f.addEventListener("blur", done);
            f.addEventListener("keydown", (e) => { if (e.key === "Enter") { e.preventDefault(); f.blur(); } });
            b.replaceWith(f); f.focus(); f.select();
          }, `Text: ${shown(x.text)}. Change it`);
          wrap.append(b);
        }
      });
      const add = el("select"); add.setAttribute("aria-label", "Add a column"); add.append(new Option("+ Column", ""));
      const used = new Set(st.parts.map((x) => x.col));
      [["New in this version", true], ["Also in the old one", false]].forEach(([label, fresh]) => {
        const g = el("optgroup"); g.label = label;
        st.info.columns.filter((c) => c.new === fresh && !used.has(c.name)).forEach((c) => g.append(new Option(c.name, c.name)));
        if (g.children.length) add.append(g);
      });
      add.addEventListener("change", () => {
        if (!add.value) return;
        const texts = st.parts.filter((x) => "text" in x), last = st.parts[st.parts.length - 1];
        if (last && last.col) st.parts.push({text: texts.length ? texts[texts.length - 1].text : ", "});
        st.parts.push({col: add.value}); redo(-1);
        body.querySelector("select").focus();
      });
      wrap.append(add, btn("small secondary", "+ Text", () => {
        const last = st.parts[st.parts.length - 1];
        if (!last || last.col) st.parts.push({text: " "});
        drawParts();
        const t = body.querySelectorAll("button.cb-text"); t[t.length - 1].click();
      }));
      body.replaceChildren(wrap, el("small", "muted", "Empty columns are left out, with their separator."));
      if (focus >= 0) body.querySelector(`[data-i="${focus}"]`)?.focus();
    };

    // ── calculate, describe
    const drawCalc = () => {
      const r = el("div", "cb-row"), f = el("input"); f.value = st.formula; f.placeholder = "quantity * unit_price"; f.setAttribute("aria-label", "Formula");
      f.addEventListener("input", () => { st.formula = f.value; changed(); });
      f.addEventListener("keydown", (e) => { if (e.key === "Enter") e.preventDefault(); });
      const add = el("select"); add.setAttribute("aria-label", "Put a column in the formula"); add.append(new Option("+ Column", ""));
      st.info.columns.filter((c) => /^(tinyint|smallint|integer|bigint|real|double|decimal)/.test(c.type)).forEach((c) => add.append(new Option(c.name, /^[a-z_][a-z0-9_]*$/.test(c.name) ? c.name : `"${c.name.replaceAll('"', '""')}"`)));
      add.addEventListener("change", () => { if (add.value) { f.setRangeText(add.value, f.selectionStart, f.selectionEnd, "end"); add.value = ""; st.formula = f.value; f.focus(); changed(); } });
      r.append(f, add);
      body.replaceChildren(r, el("small", "muted", "Columns, numbers, + - * / and round(). The result keeps the old column's type."));
    };
    const drawWords = () => {
      const r = el("div", "cb-row"), f = el("input"); f.value = st.words; f.placeholder = "The amount in euros: cents divided by 100"; f.setAttribute("aria-label", "How it's made, in your own words"); f.maxLength = 2000;
      const go = () => { if (!f.value.trim()) { f.focus(); return; } send({how: "words", words: f.value}, () => { adv.open = true; }); note.textContent = "Asking the AI model…"; };
      f.addEventListener("input", () => { st.words = f.value; });
      f.addEventListener("keydown", (e) => { if (e.key === "Enter") { e.preventDefault(); go(); } });
      r.append(f, btn("small", "Write it", go));
      body.replaceChildren(r, el("small", "muted", "The AI model gets the names and types of the columns, no values. Check the preview."));
    };
    const draw = () => {
      modes.replaceChildren(...[["combine", "Combine columns"], ["calc", "Calculate"], ...(st.info.ai ? [["words", "Describe in words"]] : [])].map(([m, label]) => {
        const b = btn("chip" + (st.mode === m ? " active" : ""), label, () => { st.mode = m; draw(); if (m === "combine" ? st.parts.length : m === "calc" && st.formula.trim()) changed(); });
        b.setAttribute("aria-pressed", String(st.mode === m));
        return b;
      }));
      if (st.mode === "combine") drawParts(); else if (st.mode === "calc") drawCalc(); else if (st.mode === "words") drawWords(); else body.replaceChildren(el("small", "muted", "Written as SQL: see Advanced."));
    };
    const take = (a) => { st.mode = a.mode; if (a.parts) st.parts = a.parts; if (a.formula) st.formula = a.formula; if (a.mode === "sql") adv.open = true; draw(); };

    const offer = () => {
      const s = st.info.suggestion;
      suggest.hidden = !s;
      if (!s) return;
      const t = el("span"); t.append(el("b", "", "Suggestion: "), s.to ? `renamed to ${s.to}.` : `${s.said}.`, ` Matches ${s.hits} of ${s.of} sample rows.`);
      suggest.replaceChildren(t, btn("small", "Use this", () => {
        if (s.to) { to.value = s.to; toRadio.checked = true; show(); to.focus(); return; }
        take(structuredClone(s)); changed();
      }));
    };
    const open = async () => {
      st.info = {};
      note.textContent = "Comparing rows of both versions…";
      let a;
      try { a = await ask({how: "open"}); } catch { a = {error: "Studio can't be reached: try again."}; }
      if (a.error) { st.info = null; note.textContent = ""; fail(a.error); return; }
      st.info = a; fail("");
      note.textContent = a.suggestion ? "" : a.why || "No suggestion: the sample rows didn't show how it's made.";
      offer();
      st.mode = a.number ? "calc" : "combine";
      draw();
      if (sql.value.trim()) send({how: "sql", sql: sql.value}, take);
    };
    const show = () => { box.hidden = !radio.checked; if (radio.checked && !st.info) open(); };
    sql.addEventListener("input", () => { if (!st.info) return; if (sql.value.trim()) send({how: "sql", sql: sql.value}, (a) => { st.mode = a.mode; if (a.parts) st.parts = a.parts; if (a.formula) st.formula = a.formula; draw(); }); else clear(); });
    radios.forEach((r) => r.addEventListener("change", show));
    row.addEventListener("input", () => queueMicrotask(show));      // (typing in another choice's field picks it: product-form.js)
    show();
  });
})();
