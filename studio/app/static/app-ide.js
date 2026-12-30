/* The app builder (app_ide.html): describe the app in the chat, the AI writes and checks it (appai.py), the code lands in the
 * editor, the preview runs the draft as you; Publish gives it to everyone. Text from the model or the app is only ever set
 * with textContent. */
(function () {
  const $ = (i) => document.getElementById(i);
  const ide = $("ide"), base = ide.dataset.base, D = JSON.parse($("ide-data").textContent);
  const el = (tag, text, cls) => { const e = document.createElement(tag); if (text) e.textContent = text; if (cls) e.className = cls; return e; };
  const btn = (text, cls, fn, title) => { const b = el("button", text, cls); b.type = "button"; if (title) b.title = title; if (fn) b.onclick = fn; return b; };
  const post = async (path, body) => {
    const r = await fetch(base + path, {method: "POST", headers: {"Content-Type": "application/json"}, body: JSON.stringify(body || {})});
    const b = await r.json().catch(() => ({error: `Studio answered ${r.status}.`}));
    if (!r.ok) throw new Error(b.error || b.detail || `Studio answered ${r.status}.`);
    return b;
  };
  const clock = () => new Date().toLocaleTimeString([], {hour: "2-digit", minute: "2-digit"});
  const mmss = (s) => `${Math.floor(s / 60)}:${String(Math.floor(s % 60)).padStart(2, "0")}`;
  const say = (t) => { $("ide-say").textContent = t; };
  const ago = (at) => {
    const s = Date.now() / 1000 - at;
    return s < 90 ? "just now" : s < 5400 ? `${Math.round(s / 60)} minutes ago` : s < 129600 ? `${Math.round(s / 3600)} hours ago` : `${Math.round(s / 86400)} days ago`;
  };

  // ── the editor ─────────────────────────────────────────────────────────
  const dark = () => document.documentElement.dataset.theme === "dark" ||
    (document.documentElement.dataset.theme !== "light" && matchMedia("(prefers-color-scheme: dark)").matches);
  ace.config.set("basePath", "/static/vendor/ace");
  const ed = ace.edit("ide-editor", {
    mode: "ace/mode/python", theme: dark() ? "ace/theme/tomorrow_night" : "ace/theme/chrome", tabSize: 4, useSoftTabs: true,
    fontSize: 13, showPrintMargin: false, enableKeyboardAccessibility: true, tooltipFollowsMouse: false, scrollPastEnd: 0.3,
  });
  ed.textInput.getElement().setAttribute("aria-label", "app.py. Press Escape, then Tab, to leave the editor");
  ed.setValue(D.draft || "", -1);
  ed.session.getUndoManager().reset();
  matchMedia("(prefers-color-scheme: dark)").addEventListener("change", () => ed.setTheme(dark() ? "ace/theme/tomorrow_night" : "ace/theme/chrome"));
  ed.commands.addCommand({name: "run", bindKey: {win: "Ctrl-Enter|Ctrl-S", mac: "Cmd-Enter|Cmd-S"}, exec: () => run()});
  document.addEventListener("keydown", (e) => {          // (Ctrl+Enter / Ctrl+S anywhere but the chat box)
    if ((e.ctrlKey || e.metaKey) && (e.key === "Enter" || e.key === "s") && e.target.id !== "ide-prompt" && !ed.isFocused()) { e.preventDefault(); run(); }
  });
  // the chat folds away, so the code or the preview has the width; how it was is remembered on this device
  const fold = (hide, keep) => {
    $("ide-body").classList.toggle("no-chat", hide);
    $("ide-fold").textContent = hide ? "Show the chat" : "Hide the chat"; $("ide-fold").setAttribute("aria-expanded", String(!hide));
    if (keep) try { localStorage.setItem("poldrix-ide-chat", hide ? "0" : "1"); } catch (e) { /* no storage: this page only */ }
    ed.resize();
  };
  $("ide-fold").onclick = () => fold(!$("ide-body").classList.contains("no-chat"), true);
  try { if (localStorage.getItem("poldrix-ide-chat") === "0" && D.draft) fold(true); } catch (e) { /* (shown) */ }
  const isExample = () => ed.getValue().trim() === (D.example || "").trim();
  const codeTab = $("tab-code");
  function lines(changed) {
    const n = ed.getValue().trim() ? ed.session.getLength() : 0;
    codeTab.textContent = n ? `Code · ${n} lines` : "Code";
    if (changed && codeTab.getAttribute("aria-selected") !== "true") codeTab.classList.add("changed");
  }

  // ── draft and published ────────────────────────────────────────────────
  let saved = D.draft || "", published = D.published || "", timer = null, saving = null, works = null, ranOnce = false;
  const pub = $("ide-publish"), cue = $("ide-code-cue");
  function state() {
    const s = $("ide-state"), v = ed.getValue();
    s.className = "ide-state";
    if (v !== saved) { s.textContent = "Saving…"; if (cue) cue.textContent = "Saving draft…"; }
    else {
      if (!published) { s.textContent = "Draft · not published yet"; s.classList.add("draft"); }
      else if (v === published) { s.textContent = "Published · up to date"; s.classList.add("ok"); }
      else { s.textContent = "Draft · changes not published"; s.classList.add("draft"); }
      if (cue) cue.textContent = "✓ Draft auto-saved · Ctrl+Enter to Run";
    }
    // the one button that matters: what Publish would do
    const nothing = !v.trim() || isExample();
    pub.disabled = nothing || (!!published && v === published);
    pub.textContent = nothing || !published ? "Publish" : v === published ? "Published ✓" : "Publish changes";
    pub.title = nothing ? "Edit app.py or build with AI to enable Publish" : v === published ? "Everyone who opens the app gets this version" : "Everyone who opens the app will get this version";
    pub.classList.toggle("ready", !pub.disabled && works === v);
  }
  $("ide-state").addEventListener("click", () => {
    const h = $("ide-state-help"), open = h.hidden; h.hidden = !open; $("ide-state").setAttribute("aria-expanded", String(open));
  });
  document.addEventListener("click", (e) => { if (!e.target.closest("#ide-state, #ide-state-help")) { $("ide-state-help").hidden = true; $("ide-state").setAttribute("aria-expanded", "false"); } });
  async function saveDraft() {
    clearTimeout(timer);
    const v = ed.getValue();
    if (v === saved) return;
    saving = post("/draft", {code: v}).then(() => { saved = v; }).catch((e) => { $("ide-state").textContent = "Not saved: " + e.message; })
      .finally(() => { saving = null; state(); });
    return saving;
  }
  ed.session.on("change", () => { state(); lines(false); clearTimeout(timer); timer = setTimeout(saveDraft, 1200); });
  addEventListener("beforeunload", (e) => { if (ed.getValue() !== saved) { saveDraft(); e.preventDefault(); e.returnValue = ""; } });

  // ── tabs ───────────────────────────────────────────────────────────────
  const tabs = [$("tab-preview"), codeTab];
  function show(which) {
    for (const t of tabs) {
      const on = t.id === "tab-" + which;
      t.setAttribute("aria-selected", on); t.tabIndex = on ? 0 : -1;
      $(t.getAttribute("aria-controls")).hidden = !on;
    }
    if (cue) cue.hidden = which !== "code";
    if (which === "code") {
      codeTab.classList.remove("changed");
      const tourOpen = document.getElementById("tour-dock") && !document.body.classList.contains("tour-min");
      if ((tourOpen || startCode) && !$("ide-body").classList.contains("no-chat")) fold(true, false);
      ed.resize(); ed.focus();
    }
  }
  tabs.forEach((t, i) => {
    t.addEventListener("click", () => show(t.id.slice(4)));
    t.addEventListener("keydown", (e) => {
      const to = {ArrowRight: i + 1, ArrowLeft: i - 1, Home: 0, End: tabs.length - 1}[e.key];
      if (to === undefined) return;
      e.preventDefault();
      const n = tabs[(to + tabs.length) % tabs.length]; n.focus(); show(n.id.slice(4));
    });
  });

  // ── the preview (the draft, live, as you) and checking it works ────────
  const frame = $("ide-frame"), empty = $("ide-empty"), problems = $("ide-problems"), pane = $("pane-preview");
  frame.addEventListener("load", () => pane.classList.remove("loading"));
  function waiting(text) { frame.hidden = true; empty.hidden = false; $("ide-empty-text").textContent = text; }
  function preview() {
    if (!ed.getValue().trim() || (isExample() && D.ai && !ranOnce)) {
      $("ide-phases").hidden = true; $("ide-elapsed").textContent = "";
      waiting(D.ai ? "Tell the chat what the app should show, or switch to Code and press ▶ Run." : "Write the app in Code, then press ▶ Run.");
      return;
    }
    empty.hidden = true; frame.hidden = false; pane.classList.add("loading");
    frame.src = `${base}/open?draft=1&_=${Date.now()}`;
  }
  let checking = 0;
  async function check() {
    const n = ++checking;
    problems.className = "ide-problems busy"; problems.replaceChildren(el("span", "Checking it works…"));
    try {
      const t = await post("/test", {code: ed.getValue()});
      if (n === checking) report(t, ed.getValue());
    } catch (e) { if (n === checking) { problems.className = "ide-problems bad"; problems.replaceChildren(el("span", e.message)); } }
  }
  function details(text) {
    const d = el("details"); d.append(el("summary", "Details"), el("code", String(text).slice(0, 4000))); return d;
  }
  function report(t, code) {
    if (!t) { problems.className = "ide-problems"; problems.replaceChildren(); return; }
    if (t.ok) {
      works = code; state();
      problems.className = "ide-problems ok"; problems.title = "It ran once with your rights, on your data";
      problems.replaceChildren(el("span", `✓ Works · ${t.summary || "it ran"} · checked ${clock()}`));
      return;
    }
    works = null; state();
    problems.className = "ide-problems bad"; problems.title = "";
    const first = (t.exceptions || [])[0], msg = first ? first.message : (t.errors_shown || [])[0] || "It failed.";
    const row = [el("span", "✗ " + String(msg).split("\n")[0].slice(0, 160))];
    if (D.ai && $("ide-prompt")) row.push(btn("Ask AI to fix it", "small", () => { fold(false); ask(`It fails: ${String(msg).slice(0, 600)}. Fix it.`); }));
    const m = first && /app\.py", line (\d+)/.exec(first.trace || "");
    if (m) row.push(btn(`Go to line ${m[1]}`, "small secondary", () => { show("code"); ed.gotoLine(+m[1], 0, true); ed.focus(); }));
    if (first && first.trace) row.push(details(first.trace));
    problems.replaceChildren(...row);
  }
  async function run() {
    ranOnce = true;
    await saveDraft(); if (saving) await saving;
    show("preview"); preview(); if (ed.getValue().trim()) check();
  }
  $("ide-run").addEventListener("click", run);

  // ── publish, versions, rename ──────────────────────────────────────────
  pub.addEventListener("click", async () => {
    pub.disabled = true;
    try {
      const v = ed.getValue(), r = await post("/publish", {code: v});
      saved = published = v; drawVersions(r.versions || []); state();
      $("ide-open").hidden = false;
      problems.className = "ide-problems ok";
      const link = location.origin + location.pathname;
      problems.replaceChildren(el("span", "✓ Published. Everyone in the workspace who opens the app gets this version now."),
        btn("Copy link", "small secondary", (e) => navigator.clipboard.writeText(link).then(() => { e.target.textContent = "Copied"; }), link));
      say("Published.");
    } catch (err) { problems.className = "ide-problems bad"; problems.replaceChildren(el("span", "Not published: " + err.message)); state(); }
  });
  function drawVersions(vs) {
    const list = $("ide-versions-list");
    if (!vs.length) { list.replaceChildren(el("p", "Nothing published yet. Each time you publish, that version is kept here.", "muted")); return; }
    list.replaceChildren(...vs.map((v, i) => {
      const row = el("div", "", "ide-version"), what = el("span");
      if (i === 0) what.append(el("span", "Live", "badge live"), " ");
      const when = el("span", `${ago(v.at)} · ${v.by}`); when.title = new Date(v.at * 1000).toLocaleString(); what.append(when);
      row.append(what);
      const b = btn("Use this version", "small secondary", null, "Puts it in the draft; Publish makes it live again");
      b.onclick = async () => {
        if (ed.getValue() !== published && !b.dataset.sure) { b.dataset.sure = "1"; b.textContent = "Replace your unpublished changes?"; return; }
        try { const r = await post("/restore", {version: v.id}); ed.setValue(r.code, -1); saved = r.code; state(); lines(true); $("ide-versions").open = false; run(); }
        catch (e) { b.textContent = e.message; }
      };
      row.append(b);
      return row;
    }));
  }
  drawVersions(D.versions || []);
  const name = $("ide-name");
  let named = name.value;
  async function rename() {
    if (name.value.trim() === named) { name.value = named; return; }
    try {
      const r = await post("/rename", {name: name.value}); named = name.value = r.name; name.size = Math.max(r.name.length, 8);
      document.title = `${r.name} · poldrix`; const h = document.querySelector(".crumbs .here"); if (h) h.textContent = r.name;
    } catch (e) { problems.className = "ide-problems bad"; problems.replaceChildren(el("span", e.message)); name.value = named; }
  }
  name.addEventListener("input", () => { name.size = Math.max(name.value.length, 8); });
  name.addEventListener("keydown", (e) => { if (e.key === "Enter") { e.preventDefault(); name.blur(); } if (e.key === "Escape") { name.value = named; name.blur(); } });
  name.addEventListener("blur", rename);

  // ── the chat ───────────────────────────────────────────────────────────
  const log = $("ide-log"), box = $("ide-prompt");
  function inline(into, text) {
    for (const p of String(text).split(/(\*\*[^*]+\*\*|`[^`]+`)/)) {
      if (/^\*\*[^*]+\*\*$/.test(p)) into.append(el("b", p.slice(2, -2)));
      else if (/^`[^`]+`$/.test(p)) into.append(el("code", p.slice(1, -1)));
      else if (p) into.append(p);
    }
  }
  function prose(into, text) {
    into.replaceChildren();
    const plain = String(text).replace(/```[\s\S]*?(```|$)/g, "").trim();
    for (const para of plain.split(/\n{2,}/)) {
      if (!para.trim()) continue;
      const p = el("p"); inline(p, para.trim()); into.append(p);
    }
  }
  const meta = (who, at) => el("div", `${who} · ${at}`, "ide-meta");
  function said(role, text, at) {
    // Auto-hide the starter suggestion chips once a real conversation begins so chat stays clean
    log.querySelectorAll(".ide-msg.intro .chips").forEach((c) => c.remove());
    const m = el("div", "", "ide-msg " + (role === "user" ? "me" : "ai"));
    const when = at ? new Date(at * 1000).toLocaleTimeString([], {hour: "2-digit", minute: "2-digit"}) : clock();
    if (role === "user") { m.append(el("p", text), meta("You", when)); }
    else {
      const made = /\[app\.py: ([^\]]*)\]\s*$/.exec(text);
      const body = el("div"); prose(body, made ? text.slice(0, made.index) : text);
      m.append(meta("AI", when), body);
      if (made) m.append(el("div", "Wrote app.py · " + made[1], "ide-step done"));
    }
    log.append(m); log.scrollTop = log.scrollHeight;
    return m;
  }
  function suggest(into, ideas) {
    const row = el("div", "", "chips");
    for (const s of ideas) row.append(btn(s, "chip", () => { if (!box) return; box.value = s; box.focus(); box.setSelectionRange(s.length, s.length); }, "Puts it in the box: change it, then send"));
    into.append(row);
  }
  function starters() {
    const t = (D.tables || []).map((x) => x.split(".").pop().replace(/_/g, " "));
    const a = t[0] || "my table", b = t[1] || a;
    return [`A dashboard of ${a}: the key numbers on top and a chart over time`, `Let people filter ${a} and see the matching rows`,
            `Compare ${b} by category as a bar chart`];
  }
  if (!(D.chat || []).length) {
    const hello = el("div", "", "ide-msg ai intro");
    hello.append(el("p", D.ai ? "Tell me what the app should show. I'll write it from this workspace's tables, check it works, and show it on the right. It takes a minute or two."
                              : "Write the app in Code. Run shows it on the right, as you; Publish gives it to the workspace."));
    if (D.ai) suggest(hello, starters());
    log.append(hello);
  }
  for (const c of D.chat || []) said(c.role, c.content, c.at);

  function placeholder() {
    if (box) box.placeholder = !ed.getValue().trim() || isExample() ? "Describe the app: what it shows, from which data, for whom…" : "What should change? Add a date filter, make it a line chart…";
  }

  // the phases, in the preview while the AI works on a new app
  const PHASES = [[/^Reading/, "read"], [/^Writing|^Thinking/, "write"], [/^Checking|^Trying/, "try"], [/^Fixing|^It failed/, "fix"]];
  function phase(text) {
    const hit = PHASES.find(([re]) => re.test(text)); if (!hit) return;
    let past = true;
    for (const li of $("ide-phases").children) {
      const now = li.dataset.p === hit[1];
      li.toggleAttribute("aria-current", now); li.classList.toggle("done", past && !now);
      if (now) { past = false; say(li.textContent + "…"); }
    }
  }

  let busy = null;
  async function ask(prompt) {
    if (busy || !prompt.trim()) return;
    await saveDraft();
    said("user", prompt);
    if (box) box.value = "";
    const m = el("div", "", "ide-msg ai"), body = el("div"), steps = el("ol", "", "ide-steps");
    m.append(meta("AI", clock()), body, steps); log.append(m);
    let text = "", last = null, thought = 0, thinking = null, writing = null, fails = 0, ok = null, summary = "";
    const t0 = Date.now();
    const step = (t, cls) => {
      if (last && last.classList.contains("now")) last.classList.replace("now", "done");
      last = el("li", t, "ide-step " + (cls || "now")); steps.append(last); log.scrollTop = log.scrollHeight;
      return last;
    };
    const fresh = !ed.getValue().trim() || isExample();
    if (fresh) {
      waiting(""); $("ide-phases").hidden = false;
      for (const li of $("ide-phases").children) { li.className = ""; li.removeAttribute("aria-current"); }
    }
    problems.className = "ide-problems busy"; problems.replaceChildren(el("span", "The AI is working. The preview updates when it's done."));
    const tick = setInterval(() => {
      const s = (Date.now() - t0) / 1000;
      if (fresh) $("ide-elapsed").textContent = `${mmss(s)} so far · it usually takes 1 to 4 minutes. You can leave this page open.`;
      if (last && last.classList.contains("now")) last.dataset.t = mmss(s);
    }, 1000);
    busy = new AbortController();
    $("ide-send").disabled = true; $("ide-stop").hidden = false;
    try {
      const r = await fetch(base + "/ai", {method: "POST", headers: {"Content-Type": "application/json"}, signal: busy.signal,
                                           body: JSON.stringify({prompt, code: ed.getValue()})});
      if (!r.ok) { const b = await r.json().catch(() => ({})); throw new Error(b.detail || b.error || `Studio answered ${r.status}.`); }
      const rd = r.body.getReader(), dec = new TextDecoder();
      let buf = "";
      for (;;) {
        const {value, done} = await rd.read();
        if (done) break;
        buf += dec.decode(value, {stream: true});
        let i;
        while ((i = buf.indexOf("\n")) >= 0) {
          const line = buf.slice(0, i); buf = buf.slice(i + 1);
          if (!line.trim()) continue;
          const e = JSON.parse(line);
          if (e.t === "status") {
            thinking = writing = null;
            const f = /^It failed: ?([\s\S]*)/.exec(e.v);
            if (f) {
              if (last && last.classList.contains("now")) last.classList.replace("now", "done");
              const li = el("li", "", "ide-step bad"), d = el("details");
              d.append(el("summary", `Try ${++fails} didn't work: fixing it`), el("code", f[1]));
              li.append(d); steps.append(li); last = null; phase("Fixing");
            } else { const t = e.v.replace(/^Trying it out, as you…/, "Checking it works…"); step(t); phase(t); }
          } else if (e.t === "thinking") {
            thought += String(e.v || "").split(/\s+/).filter(Boolean).length;
            if (!thinking) thinking = step("Thinking…");
            thinking.textContent = `Thinking… (${thought.toLocaleString()} words)`;
          } else if (e.t === "tool") {
            step(`Looked at ${Object.values(e.args || {}).filter(Boolean).join(" · ") || e.name}`);
          } else if (e.t === "text") {
            text += e.v || ""; prose(body, text);
            if ((text.match(/```/g) || []).length % 2 === 1) {                  // (the code, as it's written: its lines, not the code)
              const n = text.slice(text.lastIndexOf("```")).split("\n").length - 1;
              if (!writing) writing = step("Writing app.py…");
              writing.textContent = `Writing app.py · ${n} line${n === 1 ? "" : "s"}`;
            }
          } else if (e.t === "code") {
            ed.setValue(e.v, -1); saved = e.v; lines(true); placeholder();
            ok = !!(e.test && e.test.ok); summary = e.summary || "";
            if (last && last.classList.contains("now")) last.classList.replace("now", "done");
            step(ok ? `Works · ${summary}` : summary, ok ? "done" : "bad"); last = null;
            $("ide-phases").hidden = true;
            show("preview"); preview(); report(e.test ? {...e.test, summary} : null, e.v); state();
          } else if (e.t === "error") { step(e.v, "bad"); last = null; ok = false; }
        }
      }
    } catch (err) {
      step(err.name === "AbortError" ? "Stopped." : err.message, "bad"); last = null;
    } finally {
      clearInterval(tick);
      if (last && last.classList.contains("now")) last.classList.replace("now", "done");
      busy = null; $("ide-send").disabled = false; $("ide-stop").hidden = true;
      $("ide-phases").hidden = true; $("ide-elapsed").textContent = "";
      if (frame.hidden) preview();
      if (problems.classList.contains("busy")) { problems.className = "ide-problems"; problems.replaceChildren(); }
      // the run, folded into one line; its outcome stays in view
      const sum = el("details", "", "ide-run-sum");
      sum.append(el("summary", `${ok ? "Built" : "Stopped"} in ${mmss((Date.now() - t0) / 1000)}${fails ? ` · fixed ${fails} problem${fails === 1 ? "" : "s"}` : ""}`), steps);
      m.append(sum);
      if (ok) {
        const nx = el("div", "", "ide-next");
        nx.append(el("p", "It works: try it on the right. Happy with it? Publish gives it to everyone in the workspace."));
        nx.append(btn(published ? "Publish changes" : "Publish it", "small", () => pub.click()));
        suggest(nx, ["Add a date filter", "Show the rows as a table too", "Make the chart a line over time"]);
        m.append(nx);
        say(`App ready: ${summary}.`);
      } else say("The app isn't working yet. The chat says what failed.");
      log.scrollTop = log.scrollHeight;
      if (box) box.focus();
    }
  }
  const form = $("ide-ask");
  if (form) {
    form.addEventListener("submit", (e) => { e.preventDefault(); ask(box.value); });
    box.addEventListener("keydown", (e) => {
      if (e.key === "Enter" && !e.shiftKey && !e.isComposing) { e.preventDefault(); form.requestSubmit(); }
      if (e.key === "Escape" && busy) { e.preventDefault(); busy.abort(); }
    });
    $("ide-stop").addEventListener("click", () => busy && busy.abort());
  }

  // ── start ──────────────────────────────────────────────────────────────
  const startCode = new URLSearchParams(location.search).get("tab") === "code";
  state(); lines(false); placeholder();
  let first = "";
  try { first = sessionStorage.getItem("app-ask:" + location.pathname) || ""; sessionStorage.removeItem("app-ask:" + location.pathname); } catch {}
  if (startCode) { fold(true, false); show("code"); preview(); }
  else if (first && form) ask(first);
  else { preview(); if (ed.getValue().trim() && !(isExample() && D.ai)) check(); }
})();
