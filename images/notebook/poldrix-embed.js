/* poldrix: JupyterLab inside Studio's notebook page. Inlined into JupyterLab's page (index.html)
 * by the notebook image; does nothing unless the page is in an iframe.
 *
 * 1. History: JupyterLab's router must not add browser history entries, or Back steps the iframe
 *    (a folder listing, a reload without the outputs just run) while Studio's page stays put.
 * 2. Chrome: Studio's shell has the title, the actions and the lakehouse explorer, so JupyterLab's
 *    own header, menu bar, side bars, status bar and the notebook's toolbar are hidden. What only that toolbar had
 *    (one cell's actions and kind, restart and run all, the debugger) is under Studio's More menu.
 * 3. Bridge (postMessage) with Studio, the only page allowed to frame JupyterLab (the server's CSP:
 *    frame-ancestors 'self' <Studio>), so a message from window.parent is Studio's (or our own).
 *    In:  {poldrix: "hello"} · run-all · interrupt · restart · save · insert-cell {code} ·
 *         set-lakehouse {lakehouse, workspace} · add-lakehouse {lakehouse, workspace} ·
 *         remove-lakehouse {lakehouse} · set-kernel {name} · set-shared {on} · toggle-params · style {vars, dark} ·
 *         inline-ai {on} · inline-result {id, text} · exec {id, code} (silent, for the Data Wrangler) · get-notebook {id} · set-cell {index, code} ·
 *         run-cell · add-cell · cut-cell · copy-cell · paste-cell · cell-kind {kind} · restart-run-all · debugger ·
 *         comment-marks {marks: {cell id: n}} (a badge on each cell with comments) · go-cell {id}
 *    Out: {poldrix: "ready", path, kernel, status, dirty, lakehouse, lakehouses, params, shared} · status {status} · shared {on} ·
 *         dirty {dirty} · saved · lakehouse {lakehouse, lakehouses} · params {has} · error {message} ·
 *         session {mem_used, mem_limit, oom_kills, kernels, rss, spark, idle_timeout, spark_ui, shared, shared_rss, shared_kernels} ·
 *         complete {id, before, after, cells, kernel} · exec-result {id, ok, text, error} · notebook {id, cells, active, kernel_name} ·
 *         cell {id, excerpt, kind} (the selected cell) · comment-open {id, excerpt} (its badge clicked)
 * Needs window.jupyterapp (the server runs with --LabApp.expose_app_in_browser=True).
 */
(function () {
  var embedded;
  try { embedded = window.self !== window.top; } catch (e) { embedded = true; }
  if (!embedded) return;

  // 0. the Git extension has nothing to show in the embedded editor (one notebook, no side bars),
  //    and its panel still looks for a repository and logs errors for workspace folders: off here
  //    (this runs before JupyterLab's deferred bundle reads its page config); full JupyterLab keeps it
  try {
    var cfg = document.getElementById("jupyter-config-data");
    var data = JSON.parse(cfg.textContent);
    data.disabledExtensions = (data.disabledExtensions || []).concat(["@jupyterlab/git"]);
    cfg.textContent = JSON.stringify(data);
  } catch (e) { /* no config element: nothing to do */ }

  // 1. history
  var replace = history.replaceState.bind(history);
  history.pushState = function (state, title, url) { return replace(state, title, url); };

  var studio = null;              // Studio's origin, from its hello (only window.parent may say it)
  var panel = null;

  function post(msg) {
    if (studio) window.parent.postMessage(Object.assign({poldrix: "event"}, msg), studio);
  }
  function poldrixMeta(p) {
    var m = p && p.context && p.context.model;
    return (m && (m.getMetadata ? m.getMetadata("poldrix") : (m.metadata || {}).poldrix)) || {};
  }
  function kernelName(p) {
    var sc = p && p.sessionContext, k = sc && sc.session && sc.session.kernel;
    return (k && k.name) || (sc && sc.kernelPreference && sc.kernelPreference.name) || null;
  }
  function lakehouseOf(p) { return poldrixMeta(p).lakehouse || null; }
  // the other lakehouses attached to the notebook (+ Add lakehouse): metadata poldrix.lakehouses [{name, workspace}]
  function attachedOf(p) {
    var l = poldrixMeta(p).lakehouses;
    return Array.isArray(l) ? l.filter(function (x) { return x && x.name; }) : [];
  }
  function attachedNames(p) { return attachedOf(p).map(function (x) { return String(x.name); }); }
  function setMeta(next) {
    panel.context.model.setMetadata("poldrix", next);
    post({type: "lakehouse", lakehouse: next.lakehouse || null, lakehouses: attachedNames(panel)});
  }
  function state() {
    return {
      path: panel ? panel.context.path : null,
      kernel: panel && panel.sessionContext.kernelDisplayName,
      kernel_name: kernelName(panel),
      status: panel ? panel.sessionContext.kernelDisplayStatus : "unknown",
      dirty: !!(panel && panel.context.model.dirty),
      lakehouse: lakehouseOf(panel),
      lakehouses: attachedNames(panel),
      params: markParams(),
      shared: !!poldrixMeta(panel).shared_session
    };
  }

  // 2. chrome: only the notebook itself
  function strip(app) {
    var s = app.shell;
    var steps = [
      function () { s._headerPanel.hide(); },
      function () { s._topHandler.panel.hide(); },
      function () { s._menuHandler.panel.hide(); },
      function () { s.collapseLeft(); s._leftHandler.sideBar.hide(); },
      function () { s.collapseRight(); s._rightHandler.sideBar.hide(); },
      function () { s._bottomPanel.hide(); }
    ];
    steps.forEach(function (f) { try { f(); } catch (e) { /* a JupyterLab upgrade moved it */ } });
    var css = document.createElement("style");
    css.textContent = THEME + ".poldrix-param-cell { box-shadow: inset 3px 0 0 #8b5cf6; }" +
      ".poldrix-param-cell::before { content: 'Parameters'; display: inline-block; margin: 0 0 4px calc(var(--jp-cell-prompt-width, 64px) + 6px);" +
      " padding: 1px 8px; border-radius: 999px; background: rgba(139, 92, 246, .12); color: #7c3aed;" +
      " font: 600 10px/1.5 var(--jp-ui-font-family); text-transform: uppercase; letter-spacing: .05em; }" +
      "body[data-jp-theme-light='false'] .poldrix-param-cell::before { background: rgba(167, 139, 250, .16); color: #c4b5fd; }";
    document.head.appendChild(css);
    window.dispatchEvent(new Event("resize"));
  }

  // Studio's look beyond the colours (those come from Studio: the style message): roomier cells,
  // rounded editors, a quiet toolbar, tables like Studio's
  var THEME = [
    ".jp-Notebook { padding: 10px 14px 0 6px; background: var(--jp-layout-color0); }",   // no bottom padding: the notebook is its own scroller (JupyterLab 4), padding would hide its last part
    ".jp-Notebook .jp-Cell { padding: 6px 6px; border-radius: 8px; margin: 2px 0; }",
    ".jp-Notebook .jp-Cell.jp-mod-selected { background: var(--jp-notebook-select-background); }",
    ".jp-Notebook .jp-Cell.jp-mod-active .jp-Collapser-child { background: var(--jp-brand-color1); border-radius: 2px; }",
    ".jp-InputArea-editor { border-radius: 6px; border: 1px solid var(--jp-cell-editor-border-color) !important; }",
    ".jp-mod-active .jp-InputArea-editor, .jp-InputArea-editor.jp-mod-focused { border-color: var(--jp-cell-editor-active-border-color) !important; box-shadow: 0 0 0 2px var(--jp-brand-color3); }",
    ".jp-InputPrompt, .jp-OutputPrompt { font-size: 11.5px; }",
    ".jp-NotebookPanel-toolbar { border-bottom: 1px solid var(--jp-toolbar-border-color); box-shadow: none; padding: 2px 8px; }",
    ".jp-RenderedHTMLCommon table { border-collapse: collapse; font-size: 12.5px; }",
    ".jp-RenderedHTMLCommon th { background: var(--jp-layout-color2); font-weight: 600; }",
    ".jp-RenderedHTMLCommon td, .jp-RenderedHTMLCommon th { border: 1px solid var(--jp-border-color2); padding: 3px 8px; }",
    ".jp-OutputArea-output pre { font-size: 12.5px; }",
    ""
  ].join("\n");

  // the parameters cell (papermill's "parameters" tag): marked in the editor, toggled from Studio
  function tagsOf(cell) {
    var t = cell.model.getMetadata ? cell.model.getMetadata("tags") : (cell.model.metadata || {}).tags;
    return Array.isArray(t) ? t : [];
  }
  function markParams() {
    if (!panel) return false;
    var any = false;
    panel.content.widgets.forEach(function (c) {
      var on = c.model.type === "code" && tagsOf(c).indexOf("parameters") >= 0;
      c.node.classList.toggle("poldrix-param-cell", on);
      any = any || on;
    });
    return any;
  }
  function toggleParams() {
    var cell = panel.content.activeCell;
    if (!cell || cell.model.type !== "code") { post({type: "error", message: "Select a code cell first."}); return; }
    var on = tagsOf(cell).indexOf("parameters") < 0;
    panel.content.widgets.forEach(function (c) {        // one parameters cell per notebook
      var t = tagsOf(c).filter(function (x) { return x !== "parameters"; });
      if (c === cell && on) t.push("parameters");
      if (t.length !== tagsOf(c).length || c === cell) {
        if (t.length) c.model.setMetadata("tags", t); else c.model.deleteMetadata("tags");
      }
    });
    post({type: "params", has: markParams()});
  }

  // the session: this kernel's memory (with its Spark driver), Spark on or off, the server's memory
  // against its limit (the poldrix_session server extension), every 10 s while the tab is visible
  function pollSession(app) {
    var settings = app.serviceManager.serverSettings, base = settings.baseUrl;
    function headers() {        // as JupyterLab's own API calls: the XSRF token (cookie auth), or the token
      var h = {}, m = document.cookie.match(/(?:^|;\s*)_xsrf=([^;]+)/);
      if (m) h["X-XSRFToken"] = decodeURIComponent(m[1]);
      if (settings.token) h["Authorization"] = "token " + settings.token;
      return h;
    }
    function once() {
      if (!panel || !studio || document.hidden) return;
      fetch(base + "poldrix/session", {credentials: "same-origin", headers: headers()})
        .then(function (r) { return r.ok ? r.json() : null; })
        .then(function (j) {
          if (!j) return;
          var s = panel.sessionContext.session, kid = s && s.kernel && s.kernel.id;
          var k = (j.kernels || []).filter(function (x) { return x.id === kid; })[0] || null;
          var sh = j.shared || {}, onShared = !!(k && k.shared && sh.running), ui = onShared ? sh.spark_ui : k && k.spark_ui;
          post({type: "session", mem_used: j.mem_used, mem_limit: j.mem_limit, oom_kills: j.oom_kills || 0, kernels: (j.kernels || []).length,
                rss: k ? k.rss : null, spark: !!(k && k.spark), idle_timeout: j.cull_idle_timeout || 0,
                shared: onShared, shared_rss: onShared ? sh.rss : null, shared_kernels: onShared ? sh.kernels : 0,
                spark_ui: ui ? new URL("poldrix/sparkui/" + ui + "/jobs/", new URL(base, location.href)).href : null});
        }).catch(function () {});
    }
    setInterval(once, 10000);
    setTimeout(once, 1500);
  }

  // comments: the selected cell said to Studio; a badge on each cell that has comments (Studio says which)
  var marks = {};
  function cellInfo(c) {
    var m = c && c.model;
    if (!m) return {id: "", excerpt: ""};
    var src = m.sharedModel.getSource().split("\n").filter(function (l) { return l.trim(); })[0] || "";
    return {id: String(m.id || (m.sharedModel.getId && m.sharedModel.getId()) || ""), kind: m.type, excerpt: src.trim().slice(0, 80)};
  }
  function drawMarks() {
    if (!panel) return;
    panel.content.widgets.forEach(function (c) {
      var info = cellInfo(c), n = marks[info.id] || 0, b = c.node.querySelector(":scope > .poldrix-cmt");
      if (!n) { if (b) b.remove(); return; }
      if (!b) {
        b = document.createElement("button");
        b.type = "button"; b.className = "poldrix-cmt";
        b.style.cssText = "position:absolute;top:4px;right:6px;z-index:5;font:12px var(--jp-ui-font-family);padding:1px 7px;border-radius:10px;" +
          "border:1px solid var(--jp-brand-color1);background:var(--jp-layout-color1);color:var(--jp-brand-color1);cursor:pointer";
        b.addEventListener("click", function (ev) { ev.stopPropagation(); var i = cellInfo(c); post({type: "comment-open", id: i.id, excerpt: i.excerpt}); });
        if (getComputedStyle(c.node).position === "static") c.node.style.position = "relative";
        c.node.appendChild(b);
      }
      b.textContent = "💬 " + n;
      b.title = n + (n === 1 ? " comment" : " comments") + ": open them";
    });
  }
  function watch(p) {
    panel = p;
    try { p.toolbar.hide(); } catch (e) { /* a JupyterLab upgrade moved it: it stays */ }
    markParams();
    p.content.model.cells.changed.connect(function () { setTimeout(markParams, 0); setTimeout(drawMarks, 0); });
    p.content.activeCellChanged.connect(function (_, c) { post(Object.assign({type: "cell"}, cellInfo(c))); });
    p.sessionContext.statusChanged.connect(function () { post({type: "status", status: p.sessionContext.kernelDisplayStatus}); });
    p.sessionContext.kernelChanged.connect(function () { post({type: "status", status: p.sessionContext.kernelDisplayStatus, kernel: p.sessionContext.kernelDisplayName, kernel_name: kernelName(p)}); });
    p.context.model.stateChanged.connect(function (_, a) { if (a.name === "dirty") post({type: "dirty", dirty: a.newValue}); });
    p.context.saveState.connect(function (_, s) { if (s === "completed") post({type: "saved", lakehouse: lakehouseOf(p), lakehouses: attachedNames(p)}); });
    if (p.context.model.metadataChanged) {
      p.context.model.metadataChanged.connect(function () { post({type: "lakehouse", lakehouse: lakehouseOf(p), lakehouses: attachedNames(p)}); });
    }
    post(Object.assign({type: "ready"}, state()));
    post(Object.assign({type: "cell"}, cellInfo(p.content.activeCell)));
  }

  // the debugger has no command of its own to switch it on: its (hidden) toolbar button does
  function toggleDebugger() {
    var b = panel.toolbar.node.querySelector(".jp-DebuggerBugButton") || document.querySelector(".jp-DebuggerBugButton");
    b = b && (b.matches("button, jp-button") ? b : b.querySelector("button, jp-button") || b);
    if (!b || b.disabled || b.getAttribute("aria-disabled") === "true") { post({type: "error", message: "This kernel has no debugger, or it is still starting."}); return; }
    b.click();
  }

  function run(app, cmd, args) {
    return app.commands.execute(cmd, args).catch(function (e) { post({type: "error", message: String(e && e.message || e)}); });
  }

  function handle(app, d) {
    if (!panel) return;
    switch (d.poldrix) {
      case "run-all": return run(app, "notebook:run-all-cells");
      case "interrupt": return run(app, "notebook:interrupt-kernel");
      case "restart": return run(app, "notebook:restart-kernel");
      case "save": return run(app, "docmanager:save");
      case "run-cell": return run(app, "notebook:run-cell-and-select-next");
      case "add-cell": return run(app, "notebook:insert-cell-below");
      case "cut-cell": return run(app, "notebook:cut-cell");
      case "copy-cell": return run(app, "notebook:copy-cell");
      case "paste-cell": return run(app, "notebook:paste-cell-below");
      case "cell-kind":
        if (["code", "markdown", "raw"].indexOf(d.kind) < 0) return;
        return run(app, "notebook:change-cell-to-" + d.kind).then(function () { post(Object.assign({type: "cell"}, cellInfo(panel.content.activeCell))); });
      case "restart-run-all": return run(app, "notebook:restart-run-all");
      case "debugger": return toggleDebugger();
      case "toggle-params": return toggleParams();
      case "comment-marks": marks = (d.marks && typeof d.marks === "object") ? d.marks : {}; drawMarks(); return;
      case "go-cell": {
        var ws = panel.content.widgets, i = ws.findIndex(function (c) { return cellInfo(c).id === String(d.id || ""); });
        if (i < 0) { post({type: "error", message: "That cell isn't in the notebook any more."}); return; }
        panel.content.activeCellIndex = i;
        panel.content.scrollToCell ? panel.content.scrollToCell(ws[i]) : ws[i].node.scrollIntoView({block: "center"});
        return;
      }
      case "exec": {                    // silent: no cell, no history, no execution count
        var id = d.id, kernel = panel.sessionContext.session && panel.sessionContext.session.kernel;
        if (!kernel) { post({type: "exec-result", id: id, ok: false, error: "No kernel is running: run a cell first."}); return; }
        var out = [], err = null;
        var fut = kernel.requestExecute({code: String(d.code || ""), silent: false, store_history: false, allow_stdin: false});
        fut.onIOPub = function (m) {
          var t = m.header.msg_type, c = m.content;
          if (t === "stream" && c.name === "stdout") out.push(c.text);
          else if (t === "error") err = c.ename + ": " + c.evalue;
        };
        return fut.done.then(function () { post({type: "exec-result", id: id, ok: !err, text: out.join(""), error: err}); })
          .catch(function (e) { post({type: "exec-result", id: id, ok: false, error: String(e && e.message || e)}); });
      }
      case "get-notebook": {            // the cells as text (outputs: text and errors, cut short), for the AI pane
        var cells = panel.content.widgets.map(function (c, i) {
          var m = c.model, outs = [];
          if (m.type === "code" && m.outputs) {
            for (var j = 0; j < m.outputs.length; j++) {
              var o = m.outputs.get(j).toJSON();
              if (o.output_type === "error") outs.push(o.ename + ": " + o.evalue);
              else if (o.output_type === "stream") outs.push(String(o.text).slice(-1500));
              else if (o.data && o.data["text/plain"]) outs.push(String(o.data["text/plain"]).slice(0, 1500));
            }
          }
          return {index: i, type: m.type, source: m.sharedModel.getSource(), outputs: outs.join("\n").slice(-3000),
                  count: m.executionCount || null};
        });
        post({type: "notebook", id: d.id, cells: cells, active: panel.content.activeCellIndex, kernel_name: kernelName(panel)});
        return;
      }
      case "set-cell": {                // replace a cell's code (the AI pane's "Apply")
        var w = panel.content.widgets[d.index];
        if (!w) { post({type: "error", message: "That cell isn't there any more."}); return; }
        w.model.sharedModel.setSource(String(d.code || ""));
        panel.content.activeCellIndex = d.index;
        panel.content.scrollToCell ? panel.content.scrollToCell(w) : w.node.scrollIntoView({block: "center"});
        return;
      }
      case "set-kernel": {              // PySpark, Python (no Spark), Spark SQL: saved with the notebook
        var name = String(d.name || "");
        if (["python3", "poldrix-python", "poldrix-sql"].indexOf(name) < 0 || name === kernelName(panel)) return;
        return panel.sessionContext.changeKernel({name: name}).then(function () {
          post({type: "status", status: panel.sessionContext.kernelDisplayStatus, kernel: panel.sessionContext.kernelDisplayName, kernel_name: name});
          return run(app, "docmanager:save");
        }).catch(function (e) { post({type: "error", message: String(e && e.message || e)}); });
      }
      case "set-shared": {             // the Spark session shared with the person's other notebooks: saved with the notebook
        var cs = poldrixMeta(panel), on = !!d.on;
        if (!!cs.shared_session === on) return;
        var ns = Object.assign({}, cs);
        if (on) ns.shared_session = true; else delete ns.shared_session;
        setMeta(ns);
        post({type: "shared", on: on});
        return run(app, "docmanager:save");
      }
      case "insert-cell": {
        var code = String(d.code || "");
        return run(app, "notebook:insert-cell-below").then(function () {
          var cell = panel.content.activeCell;
          if (cell && cell.model.type !== "code") {
            return run(app, "notebook:change-cell-to-code").then(function () { return panel.content.activeCell; });
          }
          return cell;
        }).then(function (cell) {
          if (!cell) return;
          cell.model.sharedModel.setSource(code);
          panel.content.scrollToCell ? panel.content.scrollToCell(cell) : cell.node.scrollIntoView({block: "center"});
          if (d.run) return run(app, "notebook:run-cell");
        });
      }
      case "set-lakehouse": {          // make default: the old default stays attached (as in Fabric)
        var cur = poldrixMeta(panel), name = String(d.lakehouse || "");
        var rest = attachedOf(panel).filter(function (x) { return x.name !== name; });
        if (cur.lakehouse && cur.lakehouse !== name) rest.unshift({name: cur.lakehouse, workspace: cur.workspace || ""});
        var next = Object.assign({}, cur, {lakehouse: name, lakehouses: rest});
        next.workspace = String(d.workspace || "");
        if (!next.workspace) delete next.workspace;
        setMeta(next);
        return run(app, "docmanager:save");
      }
      case "add-lakehouse": {          // the first one becomes the default
        var c0 = poldrixMeta(panel), n0 = String(d.lakehouse || "");
        if (!n0) return;
        if (!c0.lakehouse) return handle(app, {poldrix: "set-lakehouse", lakehouse: n0, workspace: d.workspace});
        if (c0.lakehouse === n0 || attachedNames(panel).indexOf(n0) >= 0) return;
        setMeta(Object.assign({}, c0, {lakehouses: attachedOf(panel).concat([{name: n0, workspace: String(d.workspace || "")}])}));
        return run(app, "docmanager:save");
      }
      case "remove-lakehouse": {       // removing the default: the next attached one takes its place
        var c1 = poldrixMeta(panel), n1 = String(d.lakehouse || "");
        var left = attachedOf(panel).filter(function (x) { return x.name !== n1; });
        var nx = Object.assign({}, c1, {lakehouses: left});
        if (c1.lakehouse === n1) {
          var first = left.shift();
          nx.lakehouses = left;
          if (first) { nx.lakehouse = first.name; if (first.workspace) nx.workspace = first.workspace; else delete nx.workspace; }
          else { delete nx.lakehouse; delete nx.workspace; }
        }
        setMeta(nx);
        return run(app, "docmanager:save");
      }
      case "inline-ai": inlineAi = !!d.on; if (inlineAi) registerInline(app); return;
      case "inline-result": {
        var w = inlineWaiting[d.id];
        if (w) { delete inlineWaiting[d.id]; w(typeof d.text === "string" ? d.text.slice(0, 2000) : ""); }
        return;
      }
      case "style": {                  // Studio's colours and fonts; its light or dark
        var vars = d.vars || {};
        Object.keys(vars).forEach(function (k) {
          if (/^--jp-[a-z0-9-]+$/.test(k) && /^[#(),.%\w\s"'-]{1,200}$/.test(String(vars[k]))) {
            document.documentElement.style.setProperty(k, String(vars[k]));
          }
        });
        if (typeof d.dark === "boolean") {
          var light = document.body.getAttribute("data-jp-theme-light");
          if (light === (d.dark ? "true" : "false")) {
            run(app, "apputils:change-theme", {theme: d.dark ? "JupyterLab Dark" : "JupyterLab Light"});
          }
        }
        return;
      }
    }
  }

  // suggestions while typing (Studio turns them on per person): JupyterLab's inline completer, answered by Studio.
  // Its manager is a service of JupyterLab's; services are found by their token's name.
  var inlineAi = false, inlineDone = false, inlineSeq = 0, inlineWaiting = {};
  function service(app, name) {
    var reg = app.pluginRegistry || app, map = reg._services, tok = null;
    if (!map || !map.forEach) return Promise.resolve(null);
    map.forEach(function (_, t) { if (t && t.name === name) tok = t; });
    return tok ? app.resolveOptionalService(tok) : Promise.resolve(null);
  }
  function askInline(request) {
    var w = panel, cells = [], kernel = kernelName(w) || "";
    try {
      var nb = w.content, i = nb.activeCellIndex;
      for (var k = Math.max(0, i - 20); k < i; k++) {
        var m = nb.widgets[k].model;
        if (m.type === "code") cells.push(m.sharedModel.getSource().slice(-1500));
      }
    } catch (e) { cells = []; }
    var id = "c" + (++inlineSeq), text = String(request.text || ""), at = request.offset || 0;
    return new Promise(function (resolve) {
      var t = setTimeout(function () { delete inlineWaiting[id]; resolve(""); }, 13000);
      inlineWaiting[id] = function (v) { clearTimeout(t); resolve(v); };
      post({type: "complete", id: id, before: text.slice(Math.max(0, at - 3000), at), after: text.slice(at, at + 800), cells: cells, kernel: kernel});
    });
  }
  function registerInline(app) {
    if (inlineDone) return;
    inlineDone = true;
    service(app, "@jupyterlab/completer:ICompletionProviderManager").then(function (m) {
      if (!m || !m.registerInlineProvider) { inlineDone = false; return; }
      var last = 0;
      m.registerInlineProvider({
        identifier: "@poldrix/inline", name: "poldrix",
        fetch: function (request) {
          var me = ++last;
          if (!inlineAi || (request.mimeType && /markdown/.test(request.mimeType))) return Promise.resolve({items: []});
          return new Promise(function (resolve) {
            setTimeout(function () {                           // (only when typing pauses)
              if (me !== last || !inlineAi) return resolve({items: []});
              askInline(request).then(function (t) { resolve({items: t && me === last ? [{insertText: t}] : []}); });
            }, 500);
          });
        }
      });
      // only providers its settings name are used, and its settings can be read again later: ours is always added
      var configure = m.inline.configure.bind(m.inline), with_ = function (s) {
        var providers = Object.assign({}, (s || {}).providers);
        providers["@poldrix/inline"] = {enabled: true, timeout: 14000, debouncerDelay: 0, autoFillInMiddle: true};
        return Object.assign({}, s, {providers: providers, showWidget: "never"});
      };
      m.inline.configure = function (s) { configure(with_(s)); };
      m.inline.configure(m._inlineCompleterSettings);
      // an editor that's open already got its completer without one: made again
      var ctx = m._mostRecentContext, hs = m._panelHandlers;
      if (ctx && hs && hs.forEach) {
        Array.from(hs.keys()).forEach(function (id) {
          var h = hs.get(id), c = ctx.get(id);
          if (h && c && !h.inlineCompleter) { m.disposeHandler(id, h); m.updateCompleter(c); }
        });
      }
    }).catch(function () { inlineDone = false; });
  }

  window.addEventListener("message", function (ev) {
    if (ev.source !== window.parent || !ev.data || typeof ev.data.poldrix !== "string") return;
    if (ev.data.poldrix === "hello") {
      studio = ev.origin;
      if (panel) post(Object.assign({type: "ready"}, state()));
      return;
    }
    if (ev.origin !== studio) return;
    var app = window.jupyterapp;
    if (app) handle(app, ev.data);
  });

  // wait for JupyterLab and its notebook (single-document mode: the current widget)
  var tries = 0;
  var timer = setInterval(function () {
    var app = window.jupyterapp;
    tries += 1;
    if (tries > 600) { clearInterval(timer); return; }        // 2 minutes
    if (!app || !app.shell) return;
    var w = app.shell.currentWidget;
    if (!w || !w.sessionContext || !w.context || !w.context.model) return;
    clearInterval(timer);
    app.restored.then(function () {
      strip(app);
      w.context.ready.then(function () { watch(w); pollSession(app); });
    });
  }, 200);
})();
