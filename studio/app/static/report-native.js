/* Native Poldrix Reports: Apache ECharts renderer, interactive slicers & cross-filtering,
   streamlined 3-tab live Chart Inspector (0ms format preview + debounced query preview + lossless patching),
   inline card title editing, and instant-cache drag & resize 12-col grid. */
(function () {
  "use strict";

  const shell = document.getElementById("nr-shell");
  if (!shell) return;

  const pid = shell.dataset.pid;
  const dashId = shell.dataset.dash;
  const canWrite = shell.dataset.canWrite === "1";
  const canDownload = shell.dataset.canDownload === "1";
  const baseUrl = `/w/${pid}/report/${dashId}`;

  let spec = JSON.parse(document.getElementById("nr-spec").textContent || "{}");
  let editMode = canWrite && shell.dataset.edit === "1";
  const echartsById = new Map();     // chartId -> echarts instance
  const dataCache = new Map();       // chartId -> last query result
  const crossFilters = [];           // [{sourceId, column, value, table, grain}]
  const slicerValues = new Map();    // slicerKey -> selected value
  const colCache = new Map();        // table -> {columns, measures}
  const filterValCache = new Map();  // table::col -> values[]
  let refreshTimer = null;
  let lastRefreshAt = null;
  let liveTickTimer = null;

  const DEFAULT_PALETTE = [
    "#0f7b6c", "#2563eb", "#d97706", "#dc2626", "#7c3aed",
    "#0891b2", "#059669", "#ea580c", "#db2777", "#4f46e5"
  ];

  const AGG_LABELS = [
    ["SUM", "Sum"],
    ["AVG", "Avg"],
    ["COUNT", "Count"],
    ["COUNT_DISTINCT", "Distinct"],
    ["MAX", "Max"],
    ["MIN", "Min"],
  ];

  const FILTER_OPS = [
    ["==", "is"],
    ["!=", "is not"],
    [">", ">"],
    [">=", "≥"],
    ["<", "<"],
    ["<=", "≤"],
    ["ILIKE", "contains"],
    ["IS NULL", "is empty"],
    ["IS NOT NULL", "not empty"],
  ];

  // ── Helpers ───────────────────────────────────────────────────────────────

  function esc(s) {
    return String(s == null ? "" : s)
      .replace(/&/g, "&amp;").replace(/</g, "&lt;").replace(/>/g, "&gt;")
      .replace(/"/g, "&quot;").replace(/'/g, "&#39;");
  }

  function deepClone(obj) {
    return obj == null ? obj : JSON.parse(JSON.stringify(obj));
  }

  function humanize(s) {
    return String(s || "").replace(/_/g, " ").trim();
  }

  function toast(text, kind = "ok") {
    document.body.dispatchEvent(new CustomEvent("toast", { detail: { text, kind } }));
  }

  function isDark() {
    const base = spec.brand && spec.brand.base;
    if (base === "dark") return true;
    if (base === "light") return false;
    const t = document.documentElement.dataset.theme;
    if (t === "dark") return true;
    if (t === "light") return false;
    return window.matchMedia && window.matchMedia("(prefers-color-scheme: dark)").matches;
  }

  function palette() {
    return (spec.brand && Array.isArray(spec.brand.palette) && spec.brand.palette.length)
      ? spec.brand.palette : DEFAULT_PALETTE;
  }

  function applyBrand() {
    const b = spec.brand || {};
    if (b.base === "dark" || b.base === "light") shell.dataset.brandBase = b.base;
    if (b.primary) {
      shell.classList.add("has-brand");
      shell.style.setProperty("--nr-primary", b.primary);
    }
    if (b.font) shell.style.setProperty("--nr-font", b.font);
    if (b.background) shell.style.setProperty("--nr-bg", b.background);
    if (b.secondary_background) shell.style.setProperty("--nr-surface", b.secondary_background);
    if (b.text) shell.style.setProperty("--nr-text", b.text);
  }

  function makeFormatter(fmtSpec, currency) {
    const fmt = fmtSpec || "SMART_NUMBER";
    const cur = currency && currency.symbol ? currency : null;
    const hasPrefixSymbol = fmt.startsWith("$") || fmt.startsWith("€");
    const prefix = (!hasPrefixSymbol && cur && cur.symbolPosition !== "suffix")
      ? (cur.symbol === "EUR" ? "€ " : cur.symbol === "USD" ? "$ " : cur.symbol + " ") : "";
    const suffix = (cur && cur.symbolPosition === "suffix") ? (" " + cur.symbol) : "";
    let fn;
    try {
      if (!window.d3 || !d3.format) {
        fn = (v) => Number(v).toLocaleString();
      } else if (fmt === "SMART_NUMBER") {
        fn = (v) => {
          const a = Math.abs(v);
          if (a === 0) return "0";
          if (a >= 1000) return d3.format(".3~s")(v).replace("G", "B");
          if (a >= 1) return d3.format(",.2~f")(v);
          return d3.format(".3~g")(v);
        };
      } else if (fmt === "EUR") {
        return (v) => {
          if (v == null || v === "" || isNaN(v)) return "–";
          const n = Number(v);
          return (n < 0 ? "-€ " : "€ ") + d3.format(",.2f")(Math.abs(n));
        };
      } else if (fmt === "USD") {
        return (v) => {
          if (v == null || v === "" || isNaN(v)) return "–";
          const n = Number(v);
          return (n < 0 ? "-$ " : "$ ") + d3.format(",.2f")(Math.abs(n));
        };
      } else {
        const rawFn = d3.format(fmt);
        fn = (v) => rawFn(v).replace(/G\b/, "B");
      }
    } catch (_e) {
      fn = (v) => Number(v).toLocaleString();
    }
    return (v) => {
      if (v == null || v === "") return "–";
      const n = Number(v);
      if (isNaN(n)) return String(v);
      if (prefix && n < 0) return "-" + prefix + fn(Math.abs(n)) + suffix;
      return prefix + fn(n) + suffix;
    };
  }

  const ISO_DATE_RE = /^(\d{4})-(\d{2})-(\d{2})(?:[T ](\d{2}):(\d{2})(?::(\d{2}))?)?/;

  function parseIsoUtcMs(val) {
    if (val == null) return null;
    const m = String(val).match(ISO_DATE_RE);
    if (!m) return null;
    return Date.UTC(
      parseInt(m[1], 10), parseInt(m[2], 10) - 1, parseInt(m[3], 10),
      m[4] ? parseInt(m[4], 10) : 0, m[5] ? parseInt(m[5], 10) : 0, m[6] ? parseInt(m[6], 10) : 0
    );
  }

  function fmtDateLabel(val, grain) {
    if (val == null) return "";
    const s = String(val);
    const m = s.match(ISO_DATE_RE);
    if (!m) return s;
    const months = ["Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"];
    const yr = m[1], mo = months[parseInt(m[2], 10) - 1] || m[2], dy = parseInt(m[3], 10);
    if (grain === "P1Y") return yr;
    if (grain === "P1M") return `${mo} ${yr}`;
    if (grain === "P1D" || grain === "P1W") return `${mo} ${dy}, ${yr}`;
    if (grain === "PT1H") return `${mo} ${dy} ${m[4] || "00"}:00`;
    if (grain === "PT1M") return `${m[4] || "00"}:${m[5] || "00"}`;
    if (grain === "PT1S") return `${m[4] || "00"}:${m[5] || "00"}:${m[6] || "00"}`;
    if (!grain) return m[4] ? `${mo} ${dy}, ${yr} ${m[4]}:${m[5]}` : `${mo} ${dy}, ${yr}`;
    return s;
  }

  function activeFiltersFor(chartId) {
    const out = [];
    for (const f of (spec.settings && spec.settings.filters) || []) {
      const key = `${f.table}::${f.column}`;
      const val = slicerValues.get(key);
      if (val !== undefined && val !== "") {
        out.push({ table: f.table, column: f.column, op: "=", value: val });
      }
    }
    for (const cf of crossFilters) {
      if (String(cf.sourceId) !== String(chartId)) {
        out.push({ table: cf.table, column: cf.column, op: "=", value: cf.value, grain: cf.grain || "" });
      }
    }
    return out;
  }

  function toggleCrossFilter(sourceId, column, value, table, grain) {
    if (!column || value == null || value === "" || String(sourceId) === "__draft__") return;
    if (spec.settings && spec.settings.cross_filters_enabled === false) return;
    const idx = crossFilters.findIndex((x) =>
      String(x.sourceId) === String(sourceId) && x.column === column && String(x.value) === String(value));
    if (idx >= 0) {
      crossFilters.splice(idx, 1);
    } else {
      for (let i = crossFilters.length - 1; i >= 0; i--) {
        if (String(crossFilters[i].sourceId) === String(sourceId) && crossFilters[i].column === column) {
          crossFilters.splice(i, 1);
        }
      }
      crossFilters.push({ sourceId, column, value, table, grain: grain || "" });
    }
    renderFilterBar();
    loadAllCharts(true);
  }

  // ── Filter & Cross-Filter Bar ─────────────────────────────────────────────

  async function renderFilterBar() {
    const bar = document.getElementById("nr-filter-bar");
    const slicersEl = document.getElementById("nr-slicers");
    const chipsEl = document.getElementById("nr-active-chips");
    const clearBtn = document.getElementById("nr-clear-filters");
    const configured = (spec.settings && Array.isArray(spec.settings.filters)) ? spec.settings.filters : [];

    const hasAnything = configured.length > 0 || crossFilters.length > 0;
    bar.hidden = !hasAnything;
    if (!hasAnything) return;

    const sig = JSON.stringify(configured);
    if (slicersEl.dataset.sig !== sig) {
      slicersEl.dataset.sig = sig;
      slicersEl.innerHTML = "";
      for (const f of configured) {
        const key = `${f.table}::${f.column}`;
        const wrap = document.createElement("div");
        wrap.className = "nr-slicer";
        const lbl = document.createElement("label");
        lbl.textContent = f.label || humanize(f.column);
        const sel = document.createElement("select");
        sel.innerHTML = `<option value="">All</option>`;
        sel.addEventListener("change", () => {
          slicerValues.set(key, sel.value);
          renderFilterBar();
          loadAllCharts(true);
        });
        wrap.append(lbl, sel);
        slicersEl.append(wrap);
        fetchFilterValues(f.table, f.column).then((vals) => {
          const cur = slicerValues.get(key) || "";
          sel.innerHTML = `<option value="">All</option>` +
            vals.map((v) => `<option value="${esc(v)}"${String(v) === String(cur) ? " selected" : ""}>${esc(v)}</option>`).join("");
        });
      }
    }

    chipsEl.innerHTML = "";
    for (let i = 0; i < crossFilters.length; i++) {
      const cf = crossFilters[i];
      const chip = document.createElement("span");
      chip.className = "nr-chip";
      chip.innerHTML = `<span>${esc(humanize(cf.column))}: <b>${esc(fmtDateLabel(cf.value, cf.grain))}</b></span>`;
      const x = document.createElement("button");
      x.type = "button";
      x.textContent = "×";
      x.setAttribute("aria-label", `Remove ${cf.column} filter`);
      x.onclick = () => {
        crossFilters.splice(i, 1);
        renderFilterBar();
        loadAllCharts(true);
      };
      chip.append(x);
      chipsEl.append(chip);
    }

    const anyActive = crossFilters.length > 0 || [...slicerValues.values()].some((v) => v !== "");
    clearBtn.hidden = !anyActive;
  }

  document.getElementById("nr-clear-filters")?.addEventListener("click", () => {
    crossFilters.length = 0;
    slicerValues.clear();
    document.querySelectorAll("#nr-slicers select").forEach((s) => { s.value = ""; });
    renderFilterBar();
    loadAllCharts(true);
  });

  async function fetchFilterValues(table, column) {
    if (!table || !column) return [];
    const key = `${table}::${column}`;
    if (filterValCache.has(key)) return filterValCache.get(key);
    try {
      const r = await fetch(`${baseUrl}/filter-values?table=${encodeURIComponent(table)}&column=${encodeURIComponent(column)}`);
      const d = r.ok ? await r.json() : { values: [] };
      const vals = d.values || [];
      filterValCache.set(key, vals);
      return vals;
    } catch (_e) {
      return [];
    }
  }

  // ── Canvas Rendering ──────────────────────────────────────────────────────

  function unitHeightPx(hUnits, vizType) {
    if (String(vizType || "").startsWith("big_number")) {
      return Math.max(108, Math.round((hUnits || 22) * 5.2));
    }
    return Math.max(180, Math.round((hUnits || 50) * 6.4));
  }

  function applyCardHeight(card, hUnits, vizType) {
    const pxH = unitHeightPx(hUnits, vizType);
    const isKpi = String(vizType || "").startsWith("big_number");
    card.style.height = isKpi ? "" : `${pxH}px`;
    card.style.minHeight = `${pxH}px`;
  }

  function renderCanvas(useWarmCache = false) {
    applyBrand();
    shell.classList.toggle("nr-edit-mode", editMode);
    const editBar = document.getElementById("nr-edit-bar");
    if (editBar) editBar.hidden = !editMode;
    const editBtn = document.getElementById("edit-layout");
    if (editBtn) {
      editBtn.textContent = editMode ? "Done" : "Edit layout";
      editBtn.classList.toggle("secondary", !editMode);
      editBtn.setAttribute("aria-pressed", String(editMode));
    }

    for (const inst of echartsById.values()) {
      try { inst.dispose(); } catch (_e) {}
    }
    echartsById.clear();

    const canvas = document.getElementById("nr-canvas");
    const empty = document.getElementById("nr-empty");
    const rows = spec.rows || [];
    const charts = spec.charts || {};
    canvas.innerHTML = "";

    const totalCharts = Object.keys(charts).length;
    empty.hidden = totalCharts > 0 || (editState && editState.isNew);
    if (!totalCharts && !(editState && editState.isNew)) {
      canvas.dataset.nrReady = "true";
      return;
    }

    rows.forEach((rowItems, rIdx) => {
      const rowEl = document.createElement("div");
      rowEl.className = "nr-row";
      rowEl.dataset.row = String(rIdx);
      wireRowDrop(rowEl, rIdx);

      rowItems.forEach((slot) => {
        const c = charts[String(slot.chart_id)];
        if (!c) return;
        const card = buildCard(c, slot, rIdx);
        if (editState && !editState.isNew && String(editState.chartId) === String(c.id)) {
          card.classList.add("is-editing");
        }
        rowEl.append(card);
      });
      if (rowEl.children.length) canvas.append(rowEl);
    });

    renderFilterBar();
    loadAllCharts(useWarmCache ? "cache" : false);
  }

  function buildCard(chart, slot, rIdx, isDraft = false) {
    const cid = chart.id;
    const card = document.createElement("section");
    card.className = "nr-card" + (isDraft ? " is-editing is-draft" : "");
    card.dataset.chartId = String(cid);
    card.dataset.width = String(slot.width);
    card.dataset.height = String(slot.height);
    card.dataset.row = String(rIdx);
    card.style.gridColumn = `span ${slot.width}`;
    applyCardHeight(card, slot.height, chart.viz_type);

    const head = document.createElement("header");
    head.className = "nr-card-head";
    const titleEl = document.createElement("h3");
    titleEl.className = "nr-card-title";
    titleEl.textContent = chart.name;
    titleEl.title = canWrite ? `${chart.name} (click to rename while editing)` : chart.name;
    head.append(titleEl);

    if (canWrite && !isDraft) {
      titleEl.addEventListener("click", (e) => {
        if (card.classList.contains("is-editing")) {
          e.stopPropagation();
          startInlineTitleEdit(card, titleEl, cid);
        }
      });
      titleEl.addEventListener("dblclick", (e) => {
        e.stopPropagation();
        startInlineTitleEdit(card, titleEl, cid);
      });
    }

    const actions = document.createElement("div");
    actions.className = "nr-card-actions";

    if (canWrite) {
      const wpills = document.createElement("div");
      wpills.className = "nr-width-pills";
      [3, 4, 6, 8, 12].forEach((w) => {
        const b = document.createElement("button");
        b.type = "button";
        b.className = "nr-wpill" + (slot.width === w ? " active" : "");
        b.textContent = String(w);
        b.title = `Set width to ${w}/12 columns`;
        b.onclick = (e) => {
          e.stopPropagation();
          if (isDraft) {
            setDraftSize(card, w, null);
          } else {
            setCardWidth(cid, w);
          }
        };
        wpills.append(b);
      });
      actions.append(wpills);

      if (!isDraft) {
        const editBtn = iconBtn("✎", "Edit chart", () => openChartDrawer(spec.charts[String(cid)] || chart));
        const dupBtn = iconBtn("⧉", "Duplicate chart", () => duplicateChart(cid));
        actions.append(editBtn, dupBtn);
      }
    }

    if (!isDraft && canDownload && chart.viz_type !== "markdown" && chart.viz_type !== "note") {
      const csvBtn = iconBtn("↓", "Download CSV", () => {
        const flt = activeFiltersFor(cid);
        const qs = flt.length ? `?filters=${encodeURIComponent(JSON.stringify(flt))}` : "";
        window.location.href = `${baseUrl}/charts/${cid}/csv${qs}`;
      });
      actions.append(csvBtn);
    }

    if (canWrite && !isDraft) {
      const delBtn = iconBtn("×", "Delete chart", () => deleteChart(cid, chart.name), "danger");
      actions.append(delBtn);
    }

    head.append(actions);
    card.append(head);

    const body = document.createElement("div");
    body.className = "nr-card-body";
    body.id = `nr-body-${cid}`;
    body.innerHTML = `<div class="nr-skel"></div>`;
    card.append(body);

    if (canWrite) {
      if (!isDraft) wireCardDrag(card, head, cid);
      const handle = document.createElement("div");
      handle.className = "nr-resize-handle";
      handle.title = "Drag to resize";
      wireCardResize(card, handle, cid, isDraft);
      card.append(handle);
    }

    return card;
  }

  function startInlineTitleEdit(card, titleEl, cid) {
    if (card.querySelector(".nr-title-inline")) return;
    const curTitle = titleEl.textContent;
    const inp = document.createElement("input");
    inp.type = "text";
    inp.className = "nr-title-inline";
    inp.value = curTitle;
    inp.maxLength = 250;
    titleEl.hidden = true;
    titleEl.parentNode.insertBefore(inp, titleEl.nextSibling);
    inp.focus();
    inp.select();

    const isDrawerForThis = editState && !editState.isNew && String(editState.chartId) === String(cid);
    if (isDrawerForThis) {
      inp.addEventListener("input", () => {
        const val = inp.value;
        nameTouched = val.trim() !== "";
        document.getElementById("nr-f-name").value = val;
        document.getElementById("nr-f-md-title").value = val;
        document.getElementById("nr-name-hint").hidden = nameTouched;
      });
    }

    let finished = false;
    async function finish(commit) {
      if (finished) return;
      finished = true;
      const next = inp.value.trim() || curTitle;
      inp.remove();
      titleEl.hidden = false;
      if (!commit) {
        if (isDrawerForThis) {
          document.getElementById("nr-f-name").value = curTitle;
          document.getElementById("nr-f-md-title").value = curTitle;
        }
        return;
      }
      titleEl.textContent = next;
      titleEl.title = next;
      if (isDrawerForThis) {
        document.getElementById("nr-f-name").value = next;
        document.getElementById("nr-f-md-title").value = next;
        return;
      }
      if (next !== curTitle) {
        try {
          const r = await fetch(`${baseUrl}/charts/${cid}`, {
            method: "PUT",
            headers: { "Content-Type": "application/json" },
            body: JSON.stringify({ name: next }),
          });
          const d = await r.json();
          if (r.ok && d.chart) {
            spec.charts[String(cid)] = d.chart;
            toast(`Renamed to "${next}"`);
          } else {
            titleEl.textContent = curTitle;
            toast(d.error || "Could not rename chart", "error");
          }
        } catch (_e) {
          titleEl.textContent = curTitle;
        }
      }
    }

    inp.addEventListener("keydown", (e) => {
      if (e.key === "Enter") { e.preventDefault(); finish(true); }
      else if (e.key === "Escape") { e.preventDefault(); e.stopPropagation(); finish(false); }
    });
    inp.addEventListener("blur", () => finish(true));
  }

  function iconBtn(txt, title, onClick, extraCls = "") {
    const b = document.createElement("button");
    b.type = "button";
    b.className = "nr-icon-btn" + (extraCls ? " " + extraCls : "");
    b.textContent = txt;
    b.title = title;
    b.setAttribute("aria-label", title);
    b.onclick = (e) => { e.stopPropagation(); onClick(); };
    return b;
  }

  // ── Data Loading ──────────────────────────────────────────────────────────

  async function loadAllCharts(mode) {
    const canvas = document.getElementById("nr-canvas");
    const ids = Object.keys(spec.charts || {});
    if (!ids.length) {
      canvas.dataset.nrReady = "true";
      return;
    }
    if (!mode) canvas.dataset.nrReady = "false";
    await Promise.all(ids.map((id) => loadChart(id, mode)));
    canvas.dataset.nrReady = "true";
    if (mode !== "cache") {
      lastRefreshAt = Date.now();
      updateLivePill();
    }
  }

  async function loadChart(cid, mode) {
    const chart = (spec.charts || {})[String(cid)];
    const body = document.getElementById(`nr-body-${cid}`);
    if (!chart || !body) return;

    if (chart.viz_type === "markdown" || chart.viz_type === "note") {
      renderMarkdown(body, (chart.params && chart.params.markdown) || "");
      return;
    }

    if (mode === "cache" && dataCache.has(String(cid))) {
      renderChartData(body, chart, dataCache.get(String(cid)));
      return;
    }

    if (!mode && !dataCache.has(String(cid))) {
      body.innerHTML = `<div class="nr-skel"></div>`;
    }

    const filters = activeFiltersFor(cid);
    const card = body.closest(".nr-card");
    if (card) card.classList.toggle("is-filtered", crossFilters.some((f) => String(f.sourceId) === String(cid)));

    try {
      const resp = await fetch(`${baseUrl}/charts/${cid}/data`, {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ filters }),
      });
      const data = await resp.json();
      if (!resp.ok || data.error) {
        disposeChart(cid);
        body.innerHTML = `<div class="nr-err">${esc(data.error || "Chart query failed.")}</div>`;
        return;
      }
      dataCache.set(String(cid), data);
      renderChartData(body, chart, data);
    } catch (e) {
      disposeChart(cid);
      body.innerHTML = `<div class="nr-err">Could not load chart data: ${esc(e.message || e)}</div>`;
    }
  }

  function disposeChart(cid) {
    const prev = echartsById.get(String(cid));
    if (prev) {
      try { prev.dispose(); } catch (_e) {}
      echartsById.delete(String(cid));
    }
  }

  // ── Visual Renderers (KPI, Table, Pivot, Markdown, ECharts) ───────────────

  function renderChartData(body, chart, data) {
    const viz = chart.viz_type || "table";
    const p = chart.params || {};
    const rows = (data && data.rows) || [];
    const cols = (data && data.columns) || [];

    if (viz === "markdown" || viz === "note") {
      disposeChart(chart.id);
      renderMarkdown(body, p.markdown || "");
      return;
    }

    if (viz.startsWith("big_number")) {
      const hasTrend = viz === "big_number" && cols.length >= 2 && rows.length > 0;
      const val = hasTrend ? rows[rows.length - 1][1] : (rows.length && rows[0].length ? rows[0][0] : null);
      const valCol = hasTrend ? cols[1] : cols[0];
      const mFmt = p.y_axis_format || (data.measure_formats && valCol && data.measure_formats[valCol]);
      const fmt = makeFormatter(mFmt, p.currency_format);

      let valColor = "";
      if (val != null && Array.isArray(p.conditional_formatting)) {
        const n = Number(val);
        for (const rule of p.conditional_formatting) {
          const t = Number(rule.targetValue);
          const op = rule.operator;
          const hit = (op === ">" && n > t) || (op === ">=" && n >= t) || (op === "<" && n < t) ||
                      (op === "<=" && n <= t) || ((op === "==" || op === "=") && n === t);
          if (hit && rule.colorScheme) { valColor = rule.colorScheme; break; }
        }
      }

      let deltaHtml = "";
      const lag = Number(p.compare_lag || 0);
      if (hasTrend && lag > 0 && rows.length > lag) {
        const prev = Number(rows[rows.length - 1 - lag][1]);
        const cur = Number(val);
        if (!isNaN(prev) && !isNaN(cur) && prev !== 0) {
          const pct = ((cur - prev) / Math.abs(prev)) * 100;
          const sign = pct >= 0 ? "+" : "";
          deltaHtml = `<div class="nr-kpi-delta ${pct >= 0 ? "up" : "down"}">${sign}${pct.toFixed(1)}% ${esc(p.compare_suffix || "")}</div>`;
        }
      }

      disposeChart(chart.id);
      body.innerHTML = `<div class="nr-kpi${hasTrend ? " has-spark" : ""}">
        <div class="nr-kpi-val" title="${esc(val)}"${valColor ? ` style="color:${esc(valColor)}"` : ""}>${esc(fmt(val))}</div>
        ${deltaHtml}
        ${p.subheader ? `<div class="nr-kpi-sub">${esc(p.subheader)}</div>` : ""}
        ${hasTrend && rows.length > 1 ? `<div class="nr-spark"></div>` : ""}
      </div>`;

      if (hasTrend && rows.length > 1) {
        const sparkEl = body.querySelector(".nr-spark");
        const inst = echarts.init(sparkEl, null, { renderer: "canvas" });
        echartsById.set(String(chart.id), inst);
        const grain = p.time_grain_sqla || "";
        const color = valColor || palette()[0];
        inst.setOption({
          tooltip: {
            trigger: "axis",
            formatter: (items) => {
              const it = items[0];
              return it ? `${esc(it.axisValueLabel)}<br><b>${esc(fmt(it.value))}</b>` : "";
            },
          },
          grid: { left: 2, right: 2, top: 4, bottom: 2 },
          xAxis: { type: "category", show: false, data: rows.map((r) => fmtDateLabel(r[0], grain)) },
          yAxis: { type: "value", show: false, scale: true },
          series: [{
            type: "line", showSymbol: false, smooth: 0.2,
            lineStyle: { width: 2, color },
            areaStyle: { color, opacity: 0.14 },
            data: rows.map((r) => r[1] == null ? null : Number(r[1])),
          }],
        });
      }
      return;
    }

    if (viz === "pivot_table_v2") {
      disposeChart(chart.id);
      renderPivotTable(body, chart, data);
      return;
    }

    if (viz === "table") {
      disposeChart(chart.id);
      renderTable(body, chart, data);
      return;
    }

    if (!rows.length) {
      disposeChart(chart.id);
      body.innerHTML = `<div class="nr-nodata">No data</div>`;
      return;
    }

    let box = body.querySelector(".nr-chart-box");
    let inst = echartsById.get(String(chart.id));
    if (!box || !inst) {
      disposeChart(chart.id);
      body.innerHTML = `<div class="nr-chart-box"></div>`;
      box = body.querySelector(".nr-chart-box");
      inst = echarts.init(box, null, { renderer: "canvas" });
      echartsById.set(String(chart.id), inst);
    }

    const opt = buildEChartOption(chart, data);
    inst.setOption(opt, true);
    inst.off("click");
    inst.on("click", (ev) => {
      const dims = data.dimensions || [];
      if (!dims.length) return;
      const dimCol = dims[0];
      const val = ev.data && typeof ev.data === "object" && ev.data._rawX !== undefined
        ? ev.data._rawX
        : (ev.name || (Array.isArray(ev.value) ? ev.value[0] : null));
      if (val != null && val !== "") {
        toggleCrossFilter(chart.id, dimCol, val, chart.table_ref, p.time_grain_sqla || "");
      }
    });
  }

  function buildEChartOption(chart, data) {
    const viz = chart.viz_type;
    const p = chart.params || {};
    const cols = data.columns || [];
    const rows = data.rows || [];
    const dims = data.dimensions || [];
    const metrics = data.metrics || [];
    const dark = isDark();
    const textCol = dark ? "#d1d5db" : "#374151";
    const mutedCol = dark ? "#9ca3af" : "#6b7280";
    const gridLine = dark ? "rgba(255,255,255,0.08)" : "rgba(0,0,0,0.07)";
    const colors = palette();
    const firstMetric = metrics[0] || cols[cols.length - 1];
    const fmtSpec = p.number_format || p.y_axis_format || (data.measure_formats && data.measure_formats[firstMetric]);
    const fmt = makeFormatter(fmtSpec, p.currency_format);

    const baseTooltip = {
      backgroundColor: dark ? "#1f2937" : "#ffffff",
      borderColor: dark ? "#374151" : "#e5e7eb",
      textStyle: { color: dark ? "#f3f4f6" : "#111827", fontSize: 12 },
    };

    if (viz === "pie") {
      const seriesData = rows.map((r) => ({
        name: r[0] == null ? "(blank)" : String(r[0]),
        value: Number(r[1] || 0),
        _rawX: r[0],
      }));
      const showLbls = p.show_labels !== false && p.show_values !== false;
      const lblType = p.label_type || "key_percent";
      const lblFmt = (d) => {
        if (lblType === "key") return d.name;
        if (lblType === "value") return fmt(d.value);
        if (lblType === "percent") return `${d.percent}%`;
        if (lblType === "key_value") return `${d.name}: ${fmt(d.value)}`;
        if (lblType === "key_value_percent") return `${d.name}: ${fmt(d.value)} (${d.percent}%)`;
        return `${d.name}: ${d.percent}%`;
      };
      return {
        color: colors,
        tooltip: {
          ...baseTooltip,
          trigger: "item",
          formatter: (d) => `<b>${esc(d.name)}</b><br>${esc(firstMetric || "Value")}: <b>${esc(fmt(d.value))}</b> (${d.percent}%)`,
        },
        legend: p.show_legend === false
          ? { show: false }
          : { type: "scroll", bottom: 0, textStyle: { color: mutedCol, fontSize: 11.5 } },
        series: [{
          type: "pie",
          radius: ["40%", "68%"],
          center: ["50%", "45%"],
          avoidLabelOverlap: true,
          itemStyle: { borderRadius: 4, borderColor: dark ? "#111827" : "#fff", borderWidth: 2 },
          label: { show: showLbls, color: textCol, fontSize: 11.5, formatter: lblFmt },
          labelLayout: { hideOverlap: true },
          data: seriesData,
        }],
      };
    }

    if (viz === "heatmap_v2") {
      const xs = [...new Set(rows.map((r) => String(r[0] == null ? "" : r[0])))];
      const ys = [...new Set(rows.map((r) => String(r[1] == null ? "" : r[1])))];
      const vals = rows.map((r) => Number(r[2] || 0));
      const vmin = Math.min(...vals), vmax = Math.max(...vals);
      const span = vmax === vmin ? 1 : (vmax - vmin);
      const showLbls = p.show_values === true || p.show_value === true || (p.show_values !== false && p.show_value !== false && rows.length <= 80);
      const lblSize = xs.length >= 20 ? 8.5 : (xs.length > 14 ? 9.5 : 10.5);
      const cellBorder = dark ? "#111827" : "#ffffff";
      const points = rows.map((r) => {
        const v = Number(r[2] || 0);
        const norm = (v - vmin) / span;
        const txtCol = dark ? (norm > 0.65 ? "#0f172a" : "#f3f4f6") : (norm > 0.58 ? "#ffffff" : "#111827");
        return {
          value: [xs.indexOf(String(r[0] == null ? "" : r[0])), ys.indexOf(String(r[1] == null ? "" : r[1])), v],
          label: showLbls ? { color: txtCol } : undefined,
        };
      });
      return {
        tooltip: {
          ...baseTooltip,
          position: "top",
          formatter: (d) => `${esc(xs[d.value[0]])} × ${esc(ys[d.value[1]])}<br><b>${esc(fmt(d.value[2]))}</b>`,
        },
        grid: { left: 22, right: 8, top: 10, bottom: 48, containLabel: true },
        xAxis: { type: "category", data: xs, axisLabel: { color: mutedCol, fontSize: 11 }, splitArea: { show: true } },
        yAxis: { type: "category", data: ys, axisLabel: { color: mutedCol, fontSize: 11 }, splitArea: { show: true } },
        visualMap: {
          min: vmin, max: vmax === vmin ? vmin + 1 : vmax, calculable: false, orient: "horizontal", left: "center", bottom: 0,
          text: [fmt(vmax), fmt(vmin)],
          textStyle: { color: mutedCol, fontSize: 11 },
          inRange: { color: dark ? ["#1e293b", "#0f7b6c", "#34d399"] : ["#ecfdf5", "#34d399", "#0f7b6c"] },
        },
        series: [{
          type: "heatmap", data: points,
          itemStyle: { borderColor: cellBorder, borderWidth: xs.length >= 20 ? 1 : 1.5, borderRadius: 2 },
          label: { show: showLbls, fontSize: lblSize, formatter: (d) => fmt(d.value[2]) },
        }],
      };
    }

    const grain = p.time_grain_sqla || "";
    const isHoriz = viz === "echarts_timeseries_bar" && p.orientation === "horizontal";
    const isStacked = p.stack === "Stack" || p.stack === true || p.stack === "percent" || p.stack_percent;
    const isPercent = p.stack === "percent" || !!p.stack_percent;
    const isLog = !!(p.logAxis || p.log_axis) && !isPercent;
    const eType = viz === "echarts_timeseries_bar" ? "bar"
      : (viz === "echarts_timeseries_scatter" || viz === "scatter") ? "scatter" : "line";
    const isArea = viz === "echarts_area";
    const showVal = !!(p.show_values || p.show_value);

    // Detect temporal X axis (ISO dates/timestamps) so multi-year daily/weekly series get crisp Year ticks!
    const sampleXs = rows.slice(0, 20).map((r) => dims.length ? r[0] : null).filter((x) => x != null);
    const allTemporal = sampleXs.length > 0 && sampleXs.every((x) => parseIsoUtcMs(x) !== null);
    const useTimeAxis = allTemporal && !isHoriz && eType !== "bar";

    let categories = [];
    let rawCats = [];
    let seriesList = [];
    const safeY = (v) => {
      if (v == null || isNaN(v)) return null;
      const n = Number(v);
      return (isLog && n <= 0) ? null : n;
    };

    if (dims.length >= 2 && metrics.length === 1) {
      const catMap = new Map();
      const seriesNames = [];
      const seriesSet = new Set();
      rows.forEach((r) => {
        const rawX = r[0];
        const xKey = String(rawX == null ? "(blank)" : rawX);
        if (!catMap.has(xKey)) catMap.set(xKey, { rawX, vals: {} });
        const sName = r[1] == null ? "(blank)" : String(r[1]);
        if (!seriesSet.has(sName)) { seriesSet.add(sName); seriesNames.push(sName); }
        catMap.get(xKey).vals[sName] = r[2] == null ? null : Number(r[2]);
      });
      const sLim = Number(p.series_limit || 0);
      const keptSeries = sLim > 0 ? seriesNames.slice(0, sLim) : seriesNames;
      const entries = [...catMap.values()];
      rawCats = entries.map((x) => x.rawX);
      categories = rawCats.map((v) => fmtDateLabel(v, grain));
      const dense = rawCats.length > 40;

      const totals = isPercent ? entries.map((entry) =>
        keptSeries.reduce((acc, sn) => acc + Math.abs(Number(entry.vals[sn] || 0)), 0) || 1
      ) : null;

      seriesList = keptSeries.map((sn) => ({
        name: sn,
        type: eType,
        stack: isStacked ? "total" : undefined,
        areaStyle: isArea ? { opacity: 0.22 } : undefined,
        connectNulls: false,
        showSymbol: eType === "line" ? !dense : true,
        smooth: eType === "line" ? (dense ? 0 : 0.15) : false,
        barMaxWidth: 42,
        symbolSize: eType === "scatter" ? 10 : 6,
        label: showVal ? {
          show: true, position: isHoriz ? "right" : "top", color: mutedCol, fontSize: 11,
          formatter: (d) => {
            const yv = Array.isArray(d.value) ? d.value[1] : d.value;
            return isPercent ? `${Math.round(yv)}%` : fmt(yv);
          },
        } : undefined,
        data: entries.map((entry, idx) => {
          const rawV = entry.vals[sn];
          const yv = rawV == null ? null : safeY(isPercent ? (rawV / totals[idx]) * 100 : rawV);
          if (useTimeAxis) {
            const ts = parseIsoUtcMs(entry.rawX);
            return { value: [ts, yv], _rawX: entry.rawX };
          }
          return { value: yv, _rawX: entry.rawX };
        }),
      }));
    } else {
      const dimCount = dims.length;
      rawCats = rows.map((r) => dimCount ? r[0] : "");
      categories = rawCats.map((v) => fmtDateLabel(v, grain));
      const dense = rawCats.length > 40;
      const mIndices = cols.map((c, idx) => ({ name: c, idx })).slice(dimCount);
      const rowTotals = isPercent ? rows.map((r) =>
        mIndices.reduce((acc, m) => acc + Math.abs(Number(r[m.idx] || 0)), 0) || 1
      ) : null;
      seriesList = mIndices.map((m) => ({
        name: m.name,
        type: eType,
        stack: isStacked ? "total" : undefined,
        areaStyle: isArea ? { opacity: 0.22 } : undefined,
        connectNulls: false,
        showSymbol: eType === "line" ? !dense : true,
        smooth: eType === "line" ? (dense ? 0 : 0.15) : false,
        barMaxWidth: 42,
        symbolSize: eType === "scatter" ? 10 : 6,
        label: showVal ? {
          show: true, position: isHoriz ? "right" : "top", color: mutedCol, fontSize: 11,
          formatter: (d) => {
            const yv = Array.isArray(d.value) ? d.value[1] : d.value;
            return isPercent ? `${Math.round(yv)}%` : fmt(yv);
          },
        } : undefined,
        data: rows.map((r, i) => {
          const rawV = r[m.idx];
          const yv = rawV == null ? null : safeY(isPercent ? (Number(rawV) / rowTotals[i]) * 100 : Number(rawV));
          if (useTimeAxis) {
            const ts = parseIsoUtcMs(rawCats[i]);
            return { value: [ts, yv], _rawX: rawCats[i] };
          }
          return { value: yv, _rawX: rawCats[i] };
        }),
      }));
    }

    if (isHoriz) {
      categories = categories.slice().reverse();
      seriesList = seriesList.map((s) => ({ ...s, data: s.data.slice().reverse() }));
    }

    // Compute time span for adaptive axis ticks (Year ticks on multi-year series!)
    let spanDays = 0;
    if (allTemporal && rawCats.length >= 2) {
      const tsList = rawCats.map(parseIsoUtcMs).filter((t) => t !== null);
      if (tsList.length >= 2) {
        spanDays = (Math.max(...tsList) - Math.min(...tsList)) / 86400000;
      }
    }

    let catAxis;
    if (useTimeAxis) {
      catAxis = {
        type: "time",
        axisLine: { lineStyle: { color: gridLine } },
        axisLabel: {
          color: mutedCol,
          fontSize: 11.5,
          hideOverlap: true,
          formatter: spanDays > 540
            ? { year: "{yyyy}", month: "{MMM} {yyyy}", day: "{MMM} {d}" }
            : (spanDays > 45
              ? { year: "{yyyy}", month: "{MMM} {yy}", day: "{MMM} {d}" }
              : { year: "{yyyy}", month: "{MMM} {d}", day: "{MMM} {d}", hour: "{MMM} {d} {HH}:00" }),
        },
      };
    } else {
      const denseMultiYearBar = allTemporal && !isHoriz && spanDays > 540 && categories.length > 24;
      catAxis = {
        type: "category",
        data: categories,
        axisLine: { lineStyle: { color: gridLine } },
        axisLabel: {
          color: mutedCol, fontSize: 11.5,
          hideOverlap: true,
          rotate: (!isHoriz && !denseMultiYearBar && categories.length > 8) ? 30 : 0,
          formatter: denseMultiYearBar
            ? (_v, idx) => {
                const raw = rawCats[idx];
                const m = raw && String(raw).match(/^(\d{4})/);
                return m ? m[1] : String(_v);
              }
            : (v) => String(v).length > 22 ? String(v).slice(0, 20) + "…" : v,
        },
      };
    }

    const bounds = Array.isArray(p.y_axis_bounds) ? p.y_axis_bounds : [null, null];
    const yMinRaw = (p.y_min !== undefined && p.y_min !== "" && p.y_min !== null) ? p.y_min : bounds[0];
    const yMaxRaw = (p.y_max !== undefined && p.y_max !== "" && p.y_max !== null) ? p.y_max : bounds[1];
    const truncY = !!(p.truncateYAxis || p.truncate_y_axis) || (eType === "line" && yMinRaw == null && !isStacked && !isArea);
    const valAxis = {
      type: isLog ? "log" : "value",
      logBase: isLog ? 10 : undefined,
      scale: isLog ? true : (truncY && yMinRaw == null && !isPercent),
      min: yMinRaw != null && yMinRaw !== "" && (!isLog || Number(yMinRaw) > 0) ? Number(yMinRaw) : (isPercent ? 0 : undefined),
      max: yMaxRaw != null && yMaxRaw !== "" && (!isLog || Number(yMaxRaw) > 0) ? Number(yMaxRaw) : (isPercent ? 100 : undefined),
      splitLine: { lineStyle: { color: gridLine } },
      axisLabel: { color: mutedCol, fontSize: 11.5, formatter: (v) => isPercent ? `${v}%` : fmt(v) },
    };

    const showLegend = p.show_legend === false ? false : seriesList.length > 1;
    return {
      useUTC: true,
      color: colors,
      tooltip: {
        ...baseTooltip,
        trigger: eType === "scatter" ? "item" : "axis",
        axisPointer: { type: eType === "bar" ? "shadow" : "line" },
        formatter: (params) => {
          const items = Array.isArray(params) ? params : [params];
          if (!items.length) return "";
          const first = items[0];
          const rawX = first.data && typeof first.data === "object" && first.data._rawX !== undefined ? first.data._rawX : null;
          const headTxt = (allTemporal && rawX != null) ? fmtDateLabel(rawX, grain) : (first.axisValueLabel || first.name || "");
          const head = `<b>${esc(headTxt)}</b>`;
          const lines = items
            .map((it) => {
              const yv = Array.isArray(it.value) ? it.value[1] : it.value;
              if (yv == null) return null;
              return `${it.marker} ${esc(it.seriesName)}: <b>${esc(isPercent ? Number(yv).toFixed(1) + "%" : fmt(yv))}</b>`;
            })
            .filter(Boolean);
          return [head, ...lines].join("<br>");
        },
      },
      legend: showLegend
        ? { type: "scroll", bottom: 0, textStyle: { color: mutedCol, fontSize: 11.5 } }
        : { show: false },
      grid: {
        left: 12, right: 18, top: 14,
        bottom: showLegend ? 34 : 12,
        containLabel: true,
      },
      xAxis: isHoriz ? valAxis : catAxis,
      yAxis: isHoriz ? catAxis : valAxis,
      series: seriesList,
    };
  }

  function renderPivotTable(body, chart, data) {
    const p = chart.params || {};
    const cols = data.columns || [];
    const rows = data.rows || [];
    const rowCols = (p.groupbyRows || []).map((c) => (typeof c === "string" ? c : c.column_name));
    const colCols = (p.groupbyColumns || []).map((c) => (typeof c === "string" ? c : c.column_name));
    const fmt = makeFormatter(p.valueFormat || p.y_axis_format, p.currency_format);
    if (!rows.length) {
      body.innerHTML = `<div class="nr-nodata">No data</div>`;
      return;
    }
    const rIdxs = rowCols.map((n) => cols.indexOf(n)).filter((i) => i >= 0);
    const cIdxs = colCols.map((n) => cols.indexOf(n)).filter((i) => i >= 0);
    const mIdx = cols.length - 1;
    const rowKeys = [], rowSet = new Set();
    const colKeys = [], colSet = new Set();
    const grid = new Map();
    for (const r of rows) {
      const rk = rIdxs.map((i) => r[i] == null ? "" : String(r[i])).join(" · ");
      const ck = cIdxs.length ? cIdxs.map((i) => r[i] == null ? "" : String(r[i])).join(" · ") : cols[mIdx];
      if (!rowSet.has(rk)) { rowSet.add(rk); rowKeys.push(rk); }
      if (!colSet.has(ck)) { colSet.add(ck); colKeys.push(ck); }
      grid.set(`${rk}|||${ck}`, r[mIdx]);
    }
    const headTitle = rowCols.join(" / ") || "Row";
    body.innerHTML = `<div class="nr-tbl-wrap"><table class="nr-tbl">
      <thead><tr><th>${esc(headTitle)}</th>${colKeys.map((ck) => `<th class="num">${esc(ck)}</th>`).join("")}</tr></thead>
      <tbody>${rowKeys.map((rk) => `<tr><td><b>${esc(rk)}</b></td>${colKeys.map((ck) => {
        const v = grid.get(`${rk}|||${ck}`);
        return `<td class="num">${v == null ? "–" : esc(fmt(v))}</td>`;
      }).join("")}</tr>`).join("")}</tbody>
    </table></div>`;
  }

  function renderTable(body, chart, data) {
    const p = chart.params || {};
    const cols = data.columns || [];
    const allRows = data.rows || [];
    const dims = data.dimensions || [];
    const colCfg = p.column_config || {};
    const showBars = !!p.show_cell_bars;

    const isNum = cols.map((_, i) => allRows.some((r) => typeof r[i] === "number"));
    const maxNum = cols.map((_, i) => isNum[i] ? Math.max(...allRows.map((r) => Math.abs(Number(r[i] || 0))), 1) : 1);
    const smartFmt = makeFormatter("SMART_NUMBER");
    const plainColRe = /^(year|yr|id|.*_id|.*_order|order|rank|port|hour|day|month)$/i;
    const fmts = cols.map((c, i) => {
      const cc = colCfg[c] || {};
      const mFmt = cc.d3NumberFormat || (i >= dims.length ? p.y_axis_format : null) || (data.measure_formats && data.measure_formats[c]);
      if (mFmt || cc.currencyFormat || (i >= dims.length && p.currency_format)) {
        return makeFormatter(mFmt, cc.currencyFormat || p.currency_format);
      }
      if (!isNum[i]) return (v) => (v == null ? "" : String(v));
      // Aggregate table metric columns default to SMART_NUMBER (matches Superset: 1.85T, 450B, 19.8M, 62.4k)
      if (dims.length > 0 && i >= dims.length) return smartFmt;
      // Dimension integers (year, order, rank) stay un-abbreviated; huge raw numbers (>= 100k) compact cleanly
      if (plainColRe.test(c) || (dims.length > 0 && i < dims.length)) {
        return (v) => (v == null ? "–" : Number(v).toLocaleString());
      }
      return (v) => {
        if (v == null) return "–";
        const n = Number(v);
        if (isNaN(n)) return String(v);
        return Math.abs(n) >= 100000 ? smartFmt(n) : (Number.isInteger(n) ? n.toLocaleString() : n.toLocaleString(undefined, { maximumFractionDigits: 2 }));
      };
    });

    let sortCol = -1, sortAsc = true, query = "";
    body.innerHTML = `<div class="nr-tbl-wrap">
      ${allRows.length > 12 ? `<div class="nr-tbl-tools"><input type="search" class="nr-tbl-search" placeholder="Filter rows…"><small class="muted">${allRows.length.toLocaleString()} rows</small></div>` : ""}
      <table class="nr-tbl"><thead><tr></tr></thead><tbody></tbody></table>
    </div>`;

    const theadRow = body.querySelector("thead tr");
    const tbody = body.querySelector("tbody");
    const searchInput = body.querySelector(".nr-tbl-search");

    function drawRows() {
      let view = allRows;
      if (query) {
        const q = query.toLowerCase();
        view = allRows.filter((r) => r.some((v) => v != null && String(v).toLowerCase().includes(q)));
      }
      if (sortCol >= 0) {
        view = view.slice().sort((a, b) => {
          const av = a[sortCol], bv = b[sortCol];
          if (av == null && bv == null) return 0;
          if (av == null) return 1;
          if (bv == null) return -1;
          const cmp = (typeof av === "number" && typeof bv === "number") ? (av - bv) : String(av).localeCompare(String(bv));
          return sortAsc ? cmp : -cmp;
        });
      }
      if (!view.length) {
        tbody.innerHTML = `<tr><td colspan="${Math.max(1, cols.length)}" class="muted" style="text-align:center;padding:18px">No matching rows</td></tr>`;
        return;
      }
      tbody.innerHTML = view.map((r, ri) => `<tr class="${dims.length ? "is-clickable" : ""}" data-ri="${ri}">${
        r.map((v, ci) => {
          const txt = esc(fmts[ci](v));
          const fullTitle = (isNum[ci] && typeof v === "number") ? ` title="${esc(v.toLocaleString(undefined, { maximumFractionDigits: 4 }))}"` : "";
          if (showBars && isNum[ci] && typeof v === "number") {
            const pct = Math.min(100, Math.round((Math.abs(v) / maxNum[ci]) * 100));
            return `<td class="num"${fullTitle}><div class="nr-bar-cell"><span class="nr-bar-fill" style="width:${pct}%"></span><span class="nr-bar-txt">${txt}</span></div></td>`;
          }
          return `<td class="${isNum[ci] ? "num" : ""}"${fullTitle}>${txt}</td>`;
        }).join("")
      }</tr>`).join("");

      if (dims.length) {
        tbody.querySelectorAll("tr[data-ri]").forEach((tr) => {
          tr.onclick = () => {
            const r = view[Number(tr.dataset.ri)];
            if (r && r[0] != null) toggleCrossFilter(chart.id, dims[0], r[0], chart.table_ref, "");
          };
        });
      }
    }

    cols.forEach((c, ci) => {
      const th = document.createElement("th");
      if (isNum[ci]) th.className = "num";
      th.textContent = c;
      th.onclick = () => {
        if (sortCol === ci) sortAsc = !sortAsc;
        else { sortCol = ci; sortAsc = !isNum[ci]; }
        theadRow.querySelectorAll("th").forEach((x, idx) => {
          x.textContent = cols[idx] + (idx === sortCol ? (sortAsc ? " ↑" : " ↓") : "");
        });
        drawRows();
      };
      theadRow.append(th);
    });

    if (searchInput) {
      searchInput.addEventListener("input", () => { query = searchInput.value.trim(); drawRows(); });
    }
    drawRows();
  }

  function renderMarkdown(body, md) {
    const lines = String(md || "").split(/\r?\n/);
    let html = "", inList = false;
    const inline = (s) => esc(s)
      .replace(/\*\*(.+?)\*\*/g, "<strong>$1</strong>")
      .replace(/\*(.+?)\*/g, "<em>$1</em>")
      .replace(/`([^`]+)`/g, "<code>$1</code>");
    for (const raw of lines) {
      const line = raw.trim();
      if (!line) {
        if (inList) { html += "</ul>"; inList = false; }
        continue;
      }
      if (/^[-*]\s+/.test(line)) {
        if (!inList) { html += "<ul>"; inList = true; }
        html += `<li>${inline(line.replace(/^[-*]\s+/, ""))}</li>`;
        continue;
      }
      if (inList) { html += "</ul>"; inList = false; }
      if (line.startsWith("### ")) html += `<h3>${inline(line.slice(4))}</h3>`;
      else if (line.startsWith("## ")) html += `<h2>${inline(line.slice(3))}</h2>`;
      else if (line.startsWith("# ")) html += `<h1>${inline(line.slice(2))}</h1>`;
      else html += `<p>${inline(line)}</p>`;
    }
    if (inList) html += "</ul>";
    body.innerHTML = `<div class="nr-md">${html || '<p class="muted">Empty note — type in the editor to preview.</p>'}</div>`;
  }

  // ── Layout Drag, Drop & Resize (Instant Cache Re-Layout!) ─────────────────

  let dragChartId = null;

  function wireCardDrag(card, head, cid) {
    head.setAttribute("draggable", "true");
    head.addEventListener("dragstart", (e) => {
      if (!editMode) { e.preventDefault(); return; }
      dragChartId = cid;
      card.classList.add("is-dragging");
      e.dataTransfer.effectAllowed = "move";
      e.dataTransfer.setData("text/plain", String(cid));
    });
    head.addEventListener("dragend", () => {
      dragChartId = null;
      document.querySelectorAll(".is-dragging, .is-drop-target, .nr-drop-over").forEach((el) => {
        el.classList.remove("is-dragging", "is-drop-target", "nr-drop-over");
      });
    });
    card.addEventListener("dragover", (e) => {
      if (!editMode || dragChartId == null || dragChartId === cid) return;
      e.preventDefault();
      card.classList.add("is-drop-target");
    });
    card.addEventListener("dragleave", () => card.classList.remove("is-drop-target"));
    card.addEventListener("drop", (e) => {
      if (!editMode || dragChartId == null || dragChartId === cid) return;
      e.preventDefault();
      e.stopPropagation();
      card.classList.remove("is-drop-target");
      reorderBefore(dragChartId, cid);
    });
  }

  function wireRowDrop(rowEl, rIdx) {
    rowEl.addEventListener("dragover", (e) => {
      if (!editMode || dragChartId == null) return;
      e.preventDefault();
      rowEl.classList.add("nr-drop-over");
    });
    rowEl.addEventListener("dragleave", () => rowEl.classList.remove("nr-drop-over"));
    rowEl.addEventListener("drop", (e) => {
      if (!editMode || dragChartId == null) return;
      e.preventDefault();
      rowEl.classList.remove("nr-drop-over");
      moveToRowEnd(dragChartId, rIdx);
    });
  }

  function extractSlot(cid) {
    let found = null;
    spec.rows = (spec.rows || []).map((row) => row.filter((s) => {
      if (s.chart_id === cid) { found = s; return false; }
      return true;
    })).filter((row) => row.length > 0);
    return found || { chart_id: cid, width: 6, height: 50 };
  }

  function reflowRows(rows) {
    const out = [];
    for (const row of rows) {
      let cur = [], used = 0;
      for (const s of row) {
        if (cur.length && used + s.width > 12) {
          out.push(cur);
          cur = [];
          used = 0;
        }
        cur.push(s);
        used += s.width;
      }
      if (cur.length) out.push(cur);
    }
    return out;
  }

  function reorderBefore(srcId, targetId) {
    const moved = extractSlot(srcId);
    for (const row of spec.rows) {
      const idx = row.findIndex((s) => s.chart_id === targetId);
      if (idx >= 0) {
        row.splice(idx, 0, moved);
        break;
      }
    }
    spec.rows = reflowRows(spec.rows);
    saveLayout();
  }

  function moveToRowEnd(srcId, rIdx) {
    const moved = extractSlot(srcId);
    const row = spec.rows[Math.min(rIdx, spec.rows.length - 1)];
    if (row) row.push(moved);
    else spec.rows.push([moved]);
    spec.rows = reflowRows(spec.rows);
    saveLayout();
  }

  function setCardWidth(cid, width) {
    for (const row of spec.rows || []) {
      const s = row.find((x) => x.chart_id === cid);
      if (s) s.width = width;
    }
    spec.rows = reflowRows(spec.rows || []);
    saveLayout();
  }

  function setDraftSize(card, width, heightUnits) {
    if (!editState || !editState.isNew) return;
    if (width != null) {
      editState.draftWidth = width;
      card.dataset.width = String(width);
      card.style.gridColumn = `span ${width}`;
      card.querySelectorAll(".nr-wpill").forEach((b) => b.classList.toggle("active", Number(b.textContent) === width));
    }
    if (heightUnits != null) {
      editState.draftHeight = heightUnits;
      card.dataset.height = String(heightUnits);
      applyCardHeight(card, heightUnits, document.getElementById("nr-f-viz").value);
    }
    const inst = echartsById.get("__draft__");
    if (inst) inst.resize();
  }

  function wireCardResize(card, handle, cid, isDraft = false) {
    handle.addEventListener("pointerdown", (e) => {
      if (!editMode && !card.classList.contains("is-editing")) return;
      e.preventDefault();
      e.stopPropagation();
      const row = card.closest(".nr-row");
      const colW = (row ? row.clientWidth : 960) / 12;
      const startX = e.clientX, startY = e.clientY;
      const startCols = Number(card.dataset.width || 6);
      const startPxH = card.offsetHeight;
      let curCols = startCols, curH = Number(card.dataset.height || 50);

      function onMove(ev) {
        const dx = ev.clientX - startX;
        const dy = ev.clientY - startY;
        curCols = Math.max(2, Math.min(12, Math.round(startCols + dx / colW)));
        const newPx = Math.max(110, startPxH + dy);
        curH = Math.max(14, Math.min(140, Math.round(newPx / 6.4)));
        card.style.gridColumn = `span ${curCols}`;
        card.style.height = `${newPx}px`;
        card.style.minHeight = `${newPx}px`;
        const inst = echartsById.get(String(cid));
        if (inst) inst.resize();
      }
      function onUp() {
        window.removeEventListener("pointermove", onMove);
        window.removeEventListener("pointerup", onUp);
        if (isDraft) {
          setDraftSize(card, curCols, curH);
          return;
        }
        for (const r of spec.rows || []) {
          const s = r.find((x) => x.chart_id === cid);
          if (s) { s.width = curCols; s.height = curH; }
        }
        spec.rows = reflowRows(spec.rows || []);
        saveLayout();
      }
      window.addEventListener("pointermove", onMove);
      window.addEventListener("pointerup", onUp);
    });
  }

  async function saveLayout(settingsPatch) {
    const payload = { rows: spec.rows };
    if (settingsPatch) payload.settings = settingsPatch;
    try {
      const r = await fetch(`${baseUrl}/layout`, {
        method: "PUT",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify(payload),
      });
      const d = await r.json();
      if (!r.ok) { toast(d.error || "Could not save layout", "error"); return; }
      spec = d.spec;
      renderCanvas(true); // Warm cache: instant re-layout, zero SQL re-queries!
    } catch (_e) {
      toast("Could not save layout", "error");
    }
  }

  // ── Streamlined 3-Tab Live Chart Inspector ────────────────────────────────

  const drawer = document.getElementById("nr-drawer");
  const slicerDrawer = document.getElementById("nr-slicer-drawer");
  const form = document.getElementById("nr-chart-form");
  let nameTouched = false;
  let editState = null;

  // Format UI state
  const fmtState = { kind: "auto", dec: 0, compact: false };

  function vizShort(vizType) {
    if (vizType === "echarts_timeseries_bar") return "bar";
    if (vizType === "echarts_timeseries_line") return "line";
    if (vizType === "echarts_area") return "area";
    if (vizType === "echarts_timeseries_scatter") return "scatter";
    if (vizType === "big_number") return "big_number_total";
    if (vizType === "note") return "markdown";
    return vizType || "bar";
  }

  function vizFull(short, kpiTrend = false) {
    if (short === "big_number_total" && kpiTrend) return "big_number";
    if (short === "bar") return "echarts_timeseries_bar";
    if (short === "line") return "echarts_timeseries_line";
    if (short === "area") return "echarts_area";
    if (short === "scatter") return "echarts_timeseries_scatter";
    return short;
  }

  function defaultSizeForViz(short) {
    if (short === "big_number_total") return { width: 3, height: 22 };
    if (short === "table") return { width: 12, height: 50 };
    if (short === "markdown") return { width: 6, height: 34 };
    return { width: 6, height: 50 };
  }

  async function fetchColumns(table) {
    if (!table) return { columns: [], measures: [] };
    if (colCache.has(table)) return colCache.get(table);
    const r = await fetch(`${baseUrl}/table-columns?table=${encodeURIComponent(table)}`);
    const d = r.ok ? await r.json() : { columns: [], measures: [] };
    colCache.set(table, d);
    return d;
  }

  function colLabel(c) {
    const tag = c.temporal ? "📅" : (c.numeric ? "#" : "Aa");
    return `${tag}  ${humanize(c.name)}`;
  }

  function setActiveTab(tabName) {
    document.querySelectorAll(".nr-tab").forEach((b) => {
      const on = b.dataset.tab === tabName;
      b.classList.toggle("active", on);
      b.setAttribute("aria-selected", String(on));
    });
    const isMd = document.getElementById("nr-f-viz").value === "markdown";
    document.getElementById("nr-tab-data").hidden = isMd || tabName !== "data";
    document.getElementById("nr-tab-format").hidden = isMd || tabName !== "format";
    document.getElementById("nr-tab-filter").hidden = isMd || tabName !== "filter";
  }

  function setPreviewStatus(text, state = "ok") {
    const pill = document.getElementById("nr-preview-status");
    if (!pill) return;
    if (!text) { pill.hidden = true; return; }
    pill.hidden = false;
    pill.textContent = text;
    pill.classList.toggle("is-busy", state === "busy");
    pill.classList.toggle("is-err", state === "err");
  }

  function updateSqlViewer(data) {
    const codeEl = document.getElementById("nr-sql-code");
    const metaEl = document.getElementById("nr-sql-meta");
    if (!codeEl || !metaEl) return;
    if (!data || !data.sql) {
      codeEl.textContent = "No SQL for this tile.";
      metaEl.textContent = "";
      return;
    }
    codeEl.textContent = data.sql;
    const ms = data.elapsed_ms != null ? `${data.elapsed_ms} ms` : "";
    const rc = data.rowcount != null ? `${data.rowcount.toLocaleString()} rows` : "";
    metaEl.textContent = [ms, rc].filter(Boolean).join(" · ");
  }

  // ── Format Pills Logic ────────────────────────────────────────────────────

  function formatStateToSpec() {
    const custom = (document.getElementById("nr-f-fmt-custom")?.value || "").trim();
    if (custom) return { d3Fmt: custom, curFmt: null };
    if (fmtState.kind === "auto") return { d3Fmt: "SMART_NUMBER", curFmt: null };
    if (fmtState.kind === "pct") return { d3Fmt: `.${fmtState.dec}%`, curFmt: null };
    if (fmtState.kind === "num") {
      return { d3Fmt: fmtState.compact ? ".3~s" : `,.${fmtState.dec}f`, curFmt: null };
    }
    if (fmtState.kind === "USD") {
      return { d3Fmt: fmtState.compact ? "$.3~s" : `$,.${fmtState.dec}f`, curFmt: null };
    }
    if (fmtState.kind === "EUR") {
      return { d3Fmt: fmtState.compact ? ".3~s" : `,.${fmtState.dec}f`, curFmt: { symbol: "EUR", symbolPosition: "prefix" } };
    }
    return { d3Fmt: "SMART_NUMBER", curFmt: null };
  }

  function loadFormatUI(rawFmt, curFmt) {
    const customInput = document.getElementById("nr-f-fmt-custom");
    const advFold = document.getElementById("nr-fmt-adv");
    const fmt = String(rawFmt || "").trim();
    const cur = curFmt && curFmt.symbol ? curFmt.symbol : "";

    fmtState.kind = "auto";
    fmtState.dec = 0;
    fmtState.compact = false;
    customInput.value = "";
    advFold.open = false;

    if (!fmt || fmt === "SMART_NUMBER") {
      if (cur === "EUR") { fmtState.kind = "EUR"; fmtState.dec = 2; }
      else if (cur === "USD") { fmtState.kind = "USD"; fmtState.dec = 2; }
    } else if (fmt === "EUR" || cur === "EUR") {
      fmtState.kind = "EUR";
      const m = fmt.match(/\.([0-2])f$/);
      if (m) fmtState.dec = Number(m[1]);
      else if (/s$/i.test(fmt)) fmtState.compact = true;
      else if (fmt === "EUR") fmtState.dec = 2;
      else { customInput.value = fmt; advFold.open = true; }
    } else if (fmt === "USD" || cur === "USD" || fmt.startsWith("$")) {
      fmtState.kind = "USD";
      const m = fmt.match(/\.([0-2])f$/);
      if (m) fmtState.dec = Number(m[1]);
      else if (/s$/i.test(fmt)) fmtState.compact = true;
      else if (fmt === "USD") fmtState.dec = 2;
      else { customInput.value = fmt; advFold.open = true; }
    } else if (fmt.endsWith("%")) {
      const m = fmt.match(/^,?\.(0|1|2)%$/);
      if (m) { fmtState.kind = "pct"; fmtState.dec = Number(m[1]); }
      else { customInput.value = fmt; advFold.open = true; }
    } else if (/^,?\.(0|1|2)f$/.test(fmt)) {
      fmtState.kind = "num";
      fmtState.dec = Number(fmt.match(/\.([0-2])f$/)[1]);
    } else if (/^,?\.?\d*~?s$/.test(fmt)) {
      fmtState.kind = "num";
      fmtState.compact = true;
    } else {
      customInput.value = fmt;
      advFold.open = true;
    }
    syncFormatUI();
  }

  function syncFormatUI() {
    const custom = (document.getElementById("nr-f-fmt-custom")?.value || "").trim();
    document.querySelectorAll("#nr-fmt-kind .nr-pill").forEach((b) => {
      b.classList.toggle("active", !custom && b.dataset.fkind === fmtState.kind);
    });
    const sub = document.getElementById("nr-fmt-sub");
    const showSub = !custom && fmtState.kind !== "auto";
    sub.hidden = !showSub;
    document.getElementById("nr-wrap-compact").hidden = fmtState.kind === "pct";
    document.getElementById("nr-f-fmt-compact").checked = fmtState.compact;
    document.querySelectorAll("#nr-fmt-dec .nr-pill").forEach((b) => {
      b.disabled = fmtState.compact && fmtState.kind !== "pct";
      b.classList.toggle("active", Number(b.dataset.fdec) === fmtState.dec && !b.disabled);
    });

    const { d3Fmt, curFmt } = formatStateToSpec();
    const f = makeFormatter(d3Fmt, curFmt);
    const sampleVal = (fmtState.kind === "pct" || d3Fmt.includes("%")) ? 0.148 : 1234567.89;
    const prev = document.getElementById("nr-fmt-preview");
    if (prev) prev.textContent = f(sampleVal);
  }

  // ── Multi-Measure Field Wells ─────────────────────────────────────────────

  function parseMetricsFromParams(p) {
    const rawList = (Array.isArray(p.metrics) && p.metrics.length) ? p.metrics
      : (p.metric ? [p.metric] : []);
    if (!rawList.length) return [{ kind: "simple", agg: "SUM", col: "", origLabel: "" }];
    return rawList.map((m) => {
      if (typeof m === "string") {
        if (m.toLowerCase() === "count" || m.toLowerCase() === "count(*)") {
          return { kind: "simple", agg: "COUNT", col: "", origLabel: "Count" };
        }
        return { kind: "measure", name: m };
      }
      if (m && typeof m === "object") {
        if (m.expressionType === "SQL" || (m.sqlExpression && m.expressionType !== "SIMPLE")) {
          if (/^\s*count\s*\(\s*\*\s*\)\s*$/i.test(m.sqlExpression || "")) {
            return { kind: "simple", agg: "COUNT", col: "", origLabel: m.label || "Count" };
          }
          return { kind: "sql", sqlExpression: m.sqlExpression, label: m.label || m.sqlExpression, orig: deepClone(m) };
        }
        const colName = (m.column && m.column.column_name) || (typeof m.column === "string" ? m.column : "");
        return {
          kind: "simple",
          agg: String(m.aggregate || "SUM").toUpperCase(),
          col: colName,
          origLabel: m.label || "",
          origCol: colName,
          origAgg: String(m.aggregate || "SUM").toUpperCase(),
        };
      }
      return { kind: "simple", agg: "COUNT", col: "", origLabel: "Count" };
    });
  }

  function renderMetricRows() {
    const list = document.getElementById("nr-metrics-list");
    if (!list || !editState) return;
    const cols = (editState.colInfo && editState.colInfo.columns) || [];
    const measures = (editState.colInfo && editState.colInfo.measures) || [];
    const v = document.getElementById("nr-f-viz").value;
    const multiAllowed = v === "bar" || v === "line" || v === "area" || v === "scatter" || v === "table";
    const addBtn = document.getElementById("nr-add-metric");
    if (addBtn) addBtn.hidden = !multiAllowed;

    const rows = multiAllowed ? editState.metricRows : editState.metricRows.slice(0, 1);
    list.innerHTML = "";

    rows.forEach((mr, idx) => {
      const row = document.createElement("div");
      row.className = "nr-metric-row";

      if (mr.kind === "sql") {
        const pill = document.createElement("div");
        pill.className = "nr-metric-sql-pill";
        pill.title = mr.sqlExpression;
        pill.innerHTML = `<span class="nr-fx-tag">fx</span><span class="nr-metric-sql-lbl">${esc(mr.label || mr.sqlExpression)}</span>`;
        row.append(pill);
      } else {
        const isSaved = mr.kind === "measure";
        const aggSel = document.createElement("select");
        aggSel.className = "nr-metric-agg";
        aggSel.setAttribute("aria-label", "Aggregate");
        aggSel.innerHTML = AGG_LABELS.map(([k, lbl]) => `<option value="${k}"${mr.agg === k ? " selected" : ""}>${lbl}</option>`).join("");
        aggSel.disabled = isSaved;

        const colSel = document.createElement("select");
        colSel.className = "nr-metric-col";
        colSel.setAttribute("aria-label", "Measure or column");
        const numOnly = !isSaved && (mr.agg === "SUM" || mr.agg === "AVG");
        const measOpts = measures.map((m) =>
          `<option value="measure:${esc(m.name)}" data-measure="1" data-num="1"${isSaved && mr.name === m.name ? " selected" : ""}>fx  ${esc(humanize(m.name))}</option>`
        ).join("");
        const colOpts = cols.map((c) => {
          const disabled = numOnly && !c.numeric ? " disabled" : "";
          const sel = !isSaved && mr.col === c.name ? " selected" : "";
          return `<option value="${esc(c.name)}" data-num="${c.numeric ? 1 : 0}"${sel}${disabled}>${esc(colLabel(c))}</option>`;
        }).join("");
        const countOpt = `<option value=""${!isSaved && !mr.col ? " selected" : ""}>All rows (Count)</option>`;
        colSel.innerHTML = measOpts + countOpt + colOpts;

        // If column isn't in list yet (e.g., before cols loaded), preserve value
        if (!isSaved && mr.col && ![...colSel.options].some((o) => o.value === mr.col)) {
          colSel.innerHTML += `<option value="${esc(mr.col)}" selected>${esc(humanize(mr.col))}</option>`;
        } else if (isSaved && ![...colSel.options].some((o) => o.value === `measure:${mr.name}`)) {
          colSel.innerHTML = `<option value="measure:${esc(mr.name)}" selected>fx  ${esc(humanize(mr.name))}</option>` + colSel.innerHTML;
        }

        aggSel.addEventListener("change", () => {
          mr.agg = aggSel.value;
          const needNum = mr.agg === "SUM" || mr.agg === "AVG";
          if (needNum && mr.col) {
            const cObj = cols.find((c) => c.name === mr.col);
            if (cObj && !cObj.numeric) {
              const firstNum = cols.find((c) => c.numeric);
              mr.col = firstNum ? firstNum.name : "";
            }
          }
          renderMetricRows();
          if (!nameTouched) suggestTitle();
          triggerLivePreview();
        });

        colSel.addEventListener("change", () => {
          const val = colSel.value;
          if (val.startsWith("measure:")) {
            editState.metricRows[idx] = { kind: "measure", name: val.slice(8) };
          } else {
            const prevAgg = mr.agg || "SUM";
            const nextAgg = val === "" ? "COUNT" : prevAgg;
            editState.metricRows[idx] = {
              kind: "simple",
              agg: nextAgg,
              col: val,
              origLabel: (mr.origCol === val && mr.origAgg === nextAgg) ? (mr.origLabel || "") : "",
              origCol: mr.origCol,
              origAgg: mr.origAgg,
            };
          }
          renderMetricRows();
          if (!nameTouched) suggestTitle();
          triggerLivePreview();
        });

        row.append(aggSel, colSel);
      }

      if (rows.length > 1) {
        const rm = document.createElement("button");
        rm.type = "button";
        rm.className = "nr-row-rm";
        rm.textContent = "×";
        rm.title = "Remove measure";
        rm.onclick = () => {
          editState.metricRows.splice(idx, 1);
          renderMetricRows();
          if (!nameTouched) suggestTitle();
          triggerLivePreview();
        };
        row.append(rm);
      }
      list.append(row);
    });
  }

  function compileMetricRow(mr) {
    if (mr.kind === "measure") return mr.name;
    if (mr.kind === "sql") return deepClone(mr.orig || { expressionType: "SQL", sqlExpression: mr.sqlExpression, label: mr.label });
    if (mr.agg === "COUNT" && !mr.col) {
      return { expressionType: "SQL", sqlExpression: "COUNT(*)", label: mr.origLabel || "Count" };
    }
    if (!mr.col) {
      return { expressionType: "SQL", sqlExpression: "COUNT(*)", label: "Count" };
    }
    const cleanLbl = (mr.origLabel && mr.origCol === mr.col && mr.origAgg === mr.agg)
      ? mr.origLabel
      : `${AGG_LABELS.find(([k]) => k === mr.agg)?.[1] || mr.agg} ${humanize(mr.col)}`;
    return {
      expressionType: "SIMPLE",
      column: { column_name: mr.col },
      aggregate: mr.agg,
      label: cleanLbl,
    };
  }

  // ── Visual Filter Builder ─────────────────────────────────────────────────

  function parseFiltersFromParams(p) {
    const simpleRows = [];
    const extraAdhoc = [];
    let firstSql = "";
    for (const f of (p.adhoc_filters || [])) {
      if (!f || typeof f !== "object") continue;
      const etype = String(f.expressionType || "").toUpperCase();
      if (etype === "SQL" || (f.sqlExpression && etype !== "SIMPLE")) {
        if (!firstSql && f.sqlExpression) firstSql = f.sqlExpression;
        else extraAdhoc.push(deepClone(f));
      } else if (etype === "SIMPLE" && f.subject) {
        const op = String(f.operator || "==").toUpperCase();
        const mappedOp = op === "=" ? "==" : (op === "<>" ? "!=" : op);
        if (FILTER_OPS.some(([k]) => k === mappedOp)) {
          let comp = f.comparator == null ? "" : String(f.comparator);
          if (mappedOp === "ILIKE" && comp.startsWith("%") && comp.endsWith("%") && comp.length >= 2) {
            comp = comp.slice(1, -1);
          }
          simpleRows.push({ subject: f.subject, operator: mappedOp, comparator: comp });
        } else {
          extraAdhoc.push(deepClone(f));
        }
      } else {
        extraAdhoc.push(deepClone(f));
      }
    }
    return { simpleRows, firstSql, extraAdhoc };
  }

  function updateFilterBadge() {
    const badge = document.getElementById("nr-filter-badge");
    if (!badge || !editState) return;
    const visualCount = editState.filterRows.filter((r) => r.subject && (r.operator === "IS NULL" || r.operator === "IS NOT NULL" || r.comparator !== "")).length;
    const sqlCount = (document.getElementById("nr-f-where")?.value || "").trim() ? 1 : 0;
    const extraCount = (editState.extraAdhocFilters || []).length;
    const total = visualCount + sqlCount + extraCount;
    badge.textContent = String(total);
    badge.hidden = total === 0;
  }

  function renderFilterRows() {
    const wrap = document.getElementById("nr-filter-rows");
    const empty = document.getElementById("nr-filter-empty");
    if (!wrap || !editState) return;
    const cols = (editState.colInfo && editState.colInfo.columns) || [];
    const table = document.getElementById("nr-f-table").value;

    wrap.innerHTML = "";
    empty.hidden = editState.filterRows.length > 0;

    editState.filterRows.forEach((fr, idx) => {
      const row = document.createElement("div");
      row.className = "nr-filter-row";

      const top = document.createElement("div");
      top.className = "nr-filter-row-top";
      const colSel = document.createElement("select");
      colSel.innerHTML = `<option value="">Pick column…</option>` + cols.map((c) =>
        `<option value="${esc(c.name)}"${fr.subject === c.name ? " selected" : ""}>${esc(colLabel(c))}</option>`
      ).join("");
      if (fr.subject && ![...colSel.options].some((o) => o.value === fr.subject)) {
        colSel.innerHTML += `<option value="${esc(fr.subject)}" selected>${esc(humanize(fr.subject))}</option>`;
      }
      const rm = document.createElement("button");
      rm.type = "button";
      rm.className = "nr-row-rm";
      rm.textContent = "×";
      rm.title = "Remove filter";
      rm.onclick = () => {
        editState.filterRows.splice(idx, 1);
        renderFilterRows();
        updateFilterBadge();
        triggerLivePreview();
      };
      top.append(colSel, rm);

      const bot = document.createElement("div");
      bot.className = "nr-filter-row-bot";
      const opSel = document.createElement("select");
      opSel.innerHTML = FILTER_OPS.map(([k, lbl]) => `<option value="${k}"${fr.operator === k ? " selected" : ""}>${lbl}</option>`).join("");

      const dlId = `nr-flt-dl-${idx}`;
      const valInput = document.createElement("input");
      valInput.type = "text";
      valInput.value = fr.comparator || "";
      valInput.placeholder = "Value…";
      valInput.setAttribute("list", dlId);
      const datalist = document.createElement("datalist");
      datalist.id = dlId;

      const noVal = fr.operator === "IS NULL" || fr.operator === "IS NOT NULL";
      valInput.hidden = noVal;

      function loadSuggestions(colName) {
        if (!table || !colName) return;
        fetchFilterValues(table, colName).then((vals) => {
          datalist.innerHTML = vals.slice(0, 120).map((v) => `<option value="${esc(v)}"></option>`).join("");
        });
      }
      if (fr.subject && !noVal) loadSuggestions(fr.subject);

      colSel.addEventListener("change", () => {
        fr.subject = colSel.value;
        loadSuggestions(fr.subject);
        updateFilterBadge();
        triggerLivePreview();
      });
      opSel.addEventListener("change", () => {
        fr.operator = opSel.value;
        valInput.hidden = fr.operator === "IS NULL" || fr.operator === "IS NOT NULL";
        updateFilterBadge();
        triggerLivePreview();
      });
      valInput.addEventListener("input", () => {
        fr.comparator = valInput.value;
        updateFilterBadge();
        triggerLivePreview();
      });

      bot.append(opSel, valInput, datalist);
      row.append(top, bot);
      wrap.append(row);
    });
    updateFilterBadge();
  }

  // ── Raw Table Column Chips ────────────────────────────────────────────────

  function renderRawColChips(cols, selectedList) {
    const wrap = document.getElementById("nr-raw-cols-list");
    if (!wrap) return;
    const selSet = new Set(selectedList || []);
    wrap.innerHTML = "";
    cols.forEach((c) => {
      const lbl = document.createElement("label");
      const checked = selSet.has(c.name);
      lbl.className = "nr-col-chip" + (checked ? " checked" : "");
      lbl.innerHTML = `<input type="checkbox" value="${esc(c.name)}"${checked ? " checked" : ""}>${esc(humanize(c.name))}`;
      const cb = lbl.querySelector("input");
      cb.addEventListener("change", () => {
        lbl.classList.toggle("checked", cb.checked);
        triggerLivePreview();
      });
      wrap.append(lbl);
    });
  }

  // ── Populate Columns & Smart Temporal Grain ───────────────────────────────

  async function populateColumns(table, selected = {}) {
    const info = await fetchColumns(table);
    if (editState) editState.colInfo = info;
    const cols = info.columns || [];

    const dimSel = document.getElementById("nr-f-dim");
    const dim2Sel = document.getElementById("nr-f-dim2");
    const kpiXSel = document.getElementById("nr-f-kpi-x");
    const rawSortSel = document.getElementById("nr-f-raw-sort");

    const colOpts = cols.map((c) =>
      `<option value="${esc(c.name)}" data-num="${c.numeric ? 1 : 0}" data-temp="${c.temporal ? 1 : 0}">${esc(colLabel(c))}</option>`
    ).join("");

    dimSel.innerHTML = colOpts;
    dim2Sel.innerHTML = `<option value="">(none)</option>` + colOpts;
    kpiXSel.innerHTML = colOpts;
    rawSortSel.innerHTML = `<option value="">(default)</option>` + colOpts;

    // Pick smart defaults for new charts: temporal column for line/area, categorical for bar/pie
    if (selected.dim) {
      dimSel.value = selected.dim;
    } else if (editState && editState.isNew) {
      const v = document.getElementById("nr-f-viz").value;
      const pref = (v === "line" || v === "area")
        ? (cols.find((c) => c.temporal) || cols[0])
        : (cols.find((c) => !c.numeric && !c.temporal) || cols[0]);
      if (pref) dimSel.value = pref.name;
    }
    if (selected.dim2) dim2Sel.value = selected.dim2;
    if (selected.kpiX) {
      kpiXSel.value = selected.kpiX;
    } else {
      const firstTemp = cols.find((c) => c.temporal);
      if (firstTemp) kpiXSel.value = firstTemp.name;
    }
    if (selected.rawSort) rawSortSel.value = selected.rawSort;

    renderRawColChips(cols, selected.rawCols || []);

    // Auto-select a numeric column or saved measure on new charts if metric row is empty
    if (editState && editState.isNew && editState.metricRows.length === 1 && editState.metricRows[0].kind === "simple" && !editState.metricRows[0].col) {
      if (info.measures && info.measures.length) {
        editState.metricRows[0] = { kind: "measure", name: info.measures[0].name };
      } else {
        const firstNum = cols.find((c) => c.numeric);
        if (firstNum) editState.metricRows[0].col = firstNum.name;
        else editState.metricRows[0].agg = "COUNT";
      }
    }

    renderMetricRows();
    renderFilterRows();
    syncTemporalGrain(false);
    syncDrawerFields();
    if (!nameTouched) suggestTitle();
  }

  function selectedDimIsTemporal() {
    const dimSel = document.getElementById("nr-f-dim");
    const opt = dimSel && dimSel.selectedOptions[0];
    return !!(opt && opt.dataset.temp === "1");
  }

  function syncTemporalGrain(userChangedDim) {
    const v = document.getElementById("nr-f-viz").value;
    const grainWrap = document.getElementById("nr-wrap-grain");
    const grainSel = document.getElementById("nr-f-grain");
    const canGrain = v === "line" || v === "area" || v === "bar";
    const isTemp = selectedDimIsTemporal();
    const hasGrainVal = !!(grainSel && grainSel.value);

    if (userChangedDim) {
      if (isTemp && (v === "line" || v === "area") && !grainSel.value) {
        grainSel.value = "P1M";
      } else if (!isTemp) {
        grainSel.value = "";
      }
    }

    const showGrain = canGrain && (isTemp || (!userChangedDim && hasGrainVal));
    grainWrap.hidden = !showGrain;
    if (!showGrain && userChangedDim) grainSel.value = "";

    // Hide Top N when an active time grain is set (timed queries return all buckets up to 10,000)
    const activeGrain = showGrain && grainSel.value !== "";
    const limitWrap = document.getElementById("nr-wrap-limit");
    const isMd = v === "markdown";
    const isKpi = v === "big_number_total";
    const isPivot = v === "pivot_table_v2";
    limitWrap.hidden = isMd || isKpi || isPivot || activeGrain;
    document.getElementById("nr-wrap-sort").hidden = (v === "table" && document.getElementById("nr-f-tmode").value === "raw") || v === "pie" || v === "heatmap_v2";
  }

  function syncDrawerFields() {
    if (!form) return;
    const v = document.getElementById("nr-f-viz").value;
    const tmode = document.getElementById("nr-f-tmode").value;
    const isMd = v === "markdown";
    const isTable = v === "table";
    const isRaw = isTable && tmode === "raw";
    const isKpi = v === "big_number_total";
    const isPivot = v === "pivot_table_v2";

    document.querySelectorAll(".nr-viz-ico").forEach((b) => b.classList.toggle("active", b.dataset.viz === v));
    document.getElementById("nr-tabs").hidden = isMd;
    document.getElementById("nr-sec-markdown").hidden = !isMd;
    document.getElementById("nr-pivot-banner").hidden = !isPivot;

    if (isMd) {
      document.getElementById("nr-tab-data").hidden = true;
      document.getElementById("nr-tab-format").hidden = true;
      document.getElementById("nr-tab-filter").hidden = true;
    } else {
      const curTab = document.querySelector(".nr-tab.active")?.dataset.tab || "data";
      setActiveTab(curTab);
    }

    document.getElementById("nr-wrap-table-mode").hidden = !isTable;
    document.getElementById("nr-wrap-raw-cols").hidden = !isRaw;
    document.getElementById("nr-wrap-agg-fields").hidden = isRaw || isPivot;
    document.getElementById("nr-wrap-dim").hidden = isKpi;
    document.getElementById("nr-wrap-dim2").hidden = isKpi || v === "pie";
    document.getElementById("nr-wrap-kpi-trend").hidden = !isKpi;
    document.getElementById("nr-wrap-kpi-trend-cols").hidden = !isKpi || !document.getElementById("nr-f-kpi-trend").checked;

    document.getElementById("nr-wrap-bar-style").hidden = v !== "bar";
    document.getElementById("nr-wrap-subheader").hidden = !isKpi;
    document.getElementById("nr-wrap-bounds").hidden = !(v === "bar" || v === "line" || v === "area" || v === "scatter");
    document.getElementById("nr-wrap-values").hidden = !(v === "bar" || v === "line" || v === "area" || v === "heatmap_v2" || v === "pie");
    const logWrap = document.getElementById("nr-wrap-logaxis");
    if (logWrap) logWrap.hidden = !(v === "bar" || v === "line" || v === "area" || v === "scatter");
    document.getElementById("nr-wrap-bars").hidden = !isTable;
    document.getElementById("nr-wrap-toggles").hidden = document.getElementById("nr-wrap-values").hidden && document.getElementById("nr-wrap-bars").hidden && (!logWrap || logWrap.hidden);

    const dLbl = document.getElementById("nr-dim-label");
    dLbl.textContent = v === "pie" ? "Slice by"
      : v === "table" ? "Group by"
      : v === "heatmap_v2" ? "X axis"
      : (v === "line" || v === "area") ? "X axis (time or category)"
      : "X axis / Group by";

    const d2Lbl = document.getElementById("nr-dim2-label");
    d2Lbl.textContent = v === "heatmap_v2" ? "Y axis (required)"
      : v === "table" ? "Then by (optional)"
      : v === "bar" ? "Split bars by (optional)"
      : v === "line" || v === "area" ? "One line per (optional)"
      : "Series (optional)";

    renderMetricRows();
    syncTemporalGrain(false);
    if (!nameTouched) suggestTitle();
  }

  function suggestTitle() {
    const v = document.getElementById("nr-f-viz").value;
    const nameEl = document.getElementById("nr-f-name");
    const mdTitleEl = document.getElementById("nr-f-md-title");
    if (!nameEl) return;
    if (v === "markdown") {
      nameEl.value = "Notes";
      if (mdTitleEl) mdTitleEl.value = "Notes";
      return;
    }
    const tmode = document.getElementById("nr-f-tmode").value;
    const tbl = humanize((document.getElementById("nr-f-table").value || "").split(".").pop());
    if (v === "table" && tmode === "raw") {
      nameEl.value = tbl ? tbl[0].toUpperCase() + tbl.slice(1) : "Table";
      return;
    }
    const mr = editState && editState.metricRows && editState.metricRows[0];
    let metric = "";
    if (mr) {
      if (mr.kind === "measure") metric = humanize(mr.name);
      else if (mr.kind === "sql") metric = mr.label || "Metric";
      else if (mr.col) {
        const words = { SUM: "Total", AVG: "Average", MAX: "Highest", MIN: "Lowest", COUNT: "Count of", COUNT_DISTINCT: "Distinct" };
        metric = `${words[mr.agg] || mr.agg} ${humanize(mr.col)}`;
      } else {
        metric = v === "big_number_total" ? `${tbl} rows` : "Count";
      }
    }
    const d1 = humanize(document.getElementById("nr-f-dim").value);
    const d2 = humanize(document.getElementById("nr-f-dim2").value);
    let title = metric;
    if (metric && v !== "big_number_total" && d1) {
      const dimTxt = d2 && d2 !== d1 && v !== "pie" ? `${d1} and ${d2}` : d1;
      title = `${metric} ${v === "line" || v === "area" ? "over" : "by"} ${dimTxt}`;
    }
    nameEl.value = title ? title[0].toUpperCase() + title.slice(1) : "";
  }

  // ── Lossless Payload Builder ──────────────────────────────────────────────

  function buildDraftChart() {
    const short = document.getElementById("nr-f-viz").value;
    const isMd = short === "markdown";
    const name = ((isMd ? document.getElementById("nr-f-md-title").value : document.getElementById("nr-f-name").value) || "").trim() || (isMd ? "Note" : "Chart");
    const kpiTrend = short === "big_number_total" && document.getElementById("nr-f-kpi-trend").checked;
    const vizType = short === "pivot_table_v2" ? "pivot_table_v2" : vizFull(short, kpiTrend);
    const baseParams = (editState && editState.originalChart && editState.originalChart.params)
      ? deepClone(editState.originalChart.params) : {};

    if (isMd) {
      return {
        id: editState ? editState.chartId : "__draft__",
        name,
        viz_type: "markdown",
        table_ref: "",
        params: { markdown: document.getElementById("nr-f-markdown").value },
      };
    }

    const tableRef = document.getElementById("nr-f-table").value;
    const cols = (editState && editState.colInfo && editState.colInfo.columns) || [];
    const colTypes = new Map(cols.map((c) => [c.name, c]));

    // Build adhoc_filters losslessly: visual rows + optional SQL WHERE + preserved extra filters
    const adhoc = [];
    for (const fr of (editState ? editState.filterRows : [])) {
      if (!fr.subject) continue;
      if (fr.operator === "IS NULL" || fr.operator === "IS NOT NULL") {
        adhoc.push({ expressionType: "SIMPLE", subject: fr.subject, operator: fr.operator, comparator: null, clause: "WHERE" });
      } else if (fr.comparator !== "") {
        let comp = fr.comparator;
        if (fr.operator === "ILIKE") {
          comp = comp.includes("%") ? comp : `%${comp}%`;
        } else {
          const cInfo = colTypes.get(fr.subject);
          if (cInfo && cInfo.numeric && !isNaN(Number(comp))) comp = Number(comp);
        }
        adhoc.push({ expressionType: "SIMPLE", subject: fr.subject, operator: fr.operator, comparator: comp, clause: "WHERE" });
      }
    }
    const whereExpr = document.getElementById("nr-f-where").value.trim();
    if (whereExpr) adhoc.push({ expressionType: "SQL", sqlExpression: whereExpr, clause: "WHERE" });
    for (const ef of (editState && editState.extraAdhocFilters) || []) adhoc.push(deepClone(ef));

    // Format spec
    const { d3Fmt, curFmt } = formatStateToSpec();

    // Preserve pivot_table_v2 safely (edit title, filters, format without clobbering matrix!)
    if (short === "pivot_table_v2") {
      const params = { ...baseParams };
      if (adhoc.length) params.adhoc_filters = adhoc;
      else delete params.adhoc_filters;
      if (d3Fmt && d3Fmt !== "SMART_NUMBER") params.valueFormat = d3Fmt;
      else delete params.valueFormat;
      if (curFmt) params.currency_format = curFmt;
      else delete params.currency_format;
      return { id: editState ? editState.chartId : "__draft__", name, viz_type: "pivot_table_v2", table_ref: tableRef, params };
    }

    const tmode = document.getElementById("nr-f-tmode").value;
    const limit = Math.max(1, Math.min(10000, Number(document.getElementById("nr-f-limit").value || 15)));
    const params = { ...baseParams };
    // Clear keys belonging to other chart shapes when switching viz types cleanly
    delete params.markdown;
    if (adhoc.length) params.adhoc_filters = adhoc;
    else delete params.adhoc_filters;

    if (short === "table" && tmode === "raw") {
      const rawCols = [...document.querySelectorAll("#nr-raw-cols-list input:checked")].map((cb) => cb.value);
      const rawSort = document.getElementById("nr-f-raw-sort").value;
      const rawAsc = document.getElementById("nr-f-raw-dir").value === "asc";
      params.query_mode = "raw";
      params.all_columns = rawCols;
      params.row_limit = limit;
      params.show_cell_bars = document.getElementById("nr-f-cellbars").checked;
      delete params.groupby;
      delete params.metrics;
      delete params.metric;
      delete params.x_axis;
      delete params.time_grain_sqla;
      if (rawSort) params.order_by_cols = [JSON.stringify([rawSort, rawAsc])];
      else delete params.order_by_cols;
      return { id: editState ? editState.chartId : "__draft__", name, viz_type: "table", table_ref: tableRef, params };
    }

    const compiledMetrics = (editState && editState.metricRows && editState.metricRows.length)
      ? editState.metricRows.map(compileMetricRow)
      : [{ expressionType: "SQL", sqlExpression: "COUNT(*)", label: "Count" }];
    const firstMetric = compiledMetrics[0];
    const dim = document.getElementById("nr-f-dim").value;
    const dim2 = document.getElementById("nr-f-dim2").value;
    const grainVisible = !document.getElementById("nr-wrap-grain").hidden;
    const grain = grainVisible ? document.getElementById("nr-f-grain").value : "";
    const sortChoice = document.getElementById("nr-f-sort").value;

    params.row_limit = limit;

    if (short === "big_number_total") {
      params.metric = firstMetric;
      delete params.metrics;
      delete params.groupby;
      delete params.all_columns_x;
      delete params.all_columns_y;
      delete params.query_mode;
      const sub = document.getElementById("nr-f-subheader").value.trim();
      if (sub) params.subheader = sub;
      else delete params.subheader;
      if (kpiTrend) {
        params.x_axis = document.getElementById("nr-f-kpi-x").value;
        const kg = document.getElementById("nr-f-kpi-grain").value;
        if (kg) params.time_grain_sqla = kg;
        else delete params.time_grain_sqla;
      } else {
        delete params.x_axis;
        delete params.granularity_sqla;
        delete params.time_grain_sqla;
      }
    } else if (short === "pie") {
      params.groupby = dim ? [dim] : [];
      params.metric = firstMetric;
      const showLbls = document.getElementById("nr-f-values").checked;
      params.show_labels = showLbls;
      params.show_values = showLbls;
      delete params.metrics;
      delete params.x_axis;
      delete params.time_grain_sqla;
      delete params.query_mode;
    } else if (short === "heatmap_v2") {
      params.all_columns_x = dim;
      params.all_columns_y = dim2;
      params.metric = firstMetric;
      const showVals = document.getElementById("nr-f-values").checked;
      params.show_values = showVals;
      params.show_value = showVals;
      delete params.metrics;
      delete params.x_axis;
      delete params.groupby;
      delete params.time_grain_sqla;
      delete params.query_mode;
    } else if (short === "table") {
      params.query_mode = "aggregate";
      params.groupby = dim2 && dim2 !== dim ? [dim, dim2] : (dim ? [dim] : []);
      params.metrics = compiledMetrics;
      delete params.metric;
      delete params.x_axis;
      delete params.all_columns;
      delete params.order_by_cols;
      delete params.time_grain_sqla;
      params.order_desc = sortChoice !== "asc";
      if (sortChoice === "x_asc") { params.x_axis_sort = dim; params.x_axis_sort_asc = true; }
      else { delete params.x_axis_sort; delete params.x_axis_sort_asc; }
      params.show_cell_bars = document.getElementById("nr-f-cellbars").checked;
    } else {
      // Bar, Line, Area, Scatter
      delete params.query_mode;
      delete params.metric;
      delete params.all_columns_x;
      delete params.all_columns_y;
      params.x_axis = dim;
      params.metrics = compiledMetrics;
      if (dim2 && dim2 !== dim) params.groupby = [dim2];
      else delete params.groupby;

      if (grain && (short === "line" || short === "area" || short === "bar")) {
        params.time_grain_sqla = grain;
        if (limit < 10000) params.row_limit = 10000;
      } else {
        delete params.time_grain_sqla;
      }

      if (sortChoice === "x_asc") {
        params.x_axis_sort = dim;
        params.x_axis_sort_asc = true;
        params.order_desc = false;
      } else if (sortChoice === "asc") {
        delete params.x_axis_sort;
        params.x_axis_sort_asc = true;
        params.order_desc = false;
      } else {
        delete params.x_axis_sort;
        delete params.x_axis_sort_asc;
        params.order_desc = true;
      }

      if (short === "bar") {
        params.orientation = document.getElementById("nr-f-orient").value;
        const st = document.getElementById("nr-f-stack").value;
        if (st === "Stack") { params.stack = "Stack"; delete params.stack_percent; }
        else if (st === "percent") { params.stack = "Stack"; params.stack_percent = true; }
        else { delete params.stack; delete params.stack_percent; }
      } else {
        delete params.orientation;
        delete params.stack;
        delete params.stack_percent;
      }

      const showVals = document.getElementById("nr-f-values").checked;
      params.show_values = showVals;
      params.show_value = showVals;
      const logCb = document.getElementById("nr-f-logaxis");
      if (logCb) {
        if (logCb.checked) params.logAxis = true;
        else { delete params.logAxis; delete params.log_axis; }
      }

      const ymin = document.getElementById("nr-f-ymin").value.trim();
      const ymax = document.getElementById("nr-f-ymax").value.trim();
      if (ymin !== "") params.y_min = Number(ymin); else delete params.y_min;
      if (ymax !== "") params.y_max = Number(ymax); else delete params.y_max;
      if (ymin !== "" || ymax !== "") {
        params.y_axis_bounds = [ymin !== "" ? Number(ymin) : null, ymax !== "" ? Number(ymax) : null];
      } else {
        delete params.y_axis_bounds;
      }
    }

    // Apply number format cleanly without overwriting unrelated column_config entries
    if (d3Fmt && d3Fmt !== "SMART_NUMBER") {
      if (short === "pie") {
        params.number_format = d3Fmt;
        delete params.y_axis_format;
      } else {
        params.y_axis_format = d3Fmt;
        delete params.number_format;
      }
    } else {
      delete params.y_axis_format;
      delete params.number_format;
    }
    if (curFmt) params.currency_format = curFmt;
    else delete params.currency_format;

    return { id: editState ? editState.chartId : "__draft__", name, viz_type: vizType, table_ref: tableRef, params };
  }

  function querySignature(chart) {
    if (!chart || chart.viz_type === "markdown" || chart.viz_type === "note") return "markdown";
    const p = chart.params || {};
    const v = chart.viz_type;
    // Group visually compatible chart types that share the exact same SQL query shape
    let shape = v;
    if (v === "echarts_timeseries_bar" || v === "echarts_timeseries_line" || v === "echarts_area" || v === "echarts_timeseries_scatter") {
      shape = "xy_series";
    }
    return JSON.stringify({
      table: chart.table_ref,
      shape,
      qm: p.query_mode || "",
      x: p.x_axis || p.granularity_sqla || p.all_columns_x || "",
      y: p.all_columns_y || "",
      gb: p.groupby || [],
      gr: p.groupbyRows || [],
      gc: p.groupbyColumns || [],
      cols: p.all_columns || [],
      m: p.metric || null,
      ms: p.metrics || null,
      grain: p.time_grain_sqla || "",
      lim: p.row_limit || 0,
      flt: p.adhoc_filters || [],
      ord: p.order_by_cols || [],
      odesc: !!p.order_desc,
      xs: p.x_axis_sort || "",
      xsa: !!p.x_axis_sort_asc,
    });
  }

  // ── Two-Tier Live Preview Engine ──────────────────────────────────────────

  function ensureDraftCard(draft) {
    let card = document.querySelector(`.nr-card[data-chart-id="__draft__"]`);
    if (card) return card;
    const canvas = document.getElementById("nr-canvas");
    const empty = document.getElementById("nr-empty");
    if (empty) empty.hidden = true;
    const rowEl = document.createElement("div");
    rowEl.className = "nr-row nr-draft-row";
    const defSize = defaultSizeForViz(vizShort(draft.viz_type));
    editState.draftWidth = editState.draftWidth || defSize.width;
    editState.draftHeight = editState.draftHeight || defSize.height;
    card = buildCard(draft, { chart_id: "__draft__", width: editState.draftWidth, height: editState.draftHeight }, 999, true);
    rowEl.append(card);
    canvas.append(rowEl);
    card.scrollIntoView({ behavior: "smooth", block: "nearest" });
    return card;
  }

  function removeDraftCard() {
    disposeChart("__draft__");
    document.querySelectorAll(".nr-draft-row").forEach((r) => r.remove());
    const empty = document.getElementById("nr-empty");
    if (empty) empty.hidden = Object.keys(spec.charts || {}).length > 0;
  }

  function triggerLivePreview() {
    if (!editState || !drawer || drawer.hidden) return;
    const errBox = document.getElementById("nr-form-error");
    errBox.hidden = true;

    const draft = buildDraftChart();
    const cid = String(editState.chartId);
    const card = editState.isNew
      ? ensureDraftCard(draft)
      : document.querySelector(`.nr-card[data-chart-id="${cid}"]`);
    if (!card) return;

    // Live title & card height update (0ms)
    const titleEl = card.querySelector(".nr-card-title");
    if (titleEl && !card.querySelector(".nr-title-inline")) {
      titleEl.textContent = draft.name;
      titleEl.title = draft.name;
    }
    const hUnits = editState.isNew
      ? (editState.draftHeight || defaultSizeForViz(vizShort(draft.viz_type)).height)
      : Number(card.dataset.height || 50);
    applyCardHeight(card, hUnits, draft.viz_type);

    const body = document.getElementById(`nr-body-${cid}`);
    if (!body) return;

    // Markdown: always Tier 1 (0ms)
    if (draft.viz_type === "markdown") {
      if (editState.previewTimer) clearTimeout(editState.previewTimer);
      if (editState.previewAbort) editState.previewAbort.abort();
      card.classList.remove("is-preview-loading");
      renderMarkdown(body, (draft.params && draft.params.markdown) || "");
      updateSqlViewer(null);
      setPreviewStatus("Instant", "ok");
      return;
    }

    const sig = querySignature(draft);
    const cached = editState.latestPreviewData || dataCache.get(cid);

    // Tier 1: Query unchanged & we have data -> 0ms instant visual re-render!
    if (sig === editState.lastQuerySig && cached && !cached.error) {
      if (editState.previewTimer) clearTimeout(editState.previewTimer);
      card.classList.remove("is-preview-loading");
      renderChartData(body, draft, cached);
      setPreviewStatus("Instant", "ok");
      return;
    }

    // Don't fire broken queries when required fields are still empty
    if (!draft.table_ref) return;
    if (draft.viz_type === "heatmap_v2" && (!draft.params.all_columns_x || !draft.params.all_columns_y)) {
      setPreviewStatus("Pick X & Y", "busy");
      return;
    }

    // Tier 2: Query changed -> debounced non-destructive server preview
    if (editState.previewTimer) clearTimeout(editState.previewTimer);
    card.classList.add("is-preview-loading");
    setPreviewStatus("Updating…", "busy");

    editState.previewTimer = setTimeout(async () => {
      if (!editState) return;
      if (editState.previewAbort) editState.previewAbort.abort();
      const ctrl = new AbortController();
      editState.previewAbort = ctrl;
      try {
        const resp = await fetch(`${baseUrl}/charts/preview`, {
          method: "POST",
          headers: { "Content-Type": "application/json" },
          signal: ctrl.signal,
          body: JSON.stringify({
            viz_type: draft.viz_type,
            table_ref: draft.table_ref,
            params: draft.params,
            filters: activeFiltersFor(cid),
          }),
        });
        const data = await resp.json();
        if (ctrl.signal.aborted || !editState) return;
        card.classList.remove("is-preview-loading");
        updateSqlViewer(data);
        if (!resp.ok || data.error) {
          setPreviewStatus("Query error", "err");
          errBox.textContent = data.error || "Preview query failed.";
          errBox.hidden = false;
          return;
        }
        editState.lastQuerySig = sig;
        editState.latestPreviewData = data;
        renderChartData(body, draft, data);
        setPreviewStatus(`Live · ${data.elapsed_ms || 0}ms`, "ok");
      } catch (e) {
        if (e && e.name === "AbortError") return;
        card.classList.remove("is-preview-loading");
        setPreviewStatus("Offline", "err");
      }
    }, 240);
  }

  function revertEditingChart() {
    if (!editState) return;
    if (editState.previewTimer) clearTimeout(editState.previewTimer);
    if (editState.previewAbort) editState.previewAbort.abort();

    if (editState.isNew) {
      removeDraftCard();
    } else {
      const cid = String(editState.chartId);
      const card = document.querySelector(`.nr-card[data-chart-id="${cid}"]`);
      if (card) {
        card.classList.remove("is-editing", "is-preview-loading");
        if (editState.originalChart) {
          const titleEl = card.querySelector(".nr-card-title");
          if (titleEl) {
            titleEl.textContent = editState.originalChart.name;
            titleEl.title = editState.originalChart.name;
          }
          applyCardHeight(card, Number(card.dataset.height || 50), editState.originalChart.viz_type);
          const body = document.getElementById(`nr-body-${cid}`);
          if (body) {
            if (editState.originalChart.viz_type === "markdown" || editState.originalChart.viz_type === "note") {
              renderMarkdown(body, (editState.originalChart.params && editState.originalChart.params.markdown) || "");
            } else if (editState.originalData) {
              renderChartData(body, editState.originalChart, editState.originalData);
            }
          }
        }
      }
    }
    editState = null;
  }

  // ── Open & Close Drawer ───────────────────────────────────────────────────

  async function openChartDrawer(existingChart) {
    if (!drawer) return;
    if (editState) revertEditingChart();
    if (slicerDrawer) slicerDrawer.hidden = true;
    drawer.hidden = false;
    document.getElementById("nr-form-error").hidden = true;

    const isEdit = !!existingChart;
    document.getElementById("nr-drawer-title").textContent = isEdit ? "Edit chart" : "Add chart";
    document.getElementById("nr-save-btn").textContent = isEdit ? "Save changes" : "Add to report";
    document.getElementById("nr-cancel-btn").textContent = isEdit ? "Revert" : "Cancel";
    document.getElementById("nr-f-id").value = isEdit ? String(existingChart.id) : "";
    setPreviewStatus(isEdit ? "Ready" : "", "ok");
    setActiveTab("data");

    if (isEdit) {
      const cid = String(existingChart.id);
      const cached = dataCache.get(cid) || null;
      const p = existingChart.params || {};
      const parsedFilters = parseFiltersFromParams(p);

      editState = {
        isNew: false,
        chartId: existingChart.id,
        originalChart: deepClone(existingChart),
        originalData: cached,
        latestPreviewData: cached,
        lastQuerySig: querySignature(existingChart),
        metricRows: parseMetricsFromParams(p),
        filterRows: parsedFilters.simpleRows,
        extraAdhocFilters: parsedFilters.extraAdhoc,
        colInfo: { columns: [], measures: [] },
        previewTimer: null,
        previewAbort: null,
      };

      const card = document.querySelector(`.nr-card[data-chart-id="${cid}"]`);
      if (card) {
        card.classList.add("is-editing");
        card.scrollIntoView({ behavior: "smooth", block: "nearest" });
      }
      updateSqlViewer(cached);

      nameTouched = true;
      document.getElementById("nr-name-hint").hidden = true;
      const short = vizShort(existingChart.viz_type);
      document.getElementById("nr-f-viz").value = short;
      document.getElementById("nr-f-name").value = existingChart.name || "";
      document.getElementById("nr-f-md-title").value = existingChart.name || "";
      document.getElementById("nr-f-markdown").value = p.markdown || "";

      const tblSel = document.getElementById("nr-f-table");
      if (existingChart.table_ref) {
        if (![...tblSel.options].some((o) => o.value === existingChart.table_ref)) {
          const opt = document.createElement("option");
          opt.value = existingChart.table_ref;
          opt.textContent = existingChart.table_ref.replace("~eventhouse.public.", "live: ");
          tblSel.append(opt);
        }
        tblSel.value = existingChart.table_ref;
      }

      const tmode = (short === "table" && (p.query_mode === "raw" || (!p.groupby && p.all_columns))) ? "raw" : "aggregate";
      document.getElementById("nr-f-tmode").value = tmode;
      document.querySelectorAll("[data-tmode]").forEach((b) => b.classList.toggle("active", b.dataset.tmode === tmode));

      const dim = p.all_columns_x || p.x_axis || (p.groupby && p.groupby[0]) || "";
      const dim2 = p.all_columns_y || (p.x_axis ? (p.groupby && p.groupby[0]) : (p.groupby && p.groupby[1])) || "";

      const isKpiTrend = existingChart.viz_type === "big_number" && !!(p.x_axis || p.granularity_sqla);
      document.getElementById("nr-f-kpi-trend").checked = isKpiTrend;
      document.getElementById("nr-f-kpi-grain").value = p.time_grain_sqla || "P1M";

      let rawSort = "", rawDir = "desc";
      if (Array.isArray(p.order_by_cols) && p.order_by_cols.length) {
        try {
          const parsed = typeof p.order_by_cols[0] === "string" ? JSON.parse(p.order_by_cols[0]) : p.order_by_cols[0];
          rawSort = parsed[0] || "";
          rawDir = parsed[1] ? "asc" : "desc";
        } catch (_e) {}
      }
      document.getElementById("nr-f-raw-dir").value = rawDir;
      document.getElementById("nr-f-limit").value = String(p.row_limit || 15);
      document.getElementById("nr-f-grain").value = p.time_grain_sqla || "";

      // Sort dropdown
      let sortVal = "desc";
      if (p.x_axis_sort && p.x_axis_sort === dim && p.x_axis_sort_asc) sortVal = "x_asc";
      else if (p.order_desc === false) sortVal = "asc";
      document.getElementById("nr-f-sort").value = sortVal;

      // Bar orientation & stacking
      const orient = p.orientation || "vertical";
      document.getElementById("nr-f-orient").value = orient;
      document.querySelectorAll("#nr-seg-orient .nr-seg-btn").forEach((b) => b.classList.toggle("active", b.dataset.orient === orient));
      const stack = p.stack_percent ? "percent" : (p.stack === "Stack" || p.stack === true ? "Stack" : "");
      document.getElementById("nr-f-stack").value = stack;
      document.querySelectorAll("#nr-seg-stack .nr-seg-btn").forEach((b) => b.classList.toggle("active", b.dataset.stack === stack));

      document.getElementById("nr-f-subheader").value = p.subheader || "";
      const bounds = Array.isArray(p.y_axis_bounds) ? p.y_axis_bounds : [null, null];
      const ymin = p.y_min != null ? p.y_min : bounds[0];
      const ymax = p.y_max != null ? p.y_max : bounds[1];
      document.getElementById("nr-f-ymin").value = ymin != null ? String(ymin) : "";
      document.getElementById("nr-f-ymax").value = ymax != null ? String(ymax) : "";
      document.getElementById("nr-f-values").checked = short === "pie"
        ? (p.show_labels !== false && p.show_values !== false)
        : !!(p.show_values || p.show_value);
      const logCb = document.getElementById("nr-f-logaxis");
      if (logCb) logCb.checked = !!(p.logAxis || p.log_axis);
      document.getElementById("nr-f-cellbars").checked = !!p.show_cell_bars;

      // SQL WHERE (auto-open if present!)
      document.getElementById("nr-f-where").value = parsedFilters.firstSql;
      document.getElementById("nr-where-fold").open = !!parsedFilters.firstSql;

      // Format pills
      loadFormatUI(p.number_format || p.y_axis_format || p.valueFormat || "", p.currency_format);

      syncDrawerFields();
      if (existingChart.table_ref) {
        await populateColumns(existingChart.table_ref, {
          dim, dim2, kpiX: p.x_axis || p.granularity_sqla || "", rawCols: p.all_columns || [], rawSort,
        });
      }
      // Match baseline query signature against the settled form so pure Format edits are 0ms Instant!
      editState.lastQuerySig = querySignature(buildDraftChart());
    } else {
      const defSize = defaultSizeForViz("bar");
      editState = {
        isNew: true,
        chartId: "__draft__",
        originalChart: null,
        originalData: null,
        latestPreviewData: null,
        lastQuerySig: "",
        draftWidth: defSize.width,
        draftHeight: defSize.height,
        metricRows: [{ kind: "simple", agg: "SUM", col: "", origLabel: "" }],
        filterRows: [],
        extraAdhocFilters: [],
        colInfo: { columns: [], measures: [] },
        previewTimer: null,
        previewAbort: null,
      };

      nameTouched = false;
      document.getElementById("nr-name-hint").hidden = false;
      document.getElementById("nr-f-viz").value = "bar";
      document.getElementById("nr-f-name").value = "";
      document.getElementById("nr-f-md-title").value = "";
      document.getElementById("nr-f-markdown").value = "";
      document.getElementById("nr-f-tmode").value = "aggregate";
      document.querySelectorAll("[data-tmode]").forEach((b) => b.classList.toggle("active", b.dataset.tmode === "aggregate"));
      document.getElementById("nr-f-limit").value = "15";
      document.getElementById("nr-f-grain").value = "";
      document.getElementById("nr-f-sort").value = "desc";
      document.getElementById("nr-f-kpi-trend").checked = false;
      document.getElementById("nr-f-orient").value = "vertical";
      document.querySelectorAll("#nr-seg-orient .nr-seg-btn").forEach((b) => b.classList.toggle("active", b.dataset.orient === "vertical"));
      document.getElementById("nr-f-stack").value = "";
      document.querySelectorAll("#nr-seg-stack .nr-seg-btn").forEach((b) => b.classList.toggle("active", b.dataset.stack === ""));
      document.getElementById("nr-f-subheader").value = "";
      document.getElementById("nr-f-ymin").value = "";
      document.getElementById("nr-f-ymax").value = "";
      document.getElementById("nr-f-values").checked = false;
      const logCbNew = document.getElementById("nr-f-logaxis");
      if (logCbNew) logCbNew.checked = false;
      document.getElementById("nr-f-cellbars").checked = false;
      document.getElementById("nr-f-where").value = "";
      document.getElementById("nr-where-fold").open = false;
      loadFormatUI("SMART_NUMBER", null);
      updateSqlViewer(null);

      const tblSel = document.getElementById("nr-f-table");
      if (shell.dataset.chartOf && [...tblSel.options].some((o) => o.value === shell.dataset.chartOf)) {
        tblSel.value = shell.dataset.chartOf;
      }
      syncDrawerFields();
      if (tblSel.value) {
        await populateColumns(tblSel.value);
        triggerLivePreview();
      }
    }

    syncDrawerHeight();
    requestAnimationFrame(() => {
      syncDrawerHeight();
      echartsById.forEach((inst) => inst.resize());
    });
  }

  function syncDrawerHeight() {
    if (window.innerWidth <= 699) {
      if (drawer) { drawer.style.height = ""; drawer.style.maxHeight = ""; }
      if (slicerDrawer) { slicerDrawer.style.height = ""; slicerDrawer.style.maxHeight = ""; }
      return;
    }
    [drawer, slicerDrawer].forEach((el) => {
      if (!el || el.hidden) return;
      const top = Math.max(0, Math.round(el.getBoundingClientRect().top));
      const h = Math.max(320, window.innerHeight - top);
      el.style.height = `${h}px`;
      el.style.maxHeight = `${h}px`;
    });
  }

  function closeDrawers(revert = true) {
    if (revert && editState) revertEditingChart();
    if (drawer) drawer.hidden = true;
    if (slicerDrawer) slicerDrawer.hidden = true;
    requestAnimationFrame(() => echartsById.forEach((inst) => inst.resize()));
  }

  // ── Inspector Event Wiring ────────────────────────────────────────────────

  if (form) {
    // 3-Tab switching
    document.querySelectorAll(".nr-tab").forEach((b) => {
      b.addEventListener("click", () => setActiveTab(b.dataset.tab));
    });

    // Visual icon strip
    document.querySelectorAll(".nr-viz-ico").forEach((b) => {
      b.addEventListener("click", () => {
        const nextViz = b.dataset.viz;
        document.getElementById("nr-f-viz").value = nextViz;
        if (editState && editState.isNew) {
          const def = defaultSizeForViz(nextViz);
          editState.draftWidth = def.width;
          editState.draftHeight = def.height;
          const draftCard = document.querySelector(`.nr-card[data-chart-id="__draft__"]`);
          if (draftCard) setDraftSize(draftCard, def.width, def.height);
        }
        syncDrawerFields();
        syncTemporalGrain(true);
        triggerLivePreview();
      });
    });

    // Table mode toggle
    document.querySelectorAll("[data-tmode]").forEach((b) => {
      b.addEventListener("click", () => {
        document.getElementById("nr-f-tmode").value = b.dataset.tmode;
        document.querySelectorAll("[data-tmode]").forEach((x) => x.classList.toggle("active", x === b));
        syncDrawerFields();
        triggerLivePreview();
      });
    });

    // Raw table clear selection (All)
    document.getElementById("nr-raw-cols-clear")?.addEventListener("click", () => {
      document.querySelectorAll("#nr-raw-cols-list input:checked").forEach((cb) => {
        cb.checked = false;
        cb.closest(".nr-col-chip")?.classList.remove("checked");
      });
      triggerLivePreview();
    });

    // Add measure button
    document.getElementById("nr-add-metric")?.addEventListener("click", () => {
      if (!editState) return;
      const cols = (editState.colInfo && editState.colInfo.columns) || [];
      const used = new Set(editState.metricRows.map((m) => m.col));
      const nextNum = cols.find((c) => c.numeric && !used.has(c.name)) || cols.find((c) => c.numeric);
      editState.metricRows.push({
        kind: "simple",
        agg: nextNum ? "SUM" : "COUNT",
        col: nextNum ? nextNum.name : "",
        origLabel: "",
      });
      // When adding a 2nd series measure on a chart with Split-by set, clear Split-by so series stay unambiguous
      const dim2Sel = document.getElementById("nr-f-dim2");
      if (editState.metricRows.length > 1 && dim2Sel && dim2Sel.value && document.getElementById("nr-f-viz").value !== "table") {
        dim2Sel.value = "";
      }
      renderMetricRows();
      triggerLivePreview();
    });

    // Add visual filter row
    document.getElementById("nr-add-filter")?.addEventListener("click", () => {
      if (!editState) return;
      const cols = (editState.colInfo && editState.colInfo.columns) || [];
      editState.filterRows.push({
        subject: cols[0] ? cols[0].name : "",
        operator: "==",
        comparator: "",
      });
      renderFilterRows();
    });

    // Dataset change
    document.getElementById("nr-f-table").addEventListener("change", async (e) => {
      if (editState) {
        editState.metricRows = [{ kind: "simple", agg: "SUM", col: "", origLabel: "" }];
        editState.filterRows = [];
        editState.extraAdhocFilters = [];
      }
      await populateColumns(e.target.value);
      triggerLivePreview();
    });

    // Data fields live preview
    document.getElementById("nr-f-dim").addEventListener("change", () => {
      syncTemporalGrain(true);
      if (!nameTouched) suggestTitle();
      triggerLivePreview();
    });
    document.getElementById("nr-f-dim2").addEventListener("change", () => {
      if (!nameTouched) suggestTitle();
      triggerLivePreview();
    });
    document.getElementById("nr-f-grain").addEventListener("change", () => {
      syncTemporalGrain(false);
      triggerLivePreview();
    });
    document.getElementById("nr-f-limit").addEventListener("input", triggerLivePreview);
    document.getElementById("nr-f-sort").addEventListener("change", triggerLivePreview);
    document.getElementById("nr-f-raw-sort").addEventListener("change", triggerLivePreview);
    document.getElementById("nr-f-raw-dir").addEventListener("change", triggerLivePreview);
    document.getElementById("nr-f-kpi-trend").addEventListener("change", () => {
      document.getElementById("nr-wrap-kpi-trend-cols").hidden = !document.getElementById("nr-f-kpi-trend").checked;
      triggerLivePreview();
    });
    document.getElementById("nr-f-kpi-x").addEventListener("change", triggerLivePreview);
    document.getElementById("nr-f-kpi-grain").addEventListener("change", triggerLivePreview);

    // Format fields -> 0ms instant preview!
    document.getElementById("nr-f-name").addEventListener("input", (e) => {
      nameTouched = e.target.value.trim() !== "";
      document.getElementById("nr-name-hint").hidden = nameTouched;
      if (!nameTouched) suggestTitle();
      triggerLivePreview();
    });
    document.getElementById("nr-f-md-title").addEventListener("input", (e) => {
      nameTouched = e.target.value.trim() !== "";
      document.getElementById("nr-f-name").value = e.target.value;
      triggerLivePreview();
    });
    document.getElementById("nr-f-markdown").addEventListener("input", triggerLivePreview);
    document.getElementById("nr-f-subheader").addEventListener("input", triggerLivePreview);
    document.getElementById("nr-f-ymin").addEventListener("input", triggerLivePreview);
    document.getElementById("nr-f-ymax").addEventListener("input", triggerLivePreview);
    document.getElementById("nr-f-values").addEventListener("change", triggerLivePreview);
    document.getElementById("nr-f-logaxis")?.addEventListener("change", triggerLivePreview);
    document.getElementById("nr-f-cellbars").addEventListener("change", triggerLivePreview);

    document.querySelectorAll("#nr-seg-orient .nr-seg-btn").forEach((b) => {
      b.addEventListener("click", () => {
        document.getElementById("nr-f-orient").value = b.dataset.orient;
        document.querySelectorAll("#nr-seg-orient .nr-seg-btn").forEach((x) => x.classList.toggle("active", x === b));
        triggerLivePreview();
      });
    });
    document.querySelectorAll("#nr-seg-stack .nr-seg-btn").forEach((b) => {
      b.addEventListener("click", () => {
        document.getElementById("nr-f-stack").value = b.dataset.stack;
        document.querySelectorAll("#nr-seg-stack .nr-seg-btn").forEach((x) => x.classList.toggle("active", x === b));
        triggerLivePreview();
      });
    });

    // Format pills
    document.querySelectorAll("#nr-fmt-kind .nr-pill").forEach((b) => {
      b.addEventListener("click", () => {
        fmtState.kind = b.dataset.fkind;
        document.getElementById("nr-f-fmt-custom").value = "";
        syncFormatUI();
        triggerLivePreview();
      });
    });
    document.querySelectorAll("#nr-fmt-dec .nr-pill").forEach((b) => {
      b.addEventListener("click", () => {
        if (b.disabled) return;
        fmtState.dec = Number(b.dataset.fdec);
        document.getElementById("nr-f-fmt-custom").value = "";
        syncFormatUI();
        triggerLivePreview();
      });
    });
    document.getElementById("nr-f-fmt-compact").addEventListener("change", (e) => {
      fmtState.compact = e.target.checked;
      document.getElementById("nr-f-fmt-custom").value = "";
      syncFormatUI();
      triggerLivePreview();
    });
    document.getElementById("nr-f-fmt-custom").addEventListener("input", () => {
      syncFormatUI();
      triggerLivePreview();
    });

    // SQL WHERE input
    document.getElementById("nr-f-where").addEventListener("input", () => {
      updateFilterBadge();
      triggerLivePreview();
    });

    // Save / Add (Single-Card Commit — zero full-report reload!)
    form.addEventListener("submit", async (e) => {
      e.preventDefault();
      const errBox = document.getElementById("nr-form-error");
      const saveBtn = document.getElementById("nr-save-btn");
      errBox.hidden = true;
      const editId = document.getElementById("nr-f-id").value;
      const draft = buildDraftChart();
      const payload = {
        name: draft.name,
        viz_type: draft.viz_type,
        table_ref: draft.table_ref,
        params: draft.params,
      };
      if (!editId && editState) {
        payload.width = editState.draftWidth || defaultSizeForViz(vizShort(draft.viz_type)).width;
        payload.height = editState.draftHeight || defaultSizeForViz(vizShort(draft.viz_type)).height;
      }

      if (editState && editState.previewTimer) clearTimeout(editState.previewTimer);
      if (editState && editState.previewAbort) editState.previewAbort.abort();

      saveBtn.disabled = true;
      saveBtn.textContent = editId ? "Saving…" : "Adding…";
      try {
        const url = editId ? `${baseUrl}/charts/${editId}` : `${baseUrl}/charts`;
        const method = editId ? "PUT" : "POST";
        const r = await fetch(url, {
          method,
          headers: { "Content-Type": "application/json" },
          body: JSON.stringify(payload),
        });
        const d = await r.json();
        if (!r.ok || d.error) {
          errBox.textContent = d.error || "Could not save chart.";
          errBox.hidden = false;
          return;
        }

        const savedChart = d.chart;
        const savedCid = String(savedChart.id);
        spec = d.spec;

        if (editId) {
          // Single-card commit! No teardown of any other chart on the report!
          const activeFlt = activeFiltersFor(savedCid);
          const card = document.querySelector(`.nr-card[data-chart-id="${savedCid}"]`);
          const body = document.getElementById(`nr-body-${savedCid}`);
          editState = null;
          closeDrawers(false);

          if (card && body) {
            card.classList.remove("is-editing", "is-preview-loading");
            const titleEl = card.querySelector(".nr-card-title");
            if (titleEl) { titleEl.textContent = savedChart.name; titleEl.title = savedChart.name; }
            applyCardHeight(card, Number(card.dataset.height || 50), savedChart.viz_type);
            if (!activeFlt.length && d.data && !d.data.error) {
              dataCache.set(savedCid, d.data);
              renderChartData(body, savedChart, d.data);
            } else {
              dataCache.delete(savedCid);
              loadChart(savedCid, true);
            }
          } else {
            renderCanvas(true);
          }
          toast(`Saved "${savedChart.name}"`);
        } else {
          // New chart added: remove draft, cache new chart's data, re-render layout from warm cache!
          removeDraftCard();
          editState = null;
          closeDrawers(false);
          if (!activeFiltersFor(savedCid).length && d.data && !d.data.error) {
            dataCache.set(savedCid, d.data);
          }
          renderCanvas(true);
          toast(`Added "${savedChart.name}"`);
        }
      } catch (err) {
        errBox.textContent = err.message || "Network error";
        errBox.hidden = false;
      } finally {
        saveBtn.disabled = false;
        saveBtn.textContent = editId ? "Save changes" : "Add to report";
      }
    });
  }

  async function duplicateChart(cid) {
    const r = await fetch(`${baseUrl}/charts/${cid}/duplicate`, { method: "POST" });
    const d = await r.json();
    if (!r.ok) { toast(d.error || "Could not duplicate chart", "error"); return; }
    spec = d.spec;
    renderCanvas(true);
    toast(`Duplicated "${d.chart.name}"`);
  }

  async function deleteChart(cid, name) {
    const ok = window.poldrixConfirm
      ? await window.poldrixConfirm(`Remove "${name}" from this report?`, "Remove chart", "Keep it")
      : window.confirm(`Remove "${name}" from this report?`);
    if (!ok) return;
    if (editState && String(editState.chartId) === String(cid)) closeDrawers(false);
    const r = await fetch(`${baseUrl}/charts/${cid}`, { method: "DELETE" });
    const d = await r.json();
    if (!r.ok) { toast(d.error || "Could not delete chart", "error"); return; }
    spec = d.spec;
    dataCache.delete(String(cid));
    renderCanvas(true);
    toast(`Removed "${name}"`);
  }

  // ── Slicer Drawer ─────────────────────────────────────────────────────────

  async function openSlicerDrawer() {
    if (!slicerDrawer) return;
    if (editState) revertEditingChart();
    if (drawer) drawer.hidden = true;
    slicerDrawer.hidden = false;
    renderSlicerList();
    const tbl = document.getElementById("nr-sf-table").value;
    if (tbl) await populateSlicerCols(tbl);
    syncDrawerHeight();
    requestAnimationFrame(() => { syncDrawerHeight(); echartsById.forEach((inst) => inst.resize()); });
  }

  async function populateSlicerCols(table) {
    const info = await fetchColumns(table);
    const sel = document.getElementById("nr-sf-col");
    sel.innerHTML = (info.columns || []).map((c) => `<option value="${esc(c.name)}">${esc(colLabel(c))}</option>`).join("");
  }

  function renderSlicerList() {
    const list = document.getElementById("nr-slicer-list");
    const filters = (spec.settings && spec.settings.filters) || [];
    if (!filters.length) {
      list.innerHTML = `<p class="muted small" style="margin:0">No dropdown filters yet.</p>`;
      return;
    }
    list.innerHTML = "";
    filters.forEach((f, idx) => {
      const row = document.createElement("div");
      row.className = "nr-slicer-item";
      row.innerHTML = `<span><b>${esc(f.label || humanize(f.column))}</b> <small class="muted">${esc(f.column)}</small></span>`;
      const del = iconBtn("×", "Remove filter", () => {
        const next = filters.filter((_, i) => i !== idx);
        slicerValues.delete(`${f.table}::${f.column}`);
        saveLayout({ filters: next }).then(() => renderSlicerList());
      }, "danger");
      row.append(del);
      list.append(row);
    });
  }

  document.getElementById("nr-sf-table")?.addEventListener("change", (e) => populateSlicerCols(e.target.value));
  document.getElementById("nr-slicer-form")?.addEventListener("submit", async (e) => {
    e.preventDefault();
    const table = document.getElementById("nr-sf-table").value;
    const column = document.getElementById("nr-sf-col").value;
    const label = document.getElementById("nr-sf-label").value.trim() || humanize(column);
    if (!table || !column) return;
    const cur = (spec.settings && Array.isArray(spec.settings.filters)) ? spec.settings.filters.slice() : [];
    if (!cur.some((f) => f.table === table && f.column === column)) {
      cur.push({ table, column, label });
      await saveLayout({ filters: cur });
      document.getElementById("nr-sf-label").value = "";
      renderSlicerList();
      toast(`Added filter "${label}"`);
    }
  });

  // ── Toolbar & Global Listeners ────────────────────────────────────────────

  document.getElementById("nr-open-add")?.addEventListener("click", (e) => {
    e.preventDefault();
    openChartDrawer(null);
  });
  document.getElementById("nr-phone-add")?.addEventListener("click", () => openChartDrawer(null));
  document.getElementById("nr-empty-add")?.addEventListener("click", () => openChartDrawer(null));
  document.getElementById("nr-drawer-close")?.addEventListener("click", () => closeDrawers(true));
  document.getElementById("nr-cancel-btn")?.addEventListener("click", () => closeDrawers(true));
  document.getElementById("nr-open-slicers")?.addEventListener("click", openSlicerDrawer);
  document.getElementById("nr-slicer-close")?.addEventListener("click", () => closeDrawers(true));
  document.getElementById("nr-refresh-now")?.addEventListener("click", () => loadAllCharts(true));
  document.getElementById("edit-layout")?.addEventListener("click", () => {
    editMode = !editMode;
    renderCanvas(true);
  });
  document.getElementById("nr-edit-done")?.addEventListener("click", () => {
    editMode = false;
    renderCanvas(true);
  });

  // Esc closes drawer & reverts unsaved live preview immediately (0ms)
  document.addEventListener("keydown", (e) => {
    if (e.key === "Escape" && ((drawer && !drawer.hidden) || (slicerDrawer && !slicerDrawer.hidden))) {
      closeDrawers(true);
    }
  });

  // Auto-refresh (silent in-place update, pauses when tab hidden or while editing)
  function updateLivePill() {
    const pill = document.getElementById("nr-live-pill");
    const lbl = document.getElementById("nr-live-label");
    const sec = Number(spec.refresh_frequency || 0);
    if (!pill || !lbl) return;
    if (!sec) { pill.hidden = true; return; }
    pill.hidden = false;
    const freq = sec < 60 ? `${sec}s` : `${Math.round(sec / 60)}m`;
    const ago = lastRefreshAt ? Math.max(0, Math.round((Date.now() - lastRefreshAt) / 1000)) : 0;
    lbl.textContent = `Live (${freq})` + (ago >= 2 ? ` · ${ago}s ago` : "");
  }

  function startAutoRefresh() {
    if (refreshTimer) clearInterval(refreshTimer);
    if (liveTickTimer) clearInterval(liveTickTimer);
    const sec = Number(spec.refresh_frequency || 0);
    updateLivePill();
    if (sec > 0) {
      refreshTimer = setInterval(() => {
        if (!document.hidden && !editState) loadAllCharts(true);
      }, sec * 1000);
      liveTickTimer = setInterval(updateLivePill, 2000);
    }
  }

  if (window.ResizeObserver) {
    const ro = new ResizeObserver(() => {
      echartsById.forEach((inst) => { try { inst.resize(); } catch (_e) {} });
    });
    ro.observe(document.getElementById("nr-canvas"));
  }
  window.addEventListener("resize", () => {
    syncDrawerHeight();
    echartsById.forEach((inst) => { try { inst.resize(); } catch (_e) {} });
  });
  window.addEventListener("scroll", syncDrawerHeight, { passive: true });

  document.querySelectorAll(".bar-buttons details.menu").forEach((d) => {
    d.addEventListener("toggle", () => {
      if (!d.open) return;
      document.querySelectorAll(".bar-buttons details.menu[open]").forEach((other) => { if (other !== d) other.open = false; });
    });
  });

  // Boot!
  renderCanvas(false);
  startAutoRefresh();
  if (canWrite && shell.dataset.chartOf) {
    openChartDrawer(null);
  }
})();
