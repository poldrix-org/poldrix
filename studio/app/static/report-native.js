/* Native Poldrix Reports: Apache ECharts renderer, interactive slicers & cross-filtering,
   unified Slide-Over Chart Inspector (add + edit), smooth drag-and-drop & resize grid, and silent auto-refresh. */
(function () {
  "use strict";

  const shell = document.getElementById("nr-shell");
  if (!shell) return;

  const pid = shell.dataset.pid;
  const dashId = shell.dataset.dash;
  const canWrite = shell.dataset.canWrite === "1";
  const canDownload = shell.dataset.canDownload === "1";
  const embedded = shell.dataset.embedded === "1";
  const baseUrl = `/w/${pid}/report/${dashId}`;

  let spec = JSON.parse(document.getElementById("nr-spec").textContent || "{}");
  let editMode = canWrite && shell.dataset.edit === "1";
  const echartsById = new Map();     // chartId -> echarts instance
  const dataCache = new Map();       // chartId -> last query result
  const crossFilters = [];           // [{sourceId, column, value, table, grain}]
  const slicerValues = new Map();    // slicerKey -> selected value
  const colCache = new Map();        // table -> {columns, measures}
  let refreshTimer = null;
  let lastRefreshAt = null;
  let liveTickTimer = null;

  const DEFAULT_PALETTE = [
    "#0f7b6c", "#2563eb", "#d97706", "#dc2626", "#7c3aed",
    "#0891b2", "#059669", "#ea580c", "#db2777", "#4f46e5"
  ];

  // ── Helpers ───────────────────────────────────────────────────────────────

  function esc(s) {
    return String(s == null ? "" : s)
      .replace(/&/g, "&amp;").replace(/</g, "&lt;").replace(/>/g, "&gt;")
      .replace(/"/g, "&quot;").replace(/'/g, "&#39;");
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
    const p = spec.brand && Array.isArray(spec.brand.palette) && spec.brand.palette.length
      ? spec.brand.palette : DEFAULT_PALETTE;
    return p;
  }

  function applyBrand() {
    const b = spec.brand || {};
    if (b.base === "dark" || b.base === "light") {
      shell.dataset.brandBase = b.base;
    }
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
    const prefix = cur && cur.symbolPosition !== "suffix" ? (cur.symbol === "EUR" ? "€ " : cur.symbol === "USD" ? "$ " : cur.symbol + " ") : "";
    const suffix = cur && cur.symbolPosition === "suffix" ? (" " + cur.symbol) : "";
    let fn;
    try {
      if (!window.d3 || !d3.format) {
        fn = (v) => Number(v).toLocaleString();
      } else if (fmt === "SMART_NUMBER") {
        fn = (v) => Math.abs(v) >= 1000 ? d3.format(".3~s")(v).replace("G", "B") : d3.format(",.3~f")(v);
      } else if (fmt === "EUR") {
        return (v) => (v == null || isNaN(v)) ? "–" : "€ " + d3.format(",.2f")(Number(v));
      } else if (fmt === "USD") {
        return (v) => (v == null || isNaN(v)) ? "–" : "$ " + d3.format(",.2f")(Number(v));
      } else {
        fn = d3.format(fmt);
      }
    } catch (_e) {
      fn = (v) => Number(v).toLocaleString();
    }
    return (v) => {
      if (v == null || v === "") return "–";
      const n = Number(v);
      if (isNaN(n)) return String(v);
      return prefix + fn(n) + suffix;
    };
  }

  function fmtDateLabel(val, grain) {
    if (val == null) return "";
    const s = String(val);
    if (!grain) return s;
    const m = s.match(/^(\d{4})-(\d{2})-(\d{2})(?:[T ](\d{2}):(\d{2})(?::(\d{2}))?)?/);
    if (!m) return s;
    const months = ["Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"];
    const yr = m[1], mo = months[parseInt(m[2], 10) - 1] || m[2], dy = parseInt(m[3], 10);
    if (grain === "P1Y") return yr;
    if (grain === "P1M") return `${mo} ${yr}`;
    if (grain === "P1D" || grain === "P1W") return `${mo} ${dy}, ${yr}`;
    if (grain === "PT1H") return `${mo} ${dy} ${m[4] || "00"}:00`;
    if (grain === "PT1M") return `${m[4] || "00"}:${m[5] || "00"}`;
    if (grain === "PT1S") return `${m[4] || "00"}:${m[5] || "00"}:${m[6] || "00"}`;
    return s;
  }

  function activeFiltersFor(chartId) {
    const out = [];
    // Dashboard slicers
    for (const f of (spec.settings && spec.settings.filters) || []) {
      const key = `${f.table}::${f.column}`;
      const val = slicerValues.get(key);
      if (val !== undefined && val !== "") {
        out.push({ table: f.table, column: f.column, op: "=", value: val });
      }
    }
    // Click-to-cross-filters (apply to all OTHER charts)
    for (const cf of crossFilters) {
      if (String(cf.sourceId) !== String(chartId)) {
        out.push({ table: cf.table, column: cf.column, op: "=", value: cf.value, grain: cf.grain || "" });
      }
    }
    return out;
  }

  function toggleCrossFilter(sourceId, column, value, table, grain) {
    if (!column || value == null || value === "") return;
    if (spec.settings && spec.settings.cross_filters_enabled === false) return;
    const idx = crossFilters.findIndex((x) =>
      String(x.sourceId) === String(sourceId) && x.column === column && String(x.value) === String(value));
    if (idx >= 0) {
      crossFilters.splice(idx, 1);
    } else {
      // Replace any previous click on same source+column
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

    // Render configured slicers if not yet built or changed
    const sig = JSON.stringify(configured);
    if (slicersEl.dataset.sig !== sig) {
      slicersEl.dataset.sig = sig;
      slicersEl.innerHTML = "";
      for (const f of configured) {
        const key = `${f.table}::${f.column}`;
        const wrap = document.createElement("div");
        wrap.className = "nr-slicer";
        const lbl = document.createElement("label");
        lbl.textContent = f.label || f.column;
        const sel = document.createElement("select");
        sel.innerHTML = `<option value="">All</option>`;
        sel.addEventListener("change", () => {
          slicerValues.set(key, sel.value);
          renderFilterBar();
          loadAllCharts(true);
        });
        wrap.append(lbl, sel);
        slicersEl.append(wrap);
        // Load distinct values asynchronously
        fetch(`${baseUrl}/filter-values?table=${encodeURIComponent(f.table)}&column=${encodeURIComponent(f.column)}`)
          .then((r) => r.ok ? r.json() : { values: [] })
          .then((d) => {
            const cur = slicerValues.get(key) || "";
            sel.innerHTML = `<option value="">All</option>` +
              (d.values || []).map((v) => `<option value="${esc(v)}"${String(v) === String(cur) ? " selected" : ""}>${esc(v)}</option>`).join("");
          })
          .catch(() => {});
      }
    }

    // Render cross-filter chips
    chipsEl.innerHTML = "";
    for (let i = 0; i < crossFilters.length; i++) {
      const cf = crossFilters[i];
      const chip = document.createElement("span");
      chip.className = "nr-chip";
      chip.innerHTML = `<span>${esc(cf.column)}: <b>${esc(fmtDateLabel(cf.value, cf.grain))}</b></span>`;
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

  // ── Canvas Rendering ──────────────────────────────────────────────────────

  function unitHeightPx(hUnits, vizType) {
    if (String(vizType || "").startsWith("big_number")) {
      return Math.max(108, Math.round((hUnits || 22) * 5.2));
    }
    return Math.max(180, Math.round((hUnits || 50) * 6.4));
  }

  function renderCanvas() {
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

    // Dispose stale ECharts instances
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
    empty.hidden = totalCharts > 0;
    if (!totalCharts) {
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
        rowEl.append(card);
      });
      if (rowEl.children.length) canvas.append(rowEl);
    });

    renderFilterBar();
    loadAllCharts(false);
  }

  function buildCard(chart, slot, rIdx) {
    const cid = chart.id;
    const card = document.createElement("section");
    card.className = "nr-card";
    card.dataset.chartId = String(cid);
    card.dataset.width = String(slot.width);
    card.dataset.height = String(slot.height);
    card.dataset.row = String(rIdx);
    const pxH = unitHeightPx(slot.height, chart.viz_type);
    const isKpi = String(chart.viz_type || "").startsWith("big_number");
    card.style.gridColumn = `span ${slot.width}`;
    if (!isKpi) card.style.height = `${pxH}px`;
    card.style.minHeight = `${pxH}px`;

    const head = document.createElement("header");
    head.className = "nr-card-head";
    head.innerHTML = `<h3 class="nr-card-title" title="${esc(chart.name)}">${esc(chart.name)}</h3>`;

    const actions = document.createElement("div");
    actions.className = "nr-card-actions";

    if (canWrite) {
      // Quick width pills in edit layout mode
      const wpills = document.createElement("div");
      wpills.className = "nr-width-pills";
      [3, 4, 6, 8, 12].forEach((w) => {
        const b = document.createElement("button");
        b.type = "button";
        b.className = "nr-wpill" + (slot.width === w ? " active" : "");
        b.textContent = String(w);
        b.title = `Set width to ${w}/12 columns`;
        b.onclick = (e) => { e.stopPropagation(); setCardWidth(cid, w); };
        wpills.append(b);
      });
      actions.append(wpills);

      const editBtn = iconBtn("✎", "Edit chart", () => openChartDrawer(chart));
      const dupBtn = iconBtn("⧉", "Duplicate chart", () => duplicateChart(cid));
      actions.append(editBtn, dupBtn);
    }

    if (canDownload && chart.viz_type !== "markdown" && chart.viz_type !== "note") {
      const csvBtn = iconBtn("↓", "Download CSV", () => {
        const flt = activeFiltersFor(cid);
        const qs = flt.length ? `?filters=${encodeURIComponent(JSON.stringify(flt))}` : "";
        window.location.href = `${baseUrl}/charts/${cid}/csv${qs}`;
      });
      actions.append(csvBtn);
    }

    if (canWrite) {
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
      wireCardDrag(card, head, cid);
      const handle = document.createElement("div");
      handle.className = "nr-resize-handle";
      handle.title = "Drag to resize";
      wireCardResize(card, handle, cid);
      card.append(handle);
    }

    return card;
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

  async function loadAllCharts(silent) {
    const canvas = document.getElementById("nr-canvas");
    const ids = Object.keys(spec.charts || {});
    if (!ids.length) {
      canvas.dataset.nrReady = "true";
      return;
    }
    if (!silent) canvas.dataset.nrReady = "false";
    await Promise.all(ids.map((id) => loadChart(id, silent)));
    canvas.dataset.nrReady = "true";
    lastRefreshAt = Date.now();
    updateLivePill();
  }

  async function loadChart(cid, silent) {
    const chart = (spec.charts || {})[String(cid)];
    const body = document.getElementById(`nr-body-${cid}`);
    if (!chart || !body) return;

    if (chart.viz_type === "markdown" || chart.viz_type === "note") {
      renderMarkdown(body, (chart.params && chart.params.markdown) || "");
      return;
    }

    if (!silent && !dataCache.has(String(cid))) {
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

  // ── Visual Renderers (KPI, Table, Markdown, ECharts Bar/Line/Area/Pie/Heatmap/Scatter) ──

  function renderChartData(body, chart, data) {
    const viz = chart.viz_type || "table";
    const p = chart.params || {};
    const rows = data.rows || [];
    const cols = data.columns || [];

    if (viz.startsWith("big_number")) {
      const hasTrend = viz === "big_number" && cols.length >= 2 && rows.length > 0;
      const val = hasTrend ? rows[rows.length - 1][1] : (rows.length && rows[0].length ? rows[0][0] : null);
      const valCol = hasTrend ? cols[1] : cols[0];
      const mFmt = (data.measure_formats && valCol && data.measure_formats[valCol]) || p.y_axis_format;
      const fmt = makeFormatter(mFmt, p.currency_format);

      // Optional conditional formatting color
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

      // Optional compare_lag delta vs earlier period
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

    // ECharts canvas container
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

    // 1. Pie / Donut
    if (viz === "pie") {
      const seriesData = rows.map((r) => ({
        name: r[0] == null ? "(blank)" : String(r[0]),
        value: Number(r[1] || 0),
        _rawX: r[0],
      }));
      return {
        color: colors,
        tooltip: {
          ...baseTooltip,
          trigger: "item",
          formatter: (d) => `<b>${esc(d.name)}</b><br>${esc(firstMetric || "Value")}: <b>${esc(fmt(d.value))}</b> (${d.percent}%)`,
        },
        legend: {
          type: "scroll", bottom: 0, textStyle: { color: mutedCol, fontSize: 11.5 },
        },
        series: [{
          type: "pie",
          radius: ["42%", "72%"],
          center: ["50%", "45%"],
          itemStyle: { borderRadius: 4, borderColor: dark ? "#111827" : "#fff", borderWidth: 2 },
          label: { show: rows.length <= 8, color: textCol, fontSize: 11.5, formatter: "{b}: {d}%" },
          data: seriesData,
        }],
      };
    }

    // 2. Heatmap
    if (viz === "heatmap_v2") {
      const xs = [...new Set(rows.map((r) => String(r[0] == null ? "" : r[0])))];
      const ys = [...new Set(rows.map((r) => String(r[1] == null ? "" : r[1])))];
      const vals = rows.map((r) => Number(r[2] || 0));
      const vmin = Math.min(...vals), vmax = Math.max(...vals);
      const points = rows.map((r) => [xs.indexOf(String(r[0] == null ? "" : r[0])), ys.indexOf(String(r[1] == null ? "" : r[1])), Number(r[2] || 0)]);
      return {
        tooltip: {
          ...baseTooltip,
          position: "top",
          formatter: (d) => `${esc(xs[d.value[0]])} × ${esc(ys[d.value[1]])}<br><b>${esc(fmt(d.value[2]))}</b>`,
        },
        grid: { left: 56, right: 20, top: 14, bottom: 52, containLabel: true },
        xAxis: { type: "category", data: xs, axisLabel: { color: mutedCol, fontSize: 11 }, splitArea: { show: true } },
        yAxis: { type: "category", data: ys, axisLabel: { color: mutedCol, fontSize: 11 }, splitArea: { show: true } },
        visualMap: {
          min: vmin, max: vmax === vmin ? vmin + 1 : vmax, calculable: false, orient: "horizontal", left: "center", bottom: 0,
          textStyle: { color: mutedCol, fontSize: 11 },
          inRange: { color: dark ? ["#1e293b", "#0f7b6c", "#34d399"] : ["#ecfdf5", "#34d399", "#0f7b6c"] },
        },
        series: [{
          type: "heatmap", data: points,
          label: { show: rows.length <= 80, fontSize: 10.5, formatter: (d) => fmt(d.value[2]) },
        }],
      };
    }

    // 3. Bar, Line, Area, Scatter
    const grain = p.time_grain_sqla || "";
    const isHoriz = viz === "echarts_timeseries_bar" && p.orientation === "horizontal";
    const isStacked = p.stack === "Stack" || p.stack === true || p.stack === "percent" || p.stack_percent;
    const isPercent = p.stack === "percent" || !!p.stack_percent;
    const eType = viz === "echarts_timeseries_bar" ? "bar"
      : (viz === "echarts_timeseries_scatter" || viz === "scatter") ? "scatter" : "line";
    const isArea = viz === "echarts_area";
    const showVal = !!(p.show_values || p.show_value);

    // Pivot if we have 2 dimensions (x + series split) and 1 metric
    let categories = [];
    let rawCats = [];
    let seriesList = [];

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
      // Limit series if series_limit set
      const sLim = Number(p.series_limit || 0);
      const keptSeries = sLim > 0 ? seriesNames.slice(0, sLim) : seriesNames;
      rawCats = [...catMap.values()].map((x) => x.rawX);
      categories = rawCats.map((v) => fmtDateLabel(v, grain));

      const totals = isPercent ? rawCats.map((_, idx) => {
        const entry = [...catMap.values()][idx];
        return keptSeries.reduce((acc, sn) => acc + Math.abs(Number(entry.vals[sn] || 0)), 0) || 1;
      }) : null;

      seriesList = keptSeries.map((sn) => ({
        name: sn,
        type: eType,
        stack: isStacked ? "total" : undefined,
        areaStyle: isArea ? { opacity: 0.22 } : undefined,
        connectNulls: false,
        smooth: eType === "line" ? 0.15 : false,
        barMaxWidth: 42,
        symbolSize: eType === "scatter" ? 10 : 6,
        label: showVal ? { show: true, position: isHoriz ? "right" : "top", color: mutedCol, fontSize: 11, formatter: (d) => isPercent ? `${Math.round(d.value)}%` : fmt(d.value) } : undefined,
        data: [...catMap.values()].map((entry, idx) => {
          const v = entry.vals[sn];
          if (v == null) return { value: null, _rawX: entry.rawX };
          return { value: isPercent ? (v / totals[idx]) * 100 : v, _rawX: entry.rawX };
        }),
      }));
    } else {
      // Single dimension (or none) with 1..N metrics
      const dimCount = dims.length;
      rawCats = rows.map((r) => dimCount ? r[0] : "");
      categories = rawCats.map((v) => fmtDateLabel(v, grain));
      const mIndices = cols.map((c, idx) => ({ name: c, idx })).slice(dimCount);
      seriesList = mIndices.map((m) => ({
        name: m.name,
        type: eType,
        stack: isStacked ? "total" : undefined,
        areaStyle: isArea ? { opacity: 0.22 } : undefined,
        connectNulls: false,
        smooth: eType === "line" ? 0.15 : false,
        barMaxWidth: 42,
        symbolSize: eType === "scatter" ? 10 : 6,
        label: showVal ? { show: true, position: isHoriz ? "right" : "top", color: mutedCol, fontSize: 11, formatter: (d) => fmt(d.value) } : undefined,
        data: rows.map((r, i) => ({ value: r[m.idx] == null ? null : Number(r[m.idx]), _rawX: rawCats[i] })),
      }));
    }

    if (isHoriz) {
      categories = categories.slice().reverse();
      seriesList = seriesList.map((s) => ({ ...s, data: s.data.slice().reverse() }));
    }

    const catAxis = {
      type: "category",
      data: categories,
      axisLine: { lineStyle: { color: gridLine } },
      axisLabel: {
        color: mutedCol, fontSize: 11.5,
        rotate: (!isHoriz && categories.length > 8) ? 30 : 0,
        formatter: (v) => String(v).length > 22 ? String(v).slice(0, 20) + "…" : v,
      },
    };
    const bounds = Array.isArray(p.y_axis_bounds) ? p.y_axis_bounds : [null, null];
    const yMinRaw = (p.y_min !== undefined && p.y_min !== "" && p.y_min !== null) ? p.y_min : bounds[0];
    const yMaxRaw = (p.y_max !== undefined && p.y_max !== "" && p.y_max !== null) ? p.y_max : bounds[1];
    const truncY = !!(p.truncateYAxis || p.truncate_y_axis) || (eType === "line" && yMinRaw == null && !isStacked && !isArea);
    const valAxis = {
      type: "value",
      scale: truncY && yMinRaw == null && !isPercent,
      min: yMinRaw != null && yMinRaw !== "" ? Number(yMinRaw) : (isPercent ? 0 : undefined),
      max: yMaxRaw != null && yMaxRaw !== "" ? Number(yMaxRaw) : (isPercent ? 100 : undefined),
      splitLine: { lineStyle: { color: gridLine } },
      axisLabel: { color: mutedCol, fontSize: 11.5, formatter: (v) => isPercent ? `${v}%` : fmt(v) },
    };

    return {
      color: colors,
      tooltip: {
        ...baseTooltip,
        trigger: eType === "scatter" ? "item" : "axis",
        axisPointer: { type: eType === "bar" ? "shadow" : "line" },
        formatter: (params) => {
          const items = Array.isArray(params) ? params : [params];
          if (!items.length) return "";
          const head = `<b>${esc(items[0].axisValueLabel || items[0].name || "")}</b>`;
          const lines = items
            .filter((it) => it.value != null)
            .map((it) => `${it.marker} ${esc(it.seriesName)}: <b>${esc(isPercent ? Number(it.value).toFixed(1) + "%" : fmt(it.value))}</b>`);
          return [head, ...lines].join("<br>");
        },
      },
      legend: seriesList.length > 1
        ? { type: "scroll", bottom: 0, textStyle: { color: mutedCol, fontSize: 11.5 } }
        : { show: false },
      grid: {
        left: 12, right: 18, top: 14,
        bottom: seriesList.length > 1 ? 34 : 12,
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

    // Detect numeric columns & max values for opt-in cell bars
    const isNum = cols.map((_, i) => allRows.some((r) => typeof r[i] === "number"));
    const maxNum = cols.map((_, i) => isNum[i] ? Math.max(...allRows.map((r) => Math.abs(Number(r[i] || 0))), 1) : 1);
    const fmts = cols.map((c, i) => {
      const cc = colCfg[c] || {};
      const mFmt = cc.d3NumberFormat || (data.measure_formats && data.measure_formats[c]) || (i >= dims.length ? p.y_axis_format : null);
      if (mFmt || cc.currencyFormat) return makeFormatter(mFmt, cc.currencyFormat || p.currency_format);
      return isNum[i] ? (v) => (v == null ? "–" : Number(v).toLocaleString()) : (v) => (v == null ? "" : String(v));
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
          if (showBars && isNum[ci] && typeof v === "number") {
            const pct = Math.min(100, Math.round((Math.abs(v) / maxNum[ci]) * 100));
            return `<td class="num"><div class="nr-bar-cell"><span class="nr-bar-fill" style="width:${pct}%"></span><span class="nr-bar-txt">${txt}</span></div></td>`;
          }
          return `<td class="${isNum[ci] ? "num" : ""}">${txt}</td>`;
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
    body.innerHTML = `<div class="nr-md">${html || '<p class="muted">Empty note — click ✎ to write.</p>'}</div>`;
  }

  // ── Layout Drag, Drop & Resize (Auto-Save!) ───────────────────────────────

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
    return found || { chart_id: cid, width: 4, height: 50 };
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

  function wireCardResize(card, handle, cid) {
    handle.addEventListener("pointerdown", (e) => {
      if (!editMode) return;
      e.preventDefault();
      e.stopPropagation();
      const row = card.closest(".nr-row");
      const colW = (row ? row.clientWidth : 960) / 12;
      const startX = e.clientX, startY = e.clientY;
      const startCols = Number(card.dataset.width || 4);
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
      renderCanvas();
    } catch (_e) {
      toast("Could not save layout", "error");
    }
  }

  // ── Slide-Over Chart Inspector (Unified Add + Edit!) ──────────────────────

  const drawer = document.getElementById("nr-drawer");
  const slicerDrawer = document.getElementById("nr-slicer-drawer");
  const form = document.getElementById("nr-chart-form");
  let nameTouched = false;

  function vizShort(vizType) {
    if (vizType === "echarts_timeseries_bar") return "bar";
    if (vizType === "echarts_timeseries_line") return "line";
    if (vizType === "echarts_area") return "area";
    if (vizType === "echarts_timeseries_scatter") return "scatter";
    if (vizType === "note") return "markdown";
    return vizType || "bar";
  }

  function vizFull(short) {
    if (short === "bar") return "echarts_timeseries_bar";
    if (short === "line") return "echarts_timeseries_line";
    if (short === "area") return "echarts_area";
    if (short === "scatter") return "echarts_timeseries_scatter";
    return short;
  }

  async function fetchColumns(table) {
    if (!table) return { columns: [], measures: [] };
    if (colCache.has(table)) return colCache.get(table);
    const r = await fetch(`${baseUrl}/table-columns?table=${encodeURIComponent(table)}`);
    const d = r.ok ? await r.json() : { columns: [], measures: [] };
    colCache.set(table, d);
    return d;
  }

  async function populateColumns(table, selected = {}) {
    const info = await fetchColumns(table);
    const cols = info.columns || [];
    const measures = info.measures || [];

    const dimSel = document.getElementById("nr-f-dim");
    const dim2Sel = document.getElementById("nr-f-dim2");
    const measSel = document.getElementById("nr-f-measure");
    const rawColsSel = document.getElementById("nr-f-raw-cols");
    const rawSortSel = document.getElementById("nr-f-raw-sort");

    const colOpts = cols.map((c) => `<option value="${esc(c.name)}" data-num="${c.numeric ? 1 : 0}">${esc(c.name)} · ${esc(c.type)}</option>`).join("");
    const measOpts = measures.map((m) => `<option value="measure:${esc(m.name)}" data-num="1" data-measure="1">${esc(m.name)} · measure</option>`).join("");

    dimSel.innerHTML = colOpts;
    dim2Sel.innerHTML = `<option value="">(none)</option>` + colOpts;
    measSel.innerHTML = measOpts + `<option value="">(rows: COUNT only)</option>` + colOpts;
    rawColsSel.innerHTML = cols.map((c) => `<option value="${esc(c.name)}">${esc(c.name)}</option>`).join("");
    rawSortSel.innerHTML = `<option value="">(none)</option>` + cols.map((c) => `<option value="${esc(c.name)}">${esc(c.name)}</option>`).join("");

    if (selected.dim) dimSel.value = selected.dim;
    if (selected.dim2) dim2Sel.value = selected.dim2;
    if (selected.measure !== undefined) measSel.value = selected.measure;
    if (Array.isArray(selected.rawCols)) {
      const set = new Set(selected.rawCols);
      [...rawColsSel.options].forEach((o) => { o.selected = set.has(o.value); });
    }
    if (selected.rawSort) rawSortSel.value = selected.rawSort;
    syncMeasureRules();
    if (!nameTouched) suggestTitle();
  }

  function syncDrawerFields() {
    if (!form) return;
    const v = document.getElementById("nr-f-viz").value;
    const tmode = document.getElementById("nr-f-tmode").value;
    const isMd = v === "markdown";
    const isTable = v === "table";
    const isRaw = isTable && tmode === "raw";
    const isKpi = v === "big_number_total";

    document.querySelectorAll(".nr-viz-btn").forEach((b) => b.classList.toggle("active", b.dataset.viz === v));
    document.getElementById("nr-sec-markdown").hidden = !isMd;
    document.getElementById("nr-sec-data").hidden = isMd;
    document.getElementById("nr-wrap-table-mode").hidden = !isTable;
    document.getElementById("nr-wrap-raw-cols").hidden = !isRaw;
    document.getElementById("nr-wrap-agg-fields").hidden = isRaw;
    document.getElementById("nr-wrap-dim").hidden = isKpi;
    document.getElementById("nr-wrap-dim2").hidden = isKpi || v === "pie";
    document.getElementById("nr-wrap-grain").hidden = !(v === "line" || v === "area" || v === "bar");
    document.getElementById("nr-wrap-bar-style").hidden = v !== "bar";
    document.getElementById("nr-wrap-subheader").hidden = !isKpi;
    document.getElementById("nr-wrap-bounds").hidden = !(v === "bar" || v === "line" || v === "area" || v === "scatter");
    document.getElementById("nr-wrap-values").hidden = !(v === "bar" || v === "line" || v === "area");
    document.getElementById("nr-wrap-bars").hidden = !isTable;

    const d2Lbl = document.getElementById("nr-dim2-label");
    d2Lbl.textContent = v === "heatmap_v2" ? "Y axis (required)"
      : v === "table" ? "Then by (optional)"
      : v === "bar" ? "Split bars by (optional)"
      : v === "line" || v === "area" ? "One line per (optional)"
      : "Series (optional)";
    if (!nameTouched) suggestTitle();
  }

  function syncMeasureRules() {
    const agg = document.getElementById("nr-f-agg");
    const meas = document.getElementById("nr-f-measure");
    if (!agg || !meas) return;
    const opt = meas.selectedOptions[0];
    const isSaved = opt && opt.dataset.measure === "1";
    agg.disabled = !!isSaved;
    const numOnly = agg.value === "SUM" || agg.value === "AVG";
    for (const o of meas.options) {
      if (o.value) o.disabled = numOnly && o.dataset.num !== "1";
    }
    if (meas.selectedOptions[0] && meas.selectedOptions[0].disabled) meas.value = "";
  }

  function syncFormatPreview() {
    const sel = document.getElementById("nr-f-fmt");
    const customWrap = document.getElementById("nr-wrap-fmt-custom");
    const customInput = document.getElementById("nr-f-fmt-custom");
    const out = document.getElementById("nr-fmt-preview");
    if (!sel || !out) return;
    const custom = sel.value === "custom";
    customWrap.hidden = !custom;
    const specStr = custom ? customInput.value.trim() : sel.value;
    if (!specStr) { out.textContent = "Type a d3-format, e.g. ,.0f or $,.0f"; return; }
    const samples = specStr.includes("%") ? [0.1234, 0.5, 1.25] : [1234567.89, 1234.5, 0.42];
    const cur = (specStr === "EUR" || specStr === "USD") ? { symbol: specStr, symbolPosition: "prefix" } : null;
    const f = makeFormatter(cur ? ",.2f" : specStr, cur);
    out.textContent = "Shows " + samples.map((x) => `${x} → ${f(x)}`).join(" · ");
  }

  function suggestTitle() {
    const v = document.getElementById("nr-f-viz").value;
    const nameEl = document.getElementById("nr-f-name");
    if (!nameEl) return;
    if (v === "markdown") { nameEl.value = "Notes"; return; }
    const tmode = document.getElementById("nr-f-tmode").value;
    const tbl = (document.getElementById("nr-f-table").value || "").split(".").pop().replace(/_/g, " ");
    if (v === "table" && tmode === "raw") {
      nameEl.value = tbl ? tbl[0].toUpperCase() + tbl.slice(1) : "Table";
      return;
    }
    const clean = (s) => (s || "").replace(/^measure:/, "").replace(/_/g, " ").trim();
    const agg = document.getElementById("nr-f-agg").value;
    const m = clean(document.getElementById("nr-f-measure").value);
    const d1 = clean(document.getElementById("nr-f-dim").value);
    const d2 = clean(document.getElementById("nr-f-dim2").value);
    const words = { SUM: "Total", AVG: "Average", MAX: "Highest", MIN: "Lowest", COUNT: "Count of", COUNT_DISTINCT: "Distinct" };
    let metric = m ? `${words[agg] || agg} ${m}` : (agg === "COUNT" ? (v === "big_number_total" ? `${tbl} rows` : "Count") : "");
    let title = metric;
    if (metric && v !== "big_number_total" && d1) {
      const dimTxt = d2 && d2 !== d1 && v !== "pie" ? `${d1} and ${d2}` : d1;
      title = `${metric} ${v === "line" || v === "area" ? "over" : "by"} ${dimTxt}`;
    }
    nameEl.value = title ? title[0].toUpperCase() + title.slice(1) : "";
  }

  async function openChartDrawer(existingChart) {
    if (!drawer) return;
    if (slicerDrawer) slicerDrawer.hidden = true;
    drawer.hidden = false;
    document.getElementById("nr-form-error").hidden = true;

    const isEdit = !!existingChart;
    document.getElementById("nr-drawer-title").textContent = isEdit ? "Edit chart" : "Add chart";
    document.getElementById("nr-save-btn").textContent = isEdit ? "Save changes" : "Add to report";
    document.getElementById("nr-f-id").value = isEdit ? String(existingChart.id) : "";

    if (isEdit) {
      nameTouched = true;
      document.getElementById("nr-name-hint").hidden = true;
      const p = existingChart.params || {};
      const short = vizShort(existingChart.viz_type);
      document.getElementById("nr-f-viz").value = short;
      document.getElementById("nr-f-name").value = existingChart.name || "";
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

      const tmode = (short === "table" && p.query_mode === "raw") ? "raw" : "aggregate";
      document.getElementById("nr-f-tmode").value = tmode;
      document.querySelectorAll(".nr-seg-btn").forEach((b) => b.classList.toggle("active", b.dataset.tmode === tmode));

      // Extract dim, dim2, agg, measure
      const rawMetric = p.metric || (p.metrics && p.metrics[0]) || "";
      let agg = "SUM", measure = "";
      if (typeof rawMetric === "string" && rawMetric && rawMetric.toLowerCase() !== "count") {
        measure = `measure:${rawMetric}`;
      } else if (rawMetric && typeof rawMetric === "object") {
        if (rawMetric.expressionType === "SQL" && /count\(\*\)/i.test(rawMetric.sqlExpression || "")) {
          agg = "COUNT"; measure = "";
        } else if (rawMetric.column) {
          agg = rawMetric.aggregate || "SUM";
          measure = rawMetric.column.column_name || "";
        }
      }
      document.getElementById("nr-f-agg").value = agg;

      const dim = p.all_columns_x || p.x_axis || (p.groupby && p.groupby[0]) || "";
      const dim2 = p.all_columns_y || (p.x_axis ? (p.groupby && p.groupby[0]) : (p.groupby && p.groupby[1])) || "";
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
      document.getElementById("nr-f-orient").value = p.orientation || "vertical";
      document.getElementById("nr-f-stack").value = p.stack_percent ? "percent" : (p.stack || "");
      document.getElementById("nr-f-subheader").value = p.subheader || "";
      document.getElementById("nr-f-ymin").value = p.y_min != null ? String(p.y_min) : "";
      document.getElementById("nr-f-ymax").value = p.y_max != null ? String(p.y_max) : "";
      document.getElementById("nr-f-values").checked = !!p.show_values;
      document.getElementById("nr-f-cellbars").checked = !!p.show_cell_bars;

      // Where filter
      const sqlFlt = (p.adhoc_filters || []).find((f) => f && f.expressionType === "SQL" && f.sqlExpression);
      document.getElementById("nr-f-where").value = sqlFlt ? sqlFlt.sqlExpression : "";

      // Number format
      const cur = p.currency_format && p.currency_format.symbol;
      const rawFmt = p.number_format || p.y_axis_format || "";
      const fmtSel = document.getElementById("nr-f-fmt");
      if (cur === "EUR" || cur === "USD") {
        fmtSel.value = cur;
      } else if (rawFmt && [...fmtSel.options].some((o) => o.value === rawFmt)) {
        fmtSel.value = rawFmt;
      } else if (rawFmt) {
        fmtSel.value = "custom";
        document.getElementById("nr-f-fmt-custom").value = rawFmt;
      } else {
        fmtSel.value = "SMART_NUMBER";
      }

      // Slot size
      let curSlot = null;
      for (const row of spec.rows || []) {
        const hit = row.find((s) => s.chart_id === existingChart.id);
        if (hit) curSlot = hit;
      }
      document.getElementById("nr-f-width").value = String(curSlot ? curSlot.width : 4);
      document.getElementById("nr-f-height").value = String(curSlot ? curSlot.height : 50);

      syncDrawerFields();
      syncFormatPreview();
      if (existingChart.table_ref) {
        await populateColumns(existingChart.table_ref, {
          dim, dim2, measure, rawCols: p.all_columns || [], rawSort,
        });
      }
    } else {
      nameTouched = false;
      document.getElementById("nr-name-hint").hidden = false;
      document.getElementById("nr-f-viz").value = "bar";
      document.getElementById("nr-f-name").value = "";
      document.getElementById("nr-f-markdown").value = "";
      document.getElementById("nr-f-tmode").value = "aggregate";
      document.querySelectorAll(".nr-seg-btn").forEach((b) => b.classList.toggle("active", b.dataset.tmode === "aggregate"));
      document.getElementById("nr-f-agg").value = "SUM";
      document.getElementById("nr-f-limit").value = "15";
      document.getElementById("nr-f-grain").value = "P1M";
      document.getElementById("nr-f-fmt").value = "SMART_NUMBER";
      document.getElementById("nr-f-fmt-custom").value = "";
      document.getElementById("nr-f-orient").value = "vertical";
      document.getElementById("nr-f-stack").value = "";
      document.getElementById("nr-f-subheader").value = "";
      document.getElementById("nr-f-ymin").value = "";
      document.getElementById("nr-f-ymax").value = "";
      document.getElementById("nr-f-values").checked = false;
      document.getElementById("nr-f-cellbars").checked = false;
      document.getElementById("nr-f-where").value = "";
      document.getElementById("nr-f-width").value = "4";
      document.getElementById("nr-f-height").value = "50";
      const tblSel = document.getElementById("nr-f-table");
      if (shell.dataset.chartOf && [...tblSel.options].some((o) => o.value === shell.dataset.chartOf)) {
        tblSel.value = shell.dataset.chartOf;
      }
      syncDrawerFields();
      syncFormatPreview();
      if (tblSel.value) await populateColumns(tblSel.value);
    }

    // Resize ECharts because workspace width changed
    requestAnimationFrame(() => echartsById.forEach((inst) => inst.resize()));
  }

  function closeDrawers() {
    if (drawer) drawer.hidden = true;
    if (slicerDrawer) slicerDrawer.hidden = true;
    requestAnimationFrame(() => echartsById.forEach((inst) => inst.resize()));
  }

  function buildPayloadFromForm() {
    const short = document.getElementById("nr-f-viz").value;
    const vizType = vizFull(short);
    const name = document.getElementById("nr-f-name").value.trim() || "Chart";
    const width = Number(document.getElementById("nr-f-width").value || 4);
    const height = Number(document.getElementById("nr-f-height").value || 50);

    if (short === "markdown") {
      return { name, viz_type: "markdown", table_ref: "", params: { markdown: document.getElementById("nr-f-markdown").value }, width, height };
    }

    const tableRef = document.getElementById("nr-f-table").value;
    const tmode = document.getElementById("nr-f-tmode").value;
    const limit = Math.max(1, Math.min(10000, Number(document.getElementById("nr-f-limit").value || 15)));
    const whereExpr = document.getElementById("nr-f-where").value.trim();
    const adhoc = whereExpr ? [{ expressionType: "SQL", sqlExpression: whereExpr, clause: "WHERE" }] : [];

    // Format
    const fmtChoice = document.getElementById("nr-f-fmt").value;
    const fmtCustom = document.getElementById("nr-f-fmt-custom").value.trim();
    let d3Fmt = fmtChoice, curFmt = null;
    if (fmtChoice === "EUR" || fmtChoice === "USD") {
      d3Fmt = ",.2f";
      curFmt = { symbol: fmtChoice, symbolPosition: "prefix" };
    } else if (fmtChoice === "custom") {
      d3Fmt = fmtCustom || "SMART_NUMBER";
    }

    if (short === "table" && tmode === "raw") {
      const rawCols = [...document.getElementById("nr-f-raw-cols").selectedOptions].map((o) => o.value);
      const rawSort = document.getElementById("nr-f-raw-sort").value;
      const rawAsc = document.getElementById("nr-f-raw-dir").value === "asc";
      const params = {
        query_mode: "raw",
        all_columns: rawCols,
        row_limit: limit,
        show_cell_bars: document.getElementById("nr-f-cellbars").checked,
        ...(rawSort ? { order_by_cols: [JSON.stringify([rawSort, rawAsc])] } : {}),
        ...(adhoc.length ? { adhoc_filters: adhoc } : {}),
      };
      return { name, viz_type: "table", table_ref: tableRef, params, width, height };
    }

    const dim = document.getElementById("nr-f-dim").value;
    const dim2 = document.getElementById("nr-f-dim2").value;
    const agg = document.getElementById("nr-f-agg").value;
    const measVal = document.getElementById("nr-f-measure").value;
    const grain = document.getElementById("nr-f-grain").value;

    let metric, mLabel;
    if (measVal.startsWith("measure:")) {
      metric = measVal.slice(8);
      mLabel = metric;
    } else if (agg === "COUNT" && !measVal) {
      mLabel = name;
      metric = { expressionType: "SQL", sqlExpression: "COUNT(*)", label: mLabel };
    } else {
      mLabel = name;
      metric = { expressionType: "SIMPLE", column: { column_name: measVal }, aggregate: agg, label: mLabel };
    }

    const params = { row_limit: limit };
    if (adhoc.length) params.adhoc_filters = adhoc;

    if (short === "big_number_total") {
      params.metric = metric;
      const sub = document.getElementById("nr-f-subheader").value.trim();
      if (sub) params.subheader = sub;
    } else if (short === "pie") {
      params.groupby = [dim];
      params.metric = metric;
    } else if (short === "heatmap_v2") {
      params.all_columns_x = dim;
      params.all_columns_y = dim2;
      params.metric = metric;
    } else if (short === "table") {
      params.query_mode = "aggregate";
      params.groupby = dim2 && dim2 !== dim ? [dim, dim2] : [dim];
      params.metrics = [metric];
      params.order_desc = true;
      params.show_cell_bars = document.getElementById("nr-f-cellbars").checked;
    } else {
      params.x_axis = dim;
      params.metrics = [metric];
      if (dim2 && dim2 !== dim) params.groupby = [dim2];
      if (grain && (short === "line" || short === "area" || short === "bar")) {
        params.time_grain_sqla = grain;
        if (limit < 10000) params.row_limit = 10000;
      }
      if (short === "bar") {
        params.order_desc = true;
        if (!dim2 && !grain) { params.x_axis_sort = mLabel; params.x_axis_sort_asc = false; }
        params.orientation = document.getElementById("nr-f-orient").value;
        const st = document.getElementById("nr-f-stack").value;
        if (st === "Stack") params.stack = "Stack";
        else if (st === "percent") { params.stack = "Stack"; params.stack_percent = true; }
      }
      if (document.getElementById("nr-f-values").checked) params.show_values = true;
      const ymin = document.getElementById("nr-f-ymin").value.trim();
      const ymax = document.getElementById("nr-f-ymax").value.trim();
      if (ymin !== "") params.y_min = Number(ymin);
      if (ymax !== "") params.y_max = Number(ymax);
    }

    if (d3Fmt && d3Fmt !== "SMART_NUMBER" || curFmt) {
      if (short === "table") {
        params.column_config = { [mLabel]: { d3NumberFormat: d3Fmt, ...(curFmt ? { currencyFormat: curFmt } : {}) } };
      } else if (short === "pie") {
        params.number_format = d3Fmt;
        if (curFmt) params.currency_format = curFmt;
      } else {
        params.y_axis_format = d3Fmt;
        if (curFmt) params.currency_format = curFmt;
      }
    }

    return { name, viz_type: vizType, table_ref: tableRef, params, width, height };
  }

  if (form) {
    document.querySelectorAll(".nr-viz-btn").forEach((b) => {
      b.addEventListener("click", () => {
        document.getElementById("nr-f-viz").value = b.dataset.viz;
        if (b.dataset.viz === "big_number_total") {
          document.getElementById("nr-f-height").value = "22";
        } else if (document.getElementById("nr-f-height").value === "22") {
          document.getElementById("nr-f-height").value = "50";
        }
        syncDrawerFields();
      });
    });
    document.querySelectorAll(".nr-seg-btn").forEach((b) => {
      b.addEventListener("click", () => {
        document.getElementById("nr-f-tmode").value = b.dataset.tmode;
        document.querySelectorAll(".nr-seg-btn").forEach((x) => x.classList.toggle("active", x === b));
        syncDrawerFields();
      });
    });
    document.getElementById("nr-f-table").addEventListener("change", (e) => populateColumns(e.target.value));
    document.getElementById("nr-f-agg").addEventListener("change", () => { syncMeasureRules(); if (!nameTouched) suggestTitle(); });
    document.getElementById("nr-f-measure").addEventListener("change", () => { syncMeasureRules(); if (!nameTouched) suggestTitle(); });
    document.getElementById("nr-f-dim").addEventListener("change", () => { if (!nameTouched) suggestTitle(); });
    document.getElementById("nr-f-dim2").addEventListener("change", () => { if (!nameTouched) suggestTitle(); });
    document.getElementById("nr-f-fmt").addEventListener("change", syncFormatPreview);
    document.getElementById("nr-f-fmt-custom").addEventListener("input", syncFormatPreview);
    document.getElementById("nr-f-name").addEventListener("input", (e) => {
      nameTouched = e.target.value.trim() !== "";
      document.getElementById("nr-name-hint").hidden = nameTouched;
      if (!nameTouched) suggestTitle();
    });

    form.addEventListener("submit", async (e) => {
      e.preventDefault();
      const errBox = document.getElementById("nr-form-error");
      const saveBtn = document.getElementById("nr-save-btn");
      errBox.hidden = true;
      const editId = document.getElementById("nr-f-id").value;
      const payload = buildPayloadFromForm();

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
        spec = d.spec;
        dataCache.delete(String(d.chart.id));
        closeDrawers();
        renderCanvas();
        toast(editId ? `Updated "${d.chart.name}"` : `Added "${d.chart.name}"`);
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
    renderCanvas();
    toast(`Duplicated "${d.chart.name}"`);
  }

  async function deleteChart(cid, name) {
    const ok = window.poldrixConfirm
      ? await window.poldrixConfirm(`Remove "${name}" from this report?`, "Remove chart", "Keep it")
      : window.confirm(`Remove "${name}" from this report?`);
    if (!ok) return;
    const r = await fetch(`${baseUrl}/charts/${cid}`, { method: "DELETE" });
    const d = await r.json();
    if (!r.ok) { toast(d.error || "Could not delete chart", "error"); return; }
    spec = d.spec;
    dataCache.delete(String(cid));
    renderCanvas();
    toast(`Removed "${name}"`);
  }

  // ── Slicer Drawer ─────────────────────────────────────────────────────────

  async function openSlicerDrawer() {
    if (!slicerDrawer) return;
    if (drawer) drawer.hidden = true;
    slicerDrawer.hidden = false;
    renderSlicerList();
    const tbl = document.getElementById("nr-sf-table").value;
    if (tbl) await populateSlicerCols(tbl);
    requestAnimationFrame(() => echartsById.forEach((inst) => inst.resize()));
  }

  async function populateSlicerCols(table) {
    const info = await fetchColumns(table);
    const sel = document.getElementById("nr-sf-col");
    sel.innerHTML = (info.columns || []).map((c) => `<option value="${esc(c.name)}">${esc(c.name)} · ${esc(c.type)}</option>`).join("");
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
      row.innerHTML = `<span><b>${esc(f.label || f.column)}</b> <small class="muted">${esc(f.column)}</small></span>`;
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
    const label = document.getElementById("nr-sf-label").value.trim() || column;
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
  document.getElementById("nr-drawer-close")?.addEventListener("click", closeDrawers);
  document.getElementById("nr-cancel-btn")?.addEventListener("click", closeDrawers);
  document.getElementById("nr-open-slicers")?.addEventListener("click", openSlicerDrawer);
  document.getElementById("nr-slicer-close")?.addEventListener("click", closeDrawers);
  document.getElementById("nr-refresh-now")?.addEventListener("click", () => loadAllCharts(true));
  document.getElementById("edit-layout")?.addEventListener("click", () => {
    editMode = !editMode;
    renderCanvas();
  });
  document.getElementById("nr-edit-done")?.addEventListener("click", () => {
    editMode = false;
    renderCanvas();
  });

  // Auto-refresh (silent in-place update, pauses when tab hidden)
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
        if (!document.hidden) loadAllCharts(true);
      }, sec * 1000);
      liveTickTimer = setInterval(updateLivePill, 2000);
    }
  }

  // Keep ECharts razor-sharp on resize
  if (window.ResizeObserver) {
    const ro = new ResizeObserver(() => {
      echartsById.forEach((inst) => { try { inst.resize(); } catch (_e) {} });
    });
    ro.observe(document.getElementById("nr-canvas"));
  }
  window.addEventListener("resize", () => echartsById.forEach((inst) => { try { inst.resize(); } catch (_e) {} }));

  // Toolbar popovers mutually exclusive
  document.querySelectorAll(".bar-buttons details.menu").forEach((d) => {
    d.addEventListener("toggle", () => {
      if (!d.open) return;
      document.querySelectorAll(".bar-buttons details.menu[open]").forEach((other) => { if (other !== d) other.open = false; });
    });
  });

  // Boot!
  renderCanvas();
  startAutoRefresh();
  if (canWrite && shell.dataset.chartOf) {
    openChartDrawer(null);
  }
})();
