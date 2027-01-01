/* Native Poldrix Reports: zero-iframe Apache ECharts BI engine, 3-tab Pro Chart Inspector
   (0ms live preview + debounced SQL preview + lossless patching), Combo & Dual Y-axis,
   Reference Lines, Table Column Overrides / Totals / Conditional Formatting, Multi-Page Tabs,
   Multi-Select & Date-Range Slicers with URL sync, Focus Mode, Show-as-Table, and PNG/CSV export. */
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
  const tableViewIds = new Set();    // chartIds currently toggled to inline "Show as table"
  const drillState = new Map();      // chartId -> [{col, val, label, grain, nextGrain, from, to}]
  const chartAbort = new Map();      // B6: chartId -> AbortController (cancel superseded fetches)
  const chartGen = new Map();        // B6: chartId -> monotonic request counter
  const crossFilters = [];           // [{sourceId, column, value, table, grain}]
  const TIME_DRILL_CHAIN = ["P1Y", "P3M", "P1M", "P1D"];
  const slicerState = new Map();     // slicerKey -> {type, values?: string[], preset?: string, from?: string, to?: string}
  const colCache = new Map();        // table -> {columns, measures}
  const filterValCache = new Map();  // table::col -> {values[], truncated: bool}
  let activePageId = null;
  let refreshTimer = null;
  let refreshInFlight = false;       // M8: prevent overlapping auto-refresh rounds
  let lastRefreshAt = null;
  let liveTickTimer = null;
  let saveQueue = Promise.resolve(); // M6: serialize report saves so quick moves / renames chain cleanly
  let saveQueueDepth = 0;
  let saveQueueAborted = false;
  const ALL_PAGES_MODE = new URLSearchParams(window.location.search).get("all_pages") === "1";

  function handleSaveConflict(d) {
    toast((d && d.error) || "Someone else updated this report — reloaded the latest version.", "error");
    if (d && d.spec) {
      spec = d.spec;
      dataCache.clear();
      renderPageBar();
      renderFilterBar();
      renderCanvas(false);
      loadAllCharts();
    } else {
      window.location.reload();
    }
  }

  function enqueueSave(fn) {
    if (saveQueueDepth === 0) saveQueueAborted = false;
    saveQueueDepth += 1;
    const task = async () => {
      try {
        if (saveQueueAborted) return false;
        const ok = await fn();
        if (ok === false) saveQueueAborted = true;
        return ok;
      } finally {
        saveQueueDepth = Math.max(0, saveQueueDepth - 1);
        if (saveQueueDepth === 0) saveQueueAborted = false;
      }
    };
    saveQueue = saveQueue.then(task, task);
    return saveQueue;
  }

  // ten hues whose neighbours stay apart for color-blind readers too, each with a lighter step for dark pages
  const DEFAULT_PALETTE = [
    "#00779c", "#d99a1c", "#c43a4b", "#4b57c9", "#a05a12",
    "#12988a", "#7350c4", "#6a8f1d", "#b8387f", "#2f7fd0"
  ];
  const DEFAULT_PALETTE_DARK = [
    "#1fa0bd", "#c98f1f", "#dc5b68", "#7484ea", "#b5783a",
    "#2aa493", "#9b7be0", "#86a93a", "#d55c9a", "#4f93dc"
  ];
  const BI_PRESET_COLORS = [...DEFAULT_PALETTE.slice(0, 7), "#475569"];
  const AGG_LABELS = [
    ["SUM", "Sum"], ["AVG", "Avg"], ["COUNT", "Count"],
    ["COUNT_DISTINCT", "Distinct"], ["MAX", "Max"], ["MIN", "Min"],
  ];
  const FILTER_OPS = [
    ["==", "is"], ["!=", "is not"], ["IN", "is one of"],
    [">", ">"], [">=", "≥"], ["<", "<"], ["<=", "≤"],
    ["ILIKE", "contains"], ["IS NULL", "is empty"], ["IS NOT NULL", "not empty"],
  ];
  const COND_OPS = [[">", ">"], [">=", "≥"], ["<", "<"], ["<=", "≤"], ["==", "="]];
  const DATE_PRESETS = [
    ["all", "All time"], ["last_7d", "Last 7d"], ["last_30d", "Last 30d"],
    ["last_90d", "Last 90d"], ["mtd", "MTD"], ["qtd", "QTD"], ["ytd", "YTD"], ["last_12m", "Last 12m"],
  ];

  // ── Helpers ───────────────────────────────────────────────────────────────

  /** A color for a style attribute: esc() leaves ";" and url() in, so what isn't a color is left out. */
  function cssColor(c) {
    return c && CSS.supports("color", String(c)) ? esc(c) : "inherit";
  }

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

  function palette(dark = isDark()) {
    return (spec.brand && Array.isArray(spec.brand.palette) && spec.brand.palette.length)
      ? spec.brand.palette : dark ? DEFAULT_PALETTE_DARK : DEFAULT_PALETTE;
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
    const isEuroLiteral = fmt.startsWith("€");
    const hasPrefixSymbol = fmt.startsWith("$") || isEuroLiteral;
    const prefix = isEuroLiteral
      ? "€"
      : ((!hasPrefixSymbol && cur && cur.symbolPosition !== "suffix")
        ? (cur.symbol === "EUR" ? "€ " : cur.symbol === "USD" ? "$ " : cur.symbol + " ") : "");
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
        const rawFn = d3.format(isEuroLiteral ? fmt.slice(1) : fmt);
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
    const yr = m[1], moIdx = parseInt(m[2], 10) - 1, mo = months[moIdx] || m[2], dy = parseInt(m[3], 10);
    if (grain === "P1Y") return yr;
    if (grain === "P3M") return `Q${Math.floor(moIdx / 3) + 1} ${yr}`;
    if (grain === "P1M") return `${mo} ${yr}`;
    if (grain === "P1D" || grain === "P1W") return `${mo} ${dy}, ${yr}`;
    if (grain === "PT1H") return `${mo} ${dy} ${m[4] || "00"}:00`;
    if (grain === "PT1M") return `${m[4] || "00"}:${m[5] || "00"}`;
    if (grain === "PT1S") return `${m[4] || "00"}:${m[5] || "00"}:${m[6] || "00"}`;
    if (!grain) return m[4] ? `${mo} ${dy}, ${yr} ${m[4]}:${m[5]}` : `${mo} ${dy}, ${yr}`;
    return s;
  }

  function isoDate(d) {
    return d.toISOString().slice(0, 10);
  }

  function resolveDatePreset(preset) {
    const now = new Date();
    const today = new Date(Date.UTC(now.getFullYear(), now.getMonth(), now.getDate()));
    if (!preset || preset === "all") return { from: "", to: "" };
    const to = isoDate(today);
    if (preset === "last_7d") { const f = new Date(today); f.setUTCDate(f.getUTCDate() - 6); return { from: isoDate(f), to }; }
    if (preset === "last_30d") { const f = new Date(today); f.setUTCDate(f.getUTCDate() - 29); return { from: isoDate(f), to }; }
    if (preset === "last_90d") { const f = new Date(today); f.setUTCDate(f.getUTCDate() - 89); return { from: isoDate(f), to }; }
    if (preset === "mtd") return { from: isoDate(new Date(Date.UTC(today.getUTCFullYear(), today.getUTCMonth(), 1))), to };
    if (preset === "qtd") {
      const qm = Math.floor(today.getUTCMonth() / 3) * 3;
      return { from: isoDate(new Date(Date.UTC(today.getUTCFullYear(), qm, 1))), to };
    }
    if (preset === "ytd" || preset === "this_year") return { from: `${today.getUTCFullYear()}-01-01`, to };
    if (preset === "last_12m") { const f = new Date(today); f.setUTCDate(f.getUTCDate() - 364); return { from: isoDate(f), to }; }
    return { from: "", to: "" };
  }

  // ── Shared Floating Popover ───────────────────────────────────────────────

  const popover = document.getElementById("nr-popover");
  let popoverAnchor = null;

  function closePopover() {
    if (!popover || popover.hidden) return;
    popover.hidden = true;
    popover.innerHTML = "";
    popoverAnchor = null;
  }

  function openPopover(anchorEl, buildFn) {
    if (!popover) return;
    if (popoverAnchor === anchorEl && !popover.hidden) {
      closePopover();
      return;
    }
    popoverAnchor = anchorEl;
    popover.innerHTML = "";
    buildFn(popover);
    popover.hidden = false;

    if (window.innerWidth > 699 && anchorEl) {
      const r = anchorEl.getBoundingClientRect();
      const pw = popover.offsetWidth || 220;
      const ph = popover.offsetHeight || 180;
      let left = r.left;
      if (left + pw > window.innerWidth - 10) left = Math.max(10, r.right - pw);
      let top = r.bottom + 5;
      if (top + ph > window.innerHeight - 10) top = Math.max(10, r.top - ph - 5);
      popover.style.left = `${Math.round(left)}px`;
      popover.style.top = `${Math.round(top)}px`;
    }
  }

  document.addEventListener("pointerdown", (e) => {
    if (!popover || popover.hidden) return;
    if (popover.contains(e.target) || (popoverAnchor && popoverAnchor.contains(e.target))) return;
    closePopover();
  });

  function openColorPicker(anchorEl, curColor, onPick) {
    openPopover(anchorEl, (pop) => {
      const swatches = [...new Set([...palette(), ...BI_PRESET_COLORS])].slice(0, 14);
      const grid = document.createElement("div");
      grid.className = "nr-pop-swatches";
      swatches.forEach((hex) => {
        const b = document.createElement("button");
        b.type = "button";
        b.className = "nr-swatch-opt";
        b.style.background = hex;
        b.title = hex;
        b.onclick = () => { onPick(hex); closePopover(); };
        grid.append(b);
      });
      const foot = document.createElement("div");
      foot.className = "nr-pop-custom-col";
      const inp = document.createElement("input");
      inp.type = "color";
      inp.value = (curColor && /^#[0-9a-f]{6}$/i.test(curColor)) ? curColor : DEFAULT_PALETTE[0];
      inp.oninput = () => onPick(inp.value);
      const rst = document.createElement("button");
      rst.type = "button";
      rst.className = "nr-link-btn";
      rst.textContent = "Reset";
      rst.onclick = () => { onPick(""); closePopover(); };
      foot.append(inp, rst);
      pop.append(grid, foot);
    });
  }

  // ── Filter State, URL Sync & Cross-Filters ────────────────────────────────

  function hydrateFiltersFromUrl() {
    try {
      const raw = new URLSearchParams(window.location.search).get("nr_f");
      if (!raw) return;
      const obj = JSON.parse(raw);
      if (obj && typeof obj === "object") {
        for (const [k, v] of Object.entries(obj)) {
          if (v && typeof v === "object") slicerState.set(k, v);
        }
      }
    } catch (_e) {}
  }

  function syncFiltersToUrl() {
    try {
      const active = {};
      for (const [k, st] of slicerState.entries()) {
        if (st.type === "date_range" && (st.from || st.to || (st.preset && st.preset !== "all"))) {
          active[k] = st;
        } else if (Array.isArray(st.values) && st.values.length) {
          active[k] = st;
        }
      }
      const url = new URL(window.location.href);
      if (Object.keys(active).length) url.searchParams.set("nr_f", JSON.stringify(active));
      else url.searchParams.delete("nr_f");
      window.history.replaceState(null, "", url.toString());
    } catch (_e) {}
  }

  function activeFiltersFor(chartId, chartOverride = null) {
    const chart = chartOverride || (spec.charts || {})[String(chartId)] || {};
    const p = chart.params || {};
    const out = [];
    if (!p.ignore_slicers) {
      for (const f of (spec.settings && spec.settings.filters) || []) {
        const key = `${f.table}::${f.column}`;
        const st = slicerState.get(key);
        if (!st) continue;
        if (f.type === "date_range" || st.type === "date_range") {
          const range = (st.preset && st.preset !== "custom" && st.preset !== "all")
            ? resolveDatePreset(st.preset) : { from: st.from || "", to: st.to || "" };
          if (range.from) out.push({ table: f.table, column: f.column, op: ">=", value: range.from, value_type: "date" });
          if (range.to) out.push({ table: f.table, column: f.column, op: "<=", value: range.to, value_type: "date" });
        } else if (Array.isArray(st.values) && st.values.length) {
          out.push(st.values.length === 1
            ? { table: f.table, column: f.column, op: "=", value: st.values[0] }
            : { table: f.table, column: f.column, op: "IN", value: st.values });
        }
      }
    }
    if (!p.ignore_cross_filters) {
      for (const cf of crossFilters) {
        if (String(cf.sourceId) !== String(chartId)) {
          out.push({ table: cf.table, column: cf.column, op: "=", value: cf.value, grain: cf.grain || "" });
        }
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

  // ── Filter & Slicer Bar (Multi-Select + Date Range) ───────────────────────

  let slicerApplyTimer = null;
  function scheduleSlicerApply() {
    syncFiltersToUrl();
    renderFilterBar();
    if (slicerApplyTimer) clearTimeout(slicerApplyTimer);
    slicerApplyTimer = setTimeout(() => loadAllCharts(true), 180);
  }

  async function renderFilterBar() {
    const bar = document.getElementById("nr-filter-bar");
    const slicersEl = document.getElementById("nr-slicers");
    const chipsEl = document.getElementById("nr-active-chips");
    const clearBtn = document.getElementById("nr-clear-filters");
    const configured = (spec.settings && Array.isArray(spec.settings.filters)) ? spec.settings.filters : [];

    const hasAnything = configured.length > 0 || crossFilters.length > 0;
    bar.hidden = !hasAnything;
    if (!hasAnything) return;

    slicersEl.innerHTML = "";
    for (const f of configured) {
      const key = `${f.table}::${f.column}`;
      const isDate = f.type === "date_range";
      const st = slicerState.get(key) || (isDate ? { type: "date_range", preset: "all", from: "", to: "" } : { type: "multi_select", values: [] });

      let valLabel = "All";
      let isActive = false;
      if (isDate) {
        if (st.preset && st.preset !== "all" && st.preset !== "custom") {
          valLabel = (DATE_PRESETS.find(([k]) => k === st.preset) || [, st.preset])[1];
          isActive = true;
        } else if (st.from || st.to) {
          valLabel = `${st.from || "…"} – ${st.to || "…"}`;
          isActive = true;
        }
      } else if (Array.isArray(st.values) && st.values.length) {
        isActive = true;
        valLabel = st.values.length === 1 ? String(st.values[0]) : `${st.values[0]} +${st.values.length - 1}`;
      }

      const btn = document.createElement("button");
      btn.type = "button";
      btn.className = "nr-slicer-btn" + (isActive ? " is-active" : "");
      btn.innerHTML = `<span class="nr-slicer-lbl">${esc(f.label || humanize(f.column))}:</span><span class="nr-slicer-val">${esc(valLabel)}</span><span class="nr-slicer-caret">▾</span>`;
      btn.onclick = () => isDate ? openDateSlicerPopover(btn, f, key) : openMultiSlicerPopover(btn, f, key);
      slicersEl.append(btn);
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

    let anySlicer = false;
    for (const st of slicerState.values()) {
      if ((st.type === "date_range" && (st.from || st.to || (st.preset && st.preset !== "all"))) ||
          (Array.isArray(st.values) && st.values.length)) {
        anySlicer = true;
        break;
      }
    }
    clearBtn.hidden = !(crossFilters.length > 0 || anySlicer);
  }

  function openMultiSlicerPopover(anchorEl, f, key) {
    openPopover(anchorEl, (pop) => {
      pop.innerHTML = `<div class="muted small" style="padding:10px">Loading values…</div>`;
      fetchFilterValuesInfo(f.table, f.column).then(({ values: vals, truncated }) => {
        if (popoverAnchor !== anchorEl || popover.hidden) return;
        pop.innerHTML = "";
        const st = slicerState.get(key) || { type: "multi_select", values: [] };
        const sel = new Set((st.values || []).map(String));

        let searchVal = "";
        if (vals.length > 6) {
          const srch = document.createElement("input");
          srch.type = "search";
          srch.className = "nr-pop-search";
          srch.placeholder = `Search ${humanize(f.column)}…`;
          srch.oninput = () => { searchVal = srch.value.trim().toLowerCase(); drawList(); };
          pop.append(srch);
          requestAnimationFrame(() => srch.focus());
        }

        const bar = document.createElement("div");
        bar.className = "nr-pop-bar";
        const cntEl = document.createElement("span");
        cntEl.className = "muted";
        const actions = document.createElement("span");
        actions.style.display = "inline-flex";
        actions.style.gap = "8px";
        const allBtn = document.createElement("button");
        allBtn.type = "button";
        allBtn.className = "nr-link-btn";
        allBtn.textContent = "All";
        const clrBtn = document.createElement("button");
        clrBtn.type = "button";
        clrBtn.className = "nr-link-btn";
        clrBtn.textContent = "Clear";
        actions.append(allBtn, clrBtn);
        bar.append(cntEl, actions);
        pop.append(bar);

        const list = document.createElement("div");
        list.className = "nr-pop-list";
        pop.append(list);

        if (truncated) {
          const hint = document.createElement("div");
          hint.className = "muted small";
          hint.style.cssText = "padding:5px 7px 2px;border-top:1px solid var(--border);margin-top:4px;font-size:11px";
          hint.textContent = `Showing first ${vals.length.toLocaleString()} distinct values`;
          pop.append(hint);
        }

        function commit() {
          slicerState.set(key, { type: "multi_select", values: [...sel] });
          cntEl.textContent = sel.size ? `${sel.size} selected` : "All";
          scheduleSlicerApply();
        }
        allBtn.onclick = () => { sel.clear(); drawList(); commit(); };
        clrBtn.onclick = () => { sel.clear(); drawList(); commit(); };

        function drawList() {
          cntEl.textContent = sel.size ? `${sel.size} selected` : "All";
          const shown = searchVal ? vals.filter((v) => String(v).toLowerCase().includes(searchVal)) : vals;
          list.innerHTML = "";
          if (!shown.length) {
            list.innerHTML = `<div class="muted small" style="padding:8px;text-align:center">No matches</div>`;
            return;
          }
          shown.forEach((v) => {
            const sv = String(v);
            const lbl = document.createElement("label");
            lbl.className = "nr-pop-chk";
            const cb = document.createElement("input");
            cb.type = "checkbox";
            cb.checked = sel.has(sv);
            cb.onchange = () => {
              if (cb.checked) sel.add(sv); else sel.delete(sv);
              commit();
            };
            const txt = document.createElement("span");
            txt.textContent = sv;
            lbl.append(cb, txt);
            list.append(lbl);
          });
        }
        drawList();
      });
    });
  }

  function openDateSlicerPopover(anchorEl, f, key) {
    openPopover(anchorEl, (pop) => {
      const st = slicerState.get(key) || { type: "date_range", preset: "all", from: "", to: "" };
      const presetsWrap = document.createElement("div");
      presetsWrap.className = "nr-pop-presets";
      DATE_PRESETS.forEach(([pk, plbl]) => {
        const b = document.createElement("button");
        b.type = "button";
        b.className = "nr-pop-preset" + ((st.preset || "all") === pk ? " active" : "");
        b.textContent = plbl;
        b.onclick = () => {
          const r = resolveDatePreset(pk);
          slicerState.set(key, { type: "date_range", preset: pk, from: r.from, to: r.to });
          closePopover();
          scheduleSlicerApply();
        };
        presetsWrap.append(b);
      });
      const dates = document.createElement("div");
      dates.className = "nr-pop-dates";
      dates.innerHTML = `<label>From<input type="date" id="nr-pop-dfrom" value="${esc(st.from || "")}"></label><label>To<input type="date" id="nr-pop-dto" value="${esc(st.to || "")}"></label>`;
      const df = dates.querySelector("#nr-pop-dfrom");
      const dt = dates.querySelector("#nr-pop-dto");
      const onCustom = () => {
        slicerState.set(key, { type: "date_range", preset: (df.value || dt.value) ? "custom" : "all", from: df.value, to: dt.value });
        scheduleSlicerApply();
      };
      df.onchange = onCustom;
      dt.onchange = onCustom;
      pop.append(presetsWrap, dates);
    });
  }

  document.getElementById("nr-clear-filters")?.addEventListener("click", () => {
    crossFilters.length = 0;
    slicerState.clear();
    syncFiltersToUrl();
    renderFilterBar();
    loadAllCharts(true);
  });

  async function fetchFilterValuesInfo(table, column) {
    if (!table || !column) return { values: [], truncated: false };
    const key = `${table}::${column}`;
    if (filterValCache.has(key)) return filterValCache.get(key);
    try {
      const r = await fetch(`${baseUrl}/filter-values?table=${encodeURIComponent(table)}&column=${encodeURIComponent(column)}`);
      const d = r.ok ? await r.json() : { values: [], truncated: false };
      const res = { values: d.values || [], truncated: !!d.truncated };
      filterValCache.set(key, res);
      return res;
    } catch (_e) {
      return { values: [], truncated: false };
    }
  }

  async function fetchFilterValues(table, column) {
    const info = await fetchFilterValuesInfo(table, column);
    return info.values;
  }

  // ── Multi-Page Report Tabs ────────────────────────────────────────────────

  function getPages() {
    const raw = spec.settings && Array.isArray(spec.settings.pages) ? spec.settings.pages : [];
    const allIds = Object.keys(spec.charts || {}).map(Number);
    if (!raw.length) {
      return [{ id: "p1", title: "Page 1", chart_ids: allIds, _implicit: true }];
    }
    const assigned = new Set();
    const pages = raw.map((pg, idx) => {
      const cids = (pg.chart_ids || []).map(Number).filter((id) => spec.charts && spec.charts[String(id)]);
      cids.forEach((id) => assigned.add(id));
      return { id: String(pg.id || `p${idx + 1}`), title: String(pg.title || `Page ${idx + 1}`), chart_ids: cids };
    });
    // Safety net: any chart not explicitly listed on a page appears on Page 1
    allIds.forEach((id) => { if (!assigned.has(id) && pages.length) pages[0].chart_ids.push(id); });
    return pages;
  }

  function ensureActivePage() {
    const pages = getPages();
    if (!activePageId || !pages.some((p) => p.id === activePageId)) {
      activePageId = pages[0].id;
    }
    return pages;
  }

  function moveChartToPage(cid, targetPageId) {
    const idNum = Number(cid);
    const pages = getPages().map((p) => ({ id: p.id, title: p.title, chart_ids: p.chart_ids.filter((x) => Number(x) !== idNum) }));
    const target = pages.find((p) => p.id === targetPageId);
    if (!target) return;
    target.chart_ids.push(idNum);
    if (editState && !editState.isNew && Number(editState.chartId) === idNum) closeDrawers(false);
    const cName = (spec.charts && spec.charts[String(idNum)] && spec.charts[String(idNum)].name) || "Chart";
    saveLayout({ pages });
    toast(`Moved "${cName}" to "${target.title}"`);
  }

  function moveChartToNewPage(cid) {
    const idNum = Number(cid);
    const pages = getPages().map((p) => ({ id: p.id, title: p.title, chart_ids: p.chart_ids.filter((x) => Number(x) !== idNum) }));
    const newId = "p" + (Date.now() % 100000);
    const newTitle = `Page ${pages.length + 1}`;
    pages.push({ id: newId, title: newTitle, chart_ids: [idNum] });
    if (editState && !editState.isNew && Number(editState.chartId) === idNum) closeDrawers(false);
    const cName = (spec.charts && spec.charts[String(idNum)] && spec.charts[String(idNum)].name) || "Chart";
    saveLayout({ pages });
    toast(`Moved "${cName}" to new page "${newTitle}"`);
  }

  function renderPageBar() {
    const bar = document.getElementById("nr-page-bar");
    const tabsEl = document.getElementById("nr-page-tabs");
    if (!bar || !tabsEl) return;
    const pages = ensureActivePage();
    const showBar = pages.length > 1 || canWrite;
    bar.hidden = !showBar;
    if (!showBar) return;

    tabsEl.innerHTML = "";
    pages.forEach((pg, idx) => {
      const isAct = pg.id === activePageId;
      const tab = document.createElement("button");
      tab.type = "button";
      tab.className = "nr-page-tab" + (isAct ? " active" : "");
      tab.dataset.pageId = pg.id;
      tab.setAttribute("role", "tab");
      tab.setAttribute("aria-selected", String(isAct));
      const lbl = document.createElement("span");
      lbl.textContent = pg.title;
      tab.append(lbl);

      tab.onclick = () => {
        if (pg.id === activePageId) return;
        if (editState) closeDrawers(true);
        activePageId = pg.id;
        renderCanvas(true);
      };

      if (canWrite) {
        if (!isAct) {
          tab.addEventListener("dragover", (e) => {
            if (!editMode || dragChartId == null) return;
            e.preventDefault();
            e.stopPropagation();
            if (e.dataTransfer) e.dataTransfer.dropEffect = "move";
            tab.classList.add("nr-drop-over");
          });
          tab.addEventListener("dragleave", () => tab.classList.remove("nr-drop-over"));
          tab.addEventListener("drop", (e) => {
            if (!editMode || dragChartId == null) return;
            e.preventDefault();
            e.stopPropagation();
            tab.classList.remove("nr-drop-over");
            moveChartToPage(dragChartId, pg.id);
          });
        }
        tab.ondblclick = (e) => {
          e.stopPropagation();
          startInlinePageRename(tab, lbl, pg);
        };
        if (isAct && pages.length >= 1) {
          const caret = document.createElement("span");
          caret.className = "nr-page-tab-caret";
          caret.textContent = "▾";
          caret.title = "Page options";
          caret.onclick = (e) => {
            e.stopPropagation();
            openPageMenu(caret, pg, idx, pages);
          };
          tab.append(caret);
        }
      }
      tabsEl.append(tab);
    });
  }

  function startInlinePageRename(tabEl, lblEl, pg) {
    if (tabEl.querySelector(".nr-page-inline")) return;
    const inp = document.createElement("input");
    inp.type = "text";
    inp.className = "nr-page-inline";
    inp.value = pg.title;
    inp.maxLength = 60;
    lblEl.hidden = true;
    tabEl.insertBefore(inp, lblEl);
    inp.focus();
    inp.select();
    let done = false;
    function commit(ok) {
      if (done) return;
      done = true;
      const nextTitle = inp.value.trim() || pg.title;
      inp.remove();
      lblEl.hidden = false;
      if (!ok || nextTitle === pg.title) return;
      const pages = getPages().map((p) => ({ id: p.id, title: p.id === pg.id ? nextTitle : p.title, chart_ids: p.chart_ids }));
      saveLayout({ pages });
    }
    inp.onkeydown = (e) => {
      if (e.key === "Enter") { e.preventDefault(); commit(true); }
      else if (e.key === "Escape") { e.preventDefault(); e.stopPropagation(); commit(false); }
    };
    inp.onblur = () => commit(true);
  }

  function openPageMenu(anchorEl, pg, idx, pages) {
    openPopover(anchorEl, (pop) => {
      const addItem = (txt, fn, cls = "") => {
        const b = document.createElement("button");
        b.type = "button";
        b.className = "nr-pop-item" + (cls ? " " + cls : "");
        b.textContent = txt;
        b.onclick = () => { closePopover(); fn(); };
        pop.append(b);
      };
      addItem("Rename page", () => {
        const actTab = document.querySelector(".nr-page-tab.active");
        if (actTab) startInlinePageRename(actTab, actTab.querySelector("span"), pg);
      });
      if (idx > 0) {
        addItem("Move left", () => {
          const next = pages.map((p) => ({ id: p.id, title: p.title, chart_ids: p.chart_ids }));
          [next[idx - 1], next[idx]] = [next[idx], next[idx - 1]];
          saveLayout({ pages: next });
        });
      }
      if (idx < pages.length - 1) {
        addItem("Move right", () => {
          const next = pages.map((p) => ({ id: p.id, title: p.title, chart_ids: p.chart_ids }));
          [next[idx + 1], next[idx]] = [next[idx], next[idx + 1]];
          saveLayout({ pages: next });
        });
      }
      if (pages.length > 1) {
        const sep = document.createElement("div");
        sep.className = "nr-pop-sep";
        pop.append(sep);
        addItem("Delete page", () => {
          const remaining = pages.filter((p) => p.id !== pg.id).map((p) => ({ id: p.id, title: p.title, chart_ids: p.chart_ids.slice() }));
          // Move any charts on deleted page to the first remaining page rather than losing them
          if (remaining.length && pg.chart_ids.length) {
            pg.chart_ids.forEach((cid) => { if (!remaining[0].chart_ids.includes(cid)) remaining[0].chart_ids.push(cid); });
          }
          activePageId = remaining[0].id;
          saveLayout({ pages: remaining });
        }, "danger");
      }
    });
  }

  const pageAddBtn = document.getElementById("nr-page-add");
  pageAddBtn?.addEventListener("click", async () => {
    const pages = getPages().map((p) => ({ id: p.id, title: p.title, chart_ids: p.chart_ids }));
    const newId = "p" + (Date.now() % 100000);
    const newTitle = `Page ${pages.length + 1}`;
    pages.push({ id: newId, title: newTitle, chart_ids: [] });
    activePageId = newId;
    await saveLayout({ pages });
    const actTab = document.querySelector(".nr-page-tab.active");
    if (actTab) startInlinePageRename(actTab, actTab.querySelector("span"), pages[pages.length - 1]);
  });
  if (pageAddBtn && canWrite) {
    pageAddBtn.addEventListener("dragover", (e) => {
      if (!editMode || dragChartId == null) return;
      e.preventDefault();
      e.stopPropagation();
      if (e.dataTransfer) e.dataTransfer.dropEffect = "move";
      pageAddBtn.classList.add("nr-drop-over");
    });
    pageAddBtn.addEventListener("dragleave", () => pageAddBtn.classList.remove("nr-drop-over"));
    pageAddBtn.addEventListener("drop", (e) => {
      if (!editMode || dragChartId == null) return;
      e.preventDefault();
      e.stopPropagation();
      pageAddBtn.classList.remove("nr-drop-over");
      moveChartToNewPage(dragChartId);
    });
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

  function visibleChartIdSet() {
    if (ALL_PAGES_MODE) return null; // B2: email/PDF snapshots render all pages cleanly
    const pages = ensureActivePage();
    const pg = pages.find((p) => p.id === activePageId) || pages[0];
    if (!pg || pg._implicit) return null; // all charts visible
    return new Set(pg.chart_ids.map(String));
  }

  function renderCanvas(useWarmCache = false) {
    applyBrand();
    renderPageBar();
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
    const visSet = visibleChartIdSet();
    canvas.innerHTML = "";

    let renderedCount = 0;
    const pages = ensureActivePage();
    if (ALL_PAGES_MODE && pages.length > 1) {
      // B2: Render every report page stacked with clear page headings for email/PDF snapshots
      pages.forEach((pg) => {
        const pgSet = new Set((pg.chart_ids || []).map(String));
        let pgAdded = false;
        rows.forEach((rowItems, rIdx) => {
          const matched = rowItems.filter((slot) => pgSet.has(String(slot.chart_id)) && charts[String(slot.chart_id)]);
          if (!matched.length) return;
          if (!pgAdded) {
            const h = document.createElement("h2");
            h.className = "nr-pdf-page-title";
            h.textContent = pg.title;
            canvas.append(h);
            pgAdded = true;
          }
          const rowEl = document.createElement("div");
          rowEl.className = "nr-row";
          matched.forEach((slot) => {
            rowEl.append(buildCard(charts[String(slot.chart_id)], slot, rIdx));
            renderedCount++;
          });
          canvas.append(rowEl);
        });
      });
    } else {
      const visibleRows = [];
      rows.forEach((rowItems, rIdx) => {
        const matched = rowItems.filter((slot) => {
          const sid = String(slot.chart_id);
          return (!visSet || visSet.has(sid)) && charts[sid];
        });
        if (matched.length) visibleRows.push({ rIdx, matched });
      });

      if (editMode && visibleRows.length) {
        canvas.append(makeRowDropZone(visibleRows[0].rIdx));
      }
      visibleRows.forEach(({ rIdx, matched }, vPos) => {
        const rowEl = document.createElement("div");
        rowEl.className = "nr-row";
        rowEl.dataset.row = String(rIdx);
        wireRowDrop(rowEl, rIdx);

        matched.forEach((slot) => {
          const sid = String(slot.chart_id);
          const c = charts[sid];
          const card = buildCard(c, slot, rIdx);
          if (editState && !editState.isNew && String(editState.chartId) === sid) {
            card.classList.add("is-editing");
          }
          rowEl.append(card);
          renderedCount++;
        });
        canvas.append(rowEl);
        if (editMode) {
          const nextIdx = (vPos + 1 < visibleRows.length) ? visibleRows[vPos + 1].rIdx : rows.length;
          canvas.append(makeRowDropZone(nextIdx));
        }
      });
    }

    empty.hidden = renderedCount > 0 || (editState && editState.isNew);
    renderFilterBar();
    if (!renderedCount && !(editState && editState.isNew)) {
      canvas.dataset.nrReady = "true";
      return;
    }
    loadAllCharts(useWarmCache ? "cache" : false);
  }

  function buildCard(chart, slot, rIdx, isDraft = false) {
    const cid = chart.id;
    const p = chart.params || {};
    const isKpi = String(chart.viz_type || "").startsWith("big_number");
    const isSection = (chart.viz_type === "markdown" || chart.viz_type === "note") && !!p.section_header;
    const isObsidian = p.canvas_theme === "obsidian";
    const card = document.createElement("section");
    card.className = "nr-card" + (isDraft ? " is-editing is-draft" : "") + (isSection ? " is-section-header" : "") + (isObsidian ? " nr-theme-obsidian" : "");
    card.dataset.chartId = String(cid);
    card.dataset.width = String(slot.width);
    card.dataset.height = String(slot.height);
    card.dataset.row = String(rIdx);
    card.style.gridColumn = `span ${slot.width}`;
    applyCardHeight(card, slot.height, chart.viz_type);

    const head = document.createElement("header");
    head.className = "nr-card-head";

    const titleWrap = document.createElement("div");
    titleWrap.className = "nr-card-title-wrap";
    const titleEl = document.createElement("h3");
    titleEl.className = "nr-card-title";
    titleEl.textContent = chart.name;
    titleEl.title = canWrite ? `${chart.name} (click to rename while editing)` : chart.name;
    titleWrap.append(titleEl);

    if (!isKpi && p.subtitle) {
      const subEl = document.createElement("p");
      subEl.className = "nr-card-sub";
      subEl.textContent = p.subtitle;
      titleWrap.append(subEl);
    }
    head.append(titleWrap);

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
          if (isDraft) setDraftSize(card, w, null);
          else setCardWidth(cid, w);
        };
        wpills.append(b);
      });
      actions.append(wpills);

      if (!isDraft) {
        actions.append(iconBtn("✎", "Edit chart", () => openChartDrawer(spec.charts[String(cid)] || chart)));
      }
    }

    if (!isDraft) {
      // Focus mode (all viewers + authors, hidden on borderless section headers)
      if (!isSection) {
        actions.append(iconBtn("⤢", "Focus mode (fullscreen)", () => openFocusModal(spec.charts[String(cid)] || chart)));
      }

      // Clean overflow ⋯ menu (Show as table, Copy TSV, PNG, CSV, Duplicate, Delete)
      const moreBtn = iconBtn("⋯", "More options", () => {});
      moreBtn.onclick = (e) => {
        e.stopPropagation();
        openCardMenu(moreBtn, spec.charts[String(cid)] || chart);
      };
      actions.append(moreBtn);
    }

    head.append(actions);
    card.append(head);

    const body = document.createElement("div");
    body.className = "nr-card-body";
    body.id = `nr-body-${cid}`;
    body.innerHTML = `<div class="nr-skel"></div>`;
    card.append(body);

    if (p.source_note) {
      const srcEl = document.createElement("div");
      srcEl.className = "nr-card-source";
      srcEl.textContent = String(p.source_note);
      srcEl.title = srcEl.textContent;
      card.append(srcEl);
    }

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

  function openCardMenu(anchorEl, chart) {
    const cid = String(chart.id);
    const isMd = chart.viz_type === "markdown" || chart.viz_type === "note";
    const isTbl = chart.viz_type === "table" || chart.viz_type === "pivot_table_v2";
    const isEChart = !isMd && !isTbl && !String(chart.viz_type || "").startsWith("big_number");

    openPopover(anchorEl, (pop) => {
      const add = (label, fn, cls = "") => {
        const b = document.createElement("button");
        b.type = "button";
        b.className = "nr-pop-item" + (cls ? " " + cls : "");
        b.textContent = label;
        b.onclick = () => { closePopover(); fn(); };
        pop.append(b);
      };
      if (!isMd && !isTbl) {
        const viewingTbl = tableViewIds.has(cid);
        add(viewingTbl ? "Back to chart" : "Show as table", () => {
          if (viewingTbl) tableViewIds.delete(cid);
          else tableViewIds.add(cid);
          const body = document.getElementById(`nr-body-${cid}`);
          const d = dataCache.get(cid);
          if (body && d) renderChartData(body, chart, d);
        });
      }
      if (canDownload && !isMd && dataCache.has(cid)) {
        add("Copy table (TSV)", () => copyTableTsv(chart, dataCache.get(cid)));
      }
      if (canDownload && isEChart && echartsById.has(cid)) {
        add("Export PNG", () => exportChartPng(chart, echartsById.get(cid)));
      }
      if (canDownload && !isMd) {
        add("Export CSV", () => {
          const flt = activeFiltersFor(cid, chart);
          const drl = drillState.get(cid) || [];
          const qs = new URLSearchParams();
          if (flt.length) qs.set("filters", JSON.stringify(flt));
          if (drl.length) qs.set("drill", JSON.stringify(drl));
          const q = qs.toString();
          window.location.href = `${baseUrl}/charts/${cid}/csv${q ? "?" + q : ""}`;
        });
      }
      if (canWrite) {
        if (pop.children.length) {
          const sep = document.createElement("div");
          sep.className = "nr-pop-sep";
          pop.append(sep);
        }
        if (editMode && (spec.rows || []).length > 0) {
          const curRowIdx = (spec.rows || []).findIndex((row) => row.some((s) => s.chart_id === chart.id));
          if (curRowIdx > 0 || (curRowIdx === 0 && (spec.rows[0] || []).length > 1)) {
            add("Move up a row", () => moveCardRow(chart.id, -1));
          }
          if (curRowIdx >= 0 && (curRowIdx < (spec.rows || []).length - 1 || (spec.rows[curRowIdx] || []).length > 1)) {
            add("Move down a row", () => moveCardRow(chart.id, 1));
          }
          const pages = ensureActivePage();
          const otherPages = pages.filter((pg) => pg.id !== activePageId);
          otherPages.forEach((pg) => {
            add(`Move to "${pg.title}"`, () => moveChartToPage(chart.id, pg.id));
          });
          add("Move to new page", () => moveChartToNewPage(chart.id));
        }
        add("Duplicate", () => duplicateChart(chart.id));
        add("Delete", () => deleteChart(chart.id, chart.name), "danger");
      }
    });
  }

  function copyTableTsv(chart, data) {
    if (!data || !Array.isArray(data.columns)) return;
    const colCfg = (chart.params && chart.params.column_config) || {};
    const keep = data.columns.map((c, i) => ((colCfg[c] && colCfg[c].visible === false) ? -1 : i)).filter((i) => i >= 0);
    const header = keep.map((i) => String(NRFormat.heading(colCfg[data.columns[i]], data.columns[i]) || data.columns[i]).replace(/[\t\r\n]+/g, " ")).join("\t");
    const lines = (data.rows || []).map((r) => keep.map((i) => (r[i] == null ? "" : String(r[i]).replace(/[\t\r\n]+/g, " "))).join("\t"));
    const tsv = [header, ...lines].join("\n");
    const done = () => toast(`Copied ${lines.length.toLocaleString()} rows (TSV) — ready to paste into Excel or Sheets`);
    if (navigator.clipboard && navigator.clipboard.writeText) {
      navigator.clipboard.writeText(tsv).then(done).catch(() => fallbackCopy(tsv, done));
    } else {
      fallbackCopy(tsv, done);
    }
  }

  function fallbackCopy(text, cb) {
    const ta = document.createElement("textarea");
    ta.value = text;
    ta.style.position = "fixed";
    ta.style.opacity = "0";
    document.body.append(ta);
    ta.select();
    try { document.execCommand("copy"); } catch (_e) {}
    ta.remove();
    if (cb) cb();
  }

  function periodDateBounds(rawVal, grain) {
    const m = String(rawVal || "").match(ISO_DATE_RE);
    if (!m) return null;
    const y = parseInt(m[1], 10), mo = parseInt(m[2], 10);
    if (grain === "P1Y") return { from: `${y}-01-01`, to: `${y}-12-31` };
    if (grain === "P3M") {
      const qStart = Math.floor((mo - 1) / 3) * 3 + 1;
      const lastDay = new Date(Date.UTC(y, qStart + 2, 0)).getUTCDate();
      const pad = (n) => String(n).padStart(2, "0");
      return { from: `${y}-${pad(qStart)}-01`, to: `${y}-${pad(qStart + 2)}-${pad(lastDay)}` };
    }
    if (grain === "P1M") {
      const lastDay = new Date(Date.UTC(y, mo, 0)).getUTCDate();
      const pad = (n) => String(n).padStart(2, "0");
      return { from: `${y}-${pad(mo)}-01`, to: `${y}-${pad(mo)}-${pad(lastDay)}` };
    }
    return null;
  }

  function canChartDrill(chart, stack) {
    const p = (chart && chart.params) || {};
    if (!p.drill_down) return false;
    const curGrain = stack.length ? stack[stack.length - 1].nextGrain : (p.time_grain_sqla || "");
    if (curGrain && TIME_DRILL_CHAIN.includes(curGrain)) {
      return TIME_DRILL_CHAIN.indexOf(curGrain) < TIME_DRILL_CHAIN.length - 1;
    }
    // Category 2-level hierarchy: x_axis + groupby[0] (or groupby[0] + groupby[1])
    if (stack.length === 0) {
      if (p.x_axis && Array.isArray(p.groupby) && p.groupby.length && p.groupby[0] !== p.x_axis) return true;
      if (Array.isArray(p.groupby) && p.groupby.length >= 2) return true;
    }
    return false;
  }

  function drilledChartAndFilters(chart, stack) {
    if (!stack || !stack.length) return { chart, extraFilters: [] };
    const clone = deepClone(chart);
    const p = clone.params || {};
    const extra = [];
    for (const step of stack) {
      if (step.from && step.to) {
        extra.push({ table: clone.table_ref, column: step.col, op: ">=", value: step.from, value_type: "date" });
        extra.push({ table: clone.table_ref, column: step.col, op: "<=", value: step.to, value_type: "date" });
        p.time_grain_sqla = step.nextGrain;
      } else {
        extra.push({ table: clone.table_ref, column: step.col, op: "=", value: step.val });
        if (step.nextDim) {
          if (p.x_axis) { p.x_axis = step.nextDim; delete p.groupby; }
          else if (Array.isArray(p.groupby)) { p.groupby = [step.nextDim]; }
        }
      }
    }
    clone.params = p;
    return { chart: clone, extraFilters: extra };
  }

  async function drillIntoChart(chart, dimCol, rawVal) {
    const cid = String(chart.id);
    if (cid === "__draft__") return;
    const stack = (drillState.get(cid) || []).slice();
    if (!canChartDrill(chart, stack)) return;
    const p = chart.params || {};
    const curGrain = stack.length ? stack[stack.length - 1].nextGrain : (p.time_grain_sqla || "");
    if (curGrain && TIME_DRILL_CHAIN.includes(curGrain)) {
      const idx = TIME_DRILL_CHAIN.indexOf(curGrain);
      const nextGrain = TIME_DRILL_CHAIN[idx + 1];
      const bounds = periodDateBounds(rawVal, curGrain);
      if (!bounds) return;
      stack.push({ col: dimCol, val: rawVal, label: fmtDateLabel(rawVal, curGrain), grain: curGrain, nextGrain, from: bounds.from, to: bounds.to });
    } else {
      const nextDim = (p.x_axis && p.groupby && p.groupby[0]) ? p.groupby[0] : (p.groupby && p.groupby[1]);
      if (!nextDim) return;
      stack.push({ col: dimCol, val: rawVal, label: String(rawVal), nextDim });
    }
    drillState.set(cid, stack);
    await loadChart(cid, true);
  }

  function exportChartPng(chart, inst) {
    if (!inst) return;
    const p = chart.params || {};
    const obsidian = p.canvas_theme === "obsidian";
    const card = document.querySelector(`.nr-card[data-chart-id="${chart.id}"]`) || shell;
    const bg = obsidian ? "#0B1020" : (getComputedStyle(card).backgroundColor || (isDark() ? "#1a2028" : "#ffffff"));
    const darkBg = obsidian || isDark();
    const titleCol = darkBg ? "#F8FAFC" : "#0F172A";
    const subCol = darkBg ? "#CBD5E1" : "#475569";
    const footCol = darkBg ? "#94A3B8" : "#64748B";
    const title = String(chart.name || "").trim();
    const subtitle = String(p.subtitle || p.subheader || "").trim();
    const sourceNote = String(p.source_note || "").trim();

    const chartUrl = inst.getDataURL({ type: "png", pixelRatio: 2, backgroundColor: bg });
    const filename = `${String(chart.name || "chart").replace(/[^A-Za-z0-9._-]+/g, "_")}.png`;
    if (!title && !subtitle && !sourceNote) {
      const a = document.createElement("a");
      a.href = chartUrl;
      a.download = filename;
      a.click();
      return;
    }

    // Publication-grade 2x PNG composite: title + subtitle + ECharts canvas + source footer
    const img = new Image();
    img.onload = () => {
      const padX = 56, padTop = 48, padBot = sourceNote ? 46 : 28;
      const W = img.width + padX * 2;
      const face = 'system-ui, -apple-system, "Segoe UI", Roboto, sans-serif';
      const pen = document.createElement("canvas").getContext("2d");
      const fit = (text, font, max) => { pen.font = font; return NRFormat.wrap((t) => pen.measureText(t).width, text, img.width, max); };
      const titleFont = `700 34px ${face}`, subFont = `400 22px ${face}`, footFont = `400 18px ${face}`;
      const titleLines = fit(title, titleFont, 3), subLines = fit(subtitle, subFont, 3), footLines = fit(sourceNote, footFont, 3);
      const titleH = titleLines.length * 44;
      const subH = subLines.length ? subLines.length * 30 + 4 : 0;
      const headGap = (titleH || subH) ? 18 : 0;
      const footH = footLines.length ? footLines.length * 25 + 5 : 0;
      const H = padTop + titleH + subH + headGap + img.height + footH + padBot;
      const cv = document.createElement("canvas");
      cv.width = W;
      cv.height = H;
      const ctx = cv.getContext("2d");
      ctx.fillStyle = bg;
      ctx.fillRect(0, 0, W, H);
      let y = padTop;
      ctx.textBaseline = "top";
      const put = (lines, font, color, step) => { ctx.font = font; ctx.fillStyle = color; for (const l of lines) { ctx.fillText(l, padX, y); y += step; } };
      put(titleLines, titleFont, titleCol, 44);
      put(subLines, subFont, subCol, 30);
      y = padTop + titleH + subH + headGap;
      ctx.drawImage(img, padX, y);
      y += img.height + 14;
      put(footLines, footFont, footCol, 25);
      const a = document.createElement("a");
      a.href = cv.toDataURL("image/png");
      a.download = filename;
      a.click();
    };
    img.src = chartUrl;
  }

  // ── Focus Mode Modal ──────────────────────────────────────────────────────

  let focusChart = null;
  let focusInst = null;
  let focusMode = "chart";

  function openFocusModal(chart) {
    const overlay = document.getElementById("nr-focus-overlay");
    if (!overlay || !chart) return;
    focusChart = chart;
    focusMode = "chart";
    const isMd = chart.viz_type === "markdown" || chart.viz_type === "note";
    const isTbl = chart.viz_type === "table" || chart.viz_type === "pivot_table_v2";
    const isEChart = !isMd && !isTbl && !String(chart.viz_type || "").startsWith("big_number");

    document.getElementById("nr-focus-title").textContent = chart.name || "";
    const subEl = document.getElementById("nr-focus-sub");
    const subTxt = (chart.params && (chart.params.subtitle || chart.params.subheader)) || "";
    subEl.textContent = subTxt;
    subEl.hidden = !subTxt;

    const seg = document.getElementById("nr-focus-mode");
    seg.hidden = isMd || isTbl;
    seg.querySelectorAll("[data-fmode]").forEach((b) => b.classList.toggle("active", b.dataset.fmode === "chart"));

    document.getElementById("nr-focus-png").hidden = !(canDownload && isEChart);
    document.getElementById("nr-focus-csv").hidden = !(canDownload && !isMd);
    overlay.hidden = false;
    renderFocusStage();
  }

  function renderFocusStage() {
    const stage = document.getElementById("nr-focus-stage");
    if (!stage || !focusChart) return;
    if (focusInst) { try { focusInst.dispose(); } catch (_e) {} focusInst = null; }
    stage.innerHTML = "";
    const data = dataCache.get(String(focusChart.id));
    if (focusChart.viz_type === "markdown" || focusChart.viz_type === "note") {
      renderMarkdown(stage, (focusChart.params && focusChart.params.markdown) || "");
      return;
    }
    if (!data) {
      stage.innerHTML = `<div class="nr-nodata">Loading…</div>`;
      return;
    }
    if (focusMode === "table" || focusChart.viz_type === "table") {
      renderTable(stage, focusChart, data, { isFocus: true });
      return;
    }
    if (focusChart.viz_type === "pivot_table_v2") {
      renderPivotTable(stage, focusChart, data);
      return;
    }
    if (String(focusChart.viz_type || "").startsWith("big_number")) {
      renderKpi(stage, focusChart, data, (inst) => { focusInst = inst; });
      return;
    }
    stage.innerHTML = `<div class="nr-chart-box" style="min-height:360px"></div>`;
    focusInst = echarts.init(stage.querySelector(".nr-chart-box"), null, { renderer: "canvas" });
    focusInst.setOption(buildEChartOption(focusChart, data), true);
  }

  function closeFocusModal() {
    const overlay = document.getElementById("nr-focus-overlay");
    if (overlay) overlay.hidden = true;
    if (focusInst) { try { focusInst.dispose(); } catch (_e) {} focusInst = null; }
    focusChart = null;
  }

  document.getElementById("nr-focus-close")?.addEventListener("click", closeFocusModal);
  document.getElementById("nr-focus-overlay")?.addEventListener("click", (e) => {
    if (e.target.id === "nr-focus-overlay") closeFocusModal();
  });
  document.querySelectorAll("#nr-focus-mode [data-fmode]").forEach((b) => {
    b.addEventListener("click", () => {
      focusMode = b.dataset.fmode;
      document.querySelectorAll("#nr-focus-mode [data-fmode]").forEach((x) => x.classList.toggle("active", x === b));
      document.getElementById("nr-focus-png").hidden = focusMode === "table" || !canDownload;
      renderFocusStage();
    });
  });
  document.getElementById("nr-focus-png")?.addEventListener("click", () => {
    if (focusChart && focusInst) exportChartPng(focusChart, focusInst);
  });
  document.getElementById("nr-focus-csv")?.addEventListener("click", () => {
    if (!focusChart) return;
    const flt = activeFiltersFor(focusChart.id, focusChart);
    const drl = drillState.get(String(focusChart.id)) || [];
    const qs = new URLSearchParams();
    if (flt.length) qs.set("filters", JSON.stringify(flt));
    if (drl.length) qs.set("drill", JSON.stringify(drl));
    const q = qs.toString();
    window.location.href = `${baseUrl}/charts/${focusChart.id}/csv${q ? "?" + q : ""}`;
  });

  // ── Inline Card Title & Table Column Header Renaming ──────────────────────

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
        await enqueueSave(async () => {
          try {
            const payload = { name: next };
            if (spec.updated_at != null) payload.expected_updated_at = spec.updated_at;
            const r = await fetch(`${baseUrl}/charts/${cid}`, {
              method: "PUT",
              headers: { "Content-Type": "application/json" },
              body: JSON.stringify(payload),
            });
            const d = await r.json();
            if (r.status === 409) {
              handleSaveConflict(d);
              return false;
            }
            if (r.ok && d.chart) {
              if (d.spec) spec = d.spec;
              else spec.charts[String(cid)] = d.chart;
              toast(`Renamed to "${next}"`);
              return true;
            }
            titleEl.textContent = curTitle;
            toast(d.error || "Could not rename chart", "error");
            return false;
          } catch (_e) {
            titleEl.textContent = curTitle;
            return false;
          }
        });
      }
    }

    inp.addEventListener("keydown", (e) => {
      if (e.key === "Enter") { e.preventDefault(); finish(true); }
      else if (e.key === "Escape") { e.preventDefault(); e.stopPropagation(); finish(false); }
    });
    inp.addEventListener("blur", () => finish(true));
  }

  function startInlineColHeaderEdit(th, chart, origCol) {
    if (th.querySelector(".nr-th-inline")) return;
    const cid = String(chart.id);
    const curCfg = (chart.params && chart.params.column_config && chart.params.column_config[origCol]) || {};
    const curLabel = curCfg.label || origCol;
    const inp = document.createElement("input");
    inp.type = "text";
    inp.className = "nr-th-inline";
    inp.value = curLabel;
    inp.placeholder = origCol;
    inp.maxLength = 120;
    const prevText = th.textContent;
    th.textContent = "";
    th.append(inp);
    inp.focus();
    inp.select();

    const isDrawerForThis = editState && !editState.isNew && String(editState.chartId) === cid;
    let done = false;
    async function finish(commit) {
      if (done) return;
      done = true;
      const val = inp.value.trim();
      inp.remove();
      if (!commit) { th.textContent = prevText; return; }
      const nextLabel = (val && val !== origCol) ? val : (!val && inp.value ? " " : "");      // (only spaces: no heading)
      if (isDrawerForThis) {
        editState.colConfigs[origCol] = { ...(editState.colConfigs[origCol] || {}), label: nextLabel || undefined };
        if (!nextLabel) delete editState.colConfigs[origCol].label;
        renderColumnsConfigUI();
        triggerLivePreview();
        return;
      }
      // Save directly via PUT
      const liveChart = spec.charts[cid] || chart;
      const nextParams = deepClone(liveChart.params || {});
      nextParams.column_config = nextParams.column_config || {};
      nextParams.column_config[origCol] = { ...(nextParams.column_config[origCol] || {}) };
      if (nextLabel) nextParams.column_config[origCol].label = nextLabel;
      else delete nextParams.column_config[origCol].label;
      await enqueueSave(async () => {
        try {
          const payload = { params: nextParams };
          if (spec.updated_at != null) payload.expected_updated_at = spec.updated_at;
          const r = await fetch(`${baseUrl}/charts/${cid}`, {
            method: "PUT",
            headers: { "Content-Type": "application/json" },
            body: JSON.stringify(payload),
          });
          const d = await r.json();
          if (r.status === 409) {
            handleSaveConflict(d);
            return false;
          }
          if (r.ok && d.chart) {
            if (d.spec) spec = d.spec;
            else spec.charts[cid] = d.chart;
            const body = document.getElementById(`nr-body-${cid}`);
            if (body && dataCache.has(cid)) renderTable(body, d.chart, dataCache.get(cid));
            toast(`Column header updated`);
            return true;
          }
          th.textContent = prevText;
          toast(d.error || "Could not update column header", "error");
          return false;
        } catch (_e) {
          th.textContent = prevText;
          return false;
        }
      });
    }
    inp.onclick = (e) => e.stopPropagation();
    inp.onkeydown = (e) => {
      if (e.key === "Enter") { e.preventDefault(); finish(true); }
      else if (e.key === "Escape") { e.preventDefault(); e.stopPropagation(); finish(false); }
    };
    inp.onblur = () => finish(true);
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
    const visSet = visibleChartIdSet();
    const ids = Object.keys(spec.charts || {}).filter((id) => !visSet || visSet.has(id));
    if (!ids.length) {
      canvas.dataset.nrReady = "true";
      return;
    }
    if (!mode) canvas.dataset.nrReady = "false";
    refreshInFlight = true;
    try {
      // M8: Bound simultaneous queries per page (max 6) so large reports don't flood Trino
      const MAX_CONCURRENT = 6;
      let cursor = 0;
      const worker = async () => {
        while (cursor < ids.length) {
          const id = ids[cursor++];
          await loadChart(id, mode);
        }
      };
      await Promise.all(Array.from({ length: Math.min(MAX_CONCURRENT, ids.length) }, worker));
    } finally {
      refreshInFlight = false;
    }
    canvas.dataset.nrReady = "true";
    if (mode !== "cache") {
      lastRefreshAt = Date.now();
      updateLivePill();
    }
  }

  async function loadChart(cid, mode) {
    const key = String(cid);
    const chart = (spec.charts || {})[key];
    const body = document.getElementById(`nr-body-${cid}`);
    if (!chart || !body) return;

    if (chart.viz_type === "markdown" || chart.viz_type === "note") {
      renderMarkdown(body, (chart.params && chart.params.markdown) || "");
      return;
    }

    if (mode === "cache" && dataCache.has(key)) {
      renderChartData(body, chart, dataCache.get(key));
      return;
    }

    if (!mode && !dataCache.has(key)) {
      body.innerHTML = `<div class="nr-skel"></div>`;
    }

    // B6: Cancel any previous in-flight request for this chart and bump generation counter
    const prevCtrl = chartAbort.get(key);
    if (prevCtrl) { try { prevCtrl.abort(); } catch (_e) {} }
    const ctrl = new AbortController();
    chartAbort.set(key, ctrl);
    const gen = (chartGen.get(key) || 0) + 1;
    chartGen.set(key, gen);

    const stack = drillState.get(key) || [];
    const drilled = drilledChartAndFilters(chart, stack);
    const activeChart = drilled.chart;
    const filters = activeFiltersFor(cid, chart);
    const card = body.closest(".nr-card");
    if (card) card.classList.toggle("is-filtered", crossFilters.some((f) => String(f.sourceId) === key));

    try {
      // H2: Always hit the viewer-accessible /charts/{cid}/data endpoint (passing drill stack cleanly!)
      const payload = stack.length ? { filters, drill: stack } : { filters };
      const resp = await fetch(`${baseUrl}/charts/${cid}/data`, {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        signal: ctrl.signal,
        body: JSON.stringify(payload),
      });
      const data = await resp.json();
      if (ctrl.signal.aborted || chartGen.get(key) !== gen) return;
      if (!resp.ok || data.error) {
        disposeChart(cid);
        body.innerHTML = `<div class="nr-err">${esc(data.error || "Chart query failed.")}</div>`;
        return;
      }
      dataCache.set(key, data);
      renderChartData(body, activeChart, data, chart);
    } catch (e) {
      if (e && e.name === "AbortError") return;
      if (chartGen.get(key) !== gen) return;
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

  // ── Conditional Formatting Evaluator ──────────────────────────────────────

  function evalCondRules(rules, val, colName = null) {
    if (val == null || val === "" || !Array.isArray(rules) || !rules.length) return null;
    const n = Number(val);
    if (isNaN(n)) return null;
    for (const rule of rules) {
      if (!rule || rule.targetValue === "" || rule.targetValue == null) continue;
      if (colName !== null && rule.column && rule.column !== colName) continue;
      const t = Number(rule.targetValue);
      if (isNaN(t)) continue;
      const op = rule.operator;
      const hit = (op === ">" && n > t) || (op === ">=" && n >= t) || (op === "<" && n < t) ||
                  (op === "<=" && n <= t) || ((op === "==" || op === "=") && n === t);
      if (hit && rule.colorScheme) return rule;
    }
    return null;
  }

  // ── Visual Renderers (KPI, Table, Pivot, Markdown, ECharts) ───────────────

  function renderKpi(body, chart, data, registerInst) {
    const viz = chart.viz_type || "big_number_total";
    const p = chart.params || {};
    const rows = (data && data.rows) || [];
    const cols = (data && data.columns) || [];
    const hasTrend = viz === "big_number" && cols.length >= 2 && rows.length > 0;
    const val = hasTrend ? rows[rows.length - 1][1] : (rows.length && rows[0].length ? rows[0][0] : null);
    const valCol = hasTrend ? cols[1] : cols[0];
    const mFmt = p.y_axis_format || (data.measure_formats && valCol && data.measure_formats[valCol]);
    const fmt = makeFormatter(mFmt, p.currency_format);

    const hitRule = evalCondRules(p.conditional_formatting, val, null);
    const valColor = hitRule ? hitRule.colorScheme : "";

    let deltaHtml = "";
    const lag = Number(p.compare_lag || 0);
    if (hasTrend && lag > 0 && rows.length > lag) {
      const prev = Number(rows[rows.length - 1 - lag][1]);
      const cur = Number(val);
      if (!isNaN(prev) && !isNaN(cur) && prev !== 0) {
        const pct = ((cur - prev) / Math.abs(prev)) * 100;
        const sign = pct >= 0 ? "+" : "";
        const good = p.invert_delta_color ? (pct <= 0) : (pct >= 0);
        deltaHtml = `<div class="nr-kpi-delta ${good ? "up" : "down"}">${sign}${pct.toFixed(1)}% ${esc(p.compare_suffix || "")}</div>`;
      }
    }

    let goalHtml = "";
    if (p.kpi_target != null && p.kpi_target !== "" && val != null && !isNaN(Number(val))) {
      const target = Number(p.kpi_target);
      if (target !== 0) {
        const pct = Math.max(0, Math.min(100, (Number(val) / target) * 100));
        const rawPct = Math.round((Number(val) / target) * 100);
        goalHtml = `<div class="nr-kpi-goal">
          <div class="nr-kpi-goal-meta"><span>${esc(p.kpi_target_label || "Goal")}: ${esc(fmt(target))}</span><b>${rawPct}%</b></div>
          <div class="nr-kpi-goal-track"><div class="nr-kpi-goal-fill" style="width:${pct}%"></div></div>
        </div>`;
      }
    }

    const subTxt = p.subheader || p.subtitle || "";
    body.innerHTML = `<div class="nr-kpi${hasTrend ? " has-spark" : ""}">
      <div class="nr-kpi-val" title="${esc(val)}"${valColor ? ` style="color:${cssColor(valColor)}"` : ""}>${esc(fmt(val))}</div>
      ${deltaHtml}
      ${goalHtml}
      ${subTxt ? `<div class="nr-kpi-sub">${esc(subTxt)}</div>` : ""}
      ${hasTrend && rows.length > 1 ? `<div class="nr-spark"></div>` : ""}
    </div>`;

    if (hasTrend && rows.length > 1) {
      const sparkEl = body.querySelector(".nr-spark");
      const inst = echarts.init(sparkEl, null, { renderer: "canvas" });
      if (registerInst) registerInst(inst);
      const grain = p.time_grain_sqla || "";
      const color = valColor || palette(isDark() || p.canvas_theme === "obsidian")[0];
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
  }

  function renderDrillBar(body, baseChart) {
    const cid = String(baseChart.id);
    const stack = drillState.get(cid) || [];
    const existing = body.querySelector(".nr-drill-bar");
    if (!stack.length) { if (existing) existing.remove(); return; }
    const bar = existing || document.createElement("div");
    bar.className = "nr-drill-bar";
    bar.innerHTML = "";
    const crumbs = document.createElement("div");
    crumbs.className = "nr-drill-crumbs";
    const rootBtn = document.createElement("button");
    rootBtn.type = "button";
    rootBtn.className = "nr-drill-crumb";
    rootBtn.textContent = "All";
    rootBtn.onclick = () => { drillState.delete(cid); loadChart(cid, true); };
    crumbs.append(rootBtn);
    stack.forEach((st, idx) => {
      const sep = document.createElement("span");
      sep.className = "nr-drill-sep";
      sep.textContent = "›";
      const btn = document.createElement("button");
      btn.type = "button";
      const isLast = idx === stack.length - 1;
      btn.className = "nr-drill-crumb" + (isLast ? " is-cur" : "");
      btn.textContent = st.label;
      if (!isLast) {
        btn.onclick = () => { drillState.set(cid, stack.slice(0, idx + 1)); loadChart(cid, true); };
      }
      crumbs.append(sep, btn);
    });
    const rst = document.createElement("button");
    rst.type = "button";
    rst.className = "nr-link-btn";
    rst.textContent = "↺ Reset";
    rst.onclick = () => { drillState.delete(cid); loadChart(cid, true); };
    bar.append(crumbs, rst);
    if (!existing) body.prepend(bar);
  }

  function isAdditiveMetric(chart, metricIdx = 0) {
    // B5: Only SUM and COUNT can be summed safely across rows; AVG, COUNT_DISTINCT, MIN, MAX, SQL & semantic ratios cannot
    const p = (chart && chart.params) || {};
    const list = (Array.isArray(p.metrics) && p.metrics.length) ? p.metrics : (p.metric ? [p.metric] : []);
    const m = list[metricIdx] !== undefined ? list[metricIdx] : list[0];
    if (!m) return false;
    if (typeof m === "string") return m.toLowerCase() === "count" || m.toLowerCase() === "count(*)";
    if (typeof m === "object") {
      if ((m.expressionType || "").toUpperCase() === "SQL" || (m.sqlExpression && (m.expressionType || "").toUpperCase() !== "SIMPLE")) {
        return /^\s*count\s*\(\s*\*\s*\)\s*$/i.test(String(m.sqlExpression || ""));
      }
      const agg = String(m.aggregate || "SUM").toUpperCase();
      return agg === "SUM" || agg === "COUNT";
    }
    return false;
  }

  function renderCardNotices(body, data, chart = null) {
    const existing = body.querySelector(".nr-card-notices");
    const items = [];
    if (data && data.truncated) {
      items.push(`Showing ${(data.rowcount || 0).toLocaleString()} rows (limit reached)`);
    }
    if (chart && chart.viz_type === "pie" && data && Array.isArray(data.rows)) {
      const p = chart.params || {};
      const validCnt = data.rows.filter((r) => r[1] != null && !isNaN(Number(r[1]))).length;
      const lim = Math.max(1, Number(p.row_limit || 15));
      if (validCnt > lim && !(p.other_bucket && isAdditiveMetric(chart, 0))) {
        const omitted = validCnt - lim;
        items.push(
          p.other_bucket
            ? `Top ${lim} of ${validCnt} slices (${omitted} omitted — non-additive metric; % reflects shown slices)`
            : `Showing top ${lim} of ${validCnt} slices (% reflects shown slices)`
        );
      }
    }
    if (data && Array.isArray(data.skipped_filters) && data.skipped_filters.length) {
      items.push(`Not filtered by ${data.skipped_filters.map(humanize).join(", ")}`);
    }
    if (!items.length) { if (existing) existing.remove(); return; }
    const wrap = existing || document.createElement("div");
    wrap.className = "nr-card-notices";
    wrap.innerHTML = items.map((t) => `<span class="nr-card-notice">${esc(t)}</span>`).join("");
    if (!existing) body.prepend(wrap);
  }

  function renderChartData(body, chart, data, origChart = null) {
    const baseChart = origChart || chart;
    const cid = String(baseChart.id);
    const viz = chart.viz_type || "table";
    const p = chart.params || {};
    const rows = (data && data.rows) || [];

    if (viz === "markdown" || viz === "note") {
      disposeChart(cid);
      renderMarkdown(body, p.markdown || "");
      return;
    }

    // Inline "Show as table" toggle on any non-table chart!
    if (tableViewIds.has(cid) && viz !== "table" && viz !== "pivot_table_v2") {
      disposeChart(cid);
      body.innerHTML = `<div class="nr-tbl-mode-bar"><span>Viewing chart data as table</span><button type="button" class="nr-link-btn" id="nr-back-chart-${cid}">← Back to chart</button></div><div class="nr-tbl-host" style="flex:1 1 auto;min-height:0;display:flex;flex-direction:column"></div>`;
      body.querySelector(`#nr-back-chart-${cid}`).onclick = () => {
        tableViewIds.delete(cid);
        renderChartData(body, chart, data, baseChart);
      };
      renderTable(body.querySelector(".nr-tbl-host"), chart, data);
      return;
    }

    if (viz.startsWith("big_number")) {
      disposeChart(cid);
      renderKpi(body, chart, data, (inst) => echartsById.set(cid, inst));
      renderCardNotices(body, data, chart);
      return;
    }

    if (viz === "pivot_table_v2") {
      disposeChart(cid);
      renderPivotTable(body, chart, data);
      renderCardNotices(body, data, chart);
      return;
    }

    if (viz === "table") {
      disposeChart(cid);
      renderTable(body, chart, data);
      renderCardNotices(body, data, chart);
      renderDrillBar(body, baseChart);
      return;
    }

    if (!rows.length || (viz === "gauge" && (rows[0][0] == null || isNaN(Number(rows[0][0]))))) {
      disposeChart(cid);
      body.innerHTML = `<div class="nr-nodata">No data</div>`;
      renderCardNotices(body, data, chart);
      renderDrillBar(body, baseChart);
      return;
    }

    let box = body.querySelector(".nr-chart-box");
    let inst = echartsById.get(cid);
    if (!box || !inst) {
      disposeChart(cid);
      body.innerHTML = `<div class="nr-chart-box"></div>`;
      box = body.querySelector(".nr-chart-box");
      inst = echarts.init(box, null, { renderer: "canvas" });
      echartsById.set(cid, inst);
    }
    renderCardNotices(body, data, chart);
    renderDrillBar(body, baseChart);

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
      if (val != null && val !== "" && val !== "Other") {
        const curStack = drillState.get(cid) || [];
        if (canChartDrill(baseChart, curStack)) {
          drillIntoChart(baseChart, dimCol, val);
        } else {
          toggleCrossFilter(baseChart.id, dimCol, val, baseChart.table_ref, chart.viz_type === "heatmap_v2" && !(data.grained || []).includes(dimCol) ? "" : p.time_grain_sqla || "");
        }
      }
    });
  }

  function seriesColorFor(name, idx, p) {
    const sc = p.series_config && p.series_config[name];
    if (sc && sc.color) return sc.color;
    if (p.label_colors && p.label_colors[name]) return p.label_colors[name];
    const rptCols = spec.settings && spec.settings.label_colors;
    if (rptCols && rptCols[name]) return rptCols[name];
    const pal = palette(isDark() || p.canvas_theme === "obsidian");
    return pal[idx % pal.length];
  }

  function buildLegendOption(p, seriesCount, mutedCol) {
    const orient = p.legendOrientation || (p.show_legend === false ? "off" : "auto");
    if (orient === "off" || p.show_legend === false) return { show: false, _pos: "off" };
    if (orient === "auto" && seriesCount <= 1) return { show: false, _pos: "off" };
    if (orient === "top") return { type: "scroll", top: 0, textStyle: { color: mutedCol, fontSize: 11.5 }, _pos: "top" };
    if (orient === "right") return { type: "scroll", orient: "vertical", right: 4, top: "middle", textStyle: { color: mutedCol, fontSize: 11.5 }, _pos: "right" };
    return { type: "scroll", bottom: 0, textStyle: { color: mutedCol, fontSize: 11.5 }, _pos: "bottom" };
  }

  function buildMarkLine(refLines, isHoriz, fmt, stackTotals = null, dark = false, at = null) {
    if (!Array.isArray(refLines) || !refLines.length) return undefined;
    const data = [];
    const lblPos = isHoriz ? "insideStartTop" : "insideEndTop";
    const lblBg = dark ? "rgba(17,24,39,0.88)" : "rgba(255,255,255,0.90)";
    const baseLbl = (col) => ({
      position: lblPos, distance: 4, color: col, fontSize: 11, fontWeight: 600,
      backgroundColor: lblBg, padding: [2, 6], borderRadius: 4,
    });
    for (const rl of refLines) {
      if (!rl) continue;
      const col = dark && (!rl.color || rl.color === "#dc2626") ? "#f87171" : rl.color || "#dc2626";      // (the default red, readable on dark)
      const lstyle = { color: col, width: 1.6, type: rl.style || "dashed" };
      if (rl.value === "avg" || rl.value === "median") {
        const tag = rl.label || (rl.value === "avg" ? "Avg" : "Median");
        if (Array.isArray(stackTotals) && stackTotals.length) {
          const sorted = stackTotals.slice().sort((a, b) => a - b);
          const stat = rl.value === "avg"
            ? (sorted.reduce((a, b) => a + b, 0) / sorted.length)
            : (sorted.length % 2 ? sorted[(sorted.length - 1) / 2] : (sorted[sorted.length / 2 - 1] + sorted[sorted.length / 2]) / 2);
          data.push({
            [isHoriz ? "xAxis" : "yAxis"]: stat,
            name: tag,
            lineStyle: lstyle,
            label: { ...baseLbl(col), formatter: `${tag}: ${fmt(stat)}` },
          });
        } else {
          data.push({
            type: rl.value === "avg" ? "average" : "median",
            name: tag,
            lineStyle: lstyle,
            label: { ...baseLbl(col), formatter: (d) => `${tag}: ${fmt(d.value)}` },
          });
        }
      } else if (rl.value !== "" && rl.value != null) {
        const isX = rl.axis === "x" || (rl.axis !== "y" && isHoriz);
        const event = rl.axis ? isX !== isHoriz : false;        // (a line at a place on the X axis, not at a value)
        const val = event && at ? at.place(rl.value) : Number(rl.value);
        if (val === null || isNaN(val)) continue;               // (that day or category isn't on the chart)
        const said = event ? (at && at.say ? at.say(rl.value) : String(rl.value)) : fmt(val);
        const txt = rl.label_only ? String(rl.label || "") : (rl.label ? (event ? `${rl.label}` : `${rl.label} (${said})`) : said);
        data.push({
          [isX ? "xAxis" : "yAxis"]: val,
          name: rl.label || "",
          lineStyle: { color: col, width: rl.width || 1.2, type: rl.style || "dashed", opacity: rl.opacity ?? 0.65 },
          label: { ...baseLbl(col), position: rl.position || (isX ? "insideEndTop" : lblPos), formatter: txt },
        });
      }
    }
    return data.length ? { silent: true, symbol: ["none", "none"], data } : undefined;
  }

  function applySeriesOrder(items, orderList, nameFn = (x) => x) {
    if (!Array.isArray(orderList) || !orderList.length) return items;
    const rank = new Map(orderList.map((nm, i) => [String(nm), i]));
    return items
      .map((item, idx) => {
        const key = String(nameFn(item));
        return { item, idx, r: rank.has(key) ? rank.get(key) : (1e9 + idx) };
      })
      .sort((a, b) => a.r - b.r)
      .map((x) => x.item);
  }

  function buildEChartOption(chart, data) {
    const viz = chart.viz_type;
    const p = chart.params || {};
    const cols = data.columns || [];
    const rows = data.rows || [];
    const dims = data.dimensions || [];
    const metrics = data.metrics || [];
    const obsidian = p.canvas_theme === "obsidian";
    const dark = isDark() || obsidian;
    const textCol = obsidian ? "#E2E8F0" : (dark ? "#d1d5db" : "#374151");
    const mutedCol = obsidian ? "#94A3B8" : (dark ? "#9ca3af" : "#6b7280");
    const gridLine = obsidian ? "rgba(148,163,184,0.13)" : (dark ? "rgba(255,255,255,0.08)" : "rgba(0,0,0,0.07)");
    const colors = palette(dark);          // (a dark canvas on a light page too)
    const firstMetric = metrics[0] || cols[cols.length - 1];
    const fmtSpec = p.number_format || p.y_axis_format || (data.measure_formats && data.measure_formats[firstMetric]);
    const fmt = makeFormatter(fmtSpec, p.currency_format);

    const baseTooltip = {
      backgroundColor: obsidian ? "rgba(15,23,42,0.95)" : (dark ? "#1f2937" : "#ffffff"),
      borderColor: obsidian ? "#334155" : (dark ? "#374151" : "#e5e7eb"),
      textStyle: { color: obsidian ? "#F1F5F9" : (dark ? "#f3f4f6" : "#111827"), fontSize: 12 },
    };

    // 1. Pie / Donut (M7: drop null values instead of plotting 0; B5: only fold "Other" when additive)
    if (viz === "pie") {
      let pieRows = rows.filter((r) => r[1] != null && !isNaN(Number(r[1])));
      const lim = Math.max(1, Number(p.row_limit || 15));
      if (p.other_bucket && pieRows.length > lim && isAdditiveMetric(chart, 0)) {
        const head = pieRows.slice(0, lim - 1);
        const restSum = pieRows.slice(lim - 1).reduce((acc, r) => acc + Number(r[1]), 0);
        pieRows = [...head, ["Other", restSum]];
      } else {
        pieRows = pieRows.slice(0, lim);
      }
      const orderedPieRows = (Array.isArray(p.series_order) && p.series_order.length)
        ? applySeriesOrder(pieRows, p.series_order, (r) => (r[0] == null ? "(blank)" : String(r[0])))
        : pieRows;
      const seriesData = orderedPieRows.map((r, i) => {
        const nm = r[0] == null ? "(blank)" : String(r[0]);
        const c = seriesColorFor(nm, i, p);
        return { name: nm, value: Number(r[1]), _rawX: r[0], itemStyle: { color: c } };
      });
      const showLbls = p.show_labels !== false && p.show_values !== false;
      const lblType = p.label_type || (p.show_legend === false ? "key_percent" : "percent");
      const lblFmt = (d) => {
        if (lblType === "key") return d.name;
        if (lblType === "value") return fmt(d.value);
        if (lblType === "percent") return `${d.percent}%`;
        if (lblType === "key_value") return `${d.name}: ${fmt(d.value)}`;
        if (lblType === "key_value_percent") return `${d.name}: ${fmt(d.value)} (${d.percent}%)`;
        return `${d.name}: ${d.percent}%`;
      };
      const leg = buildLegendOption(p, seriesData.length, mutedCol);
      return {
        animationDuration: 320,
        color: colors,
        tooltip: {
          ...baseTooltip,
          trigger: "item",
          formatter: (d) => `<b>${esc(d.name)}</b><br>${esc(firstMetric || "Value")}: <b>${esc(fmt(d.value))}</b> (${d.percent}%)`,
        },
        legend: leg,
        series: [{
          type: "pie",
          radius: p.donut === false ? "68%" : ["40%", "68%"],
          center: leg._pos === "right" ? ["42%", "50%"] : ["50%", leg._pos === "top" ? "55%" : "45%"],
          avoidLabelOverlap: true,
          itemStyle: { borderRadius: 4, borderColor: dark ? "#111827" : "#fff", borderWidth: 2 },
          label: { show: showLbls, color: textCol, fontSize: 11.5, formatter: lblFmt },
          labelLayout: { hideOverlap: true },
          data: seriesData,
        }],
      };
    }

    // 1b. Funnel (Conversion / Pipeline Stages; M7: skip null rows)
    if (viz === "funnel") {
      const fRows = applySeriesOrder(
        rows.filter((r) => r[1] != null && !isNaN(Number(r[1]))),
        p.series_order,
        (r) => (r[0] == null ? "(blank)" : String(r[0]))
      );
      const fData = fRows.map((r, i) => {
        const nm = r[0] == null ? "(blank)" : String(r[0]);
        return { name: nm, value: Number(r[1]), _rawX: r[0], itemStyle: { color: seriesColorFor(nm, i, p) } };
      });
      const topVal = Math.max(...fData.map((d) => d.value), 1);
      const showLbls = p.show_values !== false;
      const leg = buildLegendOption(p, fData.length, mutedCol);
      return {
        animationDuration: 320,
        color: colors,
        tooltip: {
          ...baseTooltip,
          trigger: "item",
          formatter: (d) => {
            const conv = topVal > 0 ? ((d.value / topVal) * 100).toFixed(1) : "0.0";
            return `<b>${esc(d.name)}</b><br>${esc(firstMetric || "Value")}: <b>${esc(fmt(d.value))}</b><br>Conversion vs top: <b>${conv}%</b>`;
          },
        },
        legend: leg,
        series: [{
          type: "funnel",
          left: "8%", right: leg._pos === "right" ? "26%" : "8%",
          top: leg._pos === "top" ? 36 : 12, bottom: leg._pos === "bottom" ? 36 : 12,
          minSize: "32%", maxSize: "100%",
          sort: ((p.series_order && p.series_order.length) || p.x_axis_sort_asc) ? "none" : "descending",
          gap: 3,
          itemStyle: { borderColor: dark ? "#111827" : "#ffffff", borderWidth: 1.5, borderRadius: 4 },
          label: {
            show: showLbls, position: "inside", color: "#ffffff", fontSize: 11.5, fontWeight: 600,
            textShadowColor: "rgba(0,0,0,0.45)", textShadowBlur: 4,
            formatter: (d) => {
              const conv = topVal > 0 ? Math.round((d.value / topVal) * 100) : 0;
              return `${d.name}: ${fmt(d.value)} (${conv}%)`;
            },
          },
          data: fData,
        }],
      };
    }

    // 1c. Gauge / Target Meter
    if (viz === "gauge") {
      const rawVal = rows.length && rows[0].length ? Number(rows[0][0] || 0) : 0;
      const isPctFmt = String(fmtSpec || "").includes("%");
      const gmin = p.gauge_min != null && p.gauge_min !== "" ? Number(p.gauge_min) : 0;
      const defaultMax = isPctFmt ? 1 : (rawVal > 100 ? Math.ceil(rawVal * 1.25) : 100);
      const gmax = p.gauge_max != null && p.gauge_max !== "" ? Number(p.gauge_max) : defaultMax;
      const target = p.gauge_target != null && p.gauge_target !== "" ? Number(p.gauge_target) : null;
      let arcCol = colors[0];
      if (target != null && !isNaN(target)) {
        arcCol = rawVal >= target ? "#059669" : (rawVal >= target * 0.85 ? "#d97706" : "#dc2626");
      }
      const trackCol = dark ? "rgba(255,255,255,0.10)" : "rgba(15,23,42,0.08)";
      return {
        animationDuration: 320,
        tooltip: {
          ...baseTooltip,
          formatter: () => {
            const tLine = target != null ? `<br>Target: <b>${esc(fmt(target))}</b>` : "";
            return `<b>${esc(firstMetric || chart.name)}</b><br>Current: <b>${esc(fmt(rawVal))}</b>${tLine}`;
          },
        },
        series: [{
          type: "gauge",
          startAngle: 205, endAngle: -25,
          min: gmin, max: gmax === gmin ? gmin + 1 : gmax,
          splitNumber: 4,
          radius: "88%", center: ["50%", "60%"],
          progress: { show: true, roundCap: true, width: 15, itemStyle: { color: arcCol } },
          pointer: { show: true, length: "54%", width: 5, itemStyle: { color: arcCol } },
          axisLine: { roundCap: true, lineStyle: { width: 15, color: [[1, trackCol]] } },
          axisTick: { show: false },
          splitLine: { distance: 6, length: 5, lineStyle: { width: 1.5, color: mutedCol } },
          axisLabel: { distance: 14, color: mutedCol, fontSize: 10.5, formatter: (v) => fmt(v) },
          anchor: { show: true, size: 10, itemStyle: { borderWidth: 3, borderColor: arcCol, color: dark ? "#1a2028" : "#ffffff" } },
          title: { show: true, offsetCenter: [0, "54%"], color: mutedCol, fontSize: 12 },
          detail: {
            valueAnimation: true, offsetCenter: [0, "28%"],
            fontSize: 24, fontWeight: 700, color: textCol,
            formatter: (v) => fmt(v),
          },
          data: [{ value: rawVal, name: target != null ? `Target: ${fmt(target)}` : (p.subtitle || "") }],
        }],
      };
    }

    // 1d. Treemap (1-level or 2-level hierarchy)
    if (viz === "treemap") {
      let treeData = [];
      let totalVal = 0;
      if (dims.length >= 2) {
        const groups = new Map();
        rows.forEach((r) => {
          const parent = r[0] == null ? "(blank)" : String(r[0]);
          const child = r[1] == null ? "(blank)" : String(r[1]);
          const val = Math.max(0, Number(r[2] || 0));
          totalVal += val;
          if (!groups.has(parent)) groups.set(parent, []);
          groups.get(parent).push({ name: child, value: val, _rawX: r[0] });
        });
        let gi = 0;
        for (const [parent, children] of applySeriesOrder([...groups.entries()], p.series_order, ([k]) => k)) {
          const c = seriesColorFor(parent, gi++, p);
          treeData.push({ name: parent, _rawX: parent, itemStyle: { color: c }, children });
        }
      } else {
        treeData = applySeriesOrder(rows, p.series_order, (r) => (r[0] == null ? "(blank)" : String(r[0]))).map((r, i) => {
          const nm = r[0] == null ? "(blank)" : String(r[0]);
          const val = Math.max(0, Number(r[1] || 0));
          totalVal += val;
          return { name: nm, value: val, _rawX: r[0], itemStyle: { color: seriesColorFor(nm, i, p) } };
        });
      }
      return {
        animationDuration: 320,
        color: colors,
        tooltip: {
          ...baseTooltip,
          formatter: (d) => {
            const pct = totalVal > 0 ? ((Number(d.value || 0) / totalVal) * 100).toFixed(1) : "0.0";
            return `<b>${esc(d.name)}</b><br>${esc(firstMetric || "Value")}: <b>${esc(fmt(d.value))}</b> (${pct}%)`;
          },
        },
        series: [{
          type: "treemap",
          roam: false,
          nodeClick: dims.length >= 2 ? "zoomToNode" : false,
          left: 4, right: 4, top: 4, bottom: dims.length >= 2 ? 26 : 4,
          breadcrumb: { show: dims.length >= 2, bottom: 0, itemStyle: { color: dark ? "#1f2937" : "#f1f5f9", textStyle: { color: textCol, fontSize: 11 } } },
          label: {
            show: true, color: "#ffffff", fontSize: 11.5, fontWeight: 600,
            formatter: (d) => `${d.name}\n${fmt(d.value)}`,
          },
          upperLabel: dims.length >= 2 ? { show: true, height: 22, color: "#ffffff", fontSize: 11.5, fontWeight: 700 } : { show: false },
          itemStyle: { borderColor: dark ? "#111827" : "#ffffff", borderWidth: 2, gapWidth: 2, borderRadius: 4 },
          levels: dims.length >= 2 ? [
            { itemStyle: { borderColor: dark ? "#111827" : "#ffffff", borderWidth: 2, gapWidth: 3 } },
            { colorAlpha: [0.76, 1], itemStyle: { borderColorSaturation: 0.72, gapWidth: 1, borderWidth: 1 } },
          ] : undefined,
          data: treeData,
        }],
      };
    }

    // 1e. True Numeric X-vs-Y & Bubble Scatter (supports high-density large:true, log Y, ref bands & callouts)
    if ((viz === "scatter" || viz === "echarts_timeseries_scatter") && (p.scatter_mode === "xy" || (p.x_metric && p.y_metric))) {
      const obsidian = p.canvas_theme === "obsidian";
      const sDark = dark || obsidian;
      const sText = obsidian ? "#E2E8F0" : textCol;
      const sMuted = obsidian ? "#94A3B8" : mutedCol;
      const sGrid = obsidian ? "rgba(148,163,184,0.13)" : gridLine;
      const dimCnt = dims.length;
      const xIdx = dimCnt;
      const yIdx = dimCnt + 1;
      const sIdx = cols.length > dimCnt + 2 ? dimCnt + 2 : -1;
      const xName = p.x_axis_title || cols[xIdx] || "X";
      const yName = p.y_axis_title || cols[yIdx] || "Y";
      const sName = sIdx >= 0 ? cols[sIdx] : "";
      const years = !p.x_axis_format && (/(^|_)(year|yr|jaar)$/i.test(cols[xIdx] || "") || NRFormat.looksLikeYears(rows.map((r) => r[xIdx])));        // (2020, not 2.02k)
      const xFmt = years ? (v) => String(Math.round(Number(v) * 10) / 10)
        : makeFormatter(p.x_axis_format || (data.measure_formats && data.measure_formats[cols[xIdx]]) || "SMART_NUMBER");
      const ySuffix = p.y_axis_suffix ? String(p.y_axis_suffix) : "";
      const yFmt = (v) => fmt(v) + ySuffix;
      const sFmt = sIdx >= 0 ? makeFormatter((data.measure_formats && data.measure_formats[cols[sIdx]]) || "SMART_NUMBER") : fmt;

      const highDensity = rows.length > 500 || (p.point_size != null && Number(p.point_size) < 6);
      const dotSize = Number(p.point_size || (rows.length > 5000 ? 2.6 : (rows.length > 500 ? 4.5 : 11)));
      const dotOpacity = p.point_opacity != null ? Number(p.point_opacity) : (rows.length > 5000 ? 0.52 : (rows.length > 500 ? 0.72 : 0.82));

      const sVals = sIdx >= 0 ? rows.map((r) => Math.abs(Number(r[sIdx] || 0))) : [];
      const sMin = sVals.length ? Math.min(...sVals) : 0;
      const sMax = sVals.length ? Math.max(...sVals) : 1;
      const bubblePx = (v) => {
        if (sIdx < 0) return dotSize;
        if (sMax === sMin) return 18;
        const t = Math.sqrt(Math.max(0, (Math.abs(Number(v || 0)) - sMin) / (sMax - sMin)));
        return Math.round(10 + t * 30);
      };

      const hasGroup = dimCnt >= 2;
      const groups = new Map();
      rows.forEach((r) => {
        const gKey = hasGroup ? String(r[1] == null ? "(blank)" : r[1]) : (yName || "Series");
        if (!groups.has(gKey)) groups.set(gKey, []);
        const entityVal = dimCnt >= 1 ? r[0] : "";
        const xv = NRFormat.numOrNull(r[xIdx]), yv = NRFormat.numOrNull(r[yIdx]);
        if (xv === null || yv === null) return;                              // (no value: no point, not one at 0)
        if ((p.logAxis || p.log_axis) && yv <= 0) return;
        if (highDensity && sIdx < 0) {
          groups.get(gKey).push([xv, yv, String(entityVal)]);
        } else {
          const pt = [xv, yv, sIdx >= 0 ? Number(r[sIdx] || 0) : 1];
          groups.get(gKey).push({ value: pt, name: String(entityVal), _rawX: entityVal });
        }
      });

      const refMarkLine = buildMarkLine(p.reference_lines, false, yFmt, rows.filter((r) => r[yIdx] != null).map((r) => Number(r[yIdx])), sDark,
        { place: (v) => Number(v), say: (v) => (p.x_axis_format ? xFmt(Number(v)) : String(v)) });
      const { points: annData, leaders: leaderLines } = NRFormat.notes(p.annotations,
        (x, y) => (isNaN(Number(x)) || isNaN(Number(y)) ? null : [Number(x), Number(y)]), { dark: sDark, obsidian, grid: sGrid });

      const sList = [];
      let gi = 0;
      for (const [gName, pts] of applySeriesOrder([...groups.entries()], p.series_order, ([k]) => k)) {
        const col = seriesColorFor(gName, gi++, p);
        const sCfg = (p.series_config && p.series_config[gName]) || {};
        const op = sCfg.opacity != null ? Number(sCfg.opacity) : dotOpacity;
        const sz = sCfg.size != null ? Number(sCfg.size) : dotSize;
        // Use crisp anti-aliased circles up to 60k points (large:true switches ECharts to blocky rectangles)
        const isLarge = highDensity && sIdx < 0 && pts.length > 60000;
        const sObj = {
          name: gName,
          type: "scatter",
          symbol: "circle",
          large: isLarge,
          progressive: 12000,
          progressiveThreshold: 15000,
          hoverLayerThreshold: 60000,
          symbolSize: (sIdx >= 0) ? ((val) => bubblePx(val[2])) : sz,
          itemStyle: {
            color: col,
            opacity: op,
            borderColor: highDensity ? "transparent" : (sDark ? "#111827" : "#ffffff"),
            borderWidth: highDensity ? 0 : 1.5,
          },
          emphasis: highDensity ? { disabled: true } : { scale: 1.18 },
          label: (!highDensity && (p.show_values || p.show_value)) ? { show: true, position: "top", formatter: (d) => d.name, color: sMuted, fontSize: 10.5 } : undefined,
          labelLayout: highDensity ? undefined : { hideOverlap: true },
          data: pts,
        };
        sList.push(sObj);
      }
      // Dedicated silent overlay series for reference lines, leader connectors & callouts (always rendered crisp above all dots!)
      if (refMarkLine || leaderLines.length || annData.length) {
        const combinedLines = [];
        if (refMarkLine && Array.isArray(refMarkLine.data)) combinedLines.push(...refMarkLine.data);
        if (leaderLines.length) combinedLines.push(...leaderLines);
        const overlay = {
          name: "",
          type: "scatter",
          silent: true,
          legendHoverLink: false,
          tooltip: { show: false },
          z: 10,
          data: [],
        };
        if (combinedLines.length) {
          overlay.markLine = { symbol: ["none", "none"], silent: true, animation: false, data: combinedLines };
        }
        if (annData.length) {
          overlay.markPoint = { silent: true, animation: false, z: 12, data: annData };
        }
        sList.push(overlay);
      }
      const leg = buildLegendOption(p, sList.filter((s) => s.name).length, sText);
      if (leg.show) {
        leg.itemStyle = { opacity: 1 };
      }
      if (obsidian && leg.show) {
        leg.textStyle = { color: "#E2E8F0", fontSize: 12.5, fontWeight: 500 };
        leg.itemWidth = 10;
        leg.itemHeight = 10;
        leg.itemGap = 20;
        leg.icon = "circle";
      }
      const isLogY = !!(p.logAxis || p.log_axis);
      return {
        backgroundColor: obsidian ? "#0B1020" : undefined,
        animationDuration: highDensity ? 0 : 320,
        color: colors,
        tooltip: {
          ...baseTooltip,
          backgroundColor: obsidian ? "rgba(15,23,42,0.94)" : baseTooltip.backgroundColor,
          borderColor: obsidian ? "#334155" : baseTooltip.borderColor,
          textStyle: { color: obsidian ? "#F1F5F9" : baseTooltip.textStyle.color, fontSize: 12 },
          trigger: "item",
          formatter: (d) => {
            const v = d.value || [];
            const title = (highDensity && sIdx < 0 && v[2]) ? v[2] : (d.name || d.seriesName);
            const lines = [`<b>${esc(title)}</b>`];
            if (hasGroup) lines.push(`${esc(humanize(dims[1]))}: <b>${esc(d.seriesName)}</b>`);
            lines.push(`${esc(xName)}: <b>${esc(xFmt(v[0]))}</b>`);
            lines.push(`${esc(yName)}: <b>${esc(yFmt(v[1]))}</b>`);
            if (sIdx >= 0) lines.push(`${esc(sName)}: <b>${esc(sFmt(v[2]))}</b>`);
            return lines.join("<br>");
          },
        },
        legend: leg,
        grid: { left: 34, right: leg._pos === "right" ? 130 : 28, top: leg._pos === "top" ? 44 : 20, bottom: (leg._pos === "bottom" ? 44 : 20) + 24, containLabel: true },
        xAxis: {
          type: "value", scale: true,
          min: p.x_min != null ? Number(p.x_min) : undefined,
          max: p.x_max != null ? Number(p.x_max) : undefined,
          name: xName, nameLocation: "middle", nameGap: 30,
          nameTextStyle: { color: sMuted, fontSize: 12, fontWeight: 500 },
          axisLine: { lineStyle: { color: sGrid } },
          splitLine: { lineStyle: { color: sGrid } },
          axisLabel: {
            color: sMuted, fontSize: 11.5,
            showMinLabel: p.x_min == null ? undefined : false,
            showMaxLabel: p.x_max == null ? undefined : false,
            formatter: (v) => xFmt(v),
          },
        },
        yAxis: {
          type: isLogY ? "log" : "value", scale: true,
          min: p.y_min != null ? Number(p.y_min) : undefined,
          max: p.y_max != null ? Number(p.y_max) : undefined,
          name: yName, nameLocation: "middle", nameGap: 74,
          nameTextStyle: { color: sMuted, fontSize: 12, fontWeight: 500 },
          axisLine: { lineStyle: { color: sGrid } },
          splitLine: { lineStyle: { color: sGrid } },
          minorSplitLine: isLogY ? { show: true, lineStyle: { color: obsidian ? "rgba(148,163,184,0.055)" : "rgba(148,163,184,0.08)" } } : undefined,
          axisLabel: { color: sMuted, fontSize: 11.5, formatter: (v) => yFmt(v) },
        },
        series: sList,
      };
    }

    // 2. Heatmap (M7: skip null cells; supports perceptual/diverging ramps, obsidian canvas & luminance-contrast labels)
    if (viz === "heatmap_v2") {
      const validRows = rows.filter((r) => r[2] != null && !isNaN(Number(r[2])));
      const rawXs = [...new Set(rows.map((r) => String(r[0] == null ? "" : r[0])))];
      const rawYs = [...new Set(rows.map((r) => String(r[1] == null ? "" : r[1])))];
      const xs = NRFormat.ordered(rawXs, p.x_order);
      const ys = NRFormat.ordered(rawYs, p.y_order);
      const vals = validRows.map((r) => Number(r[2]));
      let vmin = p.heatmap_min != null ? Number(p.heatmap_min) : (vals.length ? Math.min(...vals) : 0);
      let vmax = p.heatmap_max != null ? Number(p.heatmap_max) : (vals.length ? Math.max(...vals) : 1);
      if (p.heatmap_center != null) {
        const ctr = Number(p.heatmap_center);
        const half = Math.max(Math.abs(vmax - ctr), Math.abs(ctr - vmin), 0.1);
        vmin = ctr - half;
        vmax = ctr + half;
      }
      const span = vmax === vmin ? 1 : (vmax - vmin);
      const RAMPS = NRFormat.ramps(dark, obsidian);
      const rampColors = RAMPS[String(p.heatmap_ramp || "teal")] || RAMPS.teal;

      const hmSuffix = p.heatmap_suffix ? String(p.heatmap_suffix) : "";
      const hmDec = p.heatmap_decimals != null ? Number(p.heatmap_decimals) : null;
      const hmFmt = (v) => {
        if (v == null || isNaN(Number(v))) return "";
        const n = Number(v);
        if (hmDec != null) return n.toFixed(hmDec) + hmSuffix;
        return fmt(n) + hmSuffix;
      };

      const showLbls = p.show_values === true || p.show_value === true || (p.show_values !== false && p.show_value !== false && validRows.length <= 260);
      const lblSize = xs.length >= 24 ? 8.5 : (xs.length > 16 ? 9.5 : 10.5);
      const cellBorder = obsidian ? "#0B1020" : (dark ? "#111827" : "#ffffff");
      const widest = vals.map(hmFmt).reduce((a, b) => (b.length > a.length ? b : a), "");
      const points = validRows.map((r) => {
        const v = Number(r[2]);
        const norm = (v - vmin) / span;
        const txtCol = NRFormat.inkOn(NRFormat.rampAt(rampColors, norm));
        return {
          value: [xs.indexOf(String(r[0] == null ? "" : r[0])), ys.indexOf(String(r[1] == null ? "" : r[1])), v],
          label: showLbls ? { color: txtCol, fontWeight: 600 } : undefined,
        };
      });
      return {
        backgroundColor: obsidian ? "#0B1020" : undefined,
        animationDuration: 280,
        tooltip: {
          ...baseTooltip,
          position: "top",
          formatter: (d) => `${esc(xs[d.value[0]])} × ${esc(ys[d.value[1]])}<br><b>${esc(hmFmt(d.value[2]))}</b>`,
        },
        grid: {
          left: p.y_axis_title ? 48 : 18,
          right: 22,
          top: 16,
          bottom: p.x_axis_title ? 74 : 52,
          containLabel: true,
        },
        xAxis: {
          type: "category", data: xs,
          name: p.x_axis_title || "", nameLocation: "middle", nameGap: 28,
          nameTextStyle: { color: mutedCol, fontSize: 12, fontWeight: 500 },
          axisLine: { lineStyle: { color: gridLine } },
          axisTick: { show: false },
          axisLabel: { color: mutedCol, fontSize: xs.length > 20 ? 10 : 11, interval: xs.length > 12 ? "auto" : 0, rotate: xs.length > 26 ? 35 : 0 },
          splitArea: { show: false },
        },
        yAxis: {
          type: "category", data: ys,
          name: p.y_axis_title || "", nameLocation: "middle", nameGap: 44,
          nameTextStyle: { color: mutedCol, fontSize: 12, fontWeight: 500 },
          axisLine: { lineStyle: { color: gridLine } },
          axisTick: { show: false },
          axisLabel: { color: obsidian ? "#E2E8F0" : mutedCol, fontSize: ys.length > 24 ? 10 : 11.5, interval: ys.length > 16 ? "auto" : 0 },
          splitArea: { show: false },
        },
        visualMap: {
          min: vmin, max: vmax === vmin ? vmin + 1 : vmax, calculable: false, orient: "horizontal", left: "center", bottom: 2,
          itemWidth: 14, itemHeight: 220,
          text: [hmFmt(vmax), hmFmt(vmin)],
          textStyle: { color: mutedCol, fontSize: 11.5 },
          inRange: { color: rampColors },
        },
        series: [{
          type: "heatmap", data: points,
          itemStyle: { borderColor: cellBorder, borderWidth: xs.length >= 24 ? 0.8 : 1.5, borderRadius: xs.length >= 24 ? 1 : 3 },
          label: { show: showLbls, fontSize: lblSize, formatter: (d) => hmFmt(d.value[2]) },
          // the numbers when they all fit their cells, else none (the tooltip has them), at every size the card gets
          labelLayout: (d) => (d.rect && NRFormat.textWidth(widest, lblSize) + 3 > d.rect.width ? { x: -9999, y: -9999 } : {}),
        }],
      };
    }

    // 2b. Horizontal Dumbbell / Range Chart (e.g. 2015 vs 2025 clean electricity share + delta)
    if ((viz === "echarts_timeseries_bar" || viz === "bar") && p.dumbbell_mode && dims.length >= 1 && metrics.length >= 2) {
      const m1Idx = dims.length;
      const m2Idx = dims.length + 1;
      const lbls = Array.isArray(p.dumbbell_labels) && p.dumbbell_labels.length >= 2
        ? p.dumbbell_labels
        : [cols[m1Idx] || "Start", cols[m2Idx] || "End"];
      const ySuffix = p.y_axis_suffix ? String(p.y_axis_suffix) : "";
      const vFmt = (v) => fmt(v) + ySuffix;
      const ordRows = rows.slice().reverse();
      const cats = ordRows.map((r) => String(r[0] == null ? "" : r[0]));
      const own = p.label_colors || {};
      const c1 = own[lbls[0]] || own[cols[m1Idx]] || "#94A3B8";
      const c2 = own[lbls[1]] || own[cols[m2Idx]] || (dark ? "#22D3EE" : "#0891B2");
      const axis = NRFormat.rangeAxis(rows.flatMap((r) => [NRFormat.numOrNull(r[m1Idx]), NRFormat.numOrNull(r[m2Idx])]), ySuffix);
      const negCol = "#F43F5E";

      const end = (r, at) => NRFormat.numOrNull(r[at]);                      // (null: that end has no value, so it isn't drawn)
      const at = (v) => (v === null ? "-" : v);
      const segData = ordRows.map((r, i) => [i, at(end(r, m1Idx)), at(end(r, m2Idx))]);
      const s1Data = ordRows.map((r, i) => ({ value: [at(end(r, m1Idx)), i], name: cats[i] }));
      const s2Data = ordRows.map((r, i) => {
        const v1 = end(r, m1Idx), v2 = end(r, m2Idx);
        if (v1 === null || v2 === null) return { value: [at(v2), i], name: cats[i], itemStyle: { color: c2 }, label: { show: false } };
        const diff = v2 - v1;
        const isNeg = diff < 0;
        const dTxt = NRFormat.changeText(diff, ySuffix, fmt);
        return {
          value: [v2, i],
          name: cats[i],
          itemStyle: { color: isNeg ? negCol : c2 },
          label: {
            show: true,
            position: isNeg ? "left" : "right",
            distance: 9,
            formatter: dTxt,
            color: isNeg ? "#FB7185" : (obsidian ? "#67E8F9" : dark ? "#5EEAD4" : "#0F766E"),
            fontSize: 11,
            fontWeight: 700,
          },
        };
      });

      return {
        backgroundColor: obsidian ? "#0B1020" : undefined,
        animationDuration: 300,
        tooltip: {
          ...baseTooltip,
          trigger: "axis",
          axisPointer: { type: "shadow" },
          formatter: (items) => {
            if (!items || !items.length) return "";
            const idx = items[0].dataIndex;
            const r = ordRows[idx];
            if (!r) return "";
            const v1 = end(r, m1Idx), v2 = end(r, m2Idx), say = (v) => esc(v === null ? "no value" : vFmt(v));
            return `<b>${esc(cats[idx])}</b><br>${esc(lbls[0])}: <b>${say(v1)}</b><br>${esc(lbls[1])}: <b>${say(v2)}</b>` +
              (v1 === null || v2 === null ? "" : `<br>Change: <b>${esc(NRFormat.changeText(v2 - v1, ySuffix, fmt))}</b>`);
          },
        },
        legend: {
          show: true, top: 2, itemGap: 24,
          data: [
            { name: lbls[0], icon: "circle", itemStyle: { color: obsidian ? "#0B1020" : "#fff", borderColor: c1, borderWidth: 2 } },
            { name: lbls[1], icon: "circle", itemStyle: { color: c2 } },
          ],
          textStyle: { color: obsidian ? "#E2E8F0" : textCol, fontSize: 12.5, fontWeight: 500 },
        },
        grid: { left: 24, right: 64, top: 38, bottom: p.x_axis_title ? 46 : 26, containLabel: true },
        xAxis: {
          type: "value",
          min: p.x_min != null ? Number(p.x_min) : axis.min,
          max: p.x_max != null ? Number(p.x_max) : axis.max,
          name: p.x_axis_title || "", nameLocation: "middle", nameGap: 28,
          nameTextStyle: { color: mutedCol, fontSize: 12, fontWeight: 500 },
          axisLine: { lineStyle: { color: gridLine } },
          splitLine: { lineStyle: { color: gridLine } },
          axisLabel: { color: mutedCol, fontSize: 11.5, formatter: (v) => (axis.percent && v > 100 ? "" : vFmt(v)) },
        },
        yAxis: {
          type: "category", data: cats,
          axisLine: { show: false }, axisTick: { show: false },
          splitLine: { show: true, lineStyle: { color: obsidian ? "rgba(148,163,184,0.06)" : "rgba(0,0,0,0.04)" } },
          axisLabel: { color: obsidian ? "#E2E8F0" : textCol, fontSize: 11.5, fontWeight: 500 },
        },
        series: [
          {
            type: "custom",
            silent: true,
            z: 2,
            renderItem: (_params, api) => {
              const yIdx = api.value(0), v1 = api.value(1), v2 = api.value(2);
              if (!Number.isFinite(v1) || !Number.isFinite(v2)) return null;
              const p1 = api.coord([v1, yIdx]);
              const p2 = api.coord([v2, yIdx]);
              const strokeCol = v2 < v1 ? negCol : c2;
              return {
                type: "line",
                shape: { x1: p1[0], y1: p1[1], x2: p2[0], y2: p2[1] },
                style: { stroke: strokeCol, lineWidth: 2.6, opacity: 0.72 },
              };
            },
            data: segData,
          },
          {
            name: lbls[0],
            type: "scatter",
            symbol: "circle",
            symbolSize: 9,
            z: 4,
            itemStyle: { color: obsidian ? "#0B1020" : "#ffffff", borderColor: c1, borderWidth: 2.2 },
            data: s1Data,
          },
          {
            name: lbls[1],
            type: "scatter",
            symbol: "circle",
            symbolSize: 10.5,
            z: 5,
            itemStyle: { color: c2, borderColor: obsidian ? "#0B1020" : "#ffffff", borderWidth: 1.4 },
            data: s2Data,
          },
        ],
      };
    }

    // 3. Bar, Line, Area, Combo (Bar + Line), Scatter
    const grain = p.time_grain_sqla || "";
    const isCombo = viz === "combo";
    const isBarViz = viz === "echarts_timeseries_bar" || viz === "bar";
    const isHoriz = isBarViz && p.orientation === "horizontal";
    const isStacked = !isCombo && (p.stack === "Stack" || p.stack === true || p.stack === "percent" || p.stack_percent);
    const isPercent = !isCombo && (p.stack === "percent" || !!p.stack_percent);
    const isLog = !!(p.logAxis || p.log_axis) && !isPercent;
    const baseEType = isBarViz ? "bar"
      : (viz === "echarts_timeseries_scatter" || viz === "scatter") ? "scatter"
      : isCombo ? "bar" : "line";
    const isArea = viz === "echarts_area" || viz === "area";
    const showVal = !!(p.show_values || p.show_value);

    const sampleXs = rows.slice(0, 20).map((r) => dims.length ? r[0] : null).filter((x) => x != null);
    const allTemporal = sampleXs.length > 0 && sampleXs.every((x) => parseIsoUtcMs(x) !== null);
    const useTimeAxis = allTemporal && !isHoriz && baseEType !== "bar";

    const fmt2 = makeFormatter(p.y_axis_2_format || fmtSpec, p.y_axis_2_format ? null : p.currency_format);
    const seriesFmts = new Map();

    let categories = [];
    let rawCats = [];
    let seriesList = [];
    let hasY2 = false;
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
      let keptSeries = seriesNames;
      if (sLim > 0 && seriesNames.length > sLim) {
        // H9: Rank series by total magnitude descending so top-N keeps the largest series, not first-seen
        const totalsBySeries = new Map(seriesNames.map((sn) => [sn, 0]));
        for (const entry of catMap.values()) {
          for (const sn of seriesNames) {
            const v = entry.vals[sn];
            if (v != null && !isNaN(v)) totalsBySeries.set(sn, totalsBySeries.get(sn) + Math.abs(v));
          }
        }
        keptSeries = seriesNames.slice().sort((a, b) => (totalsBySeries.get(b) || 0) - (totalsBySeries.get(a) || 0)).slice(0, sLim);
      }
      keptSeries = applySeriesOrder(keptSeries, p.series_order);
      const entries = applySeriesOrder([...catMap.values()], p.x_order, (x) => String(x.rawX == null ? "(blank)" : x.rawX));
      rawCats = entries.map((x) => x.rawX);
      categories = rawCats.map((v) => fmtDateLabel(v, grain));
      const dense = rawCats.length > 40;
      const totals = isPercent ? entries.map((entry) =>
        keptSeries.reduce((acc, sn) => acc + Math.abs(Number(entry.vals[sn] || 0)), 0) || 1
      ) : null;

      seriesList = keptSeries.map((sn, si) => {
        const sc = (p.series_config && p.series_config[sn]) || {};
        const stype = sc.type === "line" ? "line" : (sc.type === "bar" ? "bar" : baseEType);
        const yIdx = (!isHoriz && Number(sc.yAxisIndex) === 1) ? 1 : 0;
        if (yIdx === 1) hasY2 = true;
        const sFmt = sc.d3NumberFormat ? makeFormatter(sc.d3NumberFormat) : (yIdx === 1 ? fmt2 : fmt);
        seriesFmts.set(sn, sFmt);
        const col = seriesColorFor(sn, si, p);
        return {
          name: sn,
          type: stype,
          yAxisIndex: isHoriz ? 0 : yIdx,
          stack: isStacked ? "total" : undefined,
          areaStyle: isArea ? { opacity: isStacked ? 0.55 : 0.22 } : undefined,
          connectNulls: false,
          showSymbol: stype === "line" ? !dense : true,
          smooth: stype === "line" ? (dense ? 0 : 0.15) : false,
          barMaxWidth: 42,
          symbolSize: stype === "scatter" ? 10 : 6,
          itemStyle: { color: col },
          lineStyle: stype === "line" ? { color: col, width: isStacked && isArea ? 1.2 : 2.2 } : undefined,
          label: showVal ? {
            show: true, position: isHoriz ? "right" : "top", color: mutedCol, fontSize: 11,
            formatter: (d) => {
              const yv = Array.isArray(d.value) ? d.value[1] : d.value;
              return isPercent ? `${Math.round(yv)}%` : sFmt(yv);
            },
          } : undefined,
          data: entries.map((entry, idx) => {
            const rawV = entry.vals[sn];
            const yv = rawV == null ? (isStacked && isArea ? 0 : null) : safeY(isPercent ? (rawV / totals[idx]) * 100 : rawV);
            return useTimeAxis ? { value: [parseIsoUtcMs(entry.rawX), yv], _rawX: entry.rawX } : { value: yv, _rawX: entry.rawX };
          }),
        };
      });
    } else {
      const dimCount = dims.length;
      rawCats = rows.map((r) => dimCount ? r[0] : "");
      categories = rawCats.map((v) => fmtDateLabel(v, grain));
      const dense = rawCats.length > 40;
      const mIndices = applySeriesOrder(cols.map((c, idx) => ({ name: c, idx })).slice(dimCount), p.series_order, (m) => m.name);
      const rowTotals = isPercent ? rows.map((r) =>
        mIndices.reduce((acc, m) => acc + Math.abs(Number(r[m.idx] || 0)), 0) || 1
      ) : null;

      seriesList = mIndices.map((m, mi) => {
        const sc = (p.series_config && p.series_config[m.name]) || {};
        const defaultComboType = isCombo ? (mi === 0 ? "bar" : "line") : baseEType;
        const stype = sc.type === "line" ? "line" : (sc.type === "bar" ? "bar" : defaultComboType);
        const defaultYIdx = (isCombo && mi > 0 && sc.yAxisIndex === undefined) ? 1 : Number(sc.yAxisIndex || 0);
        const yIdx = (!isHoriz && defaultYIdx === 1) ? 1 : 0;
        if (yIdx === 1) hasY2 = true;
        const sFmt = sc.d3NumberFormat ? makeFormatter(sc.d3NumberFormat) : (yIdx === 1 ? fmt2 : (data.measure_formats && data.measure_formats[m.name] ? makeFormatter(data.measure_formats[m.name]) : fmt));
        seriesFmts.set(m.name, sFmt);
        const col = seriesColorFor(m.name, mi, p);
        return {
          name: m.name,
          type: stype,
          yAxisIndex: isHoriz ? 0 : yIdx,
          stack: isStacked ? "total" : undefined,
          areaStyle: (isArea && stype === "line") ? { opacity: 0.22 } : undefined,
          connectNulls: false,
          showSymbol: stype === "line" ? !dense : true,
          smooth: stype === "line" ? (dense ? 0 : 0.15) : false,
          barMaxWidth: 42,
          symbolSize: stype === "scatter" ? 10 : 6,
          itemStyle: { color: col },
          lineStyle: stype === "line" ? { color: col, width: 2.2 } : undefined,
          label: showVal ? {
            show: true, position: isHoriz ? "right" : "top", color: mutedCol, fontSize: 11,
            formatter: (d) => {
              const yv = Array.isArray(d.value) ? d.value[1] : d.value;
              return isPercent ? `${Math.round(yv)}%` : sFmt(yv);
            },
          } : undefined,
          data: rows.map((r, i) => {
            const rawV = r[m.idx];
            const yv = rawV == null ? null : safeY(isPercent ? (Number(rawV) / rowTotals[i]) * 100 : Number(rawV));
            return useTimeAxis ? { value: [parseIsoUtcMs(rawCats[i]), yv], _rawX: rawCats[i] } : { value: yv, _rawX: rawCats[i] };
          }),
        };
      });
    }

    if (isHoriz) {
      categories = categories.slice().reverse();
      seriesList = seriesList.map((s) => ({ ...s, data: s.data.slice().reverse() }));
    }

    const at = {
      place: (v) => NRFormat.xPlace(v, { time: useTimeAxis, raw: rawCats, labels: rawCats.map((c) => fmtDateLabel(c, grain)), reversed: isHoriz }),
      say: (v) => (allTemporal ? fmtDateLabel(v, grain) : String(v)),
    };
    // Attach Reference / Target Lines onto series 0 (using stacked bar totals when stacked!)
    if (seriesList.length && Array.isArray(p.reference_lines) && p.reference_lines.length) {
      let stackTotals = null;
      if (isStacked && seriesList.length > 1) {
        const nPts = seriesList[0].data.length;
        stackTotals = [];
        for (let i = 0; i < nPts; i++) {
          let sum = 0, any = false;
          for (const s of seriesList) {
            const pt = s.data[i];
            const v = pt && typeof pt === "object" ? (Array.isArray(pt.value) ? pt.value[1] : pt.value) : pt;
            if (v != null && !isNaN(Number(v))) { sum += Number(v); any = true; }
          }
          if (any) stackTotals.push(sum);
        }
      }
      const ml = buildMarkLine(p.reference_lines, isHoriz, fmt, stackTotals, dark, at);
      if (ml) seriesList[0].markLine = ml;
    }

    let spanDays = 0;
    if (allTemporal && rawCats.length >= 2) {
      const tsList = rawCats.map(parseIsoUtcMs).filter((t) => t !== null);
      if (tsList.length >= 2) spanDays = (Math.max(...tsList) - Math.min(...tsList)) / 86400000;
    }

    const xAxisFmt = p.x_axis_format ? makeFormatter(p.x_axis_format) : null;
    const fmtCatTick = (v) => {
      if (xAxisFmt && v != null && v !== "" && !isNaN(Number(v))) return xAxisFmt(Number(v));
      return String(v).length > 22 ? String(v).slice(0, 20) + "…" : v;
    };

    let catAxis;
    if (useTimeAxis) {
      catAxis = {
        type: "time",
        name: p.x_axis_title || "",
        nameLocation: "middle",
        nameGap: 26,
        nameTextStyle: { color: mutedCol, fontSize: 11.5, fontWeight: 500 },
        axisLine: { lineStyle: { color: gridLine } },
        axisLabel: {
          color: mutedCol, fontSize: 11.5, hideOverlap: true,
          formatter: spanDays > 540
            ? { year: "{yyyy}", month: "{MMM} {yyyy}", day: "{MMM} {d}" }
            : (spanDays > 45
              ? { year: "{yyyy}", month: "{MMM} {yy}", day: "{MMM} {d}" }
              : { year: "{yyyy}", month: "{MMM} {d}", day: "{MMM} {d}", hour: "{MMM} {d} {HH}:00" }),
        },
      };
    } else {
      const denseMultiYearBar = allTemporal && !isHoriz && spanDays > 540 && categories.length > 24;
      const denseNumericYears = !allTemporal && !isHoriz && categories.length > 15 && categories.every((c) => /^\d{4}$/.test(String(c).trim()));
      const rotDeg = (!isHoriz && !denseMultiYearBar && !denseNumericYears && categories.length > 8) ? 30 : 0;
      catAxis = {
        type: "category",
        data: categories,
        name: isHoriz ? (p.y_axis_title || "") : (p.x_axis_title || ""),
        nameLocation: "middle",
        nameGap: isHoriz ? 54 : (rotDeg > 0 ? 44 : 28),
        nameTextStyle: { color: mutedCol, fontSize: 11.5, fontWeight: 500 },
        axisLine: { lineStyle: { color: gridLine } },
        axisLabel: {
          color: mutedCol, fontSize: 11.5, hideOverlap: true,
          rotate: rotDeg,
          interval: denseNumericYears ? ((_i, v) => Number(v) % 10 === 0 || Number(v) === Number(categories[categories.length - 1])) : "auto",
          formatter: denseMultiYearBar
            ? (_v, idx) => { const raw = rawCats[idx]; const m = raw && String(raw).match(/^(\d{4})/); return m ? m[1] : String(_v); }
            : (denseNumericYears ? (v) => String(v) : fmtCatTick),
        },
      };
    }

    const bounds = Array.isArray(p.y_axis_bounds) ? p.y_axis_bounds : [null, null];
    const yMinRaw = (p.y_min !== undefined && p.y_min !== "" && p.y_min !== null) ? p.y_min : bounds[0];
    const yMaxRaw = (p.y_max !== undefined && p.y_max !== "" && p.y_max !== null) ? p.y_max : bounds[1];
    const truncY = !!(p.truncateYAxis || p.truncate_y_axis) || (baseEType === "line" && yMinRaw == null && !isStacked && !isArea);
    const valAxis = {
      type: isLog ? "log" : "value",
      logBase: isLog ? 10 : undefined,
      name: isHoriz ? (p.x_axis_title || "") : (p.y_axis_title || ""),
      nameLocation: "middle",
      nameGap: isHoriz ? 26 : 48,
      nameTextStyle: { color: mutedCol, fontSize: 11.5, fontWeight: 500 },
      scale: isLog ? true : (truncY && yMinRaw == null && !isPercent),
      min: yMinRaw != null && yMinRaw !== "" && (!isLog || Number(yMinRaw) > 0) ? Number(yMinRaw) : (isPercent ? 0 : undefined),
      max: yMaxRaw != null && yMaxRaw !== "" && (!isLog || Number(yMaxRaw) > 0) ? Number(yMaxRaw) : (isPercent ? 100 : undefined),
      splitLine: { lineStyle: { color: gridLine } },
      axisLabel: { color: mutedCol, fontSize: 11.5, formatter: (v) => isPercent ? `${v}%` : fmt(v) },
    };

    const yAxisOut = (!isHoriz && hasY2) ? [
      valAxis,
      {
        type: "value",
        name: p.y_axis_2_title || "",
        nameLocation: "middle",
        nameGap: 44,
        nameTextStyle: { color: mutedCol, fontSize: 11.5, fontWeight: 500 },
        scale: true,
        min: p.y2_min != null && p.y2_min !== "" ? Number(p.y2_min) : undefined,
        max: p.y2_max != null && p.y2_max !== "" ? Number(p.y2_max) : undefined,
        splitLine: { show: false },
        axisLabel: { color: mutedCol, fontSize: 11.5, formatter: (v) => fmt2(v) },
      },
    ] : (isHoriz ? catAxis : valAxis);

    const leg = buildLegendOption(p, seriesList.length, obsidian ? "#E2E8F0" : mutedCol);
    if (obsidian && leg.show) {
      leg.textStyle = { color: "#E2E8F0", fontSize: 12.5, fontWeight: 500 };
      leg.itemGap = 20;
    }
    const noted = NRFormat.notes(p.annotations, (x, y) => {
      const k = at.place(x), v = Number(y);
      return k === null || isNaN(v) ? null : (isHoriz ? [v, k] : [k, v]);
    }, { dark, obsidian, grid: gridLine });
    if (noted.points.length) {
      seriesList = [...seriesList, {
        name: "", type: "scatter", silent: true, tooltip: { show: false }, z: 10, data: [],
        markPoint: { silent: true, animation: false, z: 12, data: noted.points },
        ...(noted.leaders.length ? { markLine: { symbol: ["none", "none"], silent: true, animation: false, data: noted.leaders } } : {}),
      }];
    }
    const hasXTitle = !!p.x_axis_title;
    return {
      backgroundColor: obsidian ? "#0B1020" : undefined,
      animationDuration: 320,
      useUTC: true,
      color: colors,
      tooltip: {
        ...baseTooltip,
        trigger: baseEType === "scatter" ? "item" : "axis",
        axisPointer: { type: (baseEType === "bar" || isCombo) ? "shadow" : "line" },
        formatter: (params) => {
          const items = Array.isArray(params) ? params : [params];
          if (!items.length) return "";
          const first = items[0];
          const rawX = first.data && typeof first.data === "object" && first.data._rawX !== undefined ? first.data._rawX : null;
          const headTxt = (allTemporal && rawX != null)
            ? fmtDateLabel(rawX, grain)
            : (xAxisFmt && rawX != null && rawX !== "" && !isNaN(Number(rawX)))
              ? xAxisFmt(Number(rawX))
              : (first.axisValueLabel || first.name || "");
          const head = `<b>${esc(headTxt)}</b>`;
          const lines = items
            .map((it) => {
              const yv = Array.isArray(it.value) ? it.value[1] : it.value;
              if (yv == null) return null;
              const sf = seriesFmts.get(it.seriesName) || fmt;
              return `${it.marker} ${esc(it.seriesName)}: <b>${esc(isPercent ? Number(yv).toFixed(1) + "%" : sf(yv))}</b>`;
            })
            .filter(Boolean);
          return [head, ...lines].join("<br>");
        },
      },
      legend: leg,
      grid: {
        left: p.y_axis_title ? 46 : 12,
        right: leg._pos === "right" ? 112 : (hasY2 ? (p.y_axis_2_title ? 24 : 16) : 16),
        top: leg._pos === "top" ? 36 : 14,
        bottom: (leg._pos === "bottom" ? 34 : 12) + (hasXTitle ? (catAxis.axisLabel && catAxis.axisLabel.rotate ? 34 : 18) : 0),
        containLabel: true,
      },
      xAxis: isHoriz ? valAxis : catAxis,
      yAxis: yAxisOut,
      series: seriesList,
    };
  }

  function renderPivotTable(body, chart, data) {
    const p = chart.params || {};
    const cols = data.columns || [];
    const rows = data.rows || [];
    const dims = data.dimensions || [];
    const rowCols = (p.groupbyRows && p.groupbyRows.length ? p.groupbyRows : (dims.length ? [dims[0]] : []))
      .map((c) => (typeof c === "string" ? c : c.column_name));
    const colCols = (p.groupbyColumns && p.groupbyColumns.length ? p.groupbyColumns : (dims.length > 1 ? [dims[1]] : []))
      .map((c) => (typeof c === "string" ? c : c.column_name));
    const baseFmt = makeFormatter(p.valueFormat || p.y_axis_format, p.currency_format);
    const useHeat = !!p.pivot_heatmap;
    if (!rows.length) {
      body.innerHTML = `<div class="nr-nodata">No data</div>`;
      return;
    }
    const rIdxs = rowCols.map((n) => cols.indexOf(n)).filter((i) => i >= 0);
    const cIdxs = colCols.map((n) => cols.indexOf(n)).filter((i) => i >= 0);
    const dimIdxSet = new Set([...rIdxs, ...cIdxs]);
    // B4: Render ALL measure columns (not just cols.length - 1!)
    const mIdxs = cols.map((_, i) => i).filter((i) => !dimIdxSet.has(i));
    if (!mIdxs.length) mIdxs.push(cols.length - 1);

    const mFmts = mIdxs.map((mi) => {
      const mName = cols[mi];
      const mf = data.measure_formats && data.measure_formats[mName];
      return mf && !p.valueFormat && !p.y_axis_format ? makeFormatter(mf, p.currency_format) : baseFmt;
    });
    const mAdditive = mIdxs.map((_, k) => isAdditiveMetric(chart, k));
    const anyAdditive = mAdditive.some(Boolean);
    const showTotals = (p.show_totals !== false) && anyAdditive;

    const rowKeys = [], rowSet = new Set();
    const colKeys = [], colSet = new Set();
    const grid = new Map();
    const rowRawFirst = new Map();
    const maxAbsByM = mIdxs.map(() => 0);

    for (const r of rows) {
      const rk = rIdxs.map((i) => r[i] == null ? "" : String(r[i])).join(" · ");
      const ck = cIdxs.length ? cIdxs.map((i) => r[i] == null ? "" : String(r[i])).join(" · ") : "";
      if (!rowSet.has(rk)) { rowSet.add(rk); rowKeys.push(rk); rowRawFirst.set(rk, rIdxs.length ? r[rIdxs[0]] : rk); }
      if (!colSet.has(ck)) { colSet.add(ck); colKeys.push(ck); }
      mIdxs.forEach((mi, k) => {
        const v = r[mi];
        grid.set(`${rk}|||${ck}|||${k}`, v);
        if (typeof v === "number" && !isNaN(v)) maxAbsByM[k] = Math.max(maxAbsByM[k], Math.abs(v));
      });
    }

    // Build flat display columns: (ck, mPos)
    const dispCols = [];
    for (const ck of colKeys) {
      mIdxs.forEach((mi, k) => {
        const label = ck ? (mIdxs.length > 1 ? `${ck} · ${cols[mi]}` : ck) : cols[mi];
        dispCols.push({ ck, k, mi, label });
      });
    }

    const colTotals = dispCols.map((dc) => {
      if (!mAdditive[dc.k]) return null;
      let s = 0, any = false;
      for (const rk of rowKeys) {
        const v = grid.get(`${rk}|||${dc.ck}|||${dc.k}`);
        if (typeof v === "number" && !isNaN(v)) { s += v; any = true; }
      }
      return any ? s : null;
    });

    // Row totals only when single-measure additive + >1 column group
    const showRowTotal = showTotals && mIdxs.length === 1 && mAdditive[0] && colKeys.length > 1;
    const rowTotals = new Map();
    let grandTotal = 0;
    if (showRowTotal) {
      for (const rk of rowKeys) {
        let rt = 0;
        for (const ck of colKeys) {
          const v = grid.get(`${rk}|||${ck}|||0`);
          if (typeof v === "number" && !isNaN(v)) { rt += v; grandTotal += v; }
        }
        rowTotals.set(rk, rt);
      }
    }

    const headTitle = rowCols.map(humanize).join(" / ") || "Row";
    const totalLbl = data.truncated ? "Total (shown)" : "Total";
    const tfootHtml = showTotals ? `<tfoot><tr><td><b>${esc(totalLbl)}</b></td>${dispCols.map((dc, di) => {
      const tv = colTotals[di];
      return `<td class="num"${tv == null ? ' title="Summed total omitted for non-additive metric"' : ""}>${tv == null ? "–" : esc(mFmts[dc.k](tv))}</td>`;
    }).join("")}${showRowTotal ? `<td class="num nr-pivot-total">${esc(mFmts[0](grandTotal))}</td>` : ""}</tr></tfoot>` : "";

    body.innerHTML = `<div class="nr-tbl-wrap"><table class="nr-tbl nr-pivot">
      <thead><tr><th>${esc(headTitle)}</th>${dispCols.map((dc) => `<th class="num">${esc(dc.label)}</th>`).join("")}${showRowTotal ? `<th class="num nr-pivot-total">${esc(totalLbl)}</th>` : ""}</tr></thead>
      <tbody>${rowKeys.map((rk, ri) => `<tr class="${rIdxs.length ? "is-clickable" : ""}" data-pri="${ri}"><td><b>${esc(rk)}</b></td>${dispCols.map((dc) => {
        const v = grid.get(`${rk}|||${dc.ck}|||${dc.k}`);
        let st = "";
        if (useHeat && typeof v === "number" && !isNaN(v) && maxAbsByM[dc.k] > 0) {
          const alpha = Math.max(5, Math.min(34, Math.round((Math.abs(v) / maxAbsByM[dc.k]) * 32)));
          st = ` style="background:color-mix(in srgb, var(--nr-primary, var(--accent)) ${alpha}%, transparent)"`;
        }
        return `<td class="num"${st}${typeof v === "number" ? ` title="${esc(v.toLocaleString())}"` : ""}>${v == null ? "–" : esc(mFmts[dc.k](v))}</td>`;
      }).join("")}${showRowTotal ? `<td class="num nr-pivot-total">${esc(mFmts[0](rowTotals.get(rk)))}</td>` : ""}</tr>`).join("")}</tbody>
      ${tfootHtml}
    </table></div>`;

    if (rIdxs.length) {
      body.querySelectorAll("tbody tr[data-pri]").forEach((tr) => {
        tr.onclick = () => {
          const rk = rowKeys[Number(tr.dataset.pri)];
          if (rk != null) toggleCrossFilter(chart.id, rowCols[0], rowRawFirst.get(rk), chart.table_ref, (data.grained || []).includes(rowCols[0]) ? (chart.params || {}).time_grain_sqla || "" : "");
        };
      });
    }
  }

  function renderTable(body, chart, data, opts = {}) {
    const p = chart.params || {};
    const allCols = data.columns || [];
    const allRows = data.rows || [];
    const dims = data.dimensions || [];
    const colCfg = p.column_config || {};
    const showBars = !!p.show_cell_bars;
    const showTotals = !!p.show_totals;
    const condRules = Array.isArray(p.conditional_formatting) ? p.conditional_formatting : [];

    // Filter out hidden columns (column_config[c].visible === false)
    const visIdxs = allCols.map((c, i) => ((colCfg[c] && colCfg[c].visible === false) ? -1 : i)).filter((i) => i >= 0);
    const cols = visIdxs.map((i) => allCols[i]);
    const displayLabels = cols.map((c) => NRFormat.heading(colCfg[c], c));

    const isNum = visIdxs.map((origI) => allRows.some((r) => typeof r[origI] === "number"));
    const maxNum = visIdxs.map((origI, vi) => isNum[vi] ? Math.max(...allRows.map((r) => Math.abs(Number(r[origI] || 0))), 1) : 1);
    const smartFmt = makeFormatter("SMART_NUMBER");
    const plainColRe = /^(year|yr|id|.*_id|.*_order|order|rank|port|hour|day|month)$/i;

    const fmts = visIdxs.map((origI, vi) => {
      const c = allCols[origI];
      const cc = colCfg[c] || {};
      const mFmt = cc.d3NumberFormat || (origI >= dims.length ? p.y_axis_format : null) || (data.measure_formats && data.measure_formats[c]);
      if (mFmt || cc.currencyFormat || (origI >= dims.length && p.currency_format)) {
        return makeFormatter(mFmt, cc.currencyFormat || p.currency_format);
      }
      if (!isNum[vi]) return (v) => (v == null ? "" : String(v));
      if (dims.length > 0 && origI >= dims.length) return smartFmt;
      if (plainColRe.test(c) || (dims.length > 0 && origI < dims.length)) {
        return (v) => (v == null ? "–" : Number(v).toLocaleString());
      }
      return (v) => {
        if (v == null) return "–";
        const n = Number(v);
        if (isNaN(n)) return String(v);
        return Math.abs(n) >= 100000 ? smartFmt(n) : (Number.isInteger(n) ? n.toLocaleString() : n.toLocaleString(undefined, { maximumFractionDigits: 2 }));
      };
    });

    const alignCls = cols.map((c, vi) => {
      const ha = colCfg[c] && colCfg[c].horizontalAlign;
      if (ha === "left" || ha === "center" || ha === "right") return `align-${ha}`;
      return isNum[vi] ? "num" : "";
    });

    if (p.show_header === false && allRows.length === 1 && cols.length === 1) {
      const v = allRows[0][visIdxs[0]];
      const rule = isNum[0] ? evalCondRules(condRules, v, cols[0]) : null;
      body.innerHTML = `<div class="nr-callout${isNum[0] ? " is-num" : ""}"></div>`;
      body.firstChild.textContent = fmts[0](v);
      if (rule) body.firstChild.style.color = rule.colorScheme;
      return;
    }

    let sortCol = -1, sortAsc = true, query = "", pageIdx = 0, pageSize = 100;
    body.innerHTML = `<div class="nr-tbl-wrap">
      ${allRows.length > 12 ? `<div class="nr-tbl-tools"><input type="search" class="nr-tbl-search" placeholder="Filter rows…"><small class="muted">${allRows.length.toLocaleString()} rows</small></div>` : ""}
      <table class="nr-tbl"><thead${p.show_header === false ? " hidden" : ""}><tr></tr></thead><tbody></tbody>${showTotals ? "<tfoot></tfoot>" : ""}</table>
      <div class="nr-tbl-pager" hidden></div>
    </div>`;

    const theadRow = body.querySelector("thead tr");
    const tbody = body.querySelector("tbody");
    const tfoot = body.querySelector("tfoot");
    const pager = body.querySelector(".nr-tbl-pager");
    const searchInput = body.querySelector(".nr-tbl-search");

    function drawRows() {
      let view = allRows;
      if (query) {
        const q = query.toLowerCase();
        view = allRows.filter((r) => visIdxs.some((oi) => r[oi] != null && String(r[oi]).toLowerCase().includes(q)));
      }
      if (sortCol >= 0) {
        const oi = visIdxs[sortCol];
        view = view.slice().sort((a, b) => {
          const av = a[oi], bv = b[oi];
          if (av == null && bv == null) return 0;
          if (av == null) return 1;
          if (bv == null) return -1;
          const cmp = (typeof av === "number" && typeof bv === "number") ? (av - bv) : String(av).localeCompare(String(bv));
          return sortAsc ? cmp : -cmp;
        });
      }
      if (!view.length) {
        tbody.innerHTML = `<tr><td colspan="${Math.max(1, cols.length)}" class="muted" style="text-align:center;padding:18px">No matching rows</td></tr>`;
        if (tfoot) tfoot.innerHTML = "";
        if (pager) pager.hidden = true;
        return;
      }
      const totalPages = pageSize > 0 ? Math.max(1, Math.ceil(view.length / pageSize)) : 1;
      if (pageIdx >= totalPages) pageIdx = totalPages - 1;
      const start = pageSize > 0 ? pageIdx * pageSize : 0;
      const pageRows = pageSize > 0 ? view.slice(start, start + pageSize) : view;

      tbody.innerHTML = pageRows.map((r, ri) => `<tr class="${dims.length && !opts.isFocus ? "is-clickable" : ""}" data-ri="${start + ri}">${
        visIdxs.map((oi, vi) => {
          const v = r[oi];
          const txt = esc(fmts[vi](v));
          const fullTitle = (isNum[vi] && typeof v === "number") ? ` title="${esc(v.toLocaleString(undefined, { maximumFractionDigits: 4 }))}"` : "";
          const rule = isNum[vi] ? evalCondRules(condRules, v, cols[vi]) : null;
          let styleAttr = "";
          if (rule) {
            if (rule.target === "text") styleAttr = ` style="color:${cssColor(rule.colorScheme)};font-weight:600"`;
            else styleAttr = ` style="background:color-mix(in srgb, ${cssColor(rule.colorScheme)} 16%, transparent)"`;
          }
          if (showBars && isNum[vi] && typeof v === "number") {
            const pct = Math.min(100, Math.round((Math.abs(v) / maxNum[vi]) * 100));
            return `<td class="${alignCls[vi]}"${fullTitle}${styleAttr}><div class="nr-bar-cell"><span class="nr-bar-fill" style="width:${pct}%"></span><span class="nr-bar-txt">${txt}</span></div></td>`;
          }
          return `<td class="${alignCls[vi]}"${fullTitle}${styleAttr}>${txt}</td>`;
        }).join("")
      }</tr>`).join("");

      if (pager) {
        if (view.length > 50) {
          pager.hidden = false;
          const endIdx = Math.min(view.length, start + pageRows.length);
          pager.innerHTML = `<span>Showing ${(start + 1).toLocaleString()}–${endIdx.toLocaleString()} of ${view.length.toLocaleString()}</span>
            <span class="nr-tbl-pager-nav">
              <select class="nr-pager-sel" aria-label="Rows per page">
                <option value="50"${pageSize === 50 ? " selected" : ""}>50 / page</option>
                <option value="100"${pageSize === 100 ? " selected" : ""}>100 / page</option>
                <option value="0"${pageSize === 0 ? " selected" : ""}>All</option>
              </select>
              <button type="button" class="nr-pager-btn" data-pdir="-1"${pageIdx <= 0 || pageSize === 0 ? " disabled" : ""}>‹ Prev</button>
              <button type="button" class="nr-pager-btn" data-pdir="1"${pageIdx >= totalPages - 1 || pageSize === 0 ? " disabled" : ""}>Next ›</button>
            </span>`;
          pager.querySelector(".nr-pager-sel").onchange = (e) => { pageSize = Number(e.target.value); pageIdx = 0; drawRows(); };
          pager.querySelectorAll(".nr-pager-btn").forEach((b) => {
            b.onclick = () => { pageIdx = Math.max(0, Math.min(totalPages - 1, pageIdx + Number(b.dataset.pdir))); drawRows(); };
          });
        } else {
          pager.hidden = true;
        }
      }

      if (tfoot) {
        const isPartial = !!(data.truncated || (query && view.length < allRows.length));
        const totalTitle = isPartial ? "Total (shown)" : "Total";
        tfoot.innerHTML = `<tr>${visIdxs.map((oi, vi) => {
          if (vi === 0 && !isNum[vi]) return `<td>${esc(totalTitle)}</td>`;
          if (!isNum[vi]) return `<td></td>`;
          const c = allCols[oi];
          const mPos = oi - dims.length;
          // B5: Auto-default to "sum" ONLY for additive metrics (SUM/COUNT) or raw non-id numeric cols; non-additive metrics default to "none"
          const explicitAgg = colCfg[c] && colCfg[c].totalAgg;
          const autoAdditive = dims.length === 0 ? !plainColRe.test(c) : (mPos >= 0 && isAdditiveMetric(chart, mPos));
          const agg = explicitAgg || (autoAdditive ? "sum" : "none");
          if (agg === "none") return `<td class="${alignCls[vi]}"></td>`;
          const nums = view.map((r) => r[oi]).filter((x) => typeof x === "number" && !isNaN(x));
          if (!nums.length) return `<td class="${alignCls[vi]}">–</td>`;
          let totalVal = 0;
          if (agg === "avg") totalVal = nums.reduce((a, b) => a + b, 0) / nums.length;
          else if (agg === "min") totalVal = Math.min(...nums);
          else if (agg === "max") totalVal = Math.max(...nums);
          else if (agg === "count") totalVal = nums.length;
          else totalVal = nums.reduce((a, b) => a + b, 0);
          return `<td class="${alignCls[vi]}" title="${esc(totalVal.toLocaleString(undefined, { maximumFractionDigits: 4 }))}">${esc(fmts[vi](totalVal))}</td>`;
        }).join("")}</tr>`;
      }

      if (dims.length && !opts.isFocus) {
        tbody.querySelectorAll("tr[data-ri]").forEach((tr) => {
          tr.onclick = () => {
            const r = view[Number(tr.dataset.ri)];
            if (r && r[0] != null) toggleCrossFilter(chart.id, dims[0], r[0], chart.table_ref, "");
          };
        });
      }
    }

    cols.forEach((origCol, vi) => {
      const th = document.createElement("th");
      if (alignCls[vi]) th.className = alignCls[vi];
      th.textContent = displayLabels[vi];
      th.title = canWrite ? `${displayLabels[vi]} (click to sort, double-click to rename)` : "Click to sort";
      th.onclick = () => {
        if (th.querySelector(".nr-th-inline")) return;
        if (sortCol === vi) sortAsc = !sortAsc;
        else { sortCol = vi; sortAsc = !isNum[vi]; }
        theadRow.querySelectorAll("th").forEach((x, idx) => {
          x.textContent = displayLabels[idx] + (idx === sortCol ? (sortAsc ? " ↑" : " ↓") : "");
        });
        drawRows();
      };
      if (canWrite && !opts.isFocus && chart.viz_type === "table") {
        th.ondblclick = (e) => {
          e.stopPropagation();
          startInlineColHeaderEdit(th, chart, origCol);
        };
      }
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

  // ── Layout Drag, Drop & Resize (Warm Cache!) ──────────────────────────────

  let dragChartId = null;

  function wireCardDrag(card, head, cid) {
    head.setAttribute("draggable", "true");
    head.addEventListener("dragstart", (e) => {
      if (!editMode || e.target.closest("button, input, .nr-card-actions")) {
        e.preventDefault();
        return;
      }
      dragChartId = cid;
      card.classList.add("is-dragging");
      shell.classList.add("nr-dragging-card");
      document.getElementById("nr-canvas")?.classList.add("nr-dragging-card");
      e.dataTransfer.effectAllowed = "move";
      e.dataTransfer.setData("text/plain", String(cid));
    });
    head.addEventListener("dragend", () => {
      dragChartId = null;
      shell.classList.remove("nr-dragging-card");
      document.getElementById("nr-canvas")?.classList.remove("nr-dragging-card");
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
        if (cur.length && used + s.width > 12) { out.push(cur); cur = []; used = 0; }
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
      if (idx >= 0) { row.splice(idx, 0, moved); break; }
    }
    spec.rows = reflowRows(spec.rows);
    saveLayout();
  }

  function makeRowDropZone(insertRowIdx) {
    const dz = document.createElement("div");
    dz.className = "nr-row-dropzone";
    dz.dataset.insertRow = String(insertRowIdx);
    dz.innerHTML = `<span class="nr-row-dropzone-lbl">Drop here for new row</span>`;
    dz.addEventListener("dragover", (e) => {
      if (!editMode || dragChartId == null) return;
      e.preventDefault();
      e.stopPropagation();
      dz.classList.add("nr-drop-over");
    });
    dz.addEventListener("dragleave", () => dz.classList.remove("nr-drop-over"));
    dz.addEventListener("drop", (e) => {
      if (!editMode || dragChartId == null) return;
      e.preventDefault();
      e.stopPropagation();
      dz.classList.remove("nr-drop-over");
      insertAsNewRow(dragChartId, insertRowIdx);
    });
    return dz;
  }

  function insertAsNewRow(srcId, insertRowIdx) {
    const rows = spec.rows || [];
    const srcRowIdx = rows.findIndex((r) => r.some((s) => s.chart_id === srcId));
    const srcWasSole = srcRowIdx >= 0 && rows[srcRowIdx].length === 1;
    let adjIdx = insertRowIdx;
    if (srcWasSole && srcRowIdx < insertRowIdx) adjIdx -= 1;
    const moved = extractSlot(srcId);
    adjIdx = Math.max(0, Math.min(adjIdx, (spec.rows || []).length));
    spec.rows.splice(adjIdx, 0, [moved]);
    spec.rows = reflowRows(spec.rows);
    saveLayout();
  }

  function moveCardRow(srcId, delta) {
    const rows = spec.rows || [];
    const rIdx = rows.findIndex((r) => r.some((s) => s.chart_id === srcId));
    if (rIdx < 0) return;
    if (delta < 0) {
      // If card shares its row, lift it into a new row right above; if alone, move it above the preceding row
      insertAsNewRow(srcId, rows[rIdx].length > 1 ? rIdx : Math.max(0, rIdx - 1));
    } else {
      insertAsNewRow(srcId, rows[rIdx].length > 1 ? rIdx + 1 : Math.min(rows.length, rIdx + 2));
    }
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
        if (isDraft) { setDraftSize(card, curCols, curH); return; }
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

  function saveLayout(settingsPatch) {
    const rowsSnapshot = deepClone(spec.rows);
    const patchSnapshot = settingsPatch ? deepClone(settingsPatch) : null;
    return enqueueSave(async () => {
      const payload = { rows: rowsSnapshot };
      if (spec.updated_at != null) payload.expected_updated_at = spec.updated_at;
      if (patchSnapshot) payload.settings = patchSnapshot;
      try {
        const r = await fetch(`${baseUrl}/layout`, {
          method: "PUT",
          headers: { "Content-Type": "application/json" },
          body: JSON.stringify(payload),
        });
        const d = await r.json();
        if (r.status === 409) {
          handleSaveConflict(d);
          return false;
        }
        if (!r.ok) {
          toast(d.error || "Could not save layout", "error");
          return false;
        }
        if (saveQueueDepth <= 1) {
          spec = d.spec;
          renderCanvas(true);
        } else if (d.spec && d.spec.updated_at != null) {
          spec.updated_at = d.spec.updated_at;
        }
        return true;
      } catch (_e) {
        toast("Could not save layout", "error");
        return false;
      }
    });
  }

  // ── Streamlined 3-Tab Pro Chart Inspector ─────────────────────────────────

  const drawer = document.getElementById("nr-drawer");
  const slicerDrawer = document.getElementById("nr-slicer-drawer");
  const form = document.getElementById("nr-chart-form");
  let nameTouched = false;
  let editState = null;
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
    if (short === "gauge") return { width: 4, height: 34 };
    if (short === "table" || short === "pivot_table_v2") return { width: 12, height: 50 };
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
    if (fmtState.kind === "num") return { d3Fmt: fmtState.compact ? ".3~s" : `,.${fmtState.dec}f`, curFmt: null };
    if (fmtState.kind === "USD") return { d3Fmt: fmtState.compact ? "$.3~s" : `$,.${fmtState.dec}f`, curFmt: null };
    if (fmtState.kind === "EUR") return { d3Fmt: fmtState.compact ? ".3~s" : `,.${fmtState.dec}f`, curFmt: { symbol: "EUR", symbolPosition: "prefix" } };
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
    } else if (fmt === "EUR" || cur === "EUR" || fmt.startsWith("€")) {
      fmtState.kind = "EUR";
      const m = fmt.match(/\.([0-6])f$/);
      if (m) fmtState.dec = Number(m[1]);
      else if (/s$/i.test(fmt)) fmtState.compact = true;
      else if (fmt === "EUR") fmtState.dec = 2;
      else { customInput.value = fmt; advFold.open = true; }
    } else if (fmt === "USD" || cur === "USD" || fmt.startsWith("$")) {
      fmtState.kind = "USD";
      const m = fmt.match(/\.([0-6])f$/);
      if (m) fmtState.dec = Number(m[1]);
      else if (/s$/i.test(fmt)) fmtState.compact = true;
      else if (fmt === "USD") fmtState.dec = 2;
      else { customInput.value = fmt; advFold.open = true; }
    } else if (fmt.endsWith("%")) {
      const m = fmt.match(/^,?\.([0-6])%$/);
      if (m) { fmtState.kind = "pct"; fmtState.dec = Number(m[1]); }
      else { customInput.value = fmt; advFold.open = true; }
    } else if (/^,?\.([0-6])f$/.test(fmt)) {
      fmtState.kind = "num";
      fmtState.dec = Number(fmt.match(/\.([0-6])f$/)[1]);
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
    sub.hidden = !(!custom && fmtState.kind !== "auto");
    document.getElementById("nr-wrap-compact").hidden = fmtState.kind === "pct";
    document.getElementById("nr-f-fmt-compact").checked = fmtState.compact;
    const decDisabled = fmtState.compact && fmtState.kind !== "pct";
    document.querySelectorAll("#nr-fmt-dec .nr-pill").forEach((b) => {
      b.disabled = decDisabled;
      b.classList.toggle("active", Number(b.dataset.fdec) === fmtState.dec && !b.disabled);
    });
    const decInput = document.getElementById("nr-f-fmt-dec");
    if (decInput) {
      decInput.disabled = decDisabled;
      if (document.activeElement !== decInput) decInput.value = String(fmtState.dec);
    }
    const { d3Fmt, curFmt } = formatStateToSpec();
    const f = makeFormatter(d3Fmt, curFmt);
    const sampleVal = (fmtState.kind === "pct" || d3Fmt.includes("%"))
      ? 0.148
      : ((fmtState.kind === "auto" || fmtState.compact || /s$/i.test(d3Fmt)) ? 1234567.89 : 1234.56);
    const prev = document.getElementById("nr-fmt-preview");
    if (prev) prev.textContent = f(sampleVal);
  }

  // ── Multi-Measure Field Wells (with Inline Rename, Formula & Combo Controls) ──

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
          return { kind: "sql", sqlExpression: m.sqlExpression, label: m.label || m.sqlExpression, orig: deepClone(m), expanded: false };
        }
        const colName = (m.column && m.column.column_name) || (typeof m.column === "string" ? m.column : "");
        return {
          kind: "simple",
          agg: String(m.aggregate || "SUM").toUpperCase(),
          col: colName,
          customLabel: m.label || "",
          origLabel: m.label || "",
          origCol: colName,
          origAgg: String(m.aggregate || "SUM").toUpperCase(),
          expanded: false,
        };
      }
      return { kind: "simple", agg: "COUNT", col: "", origLabel: "Count" };
    });
  }

  function metricDisplayName(mr) {
    if (mr.kind === "measure") return mr.name;
    if (mr.kind === "sql") return (mr.label || mr.sqlExpression || "Formula").trim();
    if (mr.customLabel && mr.customLabel.trim()) return mr.customLabel.trim();
    if (mr.agg === "COUNT" && !mr.col) return mr.origLabel || "Count";
    if (!mr.col) return "Count";
    return (mr.origLabel && mr.origCol === mr.col && mr.origAgg === mr.agg)
      ? mr.origLabel
      : `${AGG_LABELS.find(([k]) => k === mr.agg)?.[1] || mr.agg} ${humanize(mr.col)}`;
  }

  function renderMetricRows() {
    const list = document.getElementById("nr-metrics-list");
    if (!list || !editState) return;
    const cols = (editState.colInfo && editState.colInfo.columns) || [];
    const measures = (editState.colInfo && editState.colInfo.measures) || [];
    const v = document.getElementById("nr-f-viz").value;
    const multiAllowed = v === "bar" || v === "line" || v === "area" || v === "combo" || v === "scatter" || v === "table" || v === "pivot_table_v2";
    const addBtn = document.getElementById("nr-add-metric");
    if (addBtn) addBtn.hidden = !multiAllowed;

    const rows = multiAllowed ? editState.metricRows : editState.metricRows.slice(0, 1);
    const showComboControls = v === "combo" || ((v === "bar" || v === "line" || v === "area") && rows.length > 1);
    list.innerHTML = "";

    rows.forEach((mr, idx) => {
      const card = document.createElement("div");
      card.className = "nr-metric-card";
      const row = document.createElement("div");
      row.className = "nr-metric-row";

      if (mr.kind === "sql") {
        const pill = document.createElement("div");
        pill.className = "nr-metric-sql-pill";
        pill.title = mr.sqlExpression || "SQL formula";
        pill.innerHTML = `<span class="nr-fx-tag">fx</span><span class="nr-metric-sql-lbl">${esc(mr.label || mr.sqlExpression || "New formula")}</span>`;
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

        if (!isSaved && mr.col && ![...colSel.options].some((o) => o.value === mr.col)) {
          colSel.innerHTML += `<option value="${esc(mr.col)}" selected>${esc(humanize(mr.col))}</option>`;
        } else if (isSaved && ![...colSel.options].some((o) => o.value === `measure:${mr.name}`)) {
          colSel.innerHTML = `<option value="measure:${esc(mr.name)}" selected>fx  ${esc(humanize(mr.name))}</option>` + colSel.innerHTML;
        }

        aggSel.addEventListener("change", () => {
          mr.agg = aggSel.value;
          mr.customLabel = "";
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
              customLabel: "",
              origLabel: (mr.origCol === val && mr.origAgg === nextAgg) ? (mr.origLabel || "") : "",
              origCol: mr.origCol,
              origAgg: mr.origAgg,
              expanded: mr.expanded,
            };
          }
          renderMetricRows();
          if (!nameTouched) suggestTitle();
          triggerLivePreview();
        });

        row.append(aggSel, colSel);
      }

      // Edit label / SQL toggle
      if (mr.kind !== "measure") {
        const ed = document.createElement("button");
        ed.type = "button";
        ed.className = "nr-row-ed";
        ed.textContent = "✎";
        ed.title = mr.kind === "sql" ? "Edit formula & label" : "Rename series / column label";
        ed.onclick = () => { mr.expanded = !mr.expanded; renderMetricRows(); };
        row.append(ed);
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
      card.append(row);

      // Expandable inline Label + SQL Formula editor
      if (mr.expanded && mr.kind !== "measure") {
        const extra = document.createElement("div");
        extra.className = "nr-metric-extra";
        const lblInp = document.createElement("input");
        lblInp.type = "text";
        lblInp.placeholder = "Display label (e.g. Net Revenue)";
        lblInp.value = mr.kind === "sql" ? (mr.label || "") : (mr.customLabel || mr.origLabel || "");
        lblInp.oninput = () => {
          if (mr.kind === "sql") mr.label = lblInp.value;
          else mr.customLabel = lblInp.value;
          triggerLivePreview();
        };
        extra.append(lblInp);

        if (mr.kind === "sql") {
          const sqlInp = document.createElement("input");
          sqlInp.type = "text";
          sqlInp.placeholder = "SUM(profit) / NULLIF(SUM(amount), 0)";
          sqlInp.spellcheck = false;
          sqlInp.value = mr.sqlExpression || "";
          sqlInp.oninput = () => {
            mr.sqlExpression = sqlInp.value;
            mr.orig = null;
            triggerLivePreview();
          };
          extra.append(sqlInp);
        }
        card.append(extra);
      }

      // Combo & Dual Y-axis micro-controls (0ms Tier-1!)
      if (showComboControls) {
        const sName = metricDisplayName(mr);
        const sc = editState.seriesConfig[sName] || {};
        const curType = sc.type || (v === "combo" ? (idx === 0 ? "bar" : "line") : (v === "bar" ? "bar" : "line"));
        const curAxis = sc.yAxisIndex !== undefined ? Number(sc.yAxisIndex) : (v === "combo" && idx > 0 ? 1 : 0);

        const micro = document.createElement("div");
        micro.className = "nr-metric-micro";

        if (v === "combo") {
          const tg = document.createElement("div");
          tg.className = "nr-micro-group";
          [["bar", "Bar"], ["line", "Line"]].forEach(([tk, tl]) => {
            const b = document.createElement("button");
            b.type = "button";
            b.className = "nr-micro-btn" + (curType === tk ? " active" : "");
            b.textContent = tl;
            b.onclick = () => {
              editState.seriesConfig[sName] = { ...(editState.seriesConfig[sName] || {}), type: tk };
              renderMetricRows();
              syncAxesAccordionUI();
              triggerLivePreview();
            };
            tg.append(b);
          });
          micro.append(tg);
        } else {
          const sp = document.createElement("span");
          sp.className = "muted";
          sp.style.fontSize = "11px";
          sp.textContent = "Y-axis";
          micro.append(sp);
        }

        const ag = document.createElement("div");
        ag.className = "nr-micro-group";
        [[0, "Left (Y1)"], [1, "Right (Y2)"]].forEach(([ak, al]) => {
          const b = document.createElement("button");
          b.type = "button";
          b.className = "nr-micro-btn" + (curAxis === ak ? " active" : "");
          b.textContent = al;
          b.onclick = () => {
            editState.seriesConfig[sName] = { ...(editState.seriesConfig[sName] || {}), yAxisIndex: ak };
            renderMetricRows();
            syncAxesAccordionUI();
            triggerLivePreview();
          };
          ag.append(b);
        });
        micro.append(ag);
        card.append(micro);
      }

      list.append(card);
    });
  }

  function compileMetricRow(mr) {
    if (mr.kind === "measure") return mr.name;
    if (mr.kind === "sql") {
      if (mr.orig) return deepClone(mr.orig);
      const expr = (mr.sqlExpression || "").trim() || "COUNT(*)";
      return { expressionType: "SQL", sqlExpression: expr, label: (mr.label || expr).trim() };
    }
    const lbl = metricDisplayName(mr);
    if (mr.agg === "COUNT" && !mr.col) {
      return { expressionType: "SQL", sqlExpression: "COUNT(*)", label: lbl };
    }
    if (!mr.col) return { expressionType: "SQL", sqlExpression: "COUNT(*)", label: "Count" };
    return { expressionType: "SIMPLE", column: { column_name: mr.col }, aggregate: mr.agg, label: lbl };
  }

  // ── Format Accordions: Columns, Axes/Y2, Colors, Ref Lines, Cond Format ──

  function renderColumnsConfigUI() {
    const list = document.getElementById("nr-columns-cfg-list");
    const badge = document.getElementById("nr-badge-columns");
    if (!list || !editState) return;
    const dataCols = (editState.latestPreviewData && editState.latestPreviewData.columns) || [];
    const fallbackCols = (editState.colInfo && editState.colInfo.columns || []).map((c) => c.name);
    const cols = dataCols.length ? dataCols : fallbackCols;

    let customCount = 0;
    list.innerHTML = "";
    if (!cols.length) {
      list.innerHTML = `<p class="muted small" style="margin:0">Run preview to configure table columns.</p>`;
      badge.textContent = "";
      return;
    }

    const showTotals = document.getElementById("nr-f-totals").checked;
    cols.forEach((col) => {
      const cfg = editState.colConfigs[col] || {};
      if (cfg.label || cfg.d3NumberFormat || cfg.horizontalAlign || cfg.visible === false || cfg.totalAgg) customCount++;

      const item = document.createElement("div");
      item.className = "nr-cfg-item";

      const head = document.createElement("div");
      head.className = "nr-cfg-item-head";
      head.innerHTML = `<span class="nr-cfg-col-orig" title="${esc(col)}">${esc(col)}</span>`;
      const visLbl = document.createElement("label");
      visLbl.className = "nr-check";
      visLbl.style.fontSize = "11px";
      const visCb = document.createElement("input");
      visCb.type = "checkbox";
      visCb.checked = cfg.visible !== false;
      visCb.onchange = () => {
        editState.colConfigs[col] = { ...(editState.colConfigs[col] || {}), visible: visCb.checked };
        if (visCb.checked) delete editState.colConfigs[col].visible;
        updateAccordionBadges();
        triggerLivePreview();
      };
      visLbl.append(visCb, document.createTextNode("Show"));
      head.append(visLbl);

      const g1 = document.createElement("div");
      g1.className = "nr-cfg-grid";
      const nameInp = document.createElement("input");
      nameInp.type = "text";
      nameInp.placeholder = `Header (${col})`;
      nameInp.value = cfg.label || "";
      nameInp.oninput = () => {
        editState.colConfigs[col] = { ...(editState.colConfigs[col] || {}) };
        if (nameInp.value) editState.colConfigs[col].label = nameInp.value.trim() || " ";
        else delete editState.colConfigs[col].label;
        updateAccordionBadges();
        triggerLivePreview();
      };

      const alignSel = document.createElement("select");
      alignSel.innerHTML = `<option value="">Align</option><option value="left">Left</option><option value="center">Center</option><option value="right">Right</option>`;
      alignSel.value = cfg.horizontalAlign || "";
      alignSel.onchange = () => {
        editState.colConfigs[col] = { ...(editState.colConfigs[col] || {}) };
        if (alignSel.value) editState.colConfigs[col].horizontalAlign = alignSel.value;
        else delete editState.colConfigs[col].horizontalAlign;
        updateAccordionBadges();
        triggerLivePreview();
      };
      g1.append(nameInp, alignSel);

      const g2 = document.createElement("div");
      g2.className = showTotals ? "nr-row-2" : "";
      const fmtSel = document.createElement("select");
      fmtSel.innerHTML = `<option value="">Format: Inherit</option><option value="SMART_NUMBER">Auto (1.2M)</option><option value=",.0f">1,234</option><option value=",.2f">1,234.56</option><option value="$,.0f">$1,234</option><option value="$,.2f">$1,234.56</option><option value="$.3~s">$1.2M</option><option value="€,.0f">€1,234</option><option value="EUR">€ 1,234.56</option><option value=".1%">12.3%</option>`;
      fmtSel.value = (cfg.currencyFormat && cfg.currencyFormat.symbol === "EUR") ? "EUR" : (cfg.d3NumberFormat || "");
      fmtSel.onchange = () => {
        editState.colConfigs[col] = { ...(editState.colConfigs[col] || {}) };
        delete editState.colConfigs[col].currencyFormat;
        if (fmtSel.value === "EUR") {
          editState.colConfigs[col].d3NumberFormat = ",.2f";
          editState.colConfigs[col].currencyFormat = { symbol: "EUR", symbolPosition: "prefix" };
        } else if (fmtSel.value) {
          editState.colConfigs[col].d3NumberFormat = fmtSel.value;
        } else {
          delete editState.colConfigs[col].d3NumberFormat;
        }
        updateAccordionBadges();
        triggerLivePreview();
      };
      g2.append(fmtSel);

      if (showTotals) {
        const totSel = document.createElement("select");
        totSel.innerHTML = `<option value="">Total: Sum</option><option value="avg">Total: Avg</option><option value="min">Total: Min</option><option value="max">Total: Max</option><option value="count">Total: Count</option><option value="none">Total: None</option>`;
        totSel.value = cfg.totalAgg || "";
        totSel.onchange = () => {
          editState.colConfigs[col] = { ...(editState.colConfigs[col] || {}) };
          if (totSel.value) editState.colConfigs[col].totalAgg = totSel.value;
          else delete editState.colConfigs[col].totalAgg;
          triggerLivePreview();
        };
        g2.append(totSel);
      }

      item.append(head, g1, g2);
      list.append(item);
    });
    badge.textContent = customCount ? `${customCount} custom` : "";
  }

  function renderSeriesColorsUI() {
    const list = document.getElementById("nr-series-colors-list");
    if (!list || !editState) return;
    const v = document.getElementById("nr-f-viz").value;
    const smode = document.getElementById("nr-f-smode") ? document.getElementById("nr-f-smode").value : "category";
    const data = editState.latestPreviewData;
    let rawNames = [];
    if ((v === "pie" || v === "funnel" || v === "treemap") && data && data.rows) {
      rawNames = [...new Set(data.rows.map((r) => String(r[0] == null ? "(blank)" : r[0])))].slice(0, 30);
    } else if (v === "scatter" && smode === "xy" && data && data.dimensions && data.dimensions.length >= 2) {
      rawNames = [...new Set((data.rows || []).map((r) => String(r[1] == null ? "(blank)" : r[1])))].slice(0, 30);
    } else if (data && data.dimensions && data.dimensions.length >= 2 && data.metrics && data.metrics.length === 1) {
      rawNames = [...new Set((data.rows || []).map((r) => String(r[1] == null ? "(blank)" : r[1])))].slice(0, 30);
    } else if (editState.metricRows && editState.metricRows.length) {
      rawNames = editState.metricRows.map(metricDisplayName);
    }
    const names = applySeriesOrder(rawNames, editState.seriesOrder);
    list.innerHTML = "";

    const setOrder = (nextOrder) => {
      editState.seriesOrder = nextOrder;
      renderSeriesColorsUI();
      updateAccordionBadges();
      triggerLivePreview();
    };

    if (names.length > 1) {
      const bar = document.createElement("div");
      bar.className = "nr-series-order-bar";
      const mkBtn = (label, title, onClick) => {
        const b = document.createElement("button");
        b.type = "button";
        b.className = "nr-series-order-btn";
        b.textContent = label;
        b.title = title;
        b.onclick = onClick;
        return b;
      };
      bar.append(
        mkBtn("A→Z", "Sort groupings alphabetically", () => setOrder(names.slice().sort((a, b) => a.localeCompare(b, undefined, { numeric: true, sensitivity: "base" })))),
        mkBtn("Z→A", "Sort groupings reverse-alphabetically", () => setOrder(names.slice().sort((a, b) => b.localeCompare(a, undefined, { numeric: true, sensitivity: "base" })))),
        mkBtn("Reverse", "Flip current grouping order", () => setOrder(names.slice().reverse())),
      );
      if (editState.seriesOrder && editState.seriesOrder.length) {
        bar.append(mkBtn("Reset", "Restore default order", () => setOrder([])));
      }
      list.append(bar);
    }

    const pal = palette(isDark() || (((editState.originalChart || {}).params || {}).canvas_theme === "obsidian"));
    let dragFromIdx = -1;
    names.forEach((nm, idx) => {
      const sc = editState.seriesConfig[nm] || {};
      const curCol = sc.color || editState.labelColors[nm] || pal[idx % pal.length];
      const row = document.createElement("div");
      row.className = "nr-series-color-row";

      if (names.length > 1) {
        row.draggable = true;
        row.addEventListener("dragstart", (e) => {
          dragFromIdx = idx;
          row.classList.add("is-dragging");
          if (e.dataTransfer) {
            e.dataTransfer.effectAllowed = "move";
            e.dataTransfer.setData("text/plain", String(idx));
          }
        });
        row.addEventListener("dragend", () => {
          dragFromIdx = -1;
          row.classList.remove("is-dragging");
          list.querySelectorAll(".is-drop-over").forEach((el) => el.classList.remove("is-drop-over"));
        });
        row.addEventListener("dragover", (e) => {
          if (dragFromIdx < 0 || dragFromIdx === idx) return;
          e.preventDefault();
          row.classList.add("is-drop-over");
        });
        row.addEventListener("dragleave", () => row.classList.remove("is-drop-over"));
        row.addEventListener("drop", (e) => {
          e.preventDefault();
          row.classList.remove("is-drop-over");
          if (dragFromIdx < 0 || dragFromIdx === idx) return;
          const next = names.slice();
          const [moved] = next.splice(dragFromIdx, 1);
          next.splice(idx, 0, moved);
          setOrder(next);
        });
      }

      const left = document.createElement("div");
      left.className = "nr-series-color-left";
      if (names.length > 1) {
        const grip = document.createElement("span");
        grip.className = "nr-series-grip";
        grip.textContent = "⋮⋮";
        grip.title = "Drag to reorder";
        left.append(grip);
      }
      const sw = document.createElement("button");
      sw.type = "button";
      sw.className = "nr-swatch-btn";
      sw.style.background = curCol;
      sw.title = `Pick color for ${nm}`;
      sw.onclick = () => {
        openColorPicker(sw, curCol, (picked) => {
          if (picked) {
            editState.seriesConfig[nm] = { ...(editState.seriesConfig[nm] || {}), color: picked };
            editState.labelColors[nm] = picked;
          } else {
            if (editState.seriesConfig[nm]) delete editState.seriesConfig[nm].color;
            delete editState.labelColors[nm];
          }
          renderSeriesColorsUI();
          updateAccordionBadges();
          triggerLivePreview();
        });
      };
      const txt = document.createElement("span");
      txt.className = "nr-series-color-name";
      txt.textContent = nm;
      txt.title = nm;
      left.append(sw, txt);
      row.append(left);

      const right = document.createElement("div");
      right.className = "nr-series-color-right";
      if (names.length > 1) {
        const upBtn = document.createElement("button");
        upBtn.type = "button";
        upBtn.className = "nr-series-move-btn";
        upBtn.textContent = "↑";
        upBtn.title = "Move up";
        upBtn.disabled = idx === 0;
        upBtn.onclick = () => {
          if (idx === 0) return;
          const next = names.slice();
          [next[idx - 1], next[idx]] = [next[idx], next[idx - 1]];
          setOrder(next);
        };
        const dnBtn = document.createElement("button");
        dnBtn.type = "button";
        dnBtn.className = "nr-series-move-btn";
        dnBtn.textContent = "↓";
        dnBtn.title = "Move down";
        dnBtn.disabled = idx === names.length - 1;
        dnBtn.onclick = () => {
          if (idx >= names.length - 1) return;
          const next = names.slice();
          [next[idx], next[idx + 1]] = [next[idx + 1], next[idx]];
          setOrder(next);
        };
        right.append(upBtn, dnBtn);
      }
      if (sc.color || editState.labelColors[nm]) {
        const rst = document.createElement("button");
        rst.type = "button";
        rst.className = "nr-row-rm";
        rst.textContent = "↺";
        rst.title = "Reset to brand palette";
        rst.onclick = () => {
          if (editState.seriesConfig[nm]) delete editState.seriesConfig[nm].color;
          delete editState.labelColors[nm];
          renderSeriesColorsUI();
          updateAccordionBadges();
          triggerLivePreview();
        };
        right.append(rst);
      }
      if (right.childElementCount) row.append(right);
      list.append(row);
    });
  }

  function renderRefLinesUI() {
    const list = document.getElementById("nr-reflines-list");
    if (!list || !editState) return;
    list.innerHTML = "";
    editState.refLines.forEach((rl, idx) => {
      const card = document.createElement("div");
      card.className = "nr-rule-card";
      const r1 = document.createElement("div");
      r1.className = "nr-rule-row";

      const modeSel = document.createElement("select");
      modeSel.style.width = "96px";
      modeSel.style.flex = "0 0 96px";
      modeSel.innerHTML = `<option value="const">Value</option><option value="avg">Average</option><option value="median">Median</option><option value="event">On X axis</option>`;
      const along = document.getElementById("nr-f-viz").value === "bar" && document.getElementById("nr-f-orient").value === "horizontal" ? "y" : "x";
      const isEvent = () => rl.axis === along;
      modeSel.setAttribute("aria-label", "What the line marks");
      modeSel.value = (rl.value === "avg" || rl.value === "median") ? rl.value : (isEvent() ? "event" : "const");

      const valInp = document.createElement("input");
      const asEvent = () => {
        valInp.type = isEvent() ? "text" : "number";
        valInp.placeholder = isEvent() ? "2020-03-15 or a category" : "Target value";
        if (isEvent()) valInp.setAttribute("list", "nr-x-values"); else { valInp.removeAttribute("list"); valInp.step = "any"; }
      };
      asEvent();
      valInp.value = (rl.value === "avg" || rl.value === "median") ? "" : (rl.value ?? "");
      valInp.hidden = rl.value === "avg" || rl.value === "median";

      const sw = document.createElement("button");
      sw.type = "button";
      sw.className = "nr-swatch-btn";
      sw.style.background = rl.color || "#dc2626";
      sw.onclick = () => openColorPicker(sw, rl.color || "#dc2626", (c) => {
        rl.color = c || "#dc2626";
        sw.style.background = rl.color;
        triggerLivePreview();
      });

      const rm = document.createElement("button");
      rm.type = "button";
      rm.className = "nr-row-rm";
      rm.textContent = "×";
      rm.onclick = () => {
        editState.refLines.splice(idx, 1);
        renderRefLinesUI();
        updateAccordionBadges();
        triggerLivePreview();
      };

      modeSel.onchange = () => {
        const m = modeSel.value, was = isEvent();
        if (m === "event") rl.axis = along; else delete rl.axis;
        if (was !== isEvent()) valInp.value = "";
        asEvent();
        valInp.hidden = m === "avg" || m === "median";
        rl.value = valInp.hidden ? m : (m === "event" ? valInp.value : (valInp.value !== "" ? Number(valInp.value) : 0));
        if (["Average", "Median"].includes(rl.label) && m !== "avg" && m !== "median") { rl.label = ""; lblInp.value = ""; }
        if (!valInp.hidden) valInp.focus();
        triggerLivePreview();
      };
      valInp.oninput = () => { rl.value = isEvent() ? valInp.value.trim() : (valInp.value !== "" ? Number(valInp.value) : ""); triggerLivePreview(); };

      r1.append(modeSel, valInp, sw, rm);

      const r2 = document.createElement("div");
      r2.className = "nr-row-2";
      const lblInp = document.createElement("input");
      lblInp.type = "text";
      lblInp.placeholder = "Label (e.g. Target)";
      lblInp.value = rl.label || "";
      lblInp.oninput = () => { rl.label = lblInp.value; triggerLivePreview(); };

      const stSel = document.createElement("select");
      stSel.innerHTML = `<option value="dashed">Dashed</option><option value="solid">Solid</option><option value="dotted">Dotted</option>`;
      stSel.value = rl.style || "dashed";
      stSel.onchange = () => { rl.style = stSel.value; triggerLivePreview(); };

      const posSel = document.createElement("select");
      posSel.setAttribute("aria-label", "Where the label is");
      posSel.innerHTML = `<option value="">Label: auto</option><option value="insideStartTop">Label at the start</option><option value="insideEndTop">Label at the end</option>`;
      if (rl.position && ![...posSel.options].some((o) => o.value === rl.position)) posSel.add(new Option(`Label: ${rl.position}`, rl.position));
      posSel.value = rl.position || "";
      posSel.onchange = () => { if (posSel.value) rl.position = posSel.value; else delete rl.position; triggerLivePreview(); };

      r2.append(lblInp, stSel);
      card.append(r1, r2, posSel);
      list.append(card);
    });
    renderNotesUI();
  }

  // The places there are on the X axis, offered while typing one
  function fillXValues() {
    const dl = document.getElementById("nr-x-values"), d = editState && editState.latestPreviewData;
    if (!dl || !d || !Array.isArray(d.rows)) return;
    const seen = [...new Set(d.rows.map((r) => String(r[0] == null ? "" : r[0]).replace(/[T ]00:00:00.*$/, "")))].filter(Boolean);
    dl.replaceChildren(...seen.slice(0, 400).map((v) => new Option(v, v)));
  }

  function renderNotesUI() {
    const list = document.getElementById("nr-notes-list");
    if (!list || !editState) return;
    fillXValues();
    list.replaceChildren(...editState.annotations.map((a, idx) => {
      const card = document.createElement("div");
      card.className = "nr-rule-card";
      const field = (key, ph, kind) => {
        const e = document.createElement("input");
        e.type = kind; e.placeholder = ph; e.setAttribute("aria-label", ph);
        if (kind === "number") e.step = "any";
        if (key === "x" || key === "label_x") e.setAttribute("list", "nr-x-values");
        e.value = a[key] != null ? String(a[key]) : "";
        e.oninput = () => {
          const v = e.value.trim();
          if (v === "") delete a[key]; else a[key] = kind === "number" ? Number(v) : e.value;
          updateAccordionBadges(); triggerLivePreview();
        };
        return e;
      };
      const row = (...els) => { const d = document.createElement("div"); d.className = "nr-row-2"; d.append(...els); return d; };
      const top = document.createElement("div");
      top.className = "nr-rule-row";
      const sw = document.createElement("button");
      sw.type = "button"; sw.className = "nr-swatch-btn"; sw.title = "Color";
      sw.style.background = a.color || "var(--text)";
      sw.onclick = () => openColorPicker(sw, a.color || "#0f172a", (c) => { if (c) a.color = c; else delete a.color; sw.style.background = a.color || "var(--text)"; triggerLivePreview(); });
      const rm = document.createElement("button");
      rm.type = "button"; rm.className = "nr-row-rm"; rm.textContent = "×"; rm.setAttribute("aria-label", "Remove note");
      rm.onclick = () => { editState.annotations.splice(idx, 1); renderNotesUI(); triggerLivePreview(); };
      const label = field("label", "Note", "text");
      label.style.flex = "1 1 auto";
      top.append(label, sw, rm);
      const away = document.createElement("details");
      away.className = "nr-adv-fold";
      away.open = a.label_x != null || a.label_y != null;
      const sum = document.createElement("summary");
      sum.textContent = "Move the label away (with a line to it)";
      away.append(sum, row(field("label_x", "Label at X", "text"), field("label_y", "Label at Y", "number")));
      card.append(top, row(field("x", "X (date or category)", "text"), field("y", "Y value", "number")), away);
      return card;
    }));
    updateAccordionBadges();
  }

  function renderCondFmtUI() {
    const list = document.getElementById("nr-condfmt-list");
    if (!list || !editState) return;
    const v = document.getElementById("nr-f-viz").value;
    const isTable = v === "table";
    const cols = (editState.latestPreviewData && editState.latestPreviewData.columns) || [];

    list.innerHTML = "";
    editState.condRules.forEach((rule, idx) => {
      const card = document.createElement("div");
      card.className = "nr-rule-card";

      if (isTable) {
        const top = document.createElement("div");
        top.className = "nr-rule-row";
        const colSel = document.createElement("select");
        colSel.innerHTML = `<option value="">Any numeric col</option>` + cols.map((c) =>
          `<option value="${esc(c)}"${rule.column === c ? " selected" : ""}>${esc(c)}</option>`
        ).join("");
        colSel.onchange = () => { rule.column = colSel.value; triggerLivePreview(); };

        const tgtSel = document.createElement("select");
        tgtSel.style.width = "76px";
        tgtSel.style.flex = "0 0 76px";
        tgtSel.innerHTML = `<option value="bg">Fill</option><option value="text">Text</option>`;
        tgtSel.value = rule.target || "bg";
        tgtSel.onchange = () => { rule.target = tgtSel.value; triggerLivePreview(); };
        top.append(colSel, tgtSel);
        card.append(top);
      }

      const bot = document.createElement("div");
      bot.className = "nr-rule-row";
      const opSel = document.createElement("select");
      opSel.style.width = "64px";
      opSel.style.flex = "0 0 64px";
      opSel.innerHTML = COND_OPS.map(([k, l]) => `<option value="${k}"${rule.operator === k ? " selected" : ""}>${l}</option>`).join("");
      opSel.onchange = () => { rule.operator = opSel.value; triggerLivePreview(); };

      const valInp = document.createElement("input");
      valInp.type = "number";
      valInp.step = "any";
      valInp.placeholder = "Threshold";
      valInp.value = rule.targetValue ?? "";
      valInp.oninput = () => { rule.targetValue = valInp.value !== "" ? Number(valInp.value) : ""; triggerLivePreview(); };

      const sw = document.createElement("button");
      sw.type = "button";
      sw.className = "nr-swatch-btn";
      sw.style.background = rule.colorScheme || "#059669";
      sw.onclick = () => openColorPicker(sw, rule.colorScheme || "#059669", (c) => {
        rule.colorScheme = c || "#059669";
        sw.style.background = rule.colorScheme;
        triggerLivePreview();
      });

      const rm = document.createElement("button");
      rm.type = "button";
      rm.className = "nr-row-rm";
      rm.textContent = "×";
      rm.onclick = () => {
        editState.condRules.splice(idx, 1);
        renderCondFmtUI();
        updateAccordionBadges();
        triggerLivePreview();
      };

      bot.append(opSel, valInp, sw, rm);
      card.append(bot);
      list.append(card);
    });
    updateAccordionBadges();
  }

  function syncAxesAccordionUI() {
    if (!editState) return;
    const v = document.getElementById("nr-f-viz").value;
    const anyY2 = v === "combo" || Object.values(editState.seriesConfig || {}).some((s) => Number(s.yAxisIndex) === 1);
    document.getElementById("nr-wrap-y2").hidden = !anyY2;
    updateAccordionBadges();
  }

  function updateAccordionBadges() {
    if (!editState) return;
    const bCols = document.getElementById("nr-badge-columns");
    if (bCols) {
      const cnt = Object.values(editState.colConfigs || {}).filter((c) => c && (c.label || c.d3NumberFormat || c.horizontalAlign || c.visible === false || c.totalAgg)).length;
      bCols.textContent = cnt ? `${cnt} custom` : "";
    }
    const bAxes = document.getElementById("nr-badge-axes");
    if (bAxes) {
      const custom = document.getElementById("nr-f-xtitle").value || document.getElementById("nr-f-ytitle").value ||
        (document.getElementById("nr-f-xfmt")?.value || "") ||
        document.getElementById("nr-f-ymin").value || document.getElementById("nr-f-ymax").value ||
        document.getElementById("nr-f-logaxis").checked || document.getElementById("nr-f-y2title").value;
      bAxes.textContent = custom ? "Custom" : "";
    }
    const bCol = document.getElementById("nr-badge-colors");
    if (bCol) {
      const leg = document.getElementById("nr-f-legend").value;
      const customCols = Object.values(editState.seriesConfig || {}).filter((s) => s && s.color).length;
      const hasOrder = Array.isArray(editState.seriesOrder) && editState.seriesOrder.length > 0;
      bCol.textContent = [leg !== "auto" ? leg : "", hasOrder ? "ordered" : "", customCols ? `${customCols} colors` : ""].filter(Boolean).join(" · ");
    }
    const bRef = document.getElementById("nr-badge-reflines");
    if (bRef) bRef.textContent = editState.refLines.length ? String(editState.refLines.length) : "";
    const bNotes = document.getElementById("nr-badge-notes");
    if (bNotes) bNotes.textContent = editState.annotations.length ? String(editState.annotations.length) : "";
    const bCond = document.getElementById("nr-badge-condfmt");
    if (bCond) bCond.textContent = editState.condRules.length ? String(editState.condRules.length) : "";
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
          let comp = Array.isArray(f.comparator) ? f.comparator.join(", ") : (f.comparator == null ? "" : String(f.comparator));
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
      valInput.placeholder = fr.operator === "IN" ? "Val1, Val2…" : "Value…";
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

      colSel.addEventListener("change", () => { fr.subject = colSel.value; loadSuggestions(fr.subject); updateFilterBadge(); triggerLivePreview(); });
      opSel.addEventListener("change", () => {
        fr.operator = opSel.value;
        valInput.hidden = fr.operator === "IS NULL" || fr.operator === "IS NOT NULL";
        valInput.placeholder = fr.operator === "IN" ? "Val1, Val2…" : "Value…";
        updateFilterBadge();
        triggerLivePreview();
      });
      valInput.addEventListener("input", () => { fr.comparator = valInput.value; updateFilterBadge(); triggerLivePreview(); });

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
      cb.addEventListener("change", () => { lbl.classList.toggle("checked", cb.checked); triggerLivePreview(); });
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
    const sxColSel = document.getElementById("nr-f-sx-col");
    const syColSel = document.getElementById("nr-f-sy-col");
    const ssColSel = document.getElementById("nr-f-ss-col");

    const colOpts = cols.map((c) =>
      `<option value="${esc(c.name)}" data-num="${c.numeric ? 1 : 0}" data-temp="${c.temporal ? 1 : 0}">${esc(colLabel(c))}</option>`
    ).join("");
    const numCols = cols.filter((c) => c.numeric);
    const numOpts = (numCols.length ? numCols : cols).map((c) =>
      `<option value="${esc(c.name)}">${esc(colLabel(c))}</option>`
    ).join("");

    dimSel.innerHTML = colOpts;
    dim2Sel.innerHTML = `<option value="">(none)</option>` + colOpts;
    kpiXSel.innerHTML = colOpts;
    rawSortSel.innerHTML = `<option value="">(default)</option>` + colOpts;
    if (sxColSel) {
      sxColSel.innerHTML = numOpts;
      sxColSel.value = selected.sxCol || (numCols[0] ? numCols[0].name : (cols[0] ? cols[0].name : ""));
    }
    if (syColSel) {
      syColSel.innerHTML = numOpts;
      syColSel.value = selected.syCol || (numCols[1] ? numCols[1].name : (numCols[0] ? numCols[0].name : ""));
    }
    if (ssColSel) {
      ssColSel.innerHTML = `<option value="">(fixed size)</option>` + numOpts;
      ssColSel.value = selected.ssCol || "";
    }

    if (selected.dim) {
      dimSel.value = selected.dim;
    } else if (editState && editState.isNew) {
      const v = document.getElementById("nr-f-viz").value;
      const pref = (v === "line" || v === "area" || v === "combo")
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
    renderColumnsConfigUI();
    renderSeriesColorsUI();
    renderCondFmtUI();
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
    const canGrain = v === "line" || v === "area" || v === "bar" || v === "combo";
    const isTemp = selectedDimIsTemporal();
    const hasGrainVal = !!(grainSel && grainSel.value);

    if (userChangedDim) {
      if (isTemp && (v === "line" || v === "area" || v === "combo") && !grainSel.value) grainSel.value = "P1M";
      else if (!isTemp) grainSel.value = "";
    }

    const showGrain = canGrain && (isTemp || (!userChangedDim && hasGrainVal));
    grainWrap.hidden = !showGrain;
    if (!showGrain && userChangedDim) grainSel.value = "";

    const activeGrain = showGrain && grainSel.value !== "";
    const isMd = v === "markdown", isKpi = v === "big_number_total", isGauge = v === "gauge";
    document.getElementById("nr-wrap-limit").hidden = isMd || isKpi || isGauge || activeGrain;
    document.getElementById("nr-wrap-sort").hidden = (v === "table" && document.getElementById("nr-f-tmode").value === "raw") || v === "pie" || v === "heatmap_v2" || v === "pivot_table_v2" || v === "treemap";
    document.getElementById("nr-wrap-other").hidden = v !== "pie";
    const drillWrap = document.getElementById("nr-wrap-drill");
    if (drillWrap) {
      const canDrillType = v === "bar" || v === "line" || v === "area" || v === "combo" || v === "table" || v === "pie";
      drillWrap.hidden = !canDrillType;
    }
  }

  function syncDrawerFields() {
    if (!form) return;
    const v = document.getElementById("nr-f-viz").value;
    const tmode = document.getElementById("nr-f-tmode").value;
    const smode = document.getElementById("nr-f-smode") ? document.getElementById("nr-f-smode").value : "category";
    const isMd = v === "markdown";
    const isTable = v === "table";
    const isRaw = isTable && tmode === "raw";
    const isKpi = v === "big_number_total";
    const isGauge = v === "gauge";
    const isPivot = v === "pivot_table_v2";
    const isScatterXY = v === "scatter" && smode === "xy";
    const isXY = v === "bar" || v === "line" || v === "area" || v === "combo" || v === "scatter";

    document.querySelectorAll(".nr-viz-ico").forEach((b) => {
      const on = b.dataset.viz === v;
      b.classList.toggle("active", on); b.setAttribute("aria-checked", String(on)); b.tabIndex = on ? 0 : -1;
    });
    document.getElementById("nr-tabs").hidden = isMd;
    document.getElementById("nr-sec-markdown").hidden = !isMd;
    const pBanner = document.getElementById("nr-pivot-banner");
    if (pBanner) pBanner.hidden = true;

    if (isMd) {
      document.getElementById("nr-tab-data").hidden = true;
      document.getElementById("nr-tab-format").hidden = true;
      document.getElementById("nr-tab-filter").hidden = true;
    } else {
      setActiveTab(document.querySelector(".nr-tab.active")?.dataset.tab || "data");
    }

    document.getElementById("nr-wrap-table-mode").hidden = !isTable;
    document.getElementById("nr-wrap-raw-cols").hidden = !isRaw;
    const smWrap = document.getElementById("nr-wrap-scatter-mode");
    const sxyWrap = document.getElementById("nr-wrap-scatter-xy");
    if (smWrap) smWrap.hidden = v !== "scatter";
    if (sxyWrap) sxyWrap.hidden = !isScatterXY;
    document.getElementById("nr-wrap-agg-fields").hidden = isRaw;
    document.getElementById("nr-wrap-metrics").hidden = isScatterXY;
    document.getElementById("nr-wrap-dim").hidden = isKpi || isGauge;
    document.getElementById("nr-wrap-dim2").hidden = isKpi || isGauge || v === "pie" || v === "funnel" || v === "combo";
    document.getElementById("nr-wrap-kpi-trend").hidden = !isKpi;
    document.getElementById("nr-wrap-kpi-trend-cols").hidden = !isKpi || !document.getElementById("nr-f-kpi-trend").checked;
    document.getElementById("nr-wrap-kpi-goal").hidden = !isKpi || !document.getElementById("nr-f-kpi-goal-on").checked;

    document.getElementById("nr-wrap-bar-style").hidden = !(v === "bar" || v === "area");
    const orientWrap = document.getElementById("nr-wrap-orient");
    if (orientWrap) orientWrap.hidden = v !== "bar";
    document.getElementById("nr-wrap-pie-style").hidden = v !== "pie";
    const gStyle = document.getElementById("nr-wrap-gauge-style");
    if (gStyle) gStyle.hidden = !isGauge;
    document.getElementById("nr-wrap-values").hidden = !(v === "bar" || v === "line" || v === "area" || v === "combo" || v === "heatmap_v2" || v === "pie" || v === "funnel" || isScatterXY);
    document.getElementById("nr-wrap-bars").hidden = !isTable;
    document.getElementById("nr-wrap-totals").hidden = !(isTable || isPivot);
    const pHeat = document.getElementById("nr-wrap-pivot-heat");
    if (pHeat) pHeat.hidden = !isPivot;
    document.getElementById("nr-wrap-toggles").hidden = document.getElementById("nr-wrap-values").hidden && !isTable && !isPivot;

    // Context-aware Format accordions
    document.getElementById("nr-acc-columns").hidden = !isTable;
    document.getElementById("nr-acc-axes").hidden = !isXY;
    document.getElementById("nr-acc-colors").hidden = !(isXY || v === "pie" || v === "funnel" || v === "treemap" || v === "gauge" || v === "heatmap_v2");
    document.getElementById("nr-wrap-legend").hidden = document.getElementById("nr-wrap-series-colors").hidden = v === "gauge" || v === "heatmap_v2";
    document.getElementById("nr-acc-reflines").hidden = !isXY;
    document.getElementById("nr-acc-condfmt").hidden = !(isKpi || isTable);

    const dLbl = document.getElementById("nr-dim-label");
    dLbl.textContent = v === "pie" ? "Slice by"
      : v === "funnel" ? "Stage column"
      : v === "treemap" ? "Group by (level 1)"
      : v === "pivot_table_v2" ? "Rows"
      : isScatterXY ? "Point / Entity"
      : v === "table" ? "Group by"
      : v === "heatmap_v2" ? "X axis"
      : (v === "line" || v === "area" || v === "combo") ? "X axis (time or category)"
      : "X axis / Group by";

    const d2Lbl = document.getElementById("nr-dim2-label");
    d2Lbl.textContent = v === "heatmap_v2" ? "Y axis (required)"
      : v === "pivot_table_v2" ? "Columns"
      : v === "treemap" ? "Sub-group (level 2, opt)"
      : isScatterXY ? "Color by (optional)"
      : v === "table" ? "Then by (optional)"
      : v === "bar" ? "Split bars by (optional)"
      : v === "line" || v === "area" ? "One line per (optional)"
      : "Series (optional)";

    renderMetricRows();
    syncAxesAccordionUI();
    syncTemporalGrain(false);
    syncFormatExtras();
    if (!nameTouched) suggestTitle();
  }

  function suggestTitle() {
    const v = document.getElementById("nr-f-viz").value;
    const nameEl = document.getElementById("nr-f-name");
    const mdTitleEl = document.getElementById("nr-f-md-title");
    if (!nameEl) return;
    if (v === "markdown") { nameEl.value = "Notes"; if (mdTitleEl) mdTitleEl.value = "Notes"; return; }
    const tmode = document.getElementById("nr-f-tmode").value;
    const tbl = humanize((document.getElementById("nr-f-table").value || "").split(".").pop());
    if (v === "table" && tmode === "raw") { nameEl.value = tbl ? tbl[0].toUpperCase() + tbl.slice(1) : "Table"; return; }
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
      const dimTxt = d2 && d2 !== d1 && v !== "pie" && v !== "combo" ? `${d1} and ${d2}` : d1;
      title = `${metric} ${v === "line" || v === "area" || v === "combo" ? "over" : "by"} ${dimTxt}`;
    }
    nameEl.value = title ? title[0].toUpperCase() + title.slice(1) : "";
  }

  // ── Lossless Payload Builder ──────────────────────────────────────────────

  function buildDraftBase() {
    const short = document.getElementById("nr-f-viz").value;
    const isMd = short === "markdown";
    const name = ((isMd ? document.getElementById("nr-f-md-title").value : document.getElementById("nr-f-name").value) || "").trim() || (isMd ? "Note" : "Chart");
    const kpiTrend = short === "big_number_total" && document.getElementById("nr-f-kpi-trend").checked;
    const vizType = short === "pivot_table_v2" ? "pivot_table_v2" : vizFull(short, kpiTrend);
    const baseParams = (editState && editState.originalChart && editState.originalChart.params)
      ? deepClone(editState.originalChart.params) : {};

    if (isMd) {
      const mdParams = { markdown: document.getElementById("nr-f-markdown").value };
      if (document.getElementById("nr-f-md-section")?.checked) mdParams.section_header = true;
      return {
        id: editState ? editState.chartId : "__draft__",
        name, viz_type: "markdown", table_ref: "",
        params: mdParams,
      };
    }

    const tableRef = document.getElementById("nr-f-table").value;
    const cols = (editState && editState.colInfo && editState.colInfo.columns) || [];
    const colTypes = new Map(cols.map((c) => [c.name, c]));

    // Build adhoc_filters losslessly
    const adhoc = [];
    for (const fr of (editState ? editState.filterRows : [])) {
      if (!fr.subject) continue;
      if (fr.operator === "IS NULL" || fr.operator === "IS NOT NULL") {
        adhoc.push({ expressionType: "SIMPLE", subject: fr.subject, operator: fr.operator, comparator: null, clause: "WHERE" });
      } else if (fr.comparator !== "") {
        let comp = fr.comparator;
        if (fr.operator === "ILIKE") {
          comp = comp.includes("%") ? comp : `%${comp}%`;
        } else if (fr.operator === "IN") {
          comp = String(comp).split(",").map((x) => x.trim()).filter(Boolean);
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

    const { d3Fmt, curFmt } = formatStateToSpec();

    if (short === "pivot_table_v2") {
      const dim = document.getElementById("nr-f-dim").value;
      const dim2 = document.getElementById("nr-f-dim2").value;
      const compiledMetrics = (editState && editState.metricRows && editState.metricRows.length)
        ? editState.metricRows.map(compileMetricRow)
        : [{ expressionType: "SQL", sqlExpression: "COUNT(*)", label: "Count" }];
      const params = { ...baseParams };
      delete params.markdown; delete params.x_axis; delete params.groupby;
      params.groupbyRows = dim ? [dim] : (baseParams.groupbyRows || []);
      params.groupbyColumns = (dim2 && dim2 !== dim) ? [dim2] : [];
      params.metrics = compiledMetrics;
      NRFormat.setLimit(params, document.getElementById("nr-f-limit").value, 10000);
      params.show_totals = document.getElementById("nr-f-totals").checked;
      if (document.getElementById("nr-f-pivot-heat")?.checked) params.pivot_heatmap = true;
      else delete params.pivot_heatmap;
      if (adhoc.length) params.adhoc_filters = adhoc; else delete params.adhoc_filters;
      if (d3Fmt && d3Fmt !== "SMART_NUMBER") params.valueFormat = d3Fmt; else delete params.valueFormat;
      if (curFmt) params.currency_format = curFmt; else delete params.currency_format;
      const sub = document.getElementById("nr-f-subtitle").value.trim();
      if (sub) params.subtitle = sub; else delete params.subtitle;
      return { id: editState ? editState.chartId : "__draft__", name, viz_type: "pivot_table_v2", table_ref: tableRef, params };
    }

    const tmode = document.getElementById("nr-f-tmode").value;
    const params = { ...baseParams };
    const setLimit = () => NRFormat.setLimit(params, document.getElementById("nr-f-limit").value, rowCap());
    delete params.markdown;
    if (adhoc.length) params.adhoc_filters = adhoc; else delete params.adhoc_filters;

    // Cross-filter / slicer opt-out flags
    if (document.getElementById("nr-f-ignore-cf").checked) params.ignore_cross_filters = true;
    else delete params.ignore_cross_filters;
    if (document.getElementById("nr-f-ignore-slicers").checked) params.ignore_slicers = true;
    else delete params.ignore_slicers;

    // Subtitle / KPI subheader
    const subTxt = document.getElementById("nr-f-subtitle").value.trim();
    if (short === "big_number_total") {
      if (subTxt) params.subheader = subTxt; else delete params.subheader;
      delete params.subtitle;
    } else {
      if (subTxt) params.subtitle = subTxt; else delete params.subtitle;
    }

    // Table column_config & totals & conditional formatting
    if (short === "table") {
      const cleanColCfg = {};
      for (const [k, v] of Object.entries(editState ? editState.colConfigs : {})) {
        if (v && Object.keys(v).length) cleanColCfg[k] = deepClone(v);
      }
      if (Object.keys(cleanColCfg).length) params.column_config = cleanColCfg;
      else delete params.column_config;
      if (document.getElementById("nr-f-totals").checked) params.show_totals = true;
      else delete params.show_totals;
    }

    if (short === "big_number_total" || short === "table") {
      const cleanCond = (editState ? editState.condRules : []).filter((r) => r && r.targetValue !== "" && r.targetValue != null);
      if (cleanCond.length) params.conditional_formatting = deepClone(cleanCond);
      else delete params.conditional_formatting;
    }

    if (short === "table" && tmode === "raw") {
      const rawCols = [...document.querySelectorAll("#nr-raw-cols-list input:checked")].map((cb) => cb.value);
      const rawSort = document.getElementById("nr-f-raw-sort").value;
      const rawAsc = document.getElementById("nr-f-raw-dir").value === "asc";
      params.query_mode = "raw";
      params.all_columns = rawCols;
      setLimit();
      params.show_cell_bars = document.getElementById("nr-f-cellbars").checked;
      delete params.groupby; delete params.metrics; delete params.metric; delete params.x_axis; delete params.time_grain_sqla;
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

    setLimit();

    // Drill-down flag
    if (document.getElementById("nr-f-drill")?.checked && !document.getElementById("nr-wrap-drill")?.hidden) {
      params.drill_down = true;
    } else {
      delete params.drill_down;
    }

    if (short === "gauge") {
      params.metric = firstMetric;
      delete params.metrics; delete params.x_axis; delete params.groupby; delete params.time_grain_sqla; delete params.query_mode;
      const gmin = document.getElementById("nr-f-gmin")?.value.trim();
      const gmax = document.getElementById("nr-f-gmax")?.value.trim();
      const gtgt = document.getElementById("nr-f-gtarget")?.value.trim();
      if (gmin !== "" && gmin != null) params.gauge_min = Number(gmin); else delete params.gauge_min;
      if (gmax !== "" && gmax != null) params.gauge_max = Number(gmax); else delete params.gauge_max;
      if (gtgt !== "" && gtgt != null) params.gauge_target = Number(gtgt); else delete params.gauge_target;
    } else if (short === "funnel") {
      params.groupby = dim ? [dim] : [];
      params.metric = firstMetric;
      params.show_values = document.getElementById("nr-f-values").checked;
      if (sortChoice === "x_asc") params.x_axis_sort_asc = true; else delete params.x_axis_sort_asc;
      delete params.metrics; delete params.x_axis; delete params.time_grain_sqla; delete params.query_mode;
    } else if (short === "treemap") {
      params.groupby = (dim2 && dim2 !== dim) ? [dim, dim2] : (dim ? [dim] : []);
      params.metric = firstMetric;
      delete params.metrics; delete params.x_axis; delete params.time_grain_sqla; delete params.query_mode;
    } else if (short === "scatter" && document.getElementById("nr-f-smode")?.value === "xy") {
      params.scatter_mode = "xy";
      params.entity = dim;
      if (dim2 && dim2 !== dim) params.groupby = [dim2]; else delete params.groupby;
      const sxAgg = document.getElementById("nr-f-sx-agg").value || "SUM";
      const sxCol = document.getElementById("nr-f-sx-col").value;
      const syAgg = document.getElementById("nr-f-sy-agg").value || "SUM";
      const syCol = document.getElementById("nr-f-sy-col").value;
      const ssAgg = document.getElementById("nr-f-ss-agg").value || "SUM";
      const ssCol = document.getElementById("nr-f-ss-col").value;
      params.x_metric = { expressionType: "SIMPLE", column: { column_name: sxCol }, aggregate: sxAgg, label: `${AGG_LABELS.find(([k]) => k === sxAgg)?.[1] || sxAgg} ${humanize(sxCol)}` };
      params.y_metric = { expressionType: "SIMPLE", column: { column_name: syCol }, aggregate: syAgg, label: `${AGG_LABELS.find(([k]) => k === syAgg)?.[1] || syAgg} ${humanize(syCol)}` };
      if (ssCol) params.size_metric = { expressionType: "SIMPLE", column: { column_name: ssCol }, aggregate: ssAgg, label: `${AGG_LABELS.find(([k]) => k === ssAgg)?.[1] || ssAgg} ${humanize(ssCol)}` };
      else delete params.size_metric;
      params.show_values = document.getElementById("nr-f-values").checked;
      delete params.x_axis; delete params.metrics; delete params.metric; delete params.time_grain_sqla;
      const xt = document.getElementById("nr-f-xtitle").value.trim();
      const yt = document.getElementById("nr-f-ytitle").value.trim();
      const xf = document.getElementById("nr-f-xfmt")?.value || "";
      if (xt) params.x_axis_title = xt; else delete params.x_axis_title;
      if (yt) params.y_axis_title = yt; else delete params.y_axis_title;
      if (xf) params.x_axis_format = xf; else delete params.x_axis_format;
      if (document.getElementById("nr-f-logaxis").checked) params.logAxis = true; else delete params.logAxis;
    } else if (short === "big_number_total") {
      params.metric = firstMetric;
      delete params.metrics; delete params.groupby; delete params.all_columns_x; delete params.all_columns_y; delete params.query_mode;
      if (kpiTrend) {
        params.x_axis = document.getElementById("nr-f-kpi-x").value;
        const kg = document.getElementById("nr-f-kpi-grain").value;
        if (kg) params.time_grain_sqla = kg; else delete params.time_grain_sqla;
        const lag = Number(document.getElementById("nr-f-kpi-lag").value || 0);
        if (lag > 0) params.compare_lag = lag; else delete params.compare_lag;
        const suf = document.getElementById("nr-f-kpi-suffix").value.trim();
        if (suf) params.compare_suffix = suf; else delete params.compare_suffix;
        if (document.getElementById("nr-f-kpi-invert").checked) params.invert_delta_color = true;
        else delete params.invert_delta_color;
      } else {
        delete params.x_axis; delete params.granularity_sqla; delete params.time_grain_sqla;
        delete params.compare_lag; delete params.compare_suffix; delete params.invert_delta_color;
      }
      if (document.getElementById("nr-f-kpi-goal-on").checked) {
        const tv = document.getElementById("nr-f-kpi-target").value.trim();
        if (tv !== "") params.kpi_target = Number(tv); else delete params.kpi_target;
        const tl = document.getElementById("nr-f-kpi-target-lbl").value.trim();
        if (tl) params.kpi_target_label = tl; else delete params.kpi_target_label;
      } else {
        delete params.kpi_target; delete params.kpi_target_label;
      }
    } else if (short === "pie") {
      params.groupby = dim ? [dim] : [];
      params.metric = firstMetric;
      const showLbls = document.getElementById("nr-f-values").checked;
      params.show_labels = showLbls;
      params.show_values = showLbls;
      params.donut = document.getElementById("nr-f-donut").value !== "0";
      params.label_type = document.getElementById("nr-f-pie-lbl").value;
      if (document.getElementById("nr-f-other").checked) params.other_bucket = true;
      else delete params.other_bucket;
      delete params.metrics; delete params.x_axis; delete params.time_grain_sqla; delete params.query_mode;
    } else if (short === "heatmap_v2") {
      params.all_columns_x = dim;
      params.all_columns_y = dim2;
      params.metric = firstMetric;
      const showVals = document.getElementById("nr-f-values").checked;
      params.show_values = showVals;
      params.show_value = showVals;
      delete params.metrics; delete params.x_axis; delete params.groupby; delete params.time_grain_sqla; delete params.query_mode;
    } else if (short === "table") {
      params.query_mode = "aggregate";
      params.groupby = dim2 && dim2 !== dim ? [dim, dim2] : (dim ? [dim] : []);
      params.metrics = compiledMetrics;
      delete params.metric; delete params.x_axis; delete params.all_columns; delete params.order_by_cols; delete params.time_grain_sqla;
      params.order_desc = sortChoice !== "asc";
      if (sortChoice === "x_asc") { params.x_axis_sort = dim; params.x_axis_sort_asc = true; }
      else { delete params.x_axis_sort; delete params.x_axis_sort_asc; }
      params.show_cell_bars = document.getElementById("nr-f-cellbars").checked;
    } else {
      // Bar, Line, Area, Combo, Scatter (categorical)
      delete params.query_mode; delete params.metric; delete params.all_columns_x; delete params.all_columns_y;
      delete params.scatter_mode; delete params.entity; delete params.x_metric; delete params.y_metric; delete params.size_metric;
      params.x_axis = dim;
      params.metrics = compiledMetrics;
      if (short !== "combo" && dim2 && dim2 !== dim) params.groupby = [dim2];
      else delete params.groupby;

      if (grain && (short === "line" || short === "area" || short === "bar" || short === "combo")) {
        params.time_grain_sqla = grain;
        if (params.row_limit < 10000) params.row_limit = 10000;
      } else {
        delete params.time_grain_sqla;
      }

      if (sortChoice === "x_asc") { params.x_axis_sort = dim; params.x_axis_sort_asc = true; params.order_desc = false; }
      else if (sortChoice === "asc") { delete params.x_axis_sort; params.x_axis_sort_asc = true; params.order_desc = false; }
      else { delete params.x_axis_sort; delete params.x_axis_sort_asc; params.order_desc = true; }

      if (short === "bar") {
        params.orientation = document.getElementById("nr-f-orient").value;
      } else {
        delete params.orientation;
      }
      if (short === "bar" || short === "area") {
        const st = document.getElementById("nr-f-stack").value;
        if (st === "Stack") { params.stack = "Stack"; delete params.stack_percent; }
        else if (st === "percent") { params.stack = "Stack"; params.stack_percent = true; }
        else { delete params.stack; delete params.stack_percent; }
      } else {
        delete params.stack; delete params.stack_percent;
      }

      const showVals = document.getElementById("nr-f-values").checked;
      params.show_values = showVals;
      params.show_value = showVals;
      if (document.getElementById("nr-f-logaxis").checked) params.logAxis = true;
      else { delete params.logAxis; delete params.log_axis; }

      const xt = document.getElementById("nr-f-xtitle").value.trim();
      const yt = document.getElementById("nr-f-ytitle").value.trim();
      const xf = document.getElementById("nr-f-xfmt")?.value || "";
      if (xt) params.x_axis_title = xt; else delete params.x_axis_title;
      if (yt) params.y_axis_title = yt; else delete params.y_axis_title;
      if (xf) params.x_axis_format = xf; else delete params.x_axis_format;

      const ymin = document.getElementById("nr-f-ymin").value.trim();
      const ymax = document.getElementById("nr-f-ymax").value.trim();
      if (ymin !== "") params.y_min = Number(ymin); else delete params.y_min;
      if (ymax !== "") params.y_max = Number(ymax); else delete params.y_max;
      if (ymin !== "" || ymax !== "") params.y_axis_bounds = [ymin !== "" ? Number(ymin) : null, ymax !== "" ? Number(ymax) : null];
      else delete params.y_axis_bounds;

      // Right Y2 axis
      const y2t = document.getElementById("nr-f-y2title").value.trim();
      const y2f = document.getElementById("nr-f-y2fmt").value;
      const y2min = document.getElementById("nr-f-y2min").value.trim();
      const y2max = document.getElementById("nr-f-y2max").value.trim();
      if (y2t) params.y_axis_2_title = y2t; else delete params.y_axis_2_title;
      if (y2f) params.y_axis_2_format = y2f; else delete params.y_axis_2_format;
      if (y2min !== "") params.y2_min = Number(y2min); else delete params.y2_min;
      if (y2max !== "") params.y2_max = Number(y2max); else delete params.y2_max;

      // Reference lines
      const cleanRef = (editState ? editState.refLines : []).filter((rl) => rl && rl.value !== "" && rl.value != null);
      if (cleanRef.length) params.reference_lines = deepClone(cleanRef);
      else delete params.reference_lines;
    }

    // Legend & Series Config / Label Colors (XY + Pie)
    if (short !== "big_number_total" && short !== "table" && short !== "heatmap_v2") {
      const leg = document.getElementById("nr-f-legend").value;
      if (leg === "off") { params.show_legend = false; params.legendOrientation = "off"; }
      else if (leg === "auto") { delete params.show_legend; delete params.legendOrientation; }
      else { params.show_legend = true; params.legendOrientation = leg; }

      const cleanSc = {};
      for (const [k, v] of Object.entries(editState ? editState.seriesConfig : {})) {
        if (v && Object.keys(v).length) cleanSc[k] = deepClone(v);
      }
      if (Object.keys(cleanSc).length) params.series_config = cleanSc;
      else delete params.series_config;

      const cleanLc = {};
      for (const [k, v] of Object.entries(editState ? editState.labelColors : {})) {
        if (v) cleanLc[k] = v;
      }
      if (Object.keys(cleanLc).length) params.label_colors = cleanLc;
      else delete params.label_colors;

      if (editState && Array.isArray(editState.seriesOrder) && editState.seriesOrder.length) {
        params.series_order = editState.seriesOrder.slice();
      } else {
        delete params.series_order;
      }
    }

    if (d3Fmt && d3Fmt !== "SMART_NUMBER") {
      if (short === "pie") { params.number_format = d3Fmt; delete params.y_axis_format; }
      else { params.y_axis_format = d3Fmt; delete params.number_format; }
    } else {
      delete params.y_axis_format; delete params.number_format;
    }
    if (curFmt) params.currency_format = curFmt;
    else delete params.currency_format;

    return { id: editState ? editState.chartId : "__draft__", name, viz_type: vizType, table_ref: tableRef, params };
  }

  // Which of report-format.js' fields a chart has
  function formatFlags() {
    const val = (id) => (document.getElementById(id) || {}).value;
    const v = val("nr-f-viz"), rows = (editState && editState.metricRows) || [];
    const canRange = v === "bar" && rows.length >= 2;
    const range = canRange && val("nr-f-stack") === "range";
    const xy = v === "scatter" && val("nr-f-smode") === "xy";
    const axes = ["bar", "line", "area", "combo", "scatter"].includes(v);
    return {
      chart: v !== "markdown", table: v === "table", heat: v === "heatmap_v2", xy, canRange, range, span: xy || range,
      drawn: axes || ["pie", "funnel", "treemap", "gauge", "heatmap_v2"].includes(v), noted: axes && !range, lined: axes && !range,
      raw: xy && !!(document.getElementById("nr-x-raw") || {}).checked,
    };
  }

  const scatterNumber = (v) => (String(v).trim() !== "" && !isNaN(Number(v)) ? Number(v) : v);

  function dimFields() {
    const at = (id) => document.getElementById(id).value;
    return { short: at("nr-f-viz"), dim: at("nr-f-dim"), dim2: at("nr-f-dim2") };
  }

  function buildDraftChart() {
    const d = buildDraftBase();
    if (!d.params || d.viz_type === "markdown") return d;
    const p = d.params, f = formatFlags(), kind = document.getElementById("nr-f-viz").value;
    if (editState && editState.originalChart) NRFormat.keepDims(p, editState.originalChart.params || {}, editState.dimsAtOpen, dimFields());
    const more = NRFormat.moreDims(p, kind), moreEl = document.getElementById("nr-dim-more");
    moreEl.hidden = !more.length || f.range;
    moreEl.textContent = more.length ? `Also grouped by ${more.join(", ")}. That stays, as long as you don't change these fields.` : "";
    NRFormat.store(p, f);
    if (f.range) {
      p.dumbbell_mode = true;
      const two = ["nr-f-range-a", "nr-f-range-b"].map((id) => document.getElementById(id).value.trim());
      if (two[0] && two[1]) p.dumbbell_labels = two; else delete p.dumbbell_labels;
      delete p.stack; delete p.stack_percent; delete p.groupby; delete p.drill_down;
    } else { delete p.dumbbell_mode; delete p.dumbbell_labels; }
    if (f.raw) {
      const col = (id) => document.getElementById(id).value;
      p.x_metric = col("nr-f-sx-col"); p.y_metric = col("nr-f-sy-col");
      if (col("nr-f-ss-col")) p.size_metric = col("nr-f-ss-col");
    }
    if (f.xy) {
      for (const [id, key] of [["nr-f-ymin", "y_min"], ["nr-f-ymax", "y_max"]]) {
        const v = document.getElementById(id).value.trim();
        if (v !== "") p[key] = Number(v); else delete p[key];
      }
      delete p.y_axis_bounds;
    }
    if (f.lined && editState) {
      const lines = editState.refLines.filter((rl) => rl && rl.value !== "" && rl.value != null)
        .map((rl) => (f.xy && rl.axis === "x" ? { ...deepClone(rl), value: scatterNumber(rl.value) } : deepClone(rl)));
      if (lines.length) p.reference_lines = lines; else delete p.reference_lines;
    }
    if (f.noted && editState) {
      const told = editState.annotations.filter((a) => a && a.x !== "" && a.x != null && a.y !== "" && a.y != null)
        .map((a) => { const c = deepClone(a); for (const k of ["x", "label_x"]) if (f.xy && c[k] != null) c[k] = scatterNumber(c[k]); return c; });
      if (told.length) p.annotations = told; else delete p.annotations;
    }
    return d;
  }

  function syncFormatExtras() {
    const f = formatFlags();
    NRFormat.show(f);
    for (const id of ["nr-f-sx-agg", "nr-f-sy-agg", "nr-f-ss-agg"]) document.getElementById(id).closest("label").hidden = f.raw;
    for (const id of ["nr-f-sx-agg", "nr-f-sy-agg", "nr-f-ss-agg"]) document.getElementById(id).closest(".nr-row-2").classList.toggle("is-one", f.raw);
    document.getElementById("nr-f-limit").max = String(rowCap());
    if (f.range) {
      document.getElementById("nr-wrap-orient").hidden = true;
      document.getElementById("nr-wrap-dim2").hidden = true;
      document.getElementById("nr-wrap-values").hidden = true;
      document.getElementById("nr-wrap-drill").hidden = true;
      document.getElementById("nr-acc-reflines").hidden = true;
    }
  }

  const rowCap = () => (document.getElementById("nr-f-viz").value === "scatter" ? 50000 : 10000);

  function querySignature(chart) {
    if (!chart || chart.viz_type === "markdown" || chart.viz_type === "note") return "markdown";
    const p = chart.params || {};
    const v = chart.viz_type;
    let shape = v;
    if (v === "echarts_timeseries_bar" || v === "echarts_timeseries_line" || v === "echarts_area" || v === "combo" || (v === "echarts_timeseries_scatter" && p.scatter_mode !== "xy")) {
      shape = "xy_series";
    }
    return JSON.stringify({
      table: chart.table_ref, shape,
      raw: !!p.scatter_raw, qm: p.query_mode || "", sm: p.scatter_mode || "", ent: p.entity || "",
      xm: p.x_metric || null, ym: p.y_metric || null, sizeM: p.size_metric || null,
      x: p.x_axis || p.granularity_sqla || p.all_columns_x || "",
      y: p.all_columns_y || "",
      gb: p.groupby || [], gr: p.groupbyRows || [], gc: p.groupbyColumns || [],
      cols: p.all_columns || [],
      m: p.metric || null, ms: p.metrics || null,
      grain: p.time_grain_sqla || "",
      lim: p.row_limit || 0,
      other: !!p.other_bucket,
      flt: p.adhoc_filters || [],
      icf: !!p.ignore_cross_filters,
      isl: !!p.ignore_slicers,
      ord: p.order_by_cols || [],
      odesc: !!p.order_desc,
      xs: p.x_axis_sort || "", xsa: !!p.x_axis_sort_asc,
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
    const visSet = visibleChartIdSet();
    const count = Object.keys(spec.charts || {}).filter((id) => !visSet || visSet.has(id)).length;
    const empty = document.getElementById("nr-empty");
    if (empty) empty.hidden = count > 0;
  }

  function updateCardChromeLive(card, draft) {
    const titleWrap = card.querySelector(".nr-card-title-wrap");
    const titleEl = card.querySelector(".nr-card-title");
    if (titleEl && !card.querySelector(".nr-title-inline")) {
      titleEl.textContent = draft.name;
      titleEl.title = draft.name;
    }
    if (titleWrap) {
      let subEl = titleWrap.querySelector(".nr-card-sub");
      const isKpi = String(draft.viz_type || "").startsWith("big_number");
      const subTxt = (!isKpi && draft.params && draft.params.subtitle) || "";
      if (subTxt) {
        if (!subEl) { subEl = document.createElement("p"); subEl.className = "nr-card-sub"; titleWrap.append(subEl); }
        subEl.textContent = subTxt;
      } else if (subEl) {
        subEl.remove();
      }
    }
    const isSection = (draft.viz_type === "markdown" || draft.viz_type === "note") && !!(draft.params && draft.params.section_header);
    card.classList.toggle("is-section-header", isSection);
    card.classList.toggle("nr-theme-obsidian", !!draft.params && draft.params.canvas_theme === "obsidian");
    const note = (draft.params && draft.params.source_note) || "";
    let noteEl = card.querySelector(".nr-card-source");
    if (note && !noteEl) { noteEl = document.createElement("div"); noteEl.className = "nr-card-source"; card.querySelector(".nr-card-body").after(noteEl); }
    if (noteEl) { if (note) { noteEl.textContent = note; noteEl.title = note; } else noteEl.remove(); }
    const hUnits = editState.isNew
      ? (editState.draftHeight || defaultSizeForViz(vizShort(draft.viz_type)).height)
      : Number(card.dataset.height || 50);
    applyCardHeight(card, hUnits, draft.viz_type);
  }

  function triggerLivePreview() {
    if (!editState || !drawer || drawer.hidden) return;
    const errBox = document.getElementById("nr-form-error");
    errBox.hidden = true;

    syncFormatExtras();
    const draft = buildDraftChart();
    const cid = String(editState.chartId);
    const card = editState.isNew ? ensureDraftCard(draft) : document.querySelector(`.nr-card[data-chart-id="${cid}"]`);
    if (!card) return;

    updateCardChromeLive(card, draft);
    const body = document.getElementById(`nr-body-${cid}`);
    if (!body) return;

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

    // Tier 1: Query unchanged -> 0ms instant visual re-render!
    if (sig === editState.lastQuerySig && cached && !cached.error) {
      if (editState.previewTimer) clearTimeout(editState.previewTimer);
      card.classList.remove("is-preview-loading");
      renderChartData(body, draft, cached);
      setPreviewStatus("Instant", "ok");
      return;
    }

    if (!draft.table_ref) return;
    if (draft.viz_type === "heatmap_v2" && (!draft.params.all_columns_x || !draft.params.all_columns_y)) {
      setPreviewStatus("Pick X & Y", "busy");
      return;
    }

    // Tier 2: Query changed -> debounced server preview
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
            filters: activeFiltersFor(cid, draft),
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
        renderColumnsConfigUI();
        renderSeriesColorsUI();
        renderCondFmtUI();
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
          updateCardChromeLive(card, editState.originalChart);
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
    closePopover();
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

    // Reset open accordions cleanly
    document.querySelectorAll(".nr-acc").forEach((d) => { d.open = false; });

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
        colConfigs: deepClone(p.column_config || {}),
        seriesConfig: deepClone(p.series_config || {}),
        seriesOrder: Array.isArray(p.series_order) ? p.series_order.slice() : [],
        labelColors: deepClone(p.label_colors || {}),
        refLines: deepClone(p.reference_lines || []),
        annotations: deepClone(p.annotations || []),
        condRules: deepClone(p.conditional_formatting || []),
        colInfo: { columns: [], measures: [] },
        previewTimer: null,
        previewAbort: null,
      };

      const card = document.querySelector(`.nr-card[data-chart-id="${cid}"]`);
      if (card) { card.classList.add("is-editing"); card.scrollIntoView({ behavior: "smooth", block: "nearest" }); }
      updateSqlViewer(cached);

      nameTouched = true;
      document.getElementById("nr-name-hint").hidden = true;
      const short = vizShort(existingChart.viz_type);
      document.getElementById("nr-f-viz").value = short;
      document.getElementById("nr-f-name").value = existingChart.name || "";
      document.getElementById("nr-f-md-title").value = existingChart.name || "";
      document.getElementById("nr-f-markdown").value = p.markdown || "";
      const mdSec = document.getElementById("nr-f-md-section");
      if (mdSec) mdSec.checked = !!p.section_header;
      document.getElementById("nr-f-subtitle").value = short === "big_number_total" ? (p.subheader || "") : (p.subtitle || "");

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

      const smode = (short === "scatter" && (p.scatter_mode === "xy" || (p.x_metric && p.y_metric))) ? "xy" : "category";
      if (document.getElementById("nr-f-smode")) {
        document.getElementById("nr-f-smode").value = smode;
        document.querySelectorAll("[data-smode]").forEach((b) => b.classList.toggle("active", b.dataset.smode === smode));
      }
      const xm = p.x_metric || {}, ym = p.y_metric || {}, sm = p.size_metric || {};
      const colOf = (m) => (typeof m === "string") ? m : (m && m.column && m.column.column_name) || (typeof m.column === "string" ? m.column : "");
      if (document.getElementById("nr-f-sx-agg")) document.getElementById("nr-f-sx-agg").value = (xm.aggregate || "SUM").toUpperCase();
      if (document.getElementById("nr-f-sy-agg")) document.getElementById("nr-f-sy-agg").value = (ym.aggregate || "SUM").toUpperCase();
      if (document.getElementById("nr-f-ss-agg")) document.getElementById("nr-f-ss-agg").value = (sm.aggregate || "SUM").toUpperCase();

      const dim = (short === "pivot_table_v2" ? (p.groupbyRows && p.groupbyRows[0]) : null)
        || p.entity || p.all_columns_x || p.x_axis || (p.groupby && p.groupby[0]) || "";
      const dim2 = (short === "pivot_table_v2" ? (p.groupbyColumns && p.groupbyColumns[0]) : null)
        || p.all_columns_y || ((p.x_axis || p.entity) ? (p.groupby && p.groupby[0]) : (p.groupby && p.groupby[1])) || "";

      if (document.getElementById("nr-f-drill")) document.getElementById("nr-f-drill").checked = !!p.drill_down;
      if (document.getElementById("nr-f-gmin")) document.getElementById("nr-f-gmin").value = p.gauge_min != null ? String(p.gauge_min) : "";
      if (document.getElementById("nr-f-gmax")) document.getElementById("nr-f-gmax").value = p.gauge_max != null ? String(p.gauge_max) : "";
      if (document.getElementById("nr-f-gtarget")) document.getElementById("nr-f-gtarget").value = p.gauge_target != null ? String(p.gauge_target) : "";
      if (document.getElementById("nr-f-pivot-heat")) document.getElementById("nr-f-pivot-heat").checked = !!p.pivot_heatmap;

      const isKpiTrend = existingChart.viz_type === "big_number" && !!(p.x_axis || p.granularity_sqla);
      document.getElementById("nr-f-kpi-trend").checked = isKpiTrend;
      document.getElementById("nr-f-kpi-grain").value = p.time_grain_sqla || "P1M";
      document.getElementById("nr-f-kpi-lag").value = p.compare_lag ? String(p.compare_lag) : "";
      document.getElementById("nr-f-kpi-suffix").value = p.compare_suffix || "";
      document.getElementById("nr-f-kpi-invert").checked = !!p.invert_delta_color;
      document.getElementById("nr-f-kpi-goal-on").checked = p.kpi_target != null && p.kpi_target !== "";
      document.getElementById("nr-f-kpi-target").value = p.kpi_target != null ? String(p.kpi_target) : "";
      document.getElementById("nr-f-kpi-target-lbl").value = p.kpi_target_label || "";

      let rawSort = "", rawDir = "desc";
      if (Array.isArray(p.order_by_cols) && p.order_by_cols.length) {
        try {
          const parsed = typeof p.order_by_cols[0] === "string" ? JSON.parse(p.order_by_cols[0]) : p.order_by_cols[0];
          rawSort = parsed[0] || "";
          rawDir = parsed[1] ? "asc" : "desc";
        } catch (_e) {}
      }
      document.getElementById("nr-f-raw-dir").value = rawDir;
      document.getElementById("nr-f-limit").value = p.row_limit ? String(p.row_limit) : "";
      document.getElementById("nr-f-grain").value = p.time_grain_sqla || "";
      document.getElementById("nr-f-other").checked = !!p.other_bucket;

      let sortVal = "desc";
      if (p.x_axis_sort && p.x_axis_sort === dim && p.x_axis_sort_asc) sortVal = "x_asc";
      else if (p.order_desc === false) sortVal = "asc";
      document.getElementById("nr-f-sort").value = sortVal;

      // Bar & Pie style
      const orient = p.orientation || "vertical";
      document.getElementById("nr-f-orient").value = orient;
      document.querySelectorAll("#nr-seg-orient .nr-seg-btn").forEach((b) => b.classList.toggle("active", b.dataset.orient === orient));
      const stack = p.dumbbell_mode ? "range" : p.stack_percent ? "percent" : (p.stack === "Stack" || p.stack === true ? "Stack" : "");
      document.getElementById("nr-f-stack").value = stack;
      document.querySelectorAll("#nr-seg-stack .nr-seg-btn").forEach((b) => b.classList.toggle("active", b.dataset.stack === stack));
      const donutVal = p.donut === false ? "0" : "1";
      document.getElementById("nr-f-donut").value = donutVal;
      document.querySelectorAll("#nr-seg-donut .nr-seg-btn").forEach((b) => b.classList.toggle("active", b.dataset.donut === donutVal));
      document.getElementById("nr-f-pie-lbl").value = p.label_type || (p.show_legend === false ? "key_percent" : "percent");

      // Axes & Scale
      document.getElementById("nr-f-xtitle").value = p.x_axis_title || "";
      document.getElementById("nr-f-ytitle").value = p.y_axis_title || "";
      const xfmtEl = document.getElementById("nr-f-xfmt");
      if (xfmtEl) {
        const xf = p.x_axis_format || "";
        if (xf && ![...xfmtEl.options].some((o) => o.value === xf)) {
          const opt = document.createElement("option");
          opt.value = xf;
          opt.textContent = xf;
          xfmtEl.append(opt);
        }
        xfmtEl.value = xf;
      }
      const bounds = Array.isArray(p.y_axis_bounds) ? p.y_axis_bounds : [null, null];
      const ymin = p.y_min != null ? p.y_min : bounds[0];
      const ymax = p.y_max != null ? p.y_max : bounds[1];
      document.getElementById("nr-f-ymin").value = ymin != null ? String(ymin) : "";
      document.getElementById("nr-f-ymax").value = ymax != null ? String(ymax) : "";
      document.getElementById("nr-f-logaxis").checked = !!(p.logAxis || p.log_axis);
      document.getElementById("nr-f-y2title").value = p.y_axis_2_title || "";
      document.getElementById("nr-f-y2fmt").value = p.y_axis_2_format || "";
      document.getElementById("nr-f-y2min").value = p.y2_min != null ? String(p.y2_min) : "";
      document.getElementById("nr-f-y2max").value = p.y2_max != null ? String(p.y2_max) : "";

      // Legend
      const legVal = p.show_legend === false ? "off" : (p.legendOrientation || "auto");
      document.getElementById("nr-f-legend").value = legVal;
      document.querySelectorAll("#nr-seg-legend .nr-seg-btn").forEach((b) => b.classList.toggle("active", b.dataset.leg === legVal));

      // Toggles
      document.getElementById("nr-f-values").checked = short === "pie"
        ? (p.show_labels !== false && p.show_values !== false)
        : !!(p.show_values || p.show_value);
      document.getElementById("nr-f-cellbars").checked = !!p.show_cell_bars;
      document.getElementById("nr-f-totals").checked = short === "pivot_table_v2" ? (p.show_totals !== false) : !!p.show_totals;
      document.getElementById("nr-f-ignore-cf").checked = !!p.ignore_cross_filters;
      document.getElementById("nr-f-ignore-slicers").checked = !!p.ignore_slicers;

      document.getElementById("nr-f-where").value = parsedFilters.firstSql;
      document.getElementById("nr-where-fold").open = !!parsedFilters.firstSql;

      NRFormat.load(p);
      const ends = Array.isArray(p.dumbbell_labels) ? p.dumbbell_labels : [];
      document.getElementById("nr-f-range-a").value = ends[0] != null ? String(ends[0]) : "";
      document.getElementById("nr-f-range-b").value = ends[1] != null ? String(ends[1]) : "";
      loadFormatUI(p.number_format || p.y_axis_format || p.valueFormat || "", p.currency_format);
      renderRefLinesUI();
      renderCondFmtUI();
      syncDrawerFields();
      if (existingChart.table_ref) {
        await populateColumns(existingChart.table_ref, {
          dim, dim2, kpiX: p.x_axis || p.granularity_sqla || "", rawCols: p.all_columns || [], rawSort,
          sxCol: colOf(xm), syCol: colOf(ym), ssCol: colOf(sm),
        });
      }
      updateAccordionBadges();
      editState.dimsAtOpen = dimFields();
      editState.lastQuerySig = querySignature(buildDraftChart());
    } else {
      const defSize = defaultSizeForViz("bar");
      editState = {
        isNew: true, chartId: "__draft__",
        originalChart: null, originalData: null, latestPreviewData: null, lastQuerySig: "",
        draftWidth: defSize.width, draftHeight: defSize.height,
        metricRows: [{ kind: "simple", agg: "SUM", col: "", origLabel: "" }],
        filterRows: [], extraAdhocFilters: [],
        colConfigs: {}, seriesConfig: {}, seriesOrder: [], labelColors: {}, refLines: [], annotations: [], condRules: [],
        colInfo: { columns: [], measures: [] },
        previewTimer: null, previewAbort: null,
      };

      nameTouched = false;
      document.getElementById("nr-name-hint").hidden = false;
      document.getElementById("nr-f-viz").value = "bar";
      document.getElementById("nr-f-name").value = "";
      document.getElementById("nr-f-md-title").value = "";
      document.getElementById("nr-f-markdown").value = "";
      if (document.getElementById("nr-f-md-section")) document.getElementById("nr-f-md-section").checked = false;
      document.getElementById("nr-f-subtitle").value = "";
      document.getElementById("nr-f-tmode").value = "aggregate";
      document.querySelectorAll("[data-tmode]").forEach((b) => b.classList.toggle("active", b.dataset.tmode === "aggregate"));
      if (document.getElementById("nr-f-smode")) {
        document.getElementById("nr-f-smode").value = "category";
        document.querySelectorAll("[data-smode]").forEach((b) => b.classList.toggle("active", b.dataset.smode === "category"));
      }
      if (document.getElementById("nr-f-drill")) document.getElementById("nr-f-drill").checked = false;
      if (document.getElementById("nr-f-gmin")) document.getElementById("nr-f-gmin").value = "0";
      if (document.getElementById("nr-f-gmax")) document.getElementById("nr-f-gmax").value = "100";
      if (document.getElementById("nr-f-gtarget")) document.getElementById("nr-f-gtarget").value = "";
      if (document.getElementById("nr-f-pivot-heat")) document.getElementById("nr-f-pivot-heat").checked = false;
      document.getElementById("nr-f-limit").value = "15";
      document.getElementById("nr-f-grain").value = "";
      document.getElementById("nr-f-other").checked = false;
      document.getElementById("nr-f-sort").value = "desc";
      document.getElementById("nr-f-kpi-trend").checked = false;
      document.getElementById("nr-f-kpi-lag").value = "";
      document.getElementById("nr-f-kpi-suffix").value = "";
      document.getElementById("nr-f-kpi-invert").checked = false;
      document.getElementById("nr-f-kpi-goal-on").checked = false;
      document.getElementById("nr-f-kpi-target").value = "";
      document.getElementById("nr-f-kpi-target-lbl").value = "";
      document.getElementById("nr-f-orient").value = "vertical";
      document.querySelectorAll("#nr-seg-orient .nr-seg-btn").forEach((b) => b.classList.toggle("active", b.dataset.orient === "vertical"));
      document.getElementById("nr-f-stack").value = "";
      document.querySelectorAll("#nr-seg-stack .nr-seg-btn").forEach((b) => b.classList.toggle("active", b.dataset.stack === ""));
      document.getElementById("nr-f-donut").value = "1";
      document.querySelectorAll("#nr-seg-donut .nr-seg-btn").forEach((b) => b.classList.toggle("active", b.dataset.donut === "1"));
      document.getElementById("nr-f-pie-lbl").value = "percent";
      document.getElementById("nr-f-xtitle").value = "";
      document.getElementById("nr-f-ytitle").value = "";
      if (document.getElementById("nr-f-xfmt")) document.getElementById("nr-f-xfmt").value = "";
      document.getElementById("nr-f-ymin").value = "";
      document.getElementById("nr-f-ymax").value = "";
      document.getElementById("nr-f-logaxis").checked = false;
      document.getElementById("nr-f-y2title").value = "";
      document.getElementById("nr-f-y2fmt").value = "";
      document.getElementById("nr-f-y2min").value = "";
      document.getElementById("nr-f-y2max").value = "";
      document.getElementById("nr-f-legend").value = "auto";
      document.querySelectorAll("#nr-seg-legend .nr-seg-btn").forEach((b) => b.classList.toggle("active", b.dataset.leg === "auto"));
      document.getElementById("nr-f-values").checked = false;
      document.getElementById("nr-f-cellbars").checked = false;
      document.getElementById("nr-f-totals").checked = false;
      document.getElementById("nr-f-ignore-cf").checked = false;
      document.getElementById("nr-f-ignore-slicers").checked = false;
      document.getElementById("nr-f-where").value = "";
      document.getElementById("nr-where-fold").open = false;
      NRFormat.load({});
      document.getElementById("nr-f-range-a").value = document.getElementById("nr-f-range-b").value = "";
      loadFormatUI("SMART_NUMBER", null);
      renderRefLinesUI();
      renderCondFmtUI();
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
    closePopover();
    if (revert && editState) revertEditingChart();
    if (drawer) drawer.hidden = true;
    if (slicerDrawer) slicerDrawer.hidden = true;
    requestAnimationFrame(() => echartsById.forEach((inst) => inst.resize()));
  }

  // ── Inspector Event Wiring ────────────────────────────────────────────────

  if (form) {
    document.querySelectorAll(".nr-tab").forEach((b) => {
      b.addEventListener("click", () => setActiveTab(b.dataset.tab));
    });

    document.getElementById("nr-viz-grid").addEventListener("keydown", (e) => {      // (a radio group: arrows choose, Tab leaves)
      const step = {ArrowRight: 1, ArrowDown: 1, ArrowLeft: -1, ArrowUp: -1}[e.key];
      if (!step || e.altKey || e.ctrlKey || e.metaKey) return;
      const all = [...document.querySelectorAll(".nr-viz-ico")], at = all.indexOf(e.target.closest(".nr-viz-ico"));
      if (at < 0) return;
      e.preventDefault();
      const next = all[(at + step + all.length) % all.length];
      next.click(); next.focus();
    });
    document.querySelectorAll(".nr-viz-ico").forEach((b) => {
      b.addEventListener("click", () => {
        const nextViz = b.dataset.viz;
        document.getElementById("nr-f-viz").value = nextViz;
        if (nextViz === "combo" && editState && editState.metricRows.length < 2) {
          const cols = (editState.colInfo && editState.colInfo.columns) || [];
          const used = new Set(editState.metricRows.map((m) => m.col));
          const nextNum = cols.find((c) => c.numeric && !used.has(c.name)) || cols.find((c) => c.numeric);
          if (nextNum) editState.metricRows.push({ kind: "simple", agg: "AVG", col: nextNum.name, origLabel: "" });
        }
        if (nextViz === "pivot_table_v2") {
          document.getElementById("nr-f-totals").checked = true;
        }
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

    document.querySelectorAll("[data-tmode]").forEach((b) => {
      b.addEventListener("click", () => {
        document.getElementById("nr-f-tmode").value = b.dataset.tmode;
        document.querySelectorAll("[data-tmode]").forEach((x) => x.classList.toggle("active", x === b));
        syncDrawerFields();
        triggerLivePreview();
      });
    });

    document.querySelectorAll("[data-smode]").forEach((b) => {
      b.addEventListener("click", () => {
        document.getElementById("nr-f-smode").value = b.dataset.smode;
        document.querySelectorAll("[data-smode]").forEach((x) => x.classList.toggle("active", x === b));
        syncDrawerFields();
        triggerLivePreview();
      });
    });
    ["nr-f-sx-agg", "nr-f-sx-col", "nr-f-sy-agg", "nr-f-sy-col", "nr-f-ss-agg", "nr-f-ss-col"].forEach((id) => {
      document.getElementById(id)?.addEventListener("change", triggerLivePreview);
    });
    document.getElementById("nr-f-drill")?.addEventListener("change", triggerLivePreview);
    document.getElementById("nr-f-md-section")?.addEventListener("change", triggerLivePreview);
    document.getElementById("nr-f-pivot-heat")?.addEventListener("change", triggerLivePreview);
    ["nr-f-gmin", "nr-f-gmax", "nr-f-gtarget"].forEach((id) => {
      document.getElementById(id)?.addEventListener("input", triggerLivePreview);
    });

    document.getElementById("nr-raw-cols-clear")?.addEventListener("click", () => {
      document.querySelectorAll("#nr-raw-cols-list input:checked").forEach((cb) => {
        cb.checked = false;
        cb.closest(".nr-col-chip")?.classList.remove("checked");
      });
      triggerLivePreview();
    });

    document.getElementById("nr-add-metric")?.addEventListener("click", () => {
      if (!editState) return;
      const cols = (editState.colInfo && editState.colInfo.columns) || [];
      const used = new Set(editState.metricRows.map((m) => m.col));
      const nextNum = cols.find((c) => c.numeric && !used.has(c.name)) || cols.find((c) => c.numeric);
      editState.metricRows.push({
        kind: "simple", agg: nextNum ? "SUM" : "COUNT", col: nextNum ? nextNum.name : "", origLabel: "",
      });
      const dim2Sel = document.getElementById("nr-f-dim2");
      if (editState.metricRows.length > 1 && dim2Sel && dim2Sel.value && document.getElementById("nr-f-viz").value !== "table") {
        dim2Sel.value = "";
      }
      renderMetricRows();
      triggerLivePreview();
    });

    document.getElementById("nr-add-formula")?.addEventListener("click", () => {
      if (!editState) return;
      const v = document.getElementById("nr-f-viz").value;
      const multiAllowed = v === "bar" || v === "line" || v === "area" || v === "combo" || v === "scatter" || v === "table" || v === "pivot_table_v2";
      const row = { kind: "sql", label: "Formula", sqlExpression: "", orig: null, expanded: true };
      if (multiAllowed) editState.metricRows.push(row);
      else editState.metricRows = [row];
      renderMetricRows();
    });

    document.getElementById("nr-add-filter")?.addEventListener("click", () => {
      if (!editState) return;
      const cols = (editState.colInfo && editState.colInfo.columns) || [];
      editState.filterRows.push({ subject: cols[0] ? cols[0].name : "", operator: "==", comparator: "" });
      renderFilterRows();
    });

    document.getElementById("nr-add-refline")?.addEventListener("click", () => {
      if (!editState) return;
      editState.refLines.push({ value: "avg", label: "Average", color: "#dc2626", style: "dashed" });
      renderRefLinesUI();
      triggerLivePreview();
    });

    document.getElementById("nr-add-note")?.addEventListener("click", () => {
      if (!editState) return;
      editState.annotations.push({ label: "" });
      renderNotesUI();
      document.querySelector("#nr-notes-list .nr-rule-card:last-child input")?.focus();
    });
    NRFormat.wire((id) => {
      if (id === "raw" && document.getElementById("nr-x-raw").checked && Number(document.getElementById("nr-f-limit").value) < 1000) document.getElementById("nr-f-limit").value = "10000";
      triggerLivePreview();
    });
    ["nr-f-range-a", "nr-f-range-b"].forEach((id) => document.getElementById(id).addEventListener("input", triggerLivePreview));
    for (const [btn, box, col] of [["nr-x-xfill", "nr-x-xorder", 0], ["nr-x-yfill", "nr-x-yorder", 1]]) {
      document.getElementById(btn).addEventListener("click", () => {
        const d = editState && editState.latestPreviewData;
        if (!d) return;
        const e = document.getElementById(box), now = [...new Set(d.rows.map((r) => String(r[col] == null ? "" : r[col])))];
        e.value = NRFormat.ordered(now, e.value.split("\n").map((x) => x.trim()).filter(Boolean)).join("\n");
        triggerLivePreview();
      });
    }

    document.getElementById("nr-add-condfmt")?.addEventListener("click", () => {
      if (!editState) return;
      const v = document.getElementById("nr-f-viz").value;
      const cols = (editState.latestPreviewData && editState.latestPreviewData.columns) || [];
      editState.condRules.push({
        column: v === "table" ? (cols[cols.length - 1] || "") : "",
        operator: ">", targetValue: 0, colorScheme: "#059669", target: v === "table" ? "bg" : "text",
      });
      renderCondFmtUI();
      triggerLivePreview();
    });

    document.getElementById("nr-f-table").addEventListener("change", async (e) => {
      if (editState) {
        editState.metricRows = [{ kind: "simple", agg: "SUM", col: "", origLabel: "" }];
        editState.filterRows = [];
        editState.extraAdhocFilters = [];
        editState.colConfigs = {};
        editState.seriesOrder = [];
      }
      await populateColumns(e.target.value);
      triggerLivePreview();
    });

    // Data tab inputs
    document.getElementById("nr-f-dim").addEventListener("change", () => { syncTemporalGrain(true); if (!nameTouched) suggestTitle(); triggerLivePreview(); });
    document.getElementById("nr-f-dim2").addEventListener("change", () => { if (editState) editState.seriesOrder = []; if (!nameTouched) suggestTitle(); triggerLivePreview(); });
    document.getElementById("nr-f-grain").addEventListener("change", () => { syncTemporalGrain(false); triggerLivePreview(); });
    document.getElementById("nr-f-limit").addEventListener("input", triggerLivePreview);
    document.getElementById("nr-f-sort").addEventListener("change", triggerLivePreview);
    document.getElementById("nr-f-other").addEventListener("change", triggerLivePreview);
    document.getElementById("nr-f-raw-sort").addEventListener("change", triggerLivePreview);
    document.getElementById("nr-f-raw-dir").addEventListener("change", triggerLivePreview);
    document.getElementById("nr-f-kpi-trend").addEventListener("change", () => {
      document.getElementById("nr-wrap-kpi-trend-cols").hidden = !document.getElementById("nr-f-kpi-trend").checked;
      triggerLivePreview();
    });
    document.getElementById("nr-f-kpi-goal-on").addEventListener("change", () => {
      document.getElementById("nr-wrap-kpi-goal").hidden = !document.getElementById("nr-f-kpi-goal-on").checked;
      triggerLivePreview();
    });
    ["nr-f-kpi-x", "nr-f-kpi-grain", "nr-f-kpi-lag", "nr-f-kpi-suffix", "nr-f-kpi-invert", "nr-f-kpi-target", "nr-f-kpi-target-lbl"].forEach((id) => {
      const el = document.getElementById(id);
      if (el) el.addEventListener(el.tagName === "INPUT" && el.type !== "checkbox" ? "input" : "change", triggerLivePreview);
    });

    // Format tab inputs -> 0ms instant preview!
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
    document.getElementById("nr-f-subtitle").addEventListener("input", triggerLivePreview);
    document.getElementById("nr-f-values").addEventListener("change", triggerLivePreview);
    document.getElementById("nr-f-cellbars").addEventListener("change", triggerLivePreview);
    document.getElementById("nr-f-totals").addEventListener("change", () => { renderColumnsConfigUI(); triggerLivePreview(); });
    document.getElementById("nr-f-pie-lbl").addEventListener("change", triggerLivePreview);

    ["nr-f-xtitle", "nr-f-ytitle", "nr-f-ymin", "nr-f-ymax", "nr-f-y2title", "nr-f-y2min", "nr-f-y2max"].forEach((id) => {
      document.getElementById(id)?.addEventListener("input", () => { updateAccordionBadges(); triggerLivePreview(); });
    });
    document.getElementById("nr-f-logaxis")?.addEventListener("change", () => { updateAccordionBadges(); triggerLivePreview(); });
    document.getElementById("nr-f-xfmt")?.addEventListener("change", () => { updateAccordionBadges(); triggerLivePreview(); });
    document.getElementById("nr-f-y2fmt")?.addEventListener("change", () => { updateAccordionBadges(); triggerLivePreview(); });

    document.querySelectorAll("#nr-seg-orient .nr-seg-btn").forEach((b) => {
      b.addEventListener("click", () => {
        if (editState && document.getElementById("nr-f-orient").value !== b.dataset.orient) {     // (the same lines, turned with the bars)
          editState.refLines.forEach((rl) => { if (rl.axis) rl.axis = rl.axis === "x" ? "y" : "x"; });
        }
        document.getElementById("nr-f-orient").value = b.dataset.orient;
        document.querySelectorAll("#nr-seg-orient .nr-seg-btn").forEach((x) => x.classList.toggle("active", x === b));
        triggerLivePreview();
      });
    });
    document.querySelectorAll("#nr-seg-stack .nr-seg-btn").forEach((b) => {
      b.addEventListener("click", () => {
        document.getElementById("nr-f-stack").value = b.dataset.stack;
        document.querySelectorAll("#nr-seg-stack .nr-seg-btn").forEach((x) => x.classList.toggle("active", x === b));
        syncDrawerFields();
        triggerLivePreview();
      });
    });
    document.querySelectorAll("#nr-seg-donut .nr-seg-btn").forEach((b) => {
      b.addEventListener("click", () => {
        document.getElementById("nr-f-donut").value = b.dataset.donut;
        document.querySelectorAll("#nr-seg-donut .nr-seg-btn").forEach((x) => x.classList.toggle("active", x === b));
        triggerLivePreview();
      });
    });
    document.querySelectorAll("#nr-seg-legend .nr-seg-btn").forEach((b) => {
      b.addEventListener("click", () => {
        document.getElementById("nr-f-legend").value = b.dataset.leg;
        document.querySelectorAll("#nr-seg-legend .nr-seg-btn").forEach((x) => x.classList.toggle("active", x === b));
        updateAccordionBadges();
        triggerLivePreview();
      });
    });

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
    document.getElementById("nr-f-fmt-dec")?.addEventListener("input", (e) => {
      const raw = parseInt(e.target.value, 10);
      if (isNaN(raw)) return;
      fmtState.dec = Math.max(0, Math.min(6, raw));
      fmtState.compact = false;
      document.getElementById("nr-f-fmt-custom").value = "";
      syncFormatUI();
      triggerLivePreview();
    });
    document.getElementById("nr-f-fmt-compact").addEventListener("change", (e) => {
      fmtState.compact = e.target.checked;
      document.getElementById("nr-f-fmt-custom").value = "";
      syncFormatUI();
      triggerLivePreview();
    });
    document.getElementById("nr-f-fmt-custom").addEventListener("input", () => { syncFormatUI(); triggerLivePreview(); });

    // Filter tab inputs
    document.getElementById("nr-f-where").addEventListener("input", () => { updateFilterBadge(); triggerLivePreview(); });
    document.getElementById("nr-f-ignore-cf").addEventListener("change", triggerLivePreview);
    document.getElementById("nr-f-ignore-slicers").addEventListener("change", triggerLivePreview);

    // Save / Add (Single-Card Commit!)
    form.addEventListener("submit", async (e) => {
      e.preventDefault();
      const errBox = document.getElementById("nr-form-error");
      const saveBtn = document.getElementById("nr-save-btn");
      errBox.hidden = true;
      const editId = document.getElementById("nr-f-id").value;
      const draft = buildDraftChart();
      const payload = {
        name: draft.name, viz_type: draft.viz_type, table_ref: draft.table_ref, params: draft.params,
      };
      if (!editId && editState) {
        payload.width = editState.draftWidth || defaultSizeForViz(vizShort(draft.viz_type)).width;
        payload.height = editState.draftHeight || defaultSizeForViz(vizShort(draft.viz_type)).height;
        const pages = getPages();
        if (pages.length && !pages[0]._implicit && activePageId) payload.page_id = activePageId;
      }

      if (editState && editState.previewTimer) clearTimeout(editState.previewTimer);
      if (editState && editState.previewAbort) editState.previewAbort.abort();

      saveBtn.disabled = true;
      saveBtn.textContent = editId ? "Saving…" : "Adding…";
      try {
        await enqueueSave(async () => {
          if (spec.updated_at != null) payload.expected_updated_at = spec.updated_at;
          const url = editId ? `${baseUrl}/charts/${editId}` : `${baseUrl}/charts`;
          const method = editId ? "PUT" : "POST";
          const r = await fetch(url, {
            method, headers: { "Content-Type": "application/json" }, body: JSON.stringify(payload),
          });
          const d = await r.json();
          if (r.status === 409) {
            editState = null;
            closeDrawers(false);
            handleSaveConflict(d);
            return false;
          }
          if (!r.ok || d.error) {
            errBox.textContent = d.error || "Could not save chart.";
            errBox.hidden = false;
            return true;
          }

          const savedChart = d.chart;
          const savedCid = String(savedChart.id);
          spec = d.spec;

          if (editId) {
            const activeFlt = activeFiltersFor(savedCid, savedChart);
            const card = document.querySelector(`.nr-card[data-chart-id="${savedCid}"]`);
            const body = document.getElementById(`nr-body-${savedCid}`);
            editState = null;
            closeDrawers(false);

            if (card && body) {
              card.classList.remove("is-editing", "is-preview-loading");
              updateCardChromeLive(card, savedChart);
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
            removeDraftCard();
            editState = null;
            closeDrawers(false);
            if (!activeFiltersFor(savedCid, savedChart).length && d.data && !d.data.error) {
              dataCache.set(savedCid, d.data);
            }
            renderCanvas(true);
            toast(`Added "${savedChart.name}"`);
          }
          return true;
        });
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
    await enqueueSave(async () => {
      const r = await fetch(`${baseUrl}/charts/${cid}/duplicate`, { method: "POST" });
      const d = await r.json();
      if (!r.ok) { toast(d.error || "Could not duplicate chart", "error"); return false; }
      spec = d.spec;
      renderCanvas(true);
      toast(`Duplicated "${d.chart.name}"`);
      return true;
    });
  }

  async function deleteChart(cid, name) {
    const ok = window.poldrixConfirm
      ? await window.poldrixConfirm(`Remove "${name}" from this report?`, "Remove chart", "Keep it")
      : window.confirm(`Remove "${name}" from this report?`);
    if (!ok) return;
    if (editState && String(editState.chartId) === String(cid)) closeDrawers(false);
    await enqueueSave(async () => {
      const r = await fetch(`${baseUrl}/charts/${cid}`, { method: "DELETE" });
      const d = await r.json();
      if (!r.ok) { toast(d.error || "Could not delete chart", "error"); return false; }
      spec = d.spec;
      dataCache.delete(String(cid));
      tableViewIds.delete(String(cid));
      renderCanvas(true);
      toast(`Removed "${name}"`);
      return true;
    });
  }

  // ── Slicer Drawer ─────────────────────────────────────────────────────────

  async function openSlicerDrawer() {
    if (!slicerDrawer) return;
    closePopover();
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
    const cols = info.columns || [];
    sel.innerHTML = cols.map((c) => `<option value="${esc(c.name)}" data-temp="${c.temporal ? 1 : 0}">${esc(colLabel(c))}</option>`).join("");
    syncSlicerTypeAuto();
  }

  function syncSlicerTypeAuto() {
    const colSel = document.getElementById("nr-sf-col");
    const typeSel = document.getElementById("nr-sf-type");
    if (!colSel || !typeSel) return;
    const opt = colSel.selectedOptions[0];
    typeSel.value = (opt && opt.dataset.temp === "1") ? "date_range" : "multi_select";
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
      const tag = f.type === "date_range" ? "date" : "multi";
      row.innerHTML = `<span><b>${esc(f.label || humanize(f.column))}</b> <small class="muted">${esc(f.column)} · ${tag}</small></span>`;
      const del = iconBtn("×", "Remove filter", () => {
        const next = filters.filter((_, i) => i !== idx);
        slicerState.delete(`${f.table}::${f.column}`);
        syncFiltersToUrl();
        saveLayout({ filters: next }).then(() => renderSlicerList());
      }, "danger");
      row.append(del);
      list.append(row);
    });
  }

  document.getElementById("nr-sf-table")?.addEventListener("change", (e) => populateSlicerCols(e.target.value));
  document.getElementById("nr-sf-col")?.addEventListener("change", syncSlicerTypeAuto);
  document.getElementById("nr-slicer-form")?.addEventListener("submit", async (e) => {
    e.preventDefault();
    const table = document.getElementById("nr-sf-table").value;
    const column = document.getElementById("nr-sf-col").value;
    const type = document.getElementById("nr-sf-type")?.value || "multi_select";
    const label = document.getElementById("nr-sf-label").value.trim() || humanize(column);
    if (!table || !column) return;
    const cur = (spec.settings && Array.isArray(spec.settings.filters)) ? spec.settings.filters.slice() : [];
    if (!cur.some((f) => f.table === table && f.column === column)) {
      cur.push({ table, column, label, type });
      await saveLayout({ filters: cur });
      document.getElementById("nr-sf-label").value = "";
      renderSlicerList();
      toast(`Added filter "${label}"`);
    }
  });

  // ── Toolbar & Global Listeners ────────────────────────────────────────────

  document.getElementById("nr-open-add")?.addEventListener("click", (e) => { e.preventDefault(); openChartDrawer(null); });
  document.getElementById("nr-phone-add")?.addEventListener("click", () => openChartDrawer(null));
  document.getElementById("nr-empty-add")?.addEventListener("click", () => openChartDrawer(null));
  document.getElementById("nr-drawer-close")?.addEventListener("click", () => closeDrawers(true));
  document.getElementById("nr-cancel-btn")?.addEventListener("click", () => closeDrawers(true));
  document.getElementById("nr-open-slicers")?.addEventListener("click", openSlicerDrawer);
  document.getElementById("nr-slicer-close")?.addEventListener("click", () => closeDrawers(true));
  document.getElementById("nr-refresh-now")?.addEventListener("click", () => loadAllCharts(true));
  document.getElementById("edit-layout")?.addEventListener("click", () => { editMode = !editMode; renderCanvas(true); });
  document.getElementById("nr-edit-done")?.addEventListener("click", () => { editMode = false; renderCanvas(true); });

  document.addEventListener("keydown", (e) => {
    if (e.key !== "Escape") return;
    const focusOv = document.getElementById("nr-focus-overlay");
    if (focusOv && !focusOv.hidden) { closeFocusModal(); return; }
    if (popover && !popover.hidden) { closePopover(); return; }
    if ((drawer && !drawer.hidden) || (slicerDrawer && !slicerDrawer.hidden)) closeDrawers(true);
  });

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
      // M8: Skip refresh tick while a previous round is still in flight
      refreshTimer = setInterval(() => { if (!document.hidden && !editState && !refreshInFlight) loadAllCharts(true); }, sec * 1000);
      liveTickTimer = setInterval(updateLivePill, 2000);
    }
  }

  if (window.ResizeObserver) {
    const ro = new ResizeObserver(() => {
      echartsById.forEach((inst) => { try { inst.resize(); } catch (_e) {} });
      if (focusInst) { try { focusInst.resize(); } catch (_e) {} }
    });
    ro.observe(document.getElementById("nr-canvas"));
  }
  window.addEventListener("resize", () => {
    syncDrawerHeight();
    echartsById.forEach((inst) => { try { inst.resize(); } catch (_e) {} });
    if (focusInst) { try { focusInst.resize(); } catch (_e) {} }
  });
  window.addEventListener("scroll", syncDrawerHeight, { passive: true });

  document.querySelectorAll(".bar-buttons details.menu").forEach((d) => {
    d.addEventListener("toggle", () => {
      if (!d.open) return;
      document.querySelectorAll(".bar-buttons details.menu[open]").forEach((other) => { if (other !== d) other.open = false; });
    });
  });

  // Boot!
  hydrateFiltersFromUrl();
  renderCanvas(false);
  startAutoRefresh();
  if (canWrite && shell.dataset.chartOf) {
    openChartDrawer(null);
  }
})();
