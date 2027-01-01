// SPDX-License-Identifier: AGPL-3.0-only
// Native reports: how a chart is dressed (ramps, readable ink, event lines, notes, change texts) as plain functions, and
// the editor's fields for it. Loaded before report-native.js; the functions are also run by tests/unit/test_report_format.py.
(function (root, make) {
  const api = make();
  if (typeof module !== "undefined" && module.exports) module.exports = api; else root.NRFormat = api;
})(typeof self !== "undefined" ? self : this, function () {
  "use strict";

  const INK = "#0B1020", PAPER = "#F8FAFC";

  function ramps(dark, obsidian) {
    return {
      teal: dark ? ["#1e293b", "#0f7b6c", "#34d399"] : ["#ecfdf5", "#34d399", "#0f7b6c"],
      magma: ["#140E36", "#51127C", "#B73779", "#FB8861", "#FCFDBF"],
      amber_crimson: ["#0F2E3D", "#1E5F74", "#EAB308", "#F97316", "#EF4444"],
      diverging: obsidian ? ["#1D4ED8", "#3B82F6", "#1E293B", "#F97316", "#EF4444"] : ["#1D4ED8", "#93C5FD", "#F8FAFC", "#FDBA74", "#DC2626"],
      viridis: ["#440154", "#3B528B", "#21918C", "#5EC962", "#FDE725"],
    };
  }

  const rgb = (h) => [1, 3, 5].map((i) => parseInt(String(h).slice(i, i + 2), 16));

  function rampAt(colors, t) {
    const pos = Math.max(0, Math.min(1, t || 0)) * (colors.length - 1);
    const i = Math.min(colors.length - 2, Math.floor(pos));
    const a = rgb(colors[i]), b = rgb(colors[i + 1]);
    return a.map((v, k) => v + (b[k] - v) * (pos - i));
  }

  // WCAG relative luminance and contrast
  function luminance(c) {
    const l = c.map((v) => { const s = v / 255; return s <= 0.04045 ? s / 12.92 : ((s + 0.055) / 1.055) ** 2.4; });
    return 0.2126 * l[0] + 0.7152 * l[1] + 0.0722 * l[2];
  }
  const contrast = (a, b) => { const x = luminance(a), y = luminance(b); return (Math.max(x, y) + 0.05) / (Math.min(x, y) + 0.05); };
  const inkOn = (c) => (contrast(c, rgb(INK)) >= contrast(c, rgb(PAPER)) ? INK : PAPER);

  // Lines of a text that fit `width` (measure(text) → px), at most `max`; what doesn't fit ends in …
  function wrap(measure, text, width, max) {
    const words = String(text || "").split(/\s+/).filter(Boolean), out = [];
    let line = "";
    for (let w of words) {
      while (measure(w) > width && w.length > 1) {          // (one word wider than the picture)
        let n = w.length - 1;
        while (n > 1 && measure(w.slice(0, n)) > width) n--;
        if (line) { out.push(line); line = ""; }
        out.push(w.slice(0, n));
        w = w.slice(n);
      }
      const next = line ? `${line} ${w}` : w;
      if (line && measure(next) > width) { out.push(line); line = w; } else line = next;
    }
    if (line) out.push(line);
    if (out.length <= max) return out;
    const kept = out.slice(0, max);
    let last = kept[max - 1];
    while (last && measure(`${last}…`) > width) last = last.slice(0, -1);
    kept[max - 1] = `${last.trimEnd()}…`;
    return kept;
  }

  // `order` first (what's there), then the rest as it came
  function ordered(values, order) {
    if (!Array.isArray(order) || !order.length) return values;
    const want = order.map(String);
    return [...want.filter((k, i) => values.includes(k) && want.indexOf(k) === i), ...values.filter((k) => !want.includes(k))];
  }

  const YEAR = /^\d{4}$/;
  // whole numbers that are all from 1800 to 2100, several of them: years, whatever the column is called
  function looksLikeYears(vals) {
    const v = vals.filter((x) => x != null && x !== "").map(Number);
    return v.length > 1 && v.every((n) => Number.isInteger(n) && n >= 1800 && n <= 2100) && Math.min(...v) < Math.max(...v);
  }
  const textWidth = (s, size) => String(s).length * size * 0.6;      // (bold digits, a little on the wide side)
  function dateMs(v) {
    const s = String(v == null ? "" : v).trim();
    if (YEAR.test(s)) return Date.UTC(Number(s), 0, 1);
    const m = s.match(/^(\d{4})-(\d{2})(?:-(\d{2})(?:[T ](\d{2}):(\d{2})(?::(\d{2}))?.*)?)?$/);
    return m ? Date.UTC(+m[1], +m[2] - 1, +(m[3] || 1), +(m[4] || 0), +(m[5] || 0), +(m[6] || 0)) : null;
  }

  // Where a value typed for the X axis is: a time on a time axis, the place of a category otherwise (null: not on the chart).
  // A date between two bars belongs to the one that has begun. at = {time, raw: the axis' own values, labels, reversed}
  function xPlace(v, at) {
    if (v == null || v === "") return null;
    if (at.time) return dateMs(v);
    const raw = at.raw || [], s = String(v).trim().toLowerCase();
    let i = raw.findIndex((r) => String(r == null ? "(blank)" : r).trim().toLowerCase() === s);
    if (i < 0) i = (at.labels || []).findIndex((l) => String(l).trim().toLowerCase() === s);
    if (i < 0) {
      const t = dateMs(v), ts = raw.map(dateMs);
      if (t !== null && ts.length && ts.every((x) => x !== null)) {
        const step = ts.length > 1 ? Math.max(...ts.slice(1).map((x, k) => Math.abs(x - ts[k]))) : 0;
        let best = null;
        ts.forEach((x, k) => { if (x <= t && (best === null || x > ts[best])) best = k; });
        if (best !== null && (t <= Math.max(...ts) || t < ts[best] + step)) i = best;
      }
    }
    if (i < 0) return null;
    return at.reversed ? raw.length - 1 - i : i;
  }

  // Notes on a chart, as ECharts mark points and the lines to them. toPoint(x, y) → [x, y] on the axes, or null
  function notes(list, toPoint, look) {
    const points = [], leaders = [];
    for (const a of Array.isArray(list) ? list : []) {
      if (!a || a.x == null || a.x === "" || a.y == null || a.y === "") continue;
      const at = toPoint(a.x, a.y);
      if (!at) continue;
      const away = a.label_x != null && a.label_x !== "" && a.label_y != null && a.label_y !== "" ? toPoint(a.label_x, a.label_y) : null;
      const col = a.color || (look.dark ? "#F8FAFC" : "#0F172A");
      const dot = { color: col, borderColor: look.obsidian ? INK : "#ffffff", borderWidth: 1.5 };
      const label = {
        show: !!a.label, formatter: String(a.label || ""), position: a.position || "top", distance: a.distance ?? (away ? 4 : 10), color: col,
        backgroundColor: look.obsidian ? "rgba(11,16,32,0.92)" : (look.dark ? "rgba(17,24,39,0.90)" : "rgba(255,255,255,0.94)"),
        borderColor: a.color ? `${a.color}88` : look.grid, borderWidth: 1, borderRadius: 5, padding: [5, 9],
        fontSize: 11.5, fontWeight: 600, lineHeight: 16,
      };
      if (away) {
        leaders.push([
          { coord: at, symbol: "circle", symbolSize: 5.5, itemStyle: dot },
          { coord: away, symbol: "none", lineStyle: { color: col, width: 1.1, type: "solid", opacity: 0.78 } },
        ]);
        points.push({ coord: away, symbol: "circle", symbolSize: 1, itemStyle: { color: "transparent" }, label });
      } else {
        points.push({ coord: at, symbol: "circle", symbolSize: 6.5, itemStyle: dot, label });
      }
    }
    return { points, leaders };
  }

  // Range chart: the change beside a pair of dots, and the axis (percentages: 0 to 100 and some air)
  function changeText(diff, suffix, fmt) {
    const sign = diff > 0 ? "+" : (diff < 0 ? "−" : "");
    const a = Math.abs(diff);
    if (suffix === "%") return `${sign}${a >= 1 || a === 0 ? Math.round(a) : a.toFixed(1)} pp`;
    return `${sign}${fmt(a)}${suffix || ""}`;
  }
  function rangeAxis(values, suffix) {
    const nums = values.filter((v) => Number.isFinite(v));                  // (without the missing ends)
    const percent = suffix === "%" && nums.every((v) => v >= 0 && v <= 100);
    return { min: nums.every((v) => v >= 0) ? 0 : undefined, max: percent ? 105 : undefined, percent };
  }

  // One end of a range or a point: a number, or null when there's none (a missing value isn't 0)
  function numOrNull(v) {
    if (v == null || v === "") return null;
    const n = Number(v);
    return Number.isFinite(n) ? n : null;
  }

  // ── What the editor's fields can't show stays as it was ──
  const DIM_KEYS = ["groupby", "groupbyRows", "groupbyColumns"];
  function dimFamily(short) { return ["bar", "line", "area", "scatter"].includes(short) ? "series" : short; }
  // The form has one field per place, a chart can have more columns there (an agent's, or one from Superset). As long as
  // nobody changes those fields (or the kind of chart), `params` keeps the columns it had; `was`, `now`: {short, dim, dim2}.
  function keepDims(params, original, was, now) {
    if (!was || dimFamily(was.short) !== dimFamily(now.short) || was.dim !== now.dim || was.dim2 !== now.dim2 || params.query_mode === "raw") return params;
    for (const k of DIM_KEYS) if (Array.isArray(original[k]) && original[k].length > (params[k] || []).length) params[k] = JSON.parse(JSON.stringify(original[k]));
    if (now.short === "heatmap_v2" && original.time_grain_sqla) params.time_grain_sqla = original.time_grain_sqla;
    return params;
  }
  // The columns a chart is grouped by that the form has no field for
  function moreDims(p, short) {
    const say = (c) => (c && typeof c === "object" ? c.label || c.column_name || c.sqlExpression || "" : String(c));
    if (short === "pivot_table_v2") return [...(p.groupbyRows || []).slice(1), ...(p.groupbyColumns || []).slice(1)].map(say);
    if (short === "table" || short === "treemap") return (p.groupby || []).slice(2).map(say);
    return dimFamily(short) === "series" && p.x_axis ? (p.groupby || []).slice(1).map(say) : [];
  }
  // "Top rows": empty = no limit of its own
  function setLimit(params, text, most) {
    const t = String(text == null ? "" : text).trim();
    if (t === "") delete params.row_limit;
    else params.row_limit = Math.max(1, Math.min(most, Math.round(Number(t)) || 1));
    return params;
  }

  // A column's heading: the one it was given; " " means none (the name itself is only used when nothing was given)
  function heading(cfg, name) {
    const l = cfg && cfg.label;
    return typeof l === "string" && l !== "" ? (l.trim() ? l : "") : name;
  }

  // ── The editor's fields ── id nr-x-<id> in _report_native_body.html; `on`: for which charts (see flags in report-native.js)
  const FIELDS = [
    { id: "source", key: "source_note", kind: "text", on: "chart" },
    { id: "canvas", key: "canvas_theme", kind: "pick", on: "drawn", drop: true },
    { id: "header", key: "show_header", kind: "on", on: "table" },
    { id: "ramp", key: "heatmap_ramp", kind: "pick", on: "heat" },
    { id: "hmin", key: "heatmap_min", kind: "num", on: "heat" },
    { id: "hmax", key: "heatmap_max", kind: "num", on: "heat" },
    { id: "hcenter", key: "heatmap_center", kind: "num", on: "heat" },
    { id: "hsuffix", key: "heatmap_suffix", kind: "text", on: "heat" },
    { id: "hdec", key: "heatmap_decimals", kind: "num", on: "heat" },
    { id: "xorder", key: "x_order", kind: "lines", on: "heat" },
    { id: "yorder", key: "y_order", kind: "lines", on: "heat" },
    { id: "raw", key: "scatter_raw", kind: "off", on: "xy" },
    { id: "size", key: "point_size", kind: "slide", on: "xy" },
    { id: "opacity", key: "point_opacity", kind: "slide", on: "xy" },
    { id: "xmin", key: "x_min", kind: "num", on: "span" },
    { id: "xmax", key: "x_max", kind: "num", on: "span" },
    { id: "suffix", key: "y_axis_suffix", kind: "text", on: "span" },
  ];
  const el = (id) => document.getElementById(`nr-x-${id}`);
  const say = (e) => { const o = el(`${e.id.slice(5)}-val`); if (o) o.textContent = e.dataset.set ? e.value : "Auto"; };
  const press = (id, v) => document.querySelectorAll(`[data-nr-pick="${id}"]`).forEach((b) => {
    b.classList.toggle("active", b.dataset.v === v); b.setAttribute("aria-pressed", String(b.dataset.v === v)); });

  function load(p) {
    for (const f of FIELDS) {
      const e = el(f.id), v = (p || {})[f.key];
      if (!e) continue;
      if (f.kind === "on") e.checked = v !== false;
      else if (f.kind === "off") e.checked = !!v;
      else if (f.kind === "lines") e.value = Array.isArray(v) ? v.join("\n") : "";
      else if (f.kind === "pick") { e.value = v || ""; press(f.id, e.value); }
      else if (f.kind === "slide") { if (v != null) { e.value = v; e.dataset.set = "1"; } else { e.value = e.defaultValue; delete e.dataset.set; } say(e); }
      else e.value = v != null ? String(v) : "";
    }
  }

  function store(p, flags) {
    for (const f of FIELDS) {
      const e = el(f.id);
      if (!e) continue;
      if (!flags[f.on]) { if (f.drop) delete p[f.key]; continue; }
      let v;
      if (f.kind === "on") v = e.checked ? undefined : false;
      else if (f.kind === "off") v = e.checked || undefined;
      else if (f.kind === "lines") { const l = e.value.split("\n").map((x) => x.trim()).filter(Boolean); v = l.length ? l : undefined; }
      else if (f.kind === "num") v = e.value.trim() !== "" && Number.isFinite(Number(e.value)) ? Number(e.value) : undefined;
      else if (f.kind === "slide") v = e.dataset.set ? Number(e.value) : undefined;
      else v = (f.key === "source_note" ? e.value.trim() : e.value) || undefined;
      if (v === undefined) delete p[f.key]; else p[f.key] = v;
    }
    return p;
  }

  function show(flags) {
    document.querySelectorAll("[data-nr-on]").forEach((e) => { e.hidden = !e.dataset.nrOn.split(" ").some((k) => flags[k]); });
  }

  function wire(changed) {
    for (const f of FIELDS) {
      const e = el(f.id);
      if (!e || f.kind === "pick") continue;
      e.addEventListener(e.type === "checkbox" ? "change" : "input", () => {
        if (f.kind === "slide") { e.dataset.set = "1"; say(e); }
        changed(f.id);
      });
    }
    document.querySelectorAll("[data-nr-pick]").forEach((b) => b.addEventListener("click", () => {
      el(b.dataset.nrPick).value = b.dataset.v; press(b.dataset.nrPick, b.dataset.v); changed(b.dataset.nrPick); }));
    document.querySelectorAll("[data-nr-auto]").forEach((b) => b.addEventListener("click", () => {
      const e = el(b.dataset.nrAuto); e.value = e.defaultValue; delete e.dataset.set; say(e); changed(b.dataset.nrAuto); }));
  }

  return { looksLikeYears, textWidth, ramps, rampAt, luminance, contrast, inkOn, wrap, ordered, dateMs, xPlace, notes, changeText, rangeAxis, numOrNull, keepDims, moreDims, setLimit, heading, FIELDS, load, store, show, wire };
});
