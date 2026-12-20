"""Fabric's rich display(): `display(df)` on a pandas, Spark or polars DataFrame shows an
interactive view in the output (the first 1,000 rows): Table (sort by a column, search, column
statistics in the header) and Chart (bar, line, scatter or pie, an X and a Y column, sum / count /
average). `display(df, summary=True)` opens on the column summary. Anything else goes to
IPython's own display.

The output is self-contained HTML: the data travels as JSON in a script tag (escaped so values
can't end it), drawn by a small inline script with JupyterLab's colours. Where scripts don't run
(Studio's run pages, previews) the static table of the first rows stays.
"""
import html
import json
import uuid

MAX_ROWS = 1000
MAX_COLS = 100
MAX_CELL = 300
STATIC_ROWS = 20


def _kind(v):
    try:
        from poldrix_wrangler import _kind as k
        return k(v)
    except Exception:
        return None


def _frame(df, kind):
    """(pandas sample, total rows or None, more rows than shown)."""
    if kind == "spark":
        pdf = df.limit(MAX_ROWS + 1).toPandas()
        return pdf.head(MAX_ROWS), None, len(pdf) > MAX_ROWS
    if kind == "polars":
        n = df.height
        return df.head(MAX_ROWS).to_pandas(), n, n > MAX_ROWS
    return df.head(MAX_ROWS), len(df), len(df) > MAX_ROWS


def _cell(x):
    from poldrix_wrangler import _plain
    v = _plain(x)
    if isinstance(v, str) and len(v) > MAX_CELL:
        v = v[:MAX_CELL] + "…"
    return v


def payload(df, kind) -> dict:
    from poldrix_wrangler import _column
    pdf, total, more = _frame(df, kind)
    cols = list(pdf.columns)[:MAX_COLS]
    pdf = pdf[cols]
    import pandas as pd
    stats = []
    for c in cols:
        try:
            s = _column(pdf[c])
        except Exception:
            s = {"name": str(c), "dtype": str(pdf[c].dtype), "missing": None}
        s["numeric"] = bool(pd.api.types.is_numeric_dtype(pdf[c]) and not pd.api.types.is_bool_dtype(pdf[c]))
        stats.append(s)
    rows = [[_cell(x) for x in r] for r in pdf.itertuples(index=False, name=None)]
    return {"kind": kind, "columns": [str(c) for c in cols], "stats": stats, "rows": rows,
            "total": total, "more": more, "cols_cut": len(cols) < len(list(df.columns))}


def _static(p: dict) -> str:
    head = "".join(f"<th>{html.escape(c)}</th>" for c in p["columns"])
    body = "".join("<tr>" + "".join(f"<td>{'' if v is None else html.escape(str(v))}</td>" for v in r) + "</tr>"
                   for r in p["rows"][:STATIC_ROWS])
    return f'<table class="cd-static"><thead><tr>{head}</tr></thead><tbody>{body}</tbody></table>'


def _json_script(obj) -> str:
    # inside <script>: "<" and the line separators escaped, so no value can close the tag
    return (json.dumps(obj, default=str).replace("<", "\\u003c").replace(">", "\\u003e")
            .replace("&", "\\u0026").replace("\u2028", "\\u2028").replace("\u2029", "\\u2029"))


def render(df, kind, summary=False) -> str:
    p = payload(df, kind)
    did = "cd" + uuid.uuid4().hex[:12]
    shown = len(p["rows"])
    total = p["total"]
    note = (f"{total:,} rows" if total is not None and not p["more"] else
            f"first {shown:,} of {total:,} rows" if total is not None else
            f"first {shown:,} rows" + (" (more in the DataFrame)" if p["more"] else ""))
    note += f" · {len(p['columns'])} columns" + (" (first 100)" if p["cols_cut"] else "")
    return (f'<div class="poldrix-display" id="{did}" data-view="{"summary" if summary else "table"}">'
            f'<style>{CSS}</style>'
            f'<div class="cd-bar"><span class="cd-note">{html.escape(note)}</span></div>'
            f'<div class="cd-body">{_static(p)}</div>'
            f'<script type="application/json" class="cd-data">{_json_script(p)}</script>'
            f'<script>{JS.replace("__ID__", did)}</script></div>')


def display(*objs, summary: bool = False, **kw):
    """Fabric's display(): a rich view for DataFrames, IPython's display for the rest."""
    from IPython.display import HTML
    from IPython.display import display as ipy_display
    for obj in objs:
        kind = _kind(obj)
        if kind is None:
            ipy_display(obj, **kw)
            continue
        try:
            ipy_display(HTML(render(obj, kind, summary)))
        except Exception as e:              # noqa: BLE001 — never lose the output: plain display
            print(f"(rich display unavailable: {type(e).__name__}: {e})")
            ipy_display(obj.limit(20).toPandas() if kind == "spark" else obj, **kw)


CSS = """
.poldrix-display { font: 12.5px/1.4 var(--jp-ui-font-family, sans-serif); color: var(--jp-ui-font-color1, #222); max-width: 100%; }
.poldrix-display .cd-bar { display: flex; gap: 6px; align-items: center; margin: 0 0 6px; flex-wrap: wrap; }
.poldrix-display .cd-note { color: var(--jp-ui-font-color2, #666); margin-right: auto; }
.poldrix-display .cd-tab { border: 1px solid var(--jp-border-color1, #ccc); background: var(--jp-layout-color1, #fff); color: inherit; border-radius: 6px; padding: 2px 10px; cursor: pointer; font: inherit; }
.poldrix-display .cd-tab.on { background: var(--jp-brand-color1, #0f7b6c); border-color: var(--jp-brand-color1, #0f7b6c); color: #fff; }
.poldrix-display input, .poldrix-display select { font: inherit; padding: 2px 6px; border: 1px solid var(--jp-border-color1, #ccc); border-radius: 6px; background: var(--jp-layout-color1, #fff); color: inherit; }
.poldrix-display .cd-body { max-height: 420px; overflow: auto; border: 1px solid var(--jp-border-color2, #ddd); border-radius: 8px; }
.poldrix-display table { border-collapse: separate; border-spacing: 0; width: max-content; min-width: 100%; }
.poldrix-display th { position: sticky; top: 0; background: var(--jp-layout-color2, #f4f4f4); text-align: left; padding: 5px 10px; border-bottom: 1px solid var(--jp-border-color1, #ccc); cursor: pointer; white-space: nowrap; font-weight: 600; z-index: 1; }
.poldrix-display th small { display: block; font-weight: 400; color: var(--jp-ui-font-color2, #666); }
.poldrix-display td { padding: 3px 10px; border-bottom: 1px solid var(--jp-border-color2, #eee); white-space: nowrap; max-width: 360px; overflow: hidden; text-overflow: ellipsis; font-family: var(--jp-code-font-family, monospace); }
.poldrix-display td.num { text-align: right; }
.poldrix-display td.nil { color: var(--jp-ui-font-color3, #aaa); }
.poldrix-display tr:hover td { background: var(--jp-rendermime-table-row-hover-background, #eef); }
.poldrix-display .cd-sum td { font-family: inherit; white-space: normal; vertical-align: top; }
.poldrix-display .cd-miss { height: 4px; width: 80px; background: var(--jp-error-color3, #f5c2bd); border-radius: 2px; overflow: hidden; display: inline-block; vertical-align: middle; margin-right: 6px; }
.poldrix-display .cd-miss i { display: block; height: 100%; background: var(--jp-success-color1, #1f7a3f); }
.poldrix-display svg text { fill: var(--jp-ui-font-color2, #666); font-size: 11px; }
.poldrix-display .cd-chart { padding: 8px; }
"""

JS = r"""
(function () {
  var root = document.getElementById("__ID__");
  if (!root || root.dataset.ready) return;
  root.dataset.ready = "1";
  var P = JSON.parse(root.querySelector(".cd-data").textContent);
  var body = root.querySelector(".cd-body"), bar = root.querySelector(".cd-bar");
  var view = root.dataset.view, sortCol = -1, sortDir = 1, filter = "";
  var chart = {type: "bar", x: 0, y: -1, agg: "sum"};
  var num = P.stats.map(function (s) { return s.numeric; });
  for (var i = 0; i < num.length; i++) { if (num[i]) { chart.y = i; break; } }
  for (var j = 0; j < num.length; j++) { if (!num[j]) { chart.x = j; break; } }
  function el(tag, attrs, text) {
    var e = document.createElement(tag);
    Object.keys(attrs || {}).forEach(function (k) { e.setAttribute(k, attrs[k]); });
    if (text != null) e.textContent = text;
    return e;
  }
  function fmt(v) {
    if (v == null) return "";
    if (typeof v === "number") return Math.abs(v) >= 1e15 ? String(v) : v.toLocaleString(undefined, {maximumFractionDigits: 6});
    return String(v);
  }
  function statLine(s) {
    var b = [];
    if (s.missing) b.push(s.missing + " missing");
    if (s.distinct != null) b.push(s.distinct + " distinct");
    if (s.min != null) b.push(fmt(s.min) + " … " + fmt(s.max));
    if (s.mean != null) b.push("mean " + fmt(s.mean));
    if (s.top) b.push("top: " + s.top.map(function (t) { return t[0] + " (" + t[1] + ")"; }).join(", "));
    return s.dtype + (b.length ? " · " + b.join(" · ") : "");
  }
  // toolbar
  var tabs = {};
  ["table", "summary", "chart"].forEach(function (v) {
    var t = el("button", {type: "button", "class": "cd-tab"}, {table: "Table", summary: "Summary", chart: "Chart"}[v]);
    t.onclick = function () { view = v; draw(); };
    tabs[v] = t; bar.appendChild(t);
  });
  var search = el("input", {type: "search", placeholder: "Search", "aria-label": "Search rows"});
  search.oninput = function () { filter = search.value.toLowerCase(); draw(); };
  bar.insertBefore(search, tabs.table);

  function rows() {
    var r = P.rows;
    if (filter) r = r.filter(function (row) { return row.some(function (v) { return v != null && String(v).toLowerCase().indexOf(filter) >= 0; }); });
    if (sortCol >= 0) {
      r = r.slice().sort(function (a, b) {
        var x = a[sortCol], y = b[sortCol];
        if (x == null) return 1; if (y == null) return -1;
        return (x < y ? -1 : x > y ? 1 : 0) * sortDir;
      });
    }
    return r;
  }
  function table() {
    var t = el("table"), thead = el("thead"), tr = el("tr");
    P.columns.forEach(function (c, i) {
      var th = el("th", {title: statLine(P.stats[i]) + "\nClick to sort"});
      th.appendChild(document.createTextNode(c + (sortCol === i ? (sortDir > 0 ? " ▲" : " ▼") : "")));
      th.appendChild(el("small", {}, P.stats[i].dtype));
      th.onclick = function () { if (sortCol === i) sortDir = -sortDir; else { sortCol = i; sortDir = 1; } draw(); };
      tr.appendChild(th);
    });
    thead.appendChild(tr); t.appendChild(thead);
    var tb = el("tbody"), rs = rows();
    rs.forEach(function (row) {
      var r = el("tr");
      row.forEach(function (v, i) { r.appendChild(el("td", {"class": v == null ? "nil" : num[i] ? "num" : ""}, v == null ? "null" : fmt(v))); });
      tb.appendChild(r);
    });
    t.appendChild(tb);
    if (!rs.length) { var e = el("tr"); e.appendChild(el("td", {colspan: P.columns.length}, "No rows match.")); tb.appendChild(e); }
    return t;
  }
  function summary() {
    var t = el("table", {"class": "cd-sum"}), h = el("tr");
    ["Column", "Type", "Missing", "Distinct", "Range / top values", "Mean"].forEach(function (x) { h.appendChild(el("th", {}, x)); });
    var th = el("thead"); th.appendChild(h); t.appendChild(th);
    var tb = el("tbody"), n = P.rows.length || 1;
    P.stats.forEach(function (s) {
      var r = el("tr");
      r.appendChild(el("td", {}, s.name)); r.appendChild(el("td", {}, s.dtype));
      var m = el("td"), bar_ = el("span", {"class": "cd-miss"}), fill = el("i");
      fill.style.width = (100 - Math.round(100 * (s.missing || 0) / n)) + "%"; bar_.appendChild(fill); m.appendChild(bar_);
      m.appendChild(document.createTextNode(s.missing == null ? "" : s.missing)); r.appendChild(m);
      r.appendChild(el("td", {}, s.distinct == null ? "" : s.distinct));
      r.appendChild(el("td", {}, s.min != null ? fmt(s.min) + " … " + fmt(s.max) : s.top ? s.top.map(function (x) { return x[0] + " (" + x[1] + ")"; }).join(", ") : ""));
      r.appendChild(el("td", {}, s.mean != null ? fmt(s.mean) : ""));
      tb.appendChild(r);
    });
    t.appendChild(tb);
    return t;
  }
  function aggregate() {
    var groups = {}, order = [];
    rows().forEach(function (row) {
      var k = row[chart.x] == null ? "(null)" : String(row[chart.x]);
      if (!(k in groups)) { groups[k] = {sum: 0, n: 0, cnt: 0}; order.push(k); }
      var g = groups[k]; g.cnt++;
      var y = chart.y >= 0 ? row[chart.y] : null;
      if (typeof y === "number") { g.sum += y; g.n++; }
    });
    var pts = order.map(function (k) {
      var g = groups[k];
      return {k: k, v: chart.agg === "count" || chart.y < 0 ? g.cnt : chart.agg === "avg" ? (g.n ? g.sum / g.n : 0) : g.sum};
    });
    if (chart.type === "bar" || chart.type === "pie") pts.sort(function (a, b) { return b.v - a.v; });
    return pts.slice(0, chart.type === "pie" ? 8 : 40);
  }
  var NS = "http://www.w3.org/2000/svg";
  function svg(tag, attrs, text) {
    var e = document.createElementNS(NS, tag);
    Object.keys(attrs).forEach(function (k) { e.setAttribute(k, attrs[k]); });
    if (text != null) e.textContent = text;
    return e;
  }
  var COLORS = ["#0f7b6c", "#2563eb", "#c78a00", "#7a3fb5", "#c2410c", "#2f8a2f", "#be185d", "#4b5563"];
  function drawChart(box) {
    var W = Math.max(360, Math.min(900, root.clientWidth - 20)), H = 280, L = 56, B = 54, T = 10, R = 10;
    var s = svg("svg", {width: W, height: H, role: "img", "aria-label": "Chart"});
    var accent = getComputedStyle(root).getPropertyValue("--jp-brand-color1").trim() || COLORS[0];
    if (chart.type === "scatter") {
      if (chart.y < 0 || !num[chart.x]) { box.appendChild(el("p", {}, "Scatter needs two number columns.")); return; }
      var pts = rows().filter(function (r) { return typeof r[chart.x] === "number" && typeof r[chart.y] === "number"; });
      var xs = pts.map(function (r) { return r[chart.x]; }), ys = pts.map(function (r) { return r[chart.y]; });
      var x0 = Math.min.apply(null, xs), x1 = Math.max.apply(null, xs), y0 = Math.min(0, Math.min.apply(null, ys)), y1 = Math.max.apply(null, ys);
      pts.forEach(function (r) {
        s.appendChild(svg("circle", {cx: L + (W - L - R) * (r[chart.x] - x0) / ((x1 - x0) || 1), cy: H - B - (H - B - T) * (r[chart.y] - y0) / ((y1 - y0) || 1), r: 3, fill: accent, "fill-opacity": 0.6}));
      });
      axes(s, W, H, L, B, T, R, y0, y1, [fmt(x0), fmt(x1)]);
      box.appendChild(s); return;
    }
    var data = aggregate();
    if (!data.length) { box.appendChild(el("p", {}, "Nothing to chart.")); return; }
    if (chart.type === "pie") {
      var tot = data.reduce(function (a, d) { return a + Math.max(0, d.v); }, 0) || 1, a0 = -Math.PI / 2, cx = 140, cy = H / 2, rad = 110;
      data.forEach(function (d, i) {
        var a1 = a0 + 2 * Math.PI * Math.max(0, d.v) / tot, big = a1 - a0 > Math.PI ? 1 : 0;
        var p = "M" + cx + "," + cy + " L" + (cx + rad * Math.cos(a0)) + "," + (cy + rad * Math.sin(a0)) + " A" + rad + "," + rad + " 0 " + big + " 1 " + (cx + rad * Math.cos(a1)) + "," + (cy + rad * Math.sin(a1)) + " Z";
        var path = svg("path", {d: p, fill: COLORS[i % COLORS.length]}); path.appendChild(svg("title", {}, d.k + ": " + fmt(d.v))); s.appendChild(path);
        s.appendChild(svg("rect", {x: 290, y: 20 + i * 20, width: 10, height: 10, fill: COLORS[i % COLORS.length]}));
        s.appendChild(svg("text", {x: 306, y: 29 + i * 20}, d.k.slice(0, 40) + " · " + fmt(d.v)));
        a0 = a1;
      });
      box.appendChild(s); return;
    }
    var vmin = Math.min(0, Math.min.apply(null, data.map(function (d) { return d.v; }))), vmax = Math.max.apply(null, data.map(function (d) { return d.v; })) || 1;
    var bw = (W - L - R) / data.length, yv = function (v) { return H - B - (H - B - T) * (v - vmin) / ((vmax - vmin) || 1); };
    if (chart.type === "line") {
      var d = data.map(function (p, i) { return (i ? "L" : "M") + (L + bw * (i + 0.5)) + "," + yv(p.v); }).join(" ");
      s.appendChild(svg("path", {d: d, fill: "none", stroke: accent, "stroke-width": 2}));
    }
    data.forEach(function (p, i) {
      var x = L + bw * i;
      if (chart.type === "bar") {
        var rect = svg("rect", {x: x + bw * 0.12, y: Math.min(yv(p.v), yv(0)), width: Math.max(1, bw * 0.76), height: Math.abs(yv(0) - yv(p.v)), fill: accent, rx: 2});
        rect.appendChild(svg("title", {}, p.k + ": " + fmt(p.v))); s.appendChild(rect);
      } else {
        var c = svg("circle", {cx: x + bw / 2, cy: yv(p.v), r: 3, fill: accent}); c.appendChild(svg("title", {}, p.k + ": " + fmt(p.v))); s.appendChild(c);
      }
      if (data.length <= 40) {
        var lab = svg("text", {x: x + bw / 2, y: H - B + 12, "text-anchor": "end", transform: "rotate(-35 " + (x + bw / 2) + " " + (H - B + 12) + ")"}, p.k.slice(0, 14));
        s.appendChild(lab);
      }
    });
    axes(s, W, H, L, B, T, R, vmin, vmax, null);
    box.appendChild(s);
  }
  function axes(s, W, H, L, B, T, R, v0, v1, xlabels) {
    s.appendChild(svg("line", {x1: L, y1: H - B, x2: W - R, y2: H - B, stroke: "currentColor", "stroke-opacity": 0.3}));
    for (var i = 0; i <= 4; i++) {
      var v = v0 + (v1 - v0) * i / 4, y = H - B - (H - B - T) * i / 4;
      s.appendChild(svg("line", {x1: L, y1: y, x2: W - R, y2: y, stroke: "currentColor", "stroke-opacity": 0.08}));
      s.appendChild(svg("text", {x: L - 6, y: y + 4, "text-anchor": "end"}, fmt(Math.round(v * 100) / 100)));
    }
    if (xlabels) {
      s.appendChild(svg("text", {x: L, y: H - B + 16}, xlabels[0]));
      s.appendChild(svg("text", {x: W - R, y: H - B + 16, "text-anchor": "end"}, xlabels[1]));
    }
  }
  function chartControls() {
    var c = el("div", {"class": "cd-bar", style: "padding:8px 8px 0"});
    function pick(label, opts, val, on) {
      var l = el("label", {}, label + " "), sel = el("select");
      opts.forEach(function (o) { var op = el("option", {value: o[0]}, o[1]); if (String(o[0]) === String(val)) op.selected = true; sel.appendChild(op); });
      sel.onchange = function () { on(sel.value); draw(); };
      l.appendChild(sel); c.appendChild(l);
    }
    var colOpts = P.columns.map(function (n, i) { return [i, n]; });
    pick("Chart", [["bar", "Bar"], ["line", "Line"], ["scatter", "Scatter"], ["pie", "Pie"]], chart.type, function (v) { chart.type = v; });
    pick("X", colOpts, chart.x, function (v) { chart.x = +v; });
    pick("Y", [[-1, "(rows)"]].concat(colOpts.filter(function (o) { return num[o[0]]; })), chart.y, function (v) { chart.y = +v; });
    if (chart.type !== "scatter") pick("as", [["sum", "Sum"], ["avg", "Average"], ["count", "Count"]], chart.agg, function (v) { chart.agg = v; });
    return c;
  }
  function draw() {
    Object.keys(tabs).forEach(function (k) { tabs[k].classList.toggle("on", k === view); });
    search.style.display = view === "summary" ? "none" : "";
    body.textContent = "";
    if (view === "summary") body.appendChild(summary());
    else if (view === "chart") { body.appendChild(chartControls()); var box = el("div", {"class": "cd-chart"}); body.appendChild(box); drawChart(box); }
    else body.appendChild(table());
  }
  draw();
})();
"""
