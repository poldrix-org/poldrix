/* Pipeline graphs: arrows between step boxes laid out in columns (the pipeline page, run pages,
 * the editor). Each box has data-name and data-after (JSON [{step, on}]); a box with no
 * dependencies gets an arrow from the trigger box. Arrow styles by condition: success (plain),
 * failure (red, dashed), completion (dashed), true / false (labelled). Redrawn on resize.
 * A diagram wider than its box is shrunk to fit it, with buttons to zoom (what the person chose stays on this page). */
(function () {
  const NS = "http://www.w3.org/2000/svg";
  const STYLE = {success: ["var(--border-strong)", ""], failure: ["var(--danger)", "6 4"], completion: ["var(--muted)", "6 4"],
                 true: ["var(--accent)", ""], false: ["var(--warn)", ""]};
  const SMALLEST = 0.35, LARGEST = 1.5;
  let chosen = 0;                                                       // the zoom the person picked (0: fit)
  function zoom(root) {
    const narrow = getComputedStyle(root).flexDirection === "column", svg = root.querySelector(":scope > svg.pl-edges");
    root.style.zoom = "";
    if (svg) { svg.setAttribute("width", 0); svg.setAttribute("height", 0); }
    const fit = narrow ? 1 : Math.max(SMALLEST, Math.min(1, root.clientWidth / root.scrollWidth));
    const z = narrow ? 1 : chosen || fit;
    if (z !== 1) root.style.zoom = z;
    let view = root.closest(".pl-view");
    if (!view) {
      view = document.createElement("div"); view.className = "pl-view"; root.replaceWith(view); view.append(root);
      const bar = document.createElement("div"); bar.className = "pl-zoom";
      [["−", "Smaller", (now) => now / 1.25], ["Fit", "Fit the whole diagram", () => 0], ["+", "Larger", (now) => now * 1.25]].forEach(([t, title, to]) => {
        const b = document.createElement("button"); b.type = "button"; b.className = "small secondary"; b.textContent = t; b.title = title; b.setAttribute("aria-label", title);
        b.addEventListener("click", () => { const v = to(parseFloat(root.style.zoom) || 1); chosen = v && Math.max(SMALLEST, Math.min(LARGEST, v)); draw(root); });
        bar.append(b);
      });
      view.append(bar);
    }
    view.classList.toggle("zooms", !narrow && (fit < 1 || !!chosen));
  }
  function draw(root) {
    if (!root) return;
    zoom(root);
    let svg = root.querySelector(":scope > svg.pl-edges");
    if (!svg) { svg = document.createElementNS(NS, "svg"); svg.setAttribute("class", "pl-edges"); svg.setAttribute("aria-hidden", "true"); root.prepend(svg); }
    svg.replaceChildren();
    if (getComputedStyle(root).flexDirection === "column") return;      // narrow screens: stacked, no arrows
    svg.setAttribute("width", root.scrollWidth); svg.setAttribute("height", root.scrollHeight);
    const pos = (el) => {                                                 // (by layout, not on screen: the zoom doesn't count)
      let l = 0, t = 0;
      for (let e = el; e && e !== root; e = e.offsetParent) { l += e.offsetLeft; t += e.offsetTop; }
      return {l, r: l + el.offsetWidth, y: t + el.offsetHeight / 2}; };
    const nodes = new Map([...root.querySelectorAll(".pl-node[data-name]")].map(n => [n.dataset.name, n]));
    const trigger = root.querySelector(".pl-node.trigger");
    const defs = document.createElementNS(NS, "defs");
    Object.entries(STYLE).forEach(([k, [color]]) => {
      const m = document.createElementNS(NS, "marker");
      Object.entries({id: "pl-arrow-" + k, viewBox: "0 0 10 10", refX: "9", refY: "5", markerWidth: "7", markerHeight: "7", orient: "auto-start-reverse"})
        .forEach(([a, v]) => m.setAttribute(a, v));
      const p = document.createElementNS(NS, "path"); p.setAttribute("d", "M0,0 L10,5 L0,10 z"); p.setAttribute("fill", color);
      m.appendChild(p); defs.appendChild(m);
    });
    svg.appendChild(defs);
    nodes.forEach((node) => {
      let after = [];
      try { after = JSON.parse(node.dataset.after || "[]"); } catch (e) {}
      const to = pos(node);
      const sources = after.length ? after.map(d => [nodes.get(d.step), d.on || "success"]) : [[trigger, "success"]];
      sources.forEach(([src, on]) => {
        if (!src) return;
        const from = pos(src), [color, dash] = STYLE[on] || STYLE.success;
        const x1 = from.r, x2 = to.l - 2, mx = (x1 + x2) / 2;
        const path = document.createElementNS(NS, "path");
        path.setAttribute("d", `M${x1},${from.y} C${mx},${from.y} ${mx},${to.y} ${x2},${to.y}`);
        path.setAttribute("fill", "none"); path.setAttribute("stroke", color); path.setAttribute("stroke-width", "2");
        if (dash) path.setAttribute("stroke-dasharray", dash);
        path.setAttribute("marker-end", `url(#pl-arrow-${on in STYLE ? on : "success"})`);
        svg.appendChild(path);
        if (on !== "success") {
          const t = document.createElementNS(NS, "text");
          t.setAttribute("x", mx); t.setAttribute("y", (from.y + to.y) / 2 - 5); t.setAttribute("text-anchor", "middle");
          t.setAttribute("class", "pl-edge-label"); t.setAttribute("fill", color);
          t.textContent = {failure: "on failure", completion: "on completion", true: "true", false: "false"}[on] || on.replace(/^case:/, "").replace(/^default$/, "else");
          svg.appendChild(t);
        }
      });
    });
  }
  const all = () => document.querySelectorAll(".pl-graph").forEach(draw);
  window.poldrixPipelineGraph = draw;
  window.addEventListener("resize", all);
  document.addEventListener("DOMContentLoaded", all);
  document.body && document.body.addEventListener("htmx:afterSettle", all);
  if (document.readyState !== "loading") setTimeout(all, 0);
})();
