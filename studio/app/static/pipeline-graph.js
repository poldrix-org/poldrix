/* Pipeline graphs: arrows between step boxes laid out in columns (the pipeline page, run pages,
 * the editor). Each box has data-name and data-after (JSON [{step, on}]); a box with no
 * dependencies gets an arrow from the trigger box. Arrow styles by condition: success (plain),
 * failure (red, dashed), completion (dashed), true / false (labelled). Redrawn on resize. */
(function () {
  const NS = "http://www.w3.org/2000/svg";
  const STYLE = {success: ["var(--border-strong)", ""], failure: ["var(--danger)", "6 4"], completion: ["var(--muted)", "6 4"],
                 true: ["var(--accent)", ""], false: ["var(--warn)", ""]};
  function draw(root) {
    if (!root) return;
    let svg = root.querySelector(":scope > svg.pl-edges");
    if (!svg) { svg = document.createElementNS(NS, "svg"); svg.setAttribute("class", "pl-edges"); svg.setAttribute("aria-hidden", "true"); root.prepend(svg); }
    svg.replaceChildren();
    if (getComputedStyle(root).flexDirection === "column") return;      // narrow screens: stacked, no arrows
    const box = root.getBoundingClientRect();
    svg.setAttribute("width", root.scrollWidth); svg.setAttribute("height", root.scrollHeight);
    const pos = (el) => { const r = el.getBoundingClientRect();
      return {l: r.left - box.left + root.scrollLeft, r: r.right - box.left + root.scrollLeft, y: r.top - box.top + root.scrollTop + r.height / 2}; };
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
