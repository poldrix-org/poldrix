/* poldrix: JupyterLab's hover labels (the `title` of toolbar buttons, tabs, ...) shown just
 * below the element instead of as the browser's own tooltip, which appears at the mouse pointer
 * and ends up hidden under it. Inlined into JupyterLab's page by the notebook image's Dockerfile. */
(function () {
  var tip = null, current = null, timer = null;
  function el() {
    if (!tip) {
      tip = document.createElement("div");
      tip.setAttribute("role", "tooltip");
      tip.style.cssText = "position:fixed;z-index:100000;pointer-events:none;max-width:320px;" +
        "padding:4px 8px;border-radius:4px;font:12px/1.4 var(--jp-ui-font-family, sans-serif);" +
        "background:var(--jp-layout-color4, #333);color:var(--jp-ui-inverse-font-color0, #fff);" +
        "box-shadow:0 2px 6px rgba(0,0,0,.25);white-space:pre-line;display:none";
      document.body.appendChild(tip);
    }
    return tip;
  }
  function label(target) {
    // take the title over (so the browser doesn't show its own), keep it for next time
    if (target.hasAttribute("title")) {
      var t = target.getAttribute("title");
      target.removeAttribute("title");
      if (t) target.setAttribute("data-poldrix-title", t);
      if (!target.hasAttribute("aria-label") && t) target.setAttribute("aria-label", t);
    }
    return target.getAttribute("data-poldrix-title");
  }
  function show(target) {
    var text = label(target);
    if (!text) return;
    var t = el(), r = target.getBoundingClientRect();
    t.textContent = text;
    t.style.display = "block";
    var w = t.offsetWidth, h = t.offsetHeight;
    var left = Math.min(Math.max(4, r.left + r.width / 2 - w / 2), window.innerWidth - w - 4);
    var top = r.bottom + 8;                                  // below the element, clear of the pointer
    if (top + h > window.innerHeight - 4) top = r.top - h - 8;  // or above, near the bottom edge
    t.style.left = left + "px";
    t.style.top = top + "px";
  }
  function hide() {
    clearTimeout(timer); timer = null; current = null;
    if (tip) tip.style.display = "none";
  }
  function find(node) {
    while (node && node.nodeType === 1) {
      if (node.hasAttribute("title") || node.hasAttribute("data-poldrix-title")) return node;
      node = node.parentElement;
    }
    return null;
  }
  document.addEventListener("mouseover", function (e) {
    var target = find(e.target);
    if (target === current) return;
    hide();
    if (!target) return;
    label(target);                // right away, before the browser's own tooltip delay runs out
    current = target;
    timer = setTimeout(function () { if (current === target && target.isConnected) show(target); }, 450);
  }, true);
  document.addEventListener("mouseout", function (e) {
    if (current && !current.contains(e.relatedTarget)) hide();
  }, true);
  ["mousedown", "keydown", "wheel", "blur"].forEach(function (ev) {
    window.addEventListener(ev, hide, true);
  });
})();
