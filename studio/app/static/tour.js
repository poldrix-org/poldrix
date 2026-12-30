/* Guided tours: the panel (#tour-dock, loaded by htmx) names the page a step happens on and what
   to point at. Here: highlight those elements when this is that page (also in panes htmx loads
   later), copy buttons for snippets, and the dock's open/minimized look. */
(function () {
  const dock = document.getElementById("tour-dock");
  if (!dock) return;
  document.body.classList.add("has-tour");
  let scrolled = "";

  const samePage = (where) => {
    if (!where) return false;
    try {   // the same page; a pane (?pane=files) only matches what's highlighted once it's open
      return decodeURIComponent(new URL(where, location.origin).pathname) === decodeURIComponent(location.pathname);
    } catch (e) { return false; }
  };

  const apply = () => {
    document.querySelectorAll(".tour-hl").forEach(el => el.classList.remove("tour-hl"));
    const card = dock.querySelector(".tour-card");
    dock.classList.toggle("min", !card);
    document.body.classList.toggle("tour-min", !card);
    if (!card) return;
    const where = card.dataset.tourWhere, sel = card.dataset.tourHighlight;
    const go = card.querySelector("[data-tour-go]");
    const here = samePage(where);
    if (go) go.classList.toggle("secondary", here || card.hasAttribute("data-tour-done"));   // (never off: this may be the right page with another pane open)
    if (!here || !sel) return;
    let first = null;
    try {
      document.querySelectorAll(sel).forEach(el => {
        if (dock.contains(el)) return;
        if (el.disabled || el.matches('.mb-seg [aria-pressed="true"]')) return;
        // inside a collapsed section (<details>): open it, or the highlight is out of sight (its content keeps a size
        // while hidden, so this asks the markup, not the layout). Not the section whose own <summary> is highlighted
        // (a menu's button shows already, and its menu stays shut)
        for (let d = el.parentElement && el.parentElement.closest("details:not([open])"); d; d = d.parentElement && d.parentElement.closest("details:not([open])")) {
          const s = d.querySelector(":scope > summary");
          if (!(s && s.contains(el))) d.open = true;
        }
        el.classList.add("tour-hl");
        first = first || el;
      });
    } catch (e) { return; }
    const key = where + "|" + sel;
    if (first && scrolled !== key) {
      scrolled = key;
      const r = first.getBoundingClientRect();
      if (r.top < 70 || r.bottom > innerHeight)      // only when it's out of sight; big ones from their top
        first.scrollIntoView({ block: r.height > innerHeight * 0.6 ? "start" : "center", behavior: "smooth" });
    }
  };

  dock.addEventListener("click", (e) => {         // "Show the MCP calls": the step as tool calls
    const t = e.target.closest("[data-mcp-toggle]");
    if (!t) return;
    const box = dock.querySelector(".tour-mcp");
    if (!box) return;
    box.hidden = !box.hidden;
    t.setAttribute("aria-expanded", String(!box.hidden));
    t.textContent = box.hidden ? "Show the MCP calls" : "Hide the MCP calls";
  });
  dock.addEventListener("click", (e) => {
    const b = e.target.closest("[data-copy]");
    if (!b) return;
    e.preventDefault();                          // (in a snippet that folds: copying it doesn't unfold it)
    const pre = b.closest(".tour-snippet").querySelector("pre");
    const done = () => { b.textContent = "Copied"; setTimeout(() => (b.textContent = "Copy"), 1500); };
    if (navigator.clipboard) navigator.clipboard.writeText(pre.textContent).then(done, () => {});
    else { const r = document.createRange(); r.selectNodeContents(pre); getSelection().removeAllRanges(); getSelection().addRange(r); }
  });
  document.body.addEventListener("htmx:afterSettle", apply);
  document.body.addEventListener("poldrix:buttons", apply);      // (a notebook's buttons came on)
  const obs = new MutationObserver(() => apply());
  const pane = document.getElementById("pane");
  if (pane) obs.observe(pane, { childList: true });
  const mb = document.getElementById("mb");
  if (mb) obs.observe(mb, { childList: true, subtree: true });
  apply();
})();
