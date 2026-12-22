// SPDX-License-Identifier: AGPL-3.0-only
// The keyboard and names of a page's chips that are tabs (Configuration's AI and Apps & packages):
//   <nav class="chips" role="tablist"><button role="tab" data-aitab="models">…</button>…</nav> <div role="tabpanel" data-aitab-panel="models">…</div>
// The page's own script opens a panel on a click; this adds the arrow keys, Home and End, one tab stop, and which panel
// belongs to which tab (aria-controls, aria-labelledby).
(() => {
  document.querySelectorAll('.chips[role="tablist"]').forEach((bar) => {
    const tabs = [...bar.querySelectorAll('[role="tab"]')];
    const stop = () => tabs.forEach((t) => { t.tabIndex = t.getAttribute("aria-selected") === "true" ? 0 : -1; });
    tabs.forEach((t, i) => {
      const [attr, key] = t.dataset.aitab !== undefined ? ["aitab", t.dataset.aitab] : ["atab", t.dataset.atab];
      const panel = document.querySelector(`[data-${attr}-panel="${key}"]`);
      if (panel) {
        t.id = t.id || `chip-${attr}-${key}`; panel.id = panel.id || `panel-${attr}-${key}`;
        t.setAttribute("aria-controls", panel.id); panel.setAttribute("aria-labelledby", t.id);
      }
      t.addEventListener("keydown", (e) => {
        const to = { ArrowRight: i + 1, ArrowLeft: i - 1, Home: 0, End: tabs.length - 1 }[e.key];
        if (to === undefined) return;
        e.preventDefault();
        const n = tabs[(to + tabs.length) % tabs.length];
        n.click(); n.focus();
      });
      new MutationObserver(stop).observe(t, { attributes: true, attributeFilter: ["aria-selected"] });
    });
    stop();
  });
})();
