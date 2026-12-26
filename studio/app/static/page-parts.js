// SPDX-License-Identifier: AGPL-3.0-only
// A page in parts, chosen in the row of links under the tabs (Configuration's AI & Runtime: base.html, .sub-chips):
//   <a data-part="evals" href="/admin/ai#evals">…</a>   <div data-part-panel="evals">…</div>
// A link to a part of this page opens it here; the others are links to the page that has it. An address with a part's name,
// or the id of something inside a part, opens that part.
(() => {
  const links = [...document.querySelectorAll(".sub-chips [data-part]")], panels = [...document.querySelectorAll("[data-part-panel]")];
  function open(k) {
    links.forEach((a) => { const on = a.dataset.part === k; a.classList.toggle("active", on); on ? a.setAttribute("aria-current", "page") : a.removeAttribute("aria-current"); });
    panels.forEach((p) => { p.hidden = p.dataset.partPanel !== k; });
  }
  links.forEach((a) => a.addEventListener("click", (e) => {
    if (e.ctrlKey || e.metaKey || e.shiftKey || !panels.some((p) => p.dataset.partPanel === a.dataset.part)) return;
    e.preventDefault(); open(a.dataset.part); history.replaceState(null, "", "#" + a.dataset.part);
  }));
  function fromHash() {
    const h = decodeURIComponent(location.hash.slice(1));
    if (!h) return;
    if (panels.some((p) => p.dataset.partPanel === h)) return open(h);
    const el = document.getElementById(h), p = el && el.closest("[data-part-panel]");
    if (p) { open(p.dataset.partPanel); el.scrollIntoView(); }
  }
  addEventListener("hashchange", fromHash); fromHash();
})();
