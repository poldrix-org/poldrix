// Filter a long list as you type: <input class="list-filter" data-filter="#list" data-filter-items="selector">.
// Items match on data-name (or their text); "list-none" in the list shows when nothing does.
// window.initListFilters(root): the same for content that came later (htmx).
(() => {
  const norm = (s) => (s || "").toLowerCase().normalize("NFD").replace(/[̀-ͯ]/g, "");
  const init = (root) => root.querySelectorAll("input.list-filter[data-filter]:not([data-filter-on])").forEach((box) => {
    const list = document.querySelector(box.dataset.filter);
    if (!list) return;
    box.dataset.filterOn = "1";
    const items = [...list.querySelectorAll(box.dataset.filterItems || ":scope > *")];
    const none = list.querySelector(".list-none");
    const run = () => {
      const words = norm(box.value).split(/\s+/).filter(Boolean);
      let shown = 0;
      for (const it of items) {
        const hay = norm(it.dataset.name || it.textContent);
        const ok = words.every((w) => hay.includes(w));
        it.hidden = !ok;
        shown += ok;
      }
      if (none) none.hidden = shown > 0;
    };
    box.addEventListener("input", run);
    box.addEventListener("keydown", (e) => {
      if (e.key === "Escape" && box.value) { box.value = ""; run(); }
      if (e.key === "Enter") { const first = items.find((i) => !i.hidden); const a = first && (first.matches("a") ? first : first.querySelector("a[href^='/w/']")); if (a) a.click(); }
    });
    if (box.value) run();
  });
  window.initListFilters = init;
  init(document);
})();
