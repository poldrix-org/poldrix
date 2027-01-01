// "Use in Excel" (templates/_excel.html): copy a feed's address; on a semantic model, build a question's address from the measures and fields ticked.
(() => {
  document.addEventListener("click", (e) => {
    if (e.target.closest('.xl-open-q[aria-disabled="true"]')) { e.preventDefault(); return; }
    const b = e.target.closest("[data-xl-copy]");
    if (!b) return;
    const box = document.querySelector(b.dataset.xlCopy);
    if (!box || !box.value) return;
    const done = () => { b.textContent = "Copied"; setTimeout(() => { b.textContent = "Copy"; }, 1500); };
    if (navigator.clipboard) navigator.clipboard.writeText(box.value).then(done, () => box.select());
    else box.select();
  });
  const seg = (xs) => xs.map((x) => encodeURIComponent(x).replace(/%40/g, "@")).join(",");
  function update(root) {
    const base = root.dataset.base, ticked = (n) => [...root.querySelectorAll(`input[name="${n}"]:checked`)].map((i) => i.value);
    const ms = ticked("xl-m"), times = ticked("xl-t"), by = ticked("xl-by");
    const asked = ms.flatMap((m) => [m, ...times.map((t) => `${m}@${t}`)]);
    const out = root.querySelector(".xl-url");
    out.value = asked.length ? `${base}measures/${seg(asked)}/` + (by.length ? `by/${seg(by)}/` : "") : "";
    out.placeholder = "Tick a measure";
    const copy = root.querySelector("[data-xl-copy]");
    if (copy) copy.disabled = !out.value;
    const open = root.querySelector(".xl-open-q");
    if (open) {
      const path = out.value ? out.value.slice(base.length) : "";
      open.href = path ? root.dataset.workbook + path : "#";
      open.setAttribute("aria-disabled", path ? "false" : "true");
    }
    const n = root.querySelector(".xl-what");
    if (n) n.textContent = asked.length ? `${asked.join(", ")}${by.length ? " by " + by.join(", ") : " (totals)"}: one table, result.` : "";
  }
  function wire(scope) {
    (scope || document).querySelectorAll(".xl-question").forEach((root) => {
      if (root.dataset.wired) return;
      root.dataset.wired = "1";
      root.addEventListener("change", () => update(root));
      update(root);
    });
  }
  document.addEventListener("DOMContentLoaded", () => wire());
  document.body && document.body.addEventListener("htmx:afterSettle", (e) => wire(e.target));
})();
