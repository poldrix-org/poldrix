// A data product's draft form.
// - A table's columns are checkboxes: a ticked column ticks its table; unticking the table unticks its columns (no
//   columns ticked: all of them); the summary counts what's ticked.
// - "What changed": typing in a choice's field (renamed to / made from / removed) picks that choice, so what's typed is
//   what's saved.
(() => {
  const count = (row) => {
    const all = row.querySelector("[data-prod-all]"), sum = row.querySelector("[data-prod-count]");
    if (!sum) return;
    const cols = [...row.querySelectorAll(".prod-col-list input[type=checkbox]")], on = cols.filter((c) => c.checked).length;
    sum.textContent = on ? `${on} of ${cols.length} columns` : all.checked ? `all ${cols.length} columns` : `${cols.length} columns`;
  };
  document.addEventListener("change", (e) => {
    const row = e.target.closest?.("[data-prod-table]");
    if (!row) return;
    const all = row.querySelector("[data-prod-all]");
    if (e.target === all && !all.checked) row.querySelectorAll(".prod-col-list input[type=checkbox]").forEach((c) => { c.checked = false; });
    else if (e.target !== all && e.target.checked) all.checked = true;
    count(row);
  });
  document.addEventListener("input", (e) => {
    const box = e.target.closest?.(".prod-choice");
    if (!box || e.target.type === "radio" || !e.target.value.trim()) return;
    const radio = box.querySelector("input[type=radio]");
    if (radio && !radio.checked) radio.checked = true;
  });
})();
