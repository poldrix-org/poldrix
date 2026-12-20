/* Tables whose columns sort by clicking their heads: <table data-sort="name" data-sort-first="column direction">, every cell with its
   value in data-v. Numbers start with the largest, texts with A; what was chosen is kept in this browser. Empty values stay last. */
document.querySelectorAll("table[data-sort]").forEach((t) => {
  const key = "poldrix.sort." + t.dataset.sort, heads = [...t.tHead.rows[0].cells], body = t.tBodies[0];
  const rows = [...body.rows].filter((r) => r.cells.length === heads.length);
  const v = (r, i) => r.cells[i].dataset.v ?? r.cells[i].textContent.trim();
  const numeric = heads.map((_, i) => rows.length > 0 && rows.every((r) => v(r, i) === "" || !Number.isNaN(Number(v(r, i)))));
  let at = 0, dir = "asc";
  const sort = (i, d) => {
    at = i; dir = d;
    const sign = d === "asc" ? 1 : -1;
    rows.map((r, n) => [r, n]).sort(([a, m], [b, n]) => {
      const x = v(a, i), y = v(b, i);
      if ((x === "") !== (y === "")) return x === "" ? 1 : -1;
      return (numeric[i] ? Number(x) - Number(y) : x.localeCompare(y)) * sign || m - n;
    }).forEach(([r]) => body.append(r));
    heads.forEach((h, n) => n === i ? h.setAttribute("aria-sort", d === "asc" ? "ascending" : "descending") : h.removeAttribute("aria-sort"));
  };
  heads.forEach((h, i) => {
    const b = document.createElement("button");
    b.type = "button"; b.className = "sort-b"; b.append(...h.childNodes); h.append(b);
    b.addEventListener("click", () => {
      sort(i, at === i ? (dir === "asc" ? "desc" : "asc") : numeric[i] ? "desc" : "asc");
      try { localStorage.setItem(key, `${at} ${dir}`); } catch (e) { /* not kept */ }
    });
  });
  let kept = ""; try { kept = localStorage.getItem(key) || ""; } catch (e) { /* not kept */ }
  const m = /^(\d+) (asc|desc)$/.exec(kept) || /^(\d+) (asc|desc)$/.exec(t.dataset.sortFirst || "");
  if (m && Number(m[1]) < heads.length) sort(Number(m[1]), m[2]);
});
