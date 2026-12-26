/* Search everywhere (Ctrl+K, / or the box at the top), and the star on an item's page. */
(function () {
  const dlg = document.getElementById("finder"), box = document.getElementById("finder-q"), list = document.getElementById("finder-list");
  const icons = document.getElementById("oi-icons").content;
  if (!dlg || !dlg.showModal) return;
  let rows = [], at = 0, timer = 0, seq = 0, shownFor = null, enter = null;      // what `rows` answers; an Enter that waits for its answer
  const pick = (i) => {
    at = Math.max(0, Math.min(rows.length - 1, i));
    [...list.children].forEach((el, n) => { el.setAttribute("aria-selected", n === at); if (n === at) { el.scrollIntoView({block: "nearest"}); box.setAttribute("aria-activedescendant", el.id); } });
  };
  const show = (found, q) => {
    rows = found.slice();
    if (q) rows.push({type: "catalog", name: `Search tables for “${q}” in the Catalog`, url: "/catalog?q=" + encodeURIComponent(q), where: "", label: ""});
    list.replaceChildren(...rows.map((r, i) => {
      const a = document.createElement("a");
      a.href = r.url; a.id = "finder-" + i; a.setAttribute("role", "option"); a.tabIndex = -1;
      const ic = icons.querySelector(`[data-t="${CSS.escape(r.type)}"]`) || icons.querySelector('[data-t="query"]');
      if (ic && r.type !== "page" && r.type !== "catalog") a.append(ic.firstElementChild.cloneNode(true));
      const t = document.createElement("span"); t.textContent = r.name; if (r.star) t.textContent += " ★";
      const w = document.createElement("small"); w.textContent = [r.label, r.where].filter((x, n, l) => x && l.indexOf(x) === n).join(" · ");
      a.append(t, w); return a;
    }));
    document.getElementById("finder-none").hidden = rows.length > 0;
    pick(0);
    shownFor = q;
    if (enter !== null && enter.q === q) { const e = enter; enter = null; go(e.tab); }
  };
  const go = (tab) => { if (rows[at]) { if (tab) window.open(rows[at].url, "_blank"); else location.href = rows[at].url; } };
  const ask = async () => {
    const q = box.value.trim(), me = ++seq;
    try {
      const r = await fetch("/find?q=" + encodeURIComponent(q), {headers: {"Accept": "application/json"}});
      if (!r.ok) throw 0;
      const d = await r.json();
      if (me === seq) show(d.items, q);
    } catch (e) { if (me === seq) show([], q); }
  };
  const open = () => { if (dlg.open) return; dlg.showModal(); box.value = ""; rows = []; shownFor = null; enter = null; list.replaceChildren(); box.focus(); ask(); };
  document.addEventListener("keydown", (e) => {
    if ((e.ctrlKey || e.metaKey) && !e.shiftKey && !e.altKey && e.key.toLowerCase() === "k" && !e.defaultPrevented) { e.preventDefault(); open(); }
  });
  document.querySelectorAll("#finder-open, [data-finder-open]").forEach((b) => b.addEventListener("click", open));      // (the top bar's, and a phone's)
  box.addEventListener("input", () => { enter = null; clearTimeout(timer); timer = setTimeout(ask, 120); });
  box.addEventListener("keydown", (e) => {
    if (e.key === "ArrowDown") { e.preventDefault(); pick(at + 1); }
    else if (e.key === "ArrowUp") { e.preventDefault(); pick(at - 1); }
    else if (e.key === "Enter") {
      e.preventDefault();
      const q = box.value.trim(), tab = e.ctrlKey || e.metaKey;
      if (shownFor === q) go(tab);
      else { enter = {q, tab}; clearTimeout(timer); ask(); }
    }
  });
  dlg.addEventListener("click", (e) => { if (e.target === dlg) dlg.close(); });
  // a row's star (the workspace's items): the same favorite as the star on the item's page
  document.addEventListener("click", async (e) => {
    const b = e.target.closest(".row-star");
    if (!b) return;
    e.preventDefault();
    const on = b.getAttribute("aria-pressed") !== "true";
    const r = await fetch("/find/star", {method: "POST", headers: {Accept: "application/json"},
                                         body: new URLSearchParams({url: b.dataset.url, on: on ? "1" : ""})});
    if (!r.ok) { b.title = "Couldn't change it: try again"; return; }
    const d = await r.json();
    b.setAttribute("aria-pressed", d.on); b.textContent = d.on ? "★" : "☆";
    b.title = d.on ? "A favorite: on your home page" : "Favorite: keep it on your home page";
  });
  const star = document.getElementById("star");
  if (star) star.addEventListener("click", async () => {
    const on = star.getAttribute("aria-pressed") !== "true";
    const pin = star.dataset.pin;          // a workspace: its star pins it in the menu (as on the Workspaces page)
    const r = await fetch(pin || "/find/star", {method: "POST", headers: {Accept: "application/json"},
      body: new URLSearchParams(pin ? {on: on ? "1" : ""} : {url: location.pathname, on: on ? "1" : ""})});
    if (!r.ok) { star.title = "Couldn't change it: try again"; return; }
    if (pin) { location.reload(); return; }    // (the menu's pinned workspaces change too)
    const d = await r.json();
    star.setAttribute("aria-pressed", d.on); star.textContent = d.on ? "★" : "☆";
  });
})();
