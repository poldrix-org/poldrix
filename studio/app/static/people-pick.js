// Person pickers: a field that names people picks them from a list that narrows as you type (name or e-mail address), with
// the mouse or ↑ ↓ Enter (Esc closes). Each option shows the name and the address; invited people who haven't signed in yet
// are marked. The macro people_pick in _macros.html writes the markup:
//   One person:  <div class="people-pick"><input data-people-pick="SRC" role="combobox" aria-controls="L">
//                <input type="hidden" name="owner"><div id="L" class="people-pick-list" role="listbox" hidden></div></div>
//                The field shows the name, the hidden input sends the address. Without a hidden input the field itself
//                sends it (data-people-store="label": the name instead, e.g. a scorecard goal's owner).
//   Several:     the same with data-people-multi on a named input of comma-separated addresses: a pick replaces the part
//                being typed (after the last comma) with the address.
//   data-people-only[="why"]: only people from the list (owner, steward, members…): anything else makes the field invalid, so
//                the form isn't sent. Without it, a typed e-mail address that isn't in the list may be used, and the list says
//                so (data-people-outside="…": what it means there, e.g. "they're invited as a guest").
// SRC: "#id" of a <script type="application/json"> with [{value, label, invited?}], or a URL answering {"people": [...]} (fetched
// on first focus: /people/suggest, pickpeople.py). window.initPeoplePick(root) for content that came later; htmx's new
// content is done by itself.
(() => {
  const norm = (s) => (s || "").toLowerCase().normalize("NFD").replace(/[̀-ͯ]/g, "").trim();
  const EMAIL = /^[^\s@,;]+@[^\s@,;]+\.[^\s@,;]+$/;
  const MAX = 50;
  const cache = {};
  const load = (src) => {
    if (src.startsWith("#")) {
      const el = document.querySelector(src);
      try { return Promise.resolve(el ? JSON.parse(el.textContent) : []); } catch { return Promise.resolve([]); }
    }
    return (cache[src] = cache[src] || fetch(src, { headers: { Accept: "application/json" } })
      .then((r) => (r.ok ? r.json() : { people: [] })).then((j) => j.people || []).catch(() => []));
  };
  const init = (root) => root.querySelectorAll("input[data-people-pick]:not([data-pp-on])").forEach((box) => {
    box.dataset.ppOn = "1";
    const multi = box.hasAttribute("data-people-multi");
    const only = box.hasAttribute("data-people-only");
    const wrap = box.closest(".people-pick") || box.parentElement;
    const hidden = multi ? null : wrap.querySelector('input[type="hidden"]');
    const list = wrap.querySelector(".people-pick-list") || document.getElementById(box.getAttribute("aria-controls"));
    if (!list) return;
    const start = [box.value, hidden ? hidden.value : ""];             // (what the page came with counts as picked)
    let people = null, shown = [], on = -1;
    const part = () => (multi ? box.value.split(",").pop() : box.value);
    const find = (text) => {                                            // a person by their exact address, or a name only one has
      const t = norm(text);
      if (!t || !people) return null;
      const byMail = people.find((p) => norm(p.value) === t);
      if (byMail) return byMail;
      const byName = people.filter((p) => norm(p.label) === t);
      return byName.length === 1 ? byName[0] : null;
    };
    const open = (yes) => { list.hidden = !yes; box.setAttribute("aria-expanded", yes ? "true" : "false"); };
    const mark = () => {
      [...list.querySelectorAll('[role="option"]')].forEach((o, i) => o.setAttribute("aria-selected", i === on ? "true" : "false"));
      if (on >= 0 && list.children[on]) { box.setAttribute("aria-activedescendant", list.children[on].id); list.children[on].scrollIntoView({ block: "nearest" }); }
      else box.removeAttribute("aria-activedescendant");
    };
    const check = () => {                                               // (only people from the list: the field says why it's refused)
      if (!only || !people || !people.length) { box.setCustomValidity(""); return; }
      let bad = "";
      if (multi) bad = box.value.split(",").map((x) => x.trim()).filter(Boolean).find((x) => !people.some((p) => norm(p.value) === norm(x))) || "";
      else if (box.value.trim() && !(box.value === start[0] && (!hidden || hidden.value === start[1])) && !find(hidden ? hidden.value : box.value)) bad = box.value.trim();
      const why = box.getAttribute("data-people-only") || "Pick a person from the list.";
      box.setCustomValidity(bad ? (multi ? `${bad} isn't in the list. ${why}` : why) : "");
    };
    const skip = new Set((box.getAttribute("data-people-skip") || "").split(",").filter(Boolean));   // (e.g. who has the role already)
    const option = (i, text, note, extra) => {
      const o = document.createElement("div");
      o.id = `${list.id}-${i}`; o.className = "people-pick-opt"; o.setAttribute("role", "option");
      const b = document.createElement("span"); b.textContent = text; o.append(b);
      if (note) { const s = document.createElement("small"); s.textContent = note; o.append(" ", s); }
      if (extra) { const x = document.createElement("span"); x.className = "badge"; x.textContent = extra; o.append(" ", x); }
      o.addEventListener("mousedown", (e) => { e.preventDefault(); pick(i); });
      return o;
    };
    const draw = () => {
      if (!people) return;
      const typed = !multi && box.value && box.value === start[0] ? "" : part().trim();   // (what the page came with: everybody to pick from)
      const words = norm(typed).split(/\s+/).filter(Boolean);
      const taken = multi ? new Set(box.value.split(",").slice(0, -1).map((x) => norm(x))) : new Set();
      shown = people.filter((p) => !taken.has(norm(p.value)) && !(p.sub && skip.has(p.sub)) && words.every((w) => norm(p.label + " " + p.value).includes(w))).slice(0, MAX);
      const opts = shown.map((p, i) => option(i, p.label, p.label.toLowerCase() === p.value.toLowerCase() ? "" : `· ${p.value}`, p.invited ? "invited" : ""));
      if (!only && EMAIL.test(typed) && !people.some((p) => norm(p.value) === norm(typed))) {    // an address that isn't a person here
        shown.push({ value: typed, label: typed, outside: true });
        opts.push(option(shown.length - 1, typed, `· ${box.getAttribute("data-people-outside") || "not on the platform"}`, ""));
        opts[opts.length - 1].classList.add("people-pick-outside");
      }
      if (!shown.length && EMAIL.test(typed) && people.some((p) => p.sub && skip.has(p.sub) && norm(p.value) === norm(typed))) {    // (left out of the list: say why)
        const o = document.createElement("div");
        o.className = "people-pick-none"; o.setAttribute("role", "presentation"); o.textContent = "Already in the list";
        opts.push(o);
      } else if (only && words.length && !shown.length) {
        const o = document.createElement("div");
        o.className = "people-pick-none"; o.setAttribute("role", "presentation"); o.textContent = "Nobody on the platform by that name or address";
        opts.push(o);
      }
      list.replaceChildren(...opts);
      on = shown.length && words.length ? 0 : -1;
      mark();
      open(opts.length > 0 && document.activeElement === box);
    };
    const pick = (i) => {
      const p = shown[i];
      if (!p) return;
      if (multi) { const done = box.value.split(",").slice(0, -1).map((x) => x.trim()).filter(Boolean); box.value = [...done, p.value].join(", ") + ", "; }
      else if (hidden) { box.value = p.label; hidden.value = p.value; }
      else box.value = box.dataset.peopleStore === "label" ? p.label : p.value;
      check();
      box.dispatchEvent(new Event(multi ? "input" : "change", { bubbles: true }));     // (multi: forms that keep what's typed, e.g. the pipeline editor)
      open(false);
      if (multi) draw();
    };
    box.addEventListener("focus", async () => { if (!people) people = await load(box.dataset.peoplePick); draw(); check(); });
    box.addEventListener("input", () => {
      if (hidden) { const p = find(box.value); hidden.value = p ? p.value : box.value.trim(); }
      check(); draw();
    });
    box.addEventListener("blur", () => setTimeout(() => open(false), 120));
    box.addEventListener("keydown", (e) => {
      if (e.key === "ArrowDown" || e.key === "ArrowUp") {
        e.preventDefault();
        if (list.hidden) { draw(); return; }
        on = (on + (e.key === "ArrowDown" ? 1 : -1) + shown.length) % Math.max(1, shown.length); mark();
      } else if (e.key === "Enter" && !list.hidden && on >= 0) { e.preventDefault(); pick(on); }
      else if (e.key === "Escape" && !list.hidden) { e.preventDefault(); open(false); }
    });
  });
  window.initPeoplePick = init;
  init(document);
  document.addEventListener("htmx:load", (e) => init(e.detail.elt.parentElement || e.detail.elt));
  new MutationObserver((ms) => { for (const m of ms) for (const n of m.addedNodes) if (n.nodeType === 1) init(n.parentElement || n); })
    .observe(document.documentElement, { childList: true, subtree: true });      // (fields drawn by scripts: the pipeline editor)
})();
