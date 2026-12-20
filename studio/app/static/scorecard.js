/* The goals of a scorecard, edited as cards; saved as JSON. */
(() => {
  const form = document.getElementById("sc-form"), D = JSON.parse(document.getElementById("sc-data").textContent), box = document.getElementById("sc-goals"), err = document.getElementById("sc-error");
  const el = (t, a = {}, ...kids) => { const e = document.createElement(t); for (const [k, v] of Object.entries(a)) k === "value" ? e.value = v : v === false || v == null ? 0 : e.setAttribute(k, v === true ? "" : v); e.append(...kids.filter(x => x != null)); return e; };
  let pickN = 0;
  const person = (v) => {               // a goal's owner: picked from the platform's people by name (people-pick.js), or typed (a team)
    const id = `sc-owner-${++pickN}`, box = inp(v, {id, maxlength: 120, autocomplete: "off", spellcheck: "false", role: "combobox", "aria-autocomplete": "list", "aria-expanded": "false",
      "aria-controls": `${id}-list`, "data-people-pick": "/people/suggest", "data-people-store": "label", placeholder: "Type a name, or a team"});
    return [box, el("div", {class: "people-pick"}, box, el("div", {id: `${id}-list`, class: "people-pick-list", role: "listbox", "aria-label": "Owner: people", hidden: true}))];
  };
  const lab = (t, e, hint) => el("label", {}, t + " ", hint ? el("small", {class: "muted"}, hint) : null, e);
  const pick = (opts, v) => { const s = el("select", {}, ...opts.map(([k, t]) => { const o = el("option", {}, t); o.value = k; return o; })); s.value = v; if (s.selectedIndex < 0) s.selectedIndex = 0; return s; };
  const inp = (v, a = {}) => { const e = el("input", a); e.value = v ?? ""; return e; };
  function card(g) {
    const c = el("fieldset", {class: "card", style: "padding:12px 14px;margin:0 0 10px"});
    const f = (g.filters || [])[0] || {};
    const F = {name: inp(g.name, {required: true, maxlength: 120, placeholder: "Revenue"}), model: pick([["0", "filled in by hand"], ...D.models.map(m => [String(m.id), m.name])], String(g.model_id || 0)),
      measure: pick([], ""), target: inp(g.target, {required: true, inputmode: "decimal", placeholder: "100000"}), unit: inp(g.unit, {maxlength: 12, placeholder: "€, %, orders"}),
      direction: pick([["higher", "higher is better"], ["lower", "lower is better"]], g.direction || "higher"), margin: inp(g.margin ?? 10, {inputmode: "decimal"}),
      owner: person(g.owner), due: inp(g.due, {type: "date"}), field: inp(f.field, {placeholder: "sales.region", spellcheck: "false"}),
      op: pick([...new Set(["=", "!=", "<", "<=", ">", ">=", "like", f.op || "="])].map(o => [o, o]), f.op || "="), value: inp(f.value, {placeholder: "north"})}, shown = F.value.value;
    F.op.setAttribute("aria-label", "Compare");
    const wrapM = lab("Measure", F.measure), wrapF = el("div", {class: "grid"}, lab("Only where", F.field, "(optional: a dimension or table.column)"), lab("", F.op), lab("Value", F.value));
    const measures = () => { const m = D.models.find(x => String(x.id) === F.model.value); F.measure.replaceChildren(...(m ? m.measures : []).map(n => { const o = el("option", {}, n); o.value = n; return o; })); if (m && m.measures.includes(g.measure)) F.measure.value = g.measure; wrapM.hidden = wrapF.hidden = !m; };
    F.model.addEventListener("change", measures); measures();
    const rm = el("button", {type: "button", class: "small secondary"}, "Remove goal"); rm.addEventListener("click", () => c.remove());
    c.append(el("div", {class: "grid"}, lab("Goal", F.name), lab("Measured by", F.model), wrapM), el("div", {class: "grid"}, lab("Target", F.target), lab("Unit", F.unit), lab("Better", F.direction), lab("At risk within", F.margin, "(% of the target)")),
      wrapF, el("div", {class: "grid"}, lab("Owner", F.owner[1]), lab("Due", F.due)), rm);
    c.read = () => ({id: g.id, name: F.name.value, model_id: Number(F.model.value) || 0, measure: F.measure.value, target: F.target.value, unit: F.unit.value, direction: F.direction.value, margin: F.margin.value,
      owner: F.owner[0].value, due: F.due.value, filters: F.field.value === (f.field ?? "") && F.op.value === (f.op || "=") && F.value.value === shown ? (g.filters || []) : F.field.value.trim() ? [{field: F.field.value.trim(), op: F.op.value, value: F.value.value}, ...(g.filters || []).slice(1)] : (g.filters || []).slice(1)});
    box.append(c); return F.name;
  }
  D.goals.forEach(card); if (!D.goals.length) card({});
  document.getElementById("sc-add").addEventListener("click", () => card({}).focus());
  form.addEventListener("submit", async (e) => {
    e.preventDefault(); err.hidden = true;
    const r = await fetch(form.dataset.url, {method: "POST", headers: {"Content-Type": "application/json"}, body: JSON.stringify({name: form.name.value, description: form.description.value, goals: [...box.children].map(c => c.read())})});
    const j = await r.json().catch(() => ({error: "It couldn't be saved."}));
    if (r.ok) location.href = j.url; else { err.textContent = j.error || j.detail || "It couldn't be saved."; err.hidden = false; }
  });
})();
