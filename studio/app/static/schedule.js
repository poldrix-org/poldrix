/* Schedule pickers (_macros.html: schedule_picker): a sentence ("every week on Mon, Wed at
   07:15") ⇄ a 5-field cron in the hidden input, plus the next runs in the pipelines' time zone.
   Works on pages and on htmx-swapped panes. */
(function () {
  const DAYS = ["Sunday", "Monday", "Tuesday", "Wednesday", "Thursday", "Friday", "Saturday"];
  const q = (b, s) => b.querySelector(s), qa = (b, s) => [...b.querySelectorAll(s)];
  const pad = (n) => String(n).padStart(2, "0");
  const ensure = (sel, v, text) => {
    if (![...sel.options].some(o => o.value === String(v))) sel.add(new Option(text || v, v));
    sel.value = String(v);
  };

  // ── cron field matching (numbers, *, a-b, /step, lists), for the next-runs preview ──
  function field(f, lo, hi, dow) {
    const set = new Set();
    for (const part of f.split(",")) {
      const m = part.match(/^(\*|(\d+)(?:-(\d+))?)(?:\/(\d+))?$/);
      if (!m) return null;
      let a = m[1] === "*" ? lo : +m[2], b = m[1] === "*" ? hi : (m[3] !== undefined ? +m[3] : (m[4] ? hi : a));
      for (let v = a; v <= b; v += +(m[4] || 1)) set.add(dow ? v % 7 : v);
    }
    return set;
  }
  function nextRuns(cron, tz, n) {
    const p = cron.trim().split(/\s+/);
    if (p.length !== 5) return null;
    const [mi, h, dom, mon, dow] = [field(p[0], 0, 59), field(p[1], 0, 23), field(p[2], 1, 31), field(p[3], 1, 12), field(p[4], 0, 7, true)];
    if (![mi, h, dom, mon, dow].every(Boolean)) return null;
    const domAny = p[2] === "*", dowAny = p[4] === "*";
    // "now" as wall-clock time in tz, carried in a UTC Date (no DST arithmetic needed for a preview)
    const parts = Object.fromEntries(new Intl.DateTimeFormat("en-GB", {timeZone: tz, hourCycle: "h23",
      year: "numeric", month: "2-digit", day: "2-digit", hour: "2-digit", minute: "2-digit"})
      .formatToParts(new Date()).map(x => [x.type, x.value]));
    let t = Date.UTC(+parts.year, +parts.month - 1, +parts.day, +parts.hour, +parts.minute) + 60000;
    const out = [], end = t + 400 * 86400000;
    while (out.length < n && t < end) {
      const d = new Date(t);
      const dayOk = mon.has(d.getUTCMonth() + 1) && (domAny && dowAny ? true : domAny ? dow.has(d.getUTCDay())
        : dowAny ? dom.has(d.getUTCDate()) : dom.has(d.getUTCDate()) || dow.has(d.getUTCDay()));
      if (!dayOk) { t = Date.UTC(d.getUTCFullYear(), d.getUTCMonth(), d.getUTCDate() + 1); continue; }
      if (!h.has(d.getUTCHours())) { t = Date.UTC(d.getUTCFullYear(), d.getUTCMonth(), d.getUTCDate(), d.getUTCHours() + 1); continue; }
      if (mi.has(d.getUTCMinutes())) out.push(d);
      t += 60000;
    }
    return out;
  }
  const fmt = (d) => d.toLocaleString("en-GB", {timeZone: "UTC", weekday: "short", day: "numeric", month: "short",
                                                 hour: "2-digit", minute: "2-digit", hourCycle: "h23"}).replace(",", "");

  function days(f) {
    const out = new Set();
    for (const part of f.split(",")) {
      const m = part.match(/^(\d)(?:-(\d))?$/);
      if (!m) return null;
      for (let d = +m[1]; d <= +(m[2] || m[1]); d++) out.add(d % 7);
    }
    return [...out].sort();
  }
  function parse(box, cron) {
    const kind = q(box, "[data-sched-kind]"), p = (cron || "").trim().split(/\s+/);
    const setTime = (h, mi) => { q(box, "[data-sched-time]").value = `${pad(h)}:${pad(mi)}`; };
    if (!cron.trim()) { kind.value = q(kind, "option[value=none]") ? "none" : "daily"; return; }
    let m;
    if (p.length === 5 && p[3] === "*") {
      const [mi, h, dom, , dow] = p;
      if ((m = mi.match(/^\*\/(\d+)$/)) && h === "*" && dom === "*" && dow === "*") {
        kind.value = "minutes"; ensure(q(box, "[data-sched-min]"), m[1]); return;
      }
      if (/^\d+$/.test(mi) && +mi < 60 && dom === "*" && dow === "*" && (h === "*" || /^\*\/\d+$/.test(h))) {
        kind.value = "hourly";
        const n = h === "*" ? 1 : +h.slice(2);
        ensure(q(box, "[data-sched-hours]"), n, `${n} hours`);
        ensure(q(box, "[data-sched-minute]"), +mi, ":" + pad(+mi)); return;
      }
      if (/^\d+$/.test(mi) && /^\d+$/.test(h)) {
        setTime(+h, +mi);
        if (dom === "*" && dow === "*") { kind.value = "daily"; return; }
        const ds = dom === "*" && days(dow);
        if (ds && ds.join() === "1,2,3,4,5") { kind.value = "weekdays"; return; }
        if (ds) {
          kind.value = "weekly";
          qa(box, "[data-sched-day]").forEach(c => { c.checked = ds.includes(+c.value); }); return;
        }
        if (dow === "*" && /^\d+$/.test(dom) && +dom <= 28) { kind.value = "monthly"; q(box, "[data-sched-dom]").value = +dom; return; }
      }
    }
    kind.value = "cron"; q(box, "[data-sched-cron]").value = cron.trim();
  }
  function update(box) {
    const kindSel = q(box, "[data-sched-kind]"), kind = kindSel.value, tz = box.dataset.tz;
    qa(box, "[data-show]").forEach(e => { e.hidden = !e.dataset.show.split(" ").includes(kind); });
    const [th, tm] = (q(box, "[data-sched-time]").value || "06:00").split(":").map(Number);
    const at = `${pad(th)}:${pad(tm)}`;
    let cron = "", text = "";
    if (kind === "none") { text = "Runs only when you start it."; }
    else if (kind === "minutes") { const n = q(box, "[data-sched-min]").value; cron = `*/${n} * * * *`; text = `Every ${n} minutes.`; }
    else if (kind === "hourly") {
      const n = +q(box, "[data-sched-hours]").value, mi = +q(box, "[data-sched-minute]").value;
      cron = `${mi} ${n === 1 ? "*" : "*/" + n} * * *`;
      text = `${n === 1 ? "Every hour" : `Every ${n} hours`} at ${pad(mi)} minutes past.`;
    }
    else if (kind === "daily") { cron = `${tm} ${th} * * *`; text = `Every day at ${at}.`; }
    else if (kind === "weekdays") { cron = `${tm} ${th} * * 1-5`; text = `Monday to Friday at ${at}.`; }
    else if (kind === "weekly") {
      let ds = qa(box, "[data-sched-day]").filter(c => c.checked).map(c => +c.value);
      if (!ds.length) { q(box, "[data-sched-day][value='1']").checked = true; ds = [1]; }
      ds.sort();
      cron = `${tm} ${th} * * ${ds.join(",")}`;
      const names = (ds[0] === 0 ? [...ds.slice(1), 0] : ds).map(d => DAYS[d]);
      text = `Every ${names.length > 1 ? names.slice(0, -1).join(", ") + " and " + names.at(-1) : names[0]} at ${at}.`;
    }
    else if (kind === "monthly") {
      const d = +q(box, "[data-sched-dom]").value;
      cron = `${tm} ${th} ${d} * *`; text = `On day ${d} of every month at ${at}.`;
    }
    else { cron = q(box, "[data-sched-cron]").value.trim().replace(/\s+/g, " "); text = cron ? "" : "Enter a cron expression."; }
    q(box, "[data-sched-out]").value = cron;
    const runs = cron ? nextRuns(cron, tz, 3) : [];
    q(box, "[data-sched-text]").textContent = text;
    q(box, "[data-sched-next]").textContent = runs === null ? "That isn't a cron expression Studio understands."
      : runs.length && "off" in box.dataset ? "It's switched off: it won't run until somebody switches it on."
      : runs.length ? `Next: ${runs.map(fmt).join(" · ")} (${tz.split("/").pop().replace("_", " ")} time)` : "";
    box.dispatchEvent(new CustomEvent("schedule-change", {bubbles: true, detail: cron}));
  }
  function init(root) {
    qa(root, "[data-sched]:not([data-sched-ready])").forEach(box => {
      box.dataset.schedReady = "1";
      parse(box, q(box, "[data-sched-out]").value);
      update(box);
    });
  }
  const onEdit = (e) => { const box = e.target.closest && e.target.closest("[data-sched]"); if (box && e.target !== q(box, "[data-sched-out]")) update(box); };
  document.addEventListener("input", onEdit);
  document.addEventListener("change", onEdit);
  document.addEventListener("htmx:afterSwap", (e) => init(e.target));
  // a cron line in words, as the picker says it (what isn't one of its kinds stays cron)
  function words(cron) {
    const f = String(cron || "").trim().split(/\s+/);
    if (f.length !== 5 || !/^\d+$/.test(f[0])) return cron || "";
    const [mi, h, dom, mon, dow] = f, at = /^\d+$/.test(h) ? `${pad(+h)}:${pad(+mi)}` : "";
    if (mon !== "*") return cron;
    if (/^\*\/(\d+)$/.test(h) && dom === "*" && dow === "*") { const n = +h.slice(2); return `${n === 1 ? "Every hour" : `Every ${n} hours`} at ${pad(+mi)} minutes past`; }
    if (h === "*" && dom === "*" && dow === "*") return `Every hour at ${pad(+mi)} minutes past`;
    if (!at) return cron;
    if (dom === "*" && dow === "*") return `Every day at ${at}`;
    if (dom === "*" && dow === "1-5") return `Monday to Friday at ${at}`;
    if (dom === "*" && /^[0-6](,[0-6])*$/.test(dow)) { const ds = dow.split(",").map(Number).sort(); const n = (ds[0] === 0 ? [...ds.slice(1), 0] : ds).map(d => DAYS[d]); return `Every ${n.length > 1 ? n.slice(0, -1).join(", ") + " and " + n.at(-1) : n[0]} at ${at}`; }
    if (/^\d+$/.test(dom) && dow === "*") return `On day ${dom} of every month at ${at}`;
    return cron;
  }
  window.poldrixSchedule = {init, words};
  if (document.readyState === "loading") document.addEventListener("DOMContentLoaded", () => init(document));
  else init(document);
})();
