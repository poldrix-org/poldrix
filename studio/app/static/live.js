// SPDX-License-Identifier: AGPL-3.0-only
// What's busy right now, the same everywhere: timers that tick, waits with their seconds, uploads with their percentage,
// and rows that follow their run on pages that don't refresh themselves.
(function () {
  "use strict";
  // as the server says it (web/common.py _dur)
  function dur(s) {
    s = Math.max(0, Math.round(s));
    if (s < 60) return `${s} s`;
    if (s < 3600) return `${Math.floor(s / 60)} min` + (s % 60 && s < 600 ? ` ${s % 60} s` : "");
    if (s < 172800) { const m = Math.floor(s % 3600 / 60); return `${Math.floor(s / 3600)} h` + (m ? ` ${m} min` : ""); }
    const h = Math.floor(s % 86400 / 3600); return `${Math.floor(s / 86400)} days` + (h ? ` ${h} h` : "");
  }
  if (typeof module !== "undefined") { module.exports = {dur}; return; }

  // ── timers: data-elapsed = the seconds it had run when the server wrote it (so a wrong clock here doesn't matter) ──
  const began = new WeakMap();
  function tick() {
    if (document.hidden) return;
    document.querySelectorAll("[data-elapsed]").forEach((el) => {
      const was = el.dataset.elapsed;
      let b = began.get(el);
      if (!b || b.was !== was) { b = {was, at: performance.now() - Number(was) * 1000}; began.set(el, b); }
      const t = dur((performance.now() - b.at) / 1000);
      if (el.textContent !== t) el.textContent = t;
    });
    document.querySelectorAll(".htmx-request .htmx-indicator, .htmx-indicator.htmx-request").forEach((el) => {
      if (el.hasAttribute("data-no-wait")) return;
      let n = el.querySelector(":scope > .wait-s");
      if (!n) { n = document.createElement("span"); n.className = "wait-s"; n.setAttribute("role", "timer"); el.append(n); n.began = performance.now(); }
      const s = Math.round((performance.now() - n.began) / 1000);
      n.textContent = s >= 3 ? ` ${dur(s)}` : "";            // (short waits stay quiet)
    });
  }
  setInterval(tick, 1000);
  document.addEventListener("visibilitychange", tick);
  const over = (e) => {
    const el = e.detail.elt; if (!el || !el.querySelectorAll) return;
    const at = el.closest("[hx-indicator]");
    const all = [...el.querySelectorAll(".htmx-indicator")];
    if (at) { try { all.push(...document.querySelectorAll(at.getAttribute("hx-indicator"))); } catch (_) { /* (closest …) */ } }
    all.forEach((i) => i.querySelectorAll(":scope > .wait-s, :scope > .wait-pct").forEach((n) => n.remove()));
  };
  document.addEventListener("htmx:afterRequest", over);

  // ── uploads: how much is sent; then the server still has to store it ──
  document.addEventListener("htmx:xhr:progress", (e) => {
    const form = e.detail.elt || e.target;
    if (!form || !form.matches || !form.matches('form[hx-encoding="multipart/form-data"]') || !e.detail.lengthComputable || !e.detail.total) return;
    const i = form.querySelector(".htmx-indicator"); if (!i) return;
    let p = i.querySelector(":scope > .wait-pct");
    if (!p) { p = document.createElement("span"); p.className = "wait-pct"; i.append(p); }
    const n = Math.floor(100 * e.detail.loaded / e.detail.total);
    p.textContent = n >= 100 ? " all sent, now being stored" : ` ${n}%`;
  });

  // ── rows that follow their run: data-live="<key>" around a pill that's live. Only those pieces are replaced. ──
  const EVERY = 10000;
  let busy = false, misses = 0;
  const following = () => [...document.querySelectorAll("[data-live]")].filter((el) => el.querySelector(".is-live") && !el.closest("[hx-trigger*='every']"));
  async function follow() {
    if (busy || document.hidden || misses > 5 || !following().length) return;
    busy = true;
    try {
      const r = await fetch(location.href, {headers: {"accept": "text/html"}, credentials: "same-origin"});
      if (!r.ok || r.redirected) { misses++; return; }       // (signed out, or Studio is restarting)
      misses = 0;
      const now = new DOMParser().parseFromString(await r.text(), "text/html");
      following().forEach((el) => {
        if (el.contains(document.activeElement) || el.querySelector("details[open]")) return;      // (somebody is using it)
        const next = [...now.querySelectorAll("[data-live]")].find((x) => x.dataset.live === el.dataset.live);
        if (!next || next.isEqualNode(el)) return;
        el.className = next.className;
        el.replaceChildren(...[...next.childNodes].map((n) => document.importNode(n, true)));
        if (window.htmx) window.htmx.process(el);
      });
      tick();
    } catch (_) { misses++; } finally { busy = false; }
  }
  setInterval(follow, EVERY);
})();
