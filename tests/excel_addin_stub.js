// A stand-in for office.js in tests (studio_e2e.py excel_addin): the few Office and Excel calls addin.js makes, over a
// grid kept in window.__xl, so a headless browser can run the panel against a real Poldrix.
(() => {
  const sheets = { Sheet1: {} };                         // name -> {"r,c": {v, f}}
  const tables = {};                                     // name -> {sheet, r0, c0, r1, c1}
  const settings = {};
  let selected = { sheet: "Sheet1", r: 0, c: 0 };
  const col = (c) => { let s = ""; c++; while (c) { const m = (c - 1) % 26; s = String.fromCharCode(65 + m) + s; c = (c - m - 1) / 26; } return s; };
  const parse = (a) => { const m = a.match(/^([A-Z]+)(\d+)$/); let c = 0; for (const ch of m[1]) c = c * 26 + ch.charCodeAt(0) - 64; return [Number(m[2]) - 1, c - 1]; };
  function range(sheet, r0, c0, r1 = r0, c1 = c0) {
    const R = {
      get worksheet() { return ws(sheet); },
      getCell: (r, c) => range(sheet, r0 + r, c0 + c),
      getResizedRange: (dr, dc) => range(sheet, r0, c0, r1 + dr, c1 + dc),
      getOffsetRange: (dr, dc) => range(sheet, r0 + dr, c0 + dc, r1 + dr, c1 + dc),
      set values(v) { v.forEach((row, i) => row.forEach((x, j) => { (sheets[sheet][`${r0 + i},${c0 + j}`] ||= {}).v = x; })); },
      set numberFormat(v) { v.forEach((row, i) => row.forEach((x, j) => { (sheets[sheet][`${r0 + i},${c0 + j}`] ||= {}).f = x; })); },
      clear: () => { for (let r = r0; r <= r1; r++) for (let c = c0; c <= c1; c++) delete sheets[sheet][`${r},${c}`]; },
      format: { autofitColumns() {} },
      load() {},
      address: `${sheet}!${col(c0)}${r0 + 1}:${col(c1)}${r1 + 1}`,
    };
    return R;
  }
  function ws(name) {
    return {
      name,
      getRange: (a) => { const [r, c] = parse(a); return range(name, r, c); },
      activate() { selected = { sheet: name, r: 0, c: 0 }; },
      tables: { add(rg) { const [, a] = rg.address.split("!"); const [p, q] = a.split(":").map(parse);
        const t = { sheet: name, r0: p[0], c0: p[1], r1: q[0], c1: q[1], name: "Table" + (Object.keys(tables).length + 1) };
        return new Proxy(t, { set(o, k, v) { if (k === "name") { delete tables[o.name]; tables[v] = o; } o[k] = v; return true; } }); } },
    };
  }
  function table(name) {
    const t = tables[name];
    if (!t) return { isNullObject: true };
    return { isNullObject: false, getRange: () => range(t.sheet, t.r0, t.c0, t.r1, t.c1),
             convertToRange: () => { delete tables[name]; return range(t.sheet, t.r0, t.c0, t.r1, t.c1); } };
  }
  const workbook = {
    tables: { getItemOrNullObject: table, load() {}, get items() { return Object.keys(tables).map((name) => ({ name })); } },
    worksheets: { load() {}, get items() { return Object.keys(sheets).map((name) => ({ name })); },
                  add(name) { sheets[name] = {}; return ws(name); }, getItem: ws },
    getSelectedRange: () => range(selected.sheet, selected.r, selected.c),
  };
  window.Excel = { run: async (fn) => fn({ workbook, sync: async () => {} }) };
  window.Office = {
    onReady: (cb) => Promise.resolve().then(() => cb({ host: "Excel" })),
    AsyncResultStatus: { Succeeded: "succeeded" }, EventType: { DialogMessageReceived: "m" },
    context: { document: { settings: { get: (k) => settings[k] ?? null, set: (k, v) => { settings[k] = JSON.parse(JSON.stringify(v)); }, saveAsync: (cb) => cb && cb() } },
               ui: { displayDialogAsync: (url, o, cb) => { window.__dialog = url; } } },
  };
  class CFError extends Error { constructor(code, msg) { super(msg); this.code = code; } }
  window.CustomFunctions = { associate: (id, fn) => { (window.__functions ||= {})[id] = fn; }, Error: CFError,
                             ErrorCode: { notAvailable: "#N/A", invalidValue: "#VALUE!" } };
  // what tests read: a table's values, header first
  window.__xl = { sheets, tables, settings, select: (sheet, a) => { const [r, c] = parse(a); selected = { sheet, r, c }; },
    values(name) { const t = tables[name]; const out = []; for (let r = t.r0; r <= t.r1; r++) { const row = []; for (let c = t.c0; c <= t.c1; c++) row.push((sheets[t.sheet][`${r},${c}`] || {}).v); out.push(row); } return out; },
    formats(name) { const t = tables[name]; const row = []; for (let c = t.c0; c <= t.c1; c++) row.push((sheets[t.sheet][`${t.r0 + 1},${c}`] || {}).f); return row; } };
})();
