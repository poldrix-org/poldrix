/* Data Wrangler in the notebook shell (notebook.html): pick a DataFrame of the notebook, add
 * cleaning steps, see them applied to a sample (the kernel runs poldrix_wrangler.profile on a copy),
 * then add the code (pandas or PySpark, like the DataFrame) as a cell. Steps become code in Studio
 * (wrangler.py); the kernel is reached only through the shell's bridge (window.__nbShell). */
(function () {
  const root = document.getElementById('nb-wrangler');
  const openBtn = document.getElementById('nb-wrangler-open');
  if (!root || !openBtn) return;
  const OPS = JSON.parse(root.dataset.ops || '{}');
  const SAMPLE = 5000;
  const TYPES = [['int', 'Whole number'], ['float', 'Decimal number'], ['str', 'Text'], ['bool', 'True / false'],
                 ['datetime', 'Date and time'], ['date', 'Date']];
  const CMPS = [['==', 'equals'], ['!=', 'is not'], ['>', '>'], ['>=', '≥'], ['<', '<'], ['<=', '≤'],
                ['contains', 'contains'], ['startswith', 'starts with'], ['isnull', 'is missing'], ['notnull', 'is not missing']];
  const HOW = [['strip', 'Trim spaces'], ['lower', 'lower case'], ['upper', 'UPPER CASE'], ['title', 'Title Case']];
  let frames = [], source = null, kind = 'pandas', steps = [], prof = null, cell = '', busy = false, selected = null;

  const esc = (s) => String(s == null ? '' : s).replace(/[&<>"']/g, c => ({'&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;'}[c]));
  // a count from the kernel, as text: what the kernel sends is the notebook code's to choose, so never markup
  const num = (v) => { const n = Number(v); return Number.isFinite(n) ? n.toLocaleString() : '?'; };
  const py = (s) => JSON.stringify(String(s));
  const shell = () => window.__nbShell;

  function skeleton() {
    root.innerHTML = `
      <header class="nbw-head">
        <b>Data Wrangler</b>
        <label>DataFrame <select id="nbw-df"><option value="">Looking…</option></select></label>
        <button type="button" class="small secondary" id="nbw-refresh" title="Look for DataFrames again (run the cell that makes one first)">↻</button>
        <span class="muted nbw-sample" id="nbw-sample"></span>
        <span style="flex:1"></span>
        <button type="button" class="small secondary" id="nbw-close" aria-label="Close the Data Wrangler">✕</button>
      </header>
      <div class="nbw-body">
        <aside class="nbw-ops">
          <form id="nbw-form">
            <label>Add a step <select id="nbw-op"><option value="">Choose…</option>
              ${Object.entries(OPS).map(([k, v]) => `<option value="${k}">${esc(v.label)}</option>`).join('')}</select></label>
            <div id="nbw-fields"></div>
            <button type="submit" class="small" id="nbw-add" disabled>Apply</button>
          </form>
          <h4>Steps</h4>
          <ol class="nbw-steps" id="nbw-steps"><li class="muted">None yet: the data as it is.</li></ol>
        </aside>
        <div class="nbw-main">
          <p class="notice error" id="nbw-error" hidden></p>
          <div class="nbw-grid" id="nbw-grid"><p class="muted" style="padding:12px">Pick a DataFrame.</p></div>
          <div class="nbw-code">
            <div class="nbw-code-head"><b>Code</b> <small class="muted" id="nbw-kind"></small><span style="flex:1"></span>
              <button type="button" class="small" id="nbw-insert" disabled title="Add this code below the current cell">Add code to notebook</button></div>
            <pre id="nbw-cell"></pre>
          </div>
        </div>
      </div>`;
    root.querySelector('#nbw-close').onclick = close;
    root.querySelector('#nbw-refresh').onclick = loadFrames;
    root.querySelector('#nbw-df').onchange = (e) => pick(e.target.value);
    root.querySelector('#nbw-op').onchange = fields;
    root.querySelector('#nbw-form').onsubmit = (e) => { e.preventDefault(); addStep(); };
    root.querySelector('#nbw-insert').onclick = () => { shell().insert(cell); shell().toast('Added below the current cell: run it to clean the full data.'); };
  }

  function columns() { return prof ? prof.columns.map(c => c.name) : []; }
  function colSelect(name, value) {
    return `<select name="${name}">${columns().map(c => `<option ${c === value ? 'selected' : ''}>${esc(c)}</option>`).join('')}</select>`;
  }
  function colChecks(optional) {
    return `<div class="nbw-checks">${optional ? '<small class="muted">None ticked: all columns</small>' : ''}
      ${columns().map(c => `<label><input type="checkbox" name="columns" value="${esc(c)}" ${c === selected ? 'checked' : ''}> ${esc(c)}</label>`).join('')}</div>`;
  }
  const options = (list, name) => `<select name="${name}">${list.map(([v, l]) => `<option value="${v}">${esc(l)}</option>`).join('')}</select>`;
  function fields() {
    const op = root.querySelector('#nbw-op').value, box = root.querySelector('#nbw-fields');
    root.querySelector('#nbw-add').disabled = !op || !prof;
    if (!op) { box.innerHTML = ''; return; }
    box.innerHTML = OPS[op].fields.map(f => {
      if (f === 'columns') return colChecks(false);
      if (f === 'columns?') return colChecks(true);
      if (f === 'column') return `<label>Column ${colSelect('column', selected)}</label>`;
      if (f === 'to') return `<label>New name <input name="to" required></label>`;
      if (f === 'type') return `<label>Type ${options(TYPES, 'type')}</label>`;
      if (f === 'cmp') return `<label>Keep rows where it ${options(CMPS, 'cmp')}</label>`;
      if (f === 'value') return `<label>Value <input name="value"></label>`;
      if (f === 'ascending') return `<label>Order ${options([['true', 'Ascending'], ['false', 'Descending']], 'ascending')}</label>`;
      if (f === 'how') return `<label>How ${options(HOW, 'how')}</label>`;
      if (f === 'decimals') return `<label>Decimals <input name="decimals" type="number" min="0" max="12" value="2"></label>`;
      return '';
    }).join('');
  }
  function addStep() {
    const op = root.querySelector('#nbw-op').value;
    if (!op) return;
    const form = root.querySelector('#nbw-form'), step = {op};
    new FormData(form).forEach((v, k) => {
      if (k === 'columns') (step.columns = step.columns || []).push(v);
      else step[k] = v;
    });
    if (OPS[op].fields.includes('columns') && !(step.columns || []).length) return shell().toast('Tick at least one column.', 'error');
    steps.push(step);
    refresh();
  }

  async function run(code, ms) {
    const r = await shell().exec(code, ms);
    if (!r.ok) throw new Error(r.error || 'The kernel reported an error.');
    const line = (r.text || '').trim().split('\n').pop();
    return JSON.parse(line);
  }
  async function loadFrames() {
    const sel = root.querySelector('#nbw-df');
    try {
      frames = await run('import poldrix_wrangler as _cw; _cw.frames()', 30000);
    } catch (e) { frames = []; showError(e.message); }
    sel.innerHTML = frames.length
      ? `<option value="">Choose…</option>` + frames.map(f => `<option value="${esc(f.name)}" ${f.name === source ? 'selected' : ''}>${esc(f.name)} · ${esc(f.kind)}${f.shape && f.shape[0] != null ? ' · ' + num(f.shape[0]) + ' rows' : ''}</option>`).join('')
      : `<option value="">No DataFrames: run a cell that makes one</option>`;
    if (frames.length === 1 && !source) pick(frames[0].name);
  }
  function pick(name) {
    source = name || null;
    const f = frames.find(x => x.name === name);
    kind = f && f.kind === 'spark' ? 'spark' : 'pandas';
    steps = []; prof = null; selected = null;
    refresh();
  }
  function showError(msg) {
    const e = root.querySelector('#nbw-error');
    e.textContent = msg || ''; e.hidden = !msg;
  }
  async function refresh() {
    if (!source) { root.querySelector('#nbw-grid').innerHTML = '<p class="muted" style="padding:12px">Pick a DataFrame.</p>'; return; }
    if (busy) return;
    busy = true;
    showError('');
    root.classList.add('busy');
    try {
      const r = await fetch(root.dataset.codeUrl, {method: 'POST', headers: {'Content-Type': 'application/json'},
                            body: JSON.stringify({steps, kind, source})});
      const c = await r.json();
      if (!r.ok) { steps.pop(); throw new Error(c.error || 'That step isn\'t valid.'); }
      cell = c.cell;
      root.querySelector('#nbw-cell').textContent = cell;
      root.querySelector('#nbw-kind').textContent = kind === 'spark' ? 'PySpark (runs on the full data in Spark)' : 'pandas';
      root.querySelector('#nbw-insert').disabled = !steps.length;
      renderSteps(c.steps);
      const p = await run(`import poldrix_wrangler as _cw; _cw.profile(${py(source)}, ${py(c.preview)}, ${SAMPLE})`, 180000);
      if (p.error && !p.columns) throw new Error(p.error);
      prof = p;
      if (p.error) showError('The last step failed on the sample: ' + p.error);
      root.querySelector('#nbw-sample').textContent =
        `Preview: first ${num(p.sample[0])} rows${kind === 'spark' ? ' (from Spark)' : ''} → ${num(p.shape[0])} rows, ${num(p.shape[1])} columns`;
      renderGrid();
      fields();
    } catch (e) {
      showError(e.message);
    } finally {
      busy = false;
      root.classList.remove('busy');
    }
  }
  function renderSteps(labels) {
    const ol = root.querySelector('#nbw-steps');
    ol.innerHTML = labels.length ? labels.map((l, i) => `<li><span>${esc(l)}</span><button type="button" class="small secondary" data-rm="${i}" aria-label="Remove this step">✕</button></li>`).join('')
                                 : '<li class="muted">None yet: the data as it is.</li>';
    ol.querySelectorAll('[data-rm]').forEach(b => b.onclick = () => { steps.splice(+b.dataset.rm, 1); refresh(); });
  }
  function stat(c) {
    const bits = [`${c.missing ? num(c.missing) + ' missing' : 'none missing'}`];
    if (c.distinct != null) bits.push(`${num(c.distinct)} distinct`);
    if (c.min != null) bits.push(`${c.min} … ${c.max}`);
    if (c.mean != null) bits.push(`mean ${(+c.mean).toLocaleString(undefined, {maximumFractionDigits: 3})}`);
    if (c.top) bits.push('top: ' + c.top.map(t => `${t[0]} (${t[1]})`).join(', '));
    return bits.join(' · ');
  }
  function renderGrid() {
    const n = prof.shape[0] || 0;
    const head = prof.columns.map((c, i) => {
      const miss = n ? Math.round(100 * c.missing / Math.max(n, 1)) : 0;
      return `<th data-col="${i}" class="${c.name === selected ? 'sel' : ''}" title="${esc(stat(c))}"><div class="nbw-cn">${esc(c.name)}</div>
        <div class="nbw-ct">${esc(c.dtype)}</div><div class="nbw-bar" title="${miss}% missing"><i style="width:${100 - miss}%"></i></div>
        <div class="nbw-cs">${esc(stat(c))}</div></th>`;
    }).join('');
    const body = prof.rows.map(r => `<tr>${r.map(v => v == null ? '<td class="null">—</td>' : `<td>${esc(v)}</td>`).join('')}</tr>`).join('');
    root.querySelector('#nbw-grid').innerHTML = `<table class="nbw-table"><thead><tr>${head}</tr></thead><tbody>${body}</tbody></table>` +
      (Number(prof.shape[0]) > prof.rows.length ? `<p class="muted" style="margin:6px 8px"><small>First ${num(prof.rows.length)} of ${num(prof.shape[0])} sample rows shown. Click a column to use it in the next step.</small></p>` : '');
    root.querySelectorAll('th[data-col]').forEach(th => th.onclick = () => {
      selected = prof.columns[+th.dataset.col].name;
      root.querySelectorAll('th.sel').forEach(x => x.classList.remove('sel'));
      th.classList.add('sel');
      fields();
    });
  }

  function open() {
    if (!shell() || !shell().isReady()) return;
    if (!root.firstChild) skeleton();
    root.hidden = false;
    loadFrames();
  }
  function close() { root.hidden = true; }
  openBtn.addEventListener('click', open);
  document.addEventListener('keydown', (e) => { if (e.key === 'Escape' && !root.hidden) close(); });
})();
