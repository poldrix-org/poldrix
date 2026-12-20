/* The AI pane in the notebook shell (notebook.html): a chat beside the notebook. Each question
 * sends the notebook as it is now (cells, outputs, the selected cell, read through the bridge) to
 * Studio (/ai, nbai.py), which streams the model's answer; it may look up tables and Files as you
 * on the way (shown as "looked up …"). Code in an answer gets buttons: insert it below the
 * current cell, or replace the cell it's about. Nothing runs or changes without a click. */
(function () {
  const root = document.getElementById('nb-ai');
  const openBtn = document.getElementById('nb-ai-open');
  if (!root || !openBtn) return;
  const shell = () => window.__nbShell;
  let history = [], busy = false, active = null, abort = null;

  const esc = (s) => String(s == null ? '' : s).replace(/[&<>"']/g, c => ({'&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;'}[c]));
  function inline(t) {
    return esc(t).replace(/`([^`\n]+)`/g, '<code>$1</code>').replace(/\*\*([^*\n]+)\*\*/g, '<b>$1</b>');
  }
  // a small Markdown subset: fenced code (with buttons), paragraphs, lists, inline code, bold
  function render(md, done) {
    const out = [], parts = md.split(/```/);
    parts.forEach((p, i) => {
      if (i % 2 === 1) {
        const nl = p.indexOf('\n'), lang = nl >= 0 ? p.slice(0, nl).trim() : '', code = (nl >= 0 ? p.slice(nl + 1) : p).replace(/\n$/, '');
        const closed = i < parts.length - 1 || done;
        out.push(`<div class="nba-code"><pre><code>${esc(code)}</code></pre>${closed && code.trim() ? `<div class="nba-code-act">
          <button type="button" class="small" data-ai="insert">Insert below</button>
          ${active != null ? `<button type="button" class="small secondary" data-ai="replace" title="Replace cell ${active} (the one selected when you asked) with this code">Replace cell ${active}</button>` : ''}
          <button type="button" class="small secondary" data-ai="copy">Copy</button></div>` : ''}</div>`);
        out[out.length - 1] = out[out.length - 1].replace('<div class="nba-code">', `<div class="nba-code" data-lang="${esc(lang)}">`);
        return;
      }
      p.split(/\n{2,}/).forEach(block => {
        const b = block.trim();
        if (!b) return;
        const lines = b.split('\n');
        if (lines.every(l => /^\s*([-*]|\d+\.)\s+/.test(l))) {
          out.push('<ul>' + lines.map(l => `<li>${inline(l.replace(/^\s*([-*]|\d+\.)\s+/, ''))}</li>`).join('') + '</ul>');
        } else if (/^#{1,4}\s/.test(b)) {
          out.push(`<p><b>${inline(b.replace(/^#+\s*/, ''))}</b></p>`);
        } else {
          out.push(`<p>${lines.map(inline).join('<br>')}</p>`);
        }
      });
    });
    return out.join('');
  }

  function skeleton() {
    root.innerHTML = `
      <header class="nba-head"><b>✦ AI</b> <small class="muted" title="Your questions, this notebook's cells and outputs, and what the assistant looks up go to this model">${esc(root.dataset.model)}</small>
        <span style="flex:1"></span>
        <button type="button" class="small secondary" id="nba-new" title="Start a new conversation">New</button>
        <button type="button" class="small secondary" id="nba-close" aria-label="Close the AI pane">✕</button></header>
      <div class="nba-log" id="nba-log">
        <div class="nba-hello muted"><p>Ask about this notebook. The assistant sees its cells and outputs and can look up your tables and Files (as you, read-only). It changes nothing: you apply code with the buttons.</p>
          <div class="nba-quick">
            <button type="button" class="small secondary" data-q="Explain what the selected cell does, briefly.">Explain the selected cell</button>
            <button type="button" class="small secondary" data-q="The selected cell fails or misbehaves. Find the cause and give the corrected cell.">Fix the selected cell</button>
            <button type="button" class="small secondary" data-q="Summarize what this notebook does and suggest the next step.">Summarize the notebook</button>
            <button type="button" class="small secondary" data-q="Which tables are in the default lakehouse, and what could I analyse with them? Give a first cell.">What's in my lakehouse?</button>
          </div></div>
      </div>
      <form class="nba-ask" id="nba-ask">
        <textarea id="nba-q" rows="3" placeholder="Ask, or describe the code you want (Enter sends, Shift+Enter: new line)"></textarea>
        <button type="submit" class="small" id="nba-send">Send</button>
      </form>`;
    root.querySelector('#nba-close').onclick = () => { root.hidden = true; document.getElementById('nb-body').classList.remove('ai-open'); };
    root.querySelector('#nba-new').onclick = () => { if (abort) abort.abort(); history = []; skeleton(); };
    root.querySelector('#nba-ask').onsubmit = (e) => { e.preventDefault(); ask(root.querySelector('#nba-q').value); };
    root.querySelector('#nba-q').addEventListener('keydown', (e) => {
      if (e.key === 'Enter' && !e.shiftKey) { e.preventDefault(); ask(e.target.value); }
    });
    root.querySelectorAll('[data-q]').forEach(b => b.onclick = () => ask(b.dataset.q));
  }

  function bubble(role, html) {
    const log = root.querySelector('#nba-log');
    root.querySelector('.nba-hello')?.remove();
    const d = document.createElement('div');
    d.className = 'nba-msg nba-' + role;
    d.innerHTML = html;
    log.appendChild(d);
    log.scrollTop = log.scrollHeight;
    return d;
  }

  async function ask(q) {
    q = (q || '').trim();
    if (!q || busy) return;
    busy = true;
    root.querySelector('#nba-q').value = '';
    root.querySelector('#nba-send').disabled = true;
    bubble('user', `<p>${inline(q)}</p>`);
    const ans = bubble('assistant', '<p class="muted">Reading the notebook…</p>');
    let text = '', tools = [];
    const paint = (done) => {
      ans.innerHTML = (tools.length ? `<div class="nba-tools">${tools.map(t => `<span>looked up ${esc(t)}</span>`).join('')}</div>` : '') +
        (text ? render(text, done) : (done ? '' : '<p class="muted">Thinking…</p>'));
      const log = root.querySelector('#nba-log');
      log.scrollTop = log.scrollHeight;
    };
    try {
      const nb = await shell().notebook();
      active = typeof nb.active === 'number' ? nb.active : null;
      history.push({role: 'user', content: q});
      abort = new AbortController();
      const lh = shell().lakehouses();
      const r = await fetch(root.dataset.url, {method: 'POST', signal: abort.signal, headers: {'Content-Type': 'application/json'},
        body: JSON.stringify({messages: history, notebook: {cells: nb.cells, active: nb.active, kernel_name: nb.kernel_name},
                              lakehouse: lh.lakehouse, attached: lh.attached})});
      if (!r.ok || !r.body) throw new Error((await r.text()).slice(0, 300) || ('HTTP ' + r.status));
      const reader = r.body.getReader(), dec = new TextDecoder();
      let buf = '';
      paint(false);
      for (;;) {
        const {value, done} = await reader.read();
        if (done) break;
        buf += dec.decode(value, {stream: true});
        let i;
        while ((i = buf.indexOf('\n')) >= 0) {
          const line = buf.slice(0, i); buf = buf.slice(i + 1);
          if (!line.trim()) continue;
          const ev = JSON.parse(line);
          if (ev.t === 'text') { text += ev.v; paint(false); }
          else if (ev.t === 'tool') {
            const a = ev.args || {};
            tools.push(ev.name === 'run_sql' ? 'a query' : [a.lakehouse, a.schema && a.table ? a.schema + '.' + a.table : a.table, a.path, a.query].filter(Boolean).join(' ') || ev.name);
            paint(false);
          } else if (ev.t === 'error') { text += (text ? '\n\n' : '') + '⚠ ' + ev.v; }
        }
      }
      paint(true);
      history.push({role: 'assistant', content: text});
    } catch (e) {
      if (e.name !== 'AbortError') { text += (text ? '\n\n' : '') + '⚠ ' + e.message; paint(true); }
    } finally {
      busy = false; abort = null;
      const s = root.querySelector('#nba-send');
      if (s) s.disabled = false;
    }
  }

  root.addEventListener('click', (e) => {
    const b = e.target.closest('[data-ai]');
    if (!b) return;
    const code = b.closest('.nba-code').querySelector('code').textContent;
    if (b.dataset.ai === 'insert') { shell().insert(code); shell().toast('Added below the current cell.'); }
    else if (b.dataset.ai === 'replace' && active != null) { shell().setCell(active, code); shell().toast(`Cell ${active} replaced (Ctrl+Z in the cell undoes it).`); }
    else if (b.dataset.ai === 'copy') navigator.clipboard?.writeText(code).then(() => shell().toast('Copied.'));
  });

  openBtn.addEventListener('click', () => {
    if (!shell() || !shell().isReady()) return;
    if (!root.firstChild) skeleton();
    root.hidden = !root.hidden;
    document.getElementById('nb-body').classList.toggle('ai-open', !root.hidden);
    if (!root.hidden) root.querySelector('#nba-q')?.focus();
  });
})();
