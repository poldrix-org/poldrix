"""A run's executed notebook as a page: which run it is and how it ended on one line on top, the results first, each cell's code
folded to one line (or everything, with_code). No scripts: the page is sandboxed (web/pipelines.py), so folding is plain HTML."""
import ast
import functools
import re
from html import escape

EXIT = "NotebookExit"                                    # (images/notebook/notebookutils/notebook.py: notebook.exit() stops a notebook with it)
_ADDED = {"papermill-error-cell-tag"}                    # (the red lines the runner puts in after any exception, an exit's too)

_TEMPLATE = """{% extends 'lab/index.html.j2' %}
{% block input_group %}{% if resources.poldrix.with_code %}{% if cell.metadata.poldrix_error %}<span id="error"></span>{% endif %}{{ super() }}{% else %}
<details class="px-code"{% if cell.metadata.poldrix_error %} id="error" open{% endif %}><summary>{{ cell.metadata.poldrix_lines }} line{{ 's' if cell.metadata.poldrix_lines != 1 }} of code</summary>{{ super() }}</details>{% endif %}{% endblock input_group %}
{% block body_header %}{{ super() }}{{ resources.poldrix.head }}{% endblock body_header %}
{% block html_head_css %}{{ super() }}<style>""" + """
.px-head { position: sticky; top: 0; z-index: 10; display: flex; align-items: center; flex-wrap: wrap; gap: 6px 12px; padding: 9px 24px; margin: 0 0 18px; background: #fff; border-bottom: 1px solid #dfe3e8;
  font: 14px/1.5 -apple-system, "Segoe UI", Roboto, Helvetica, Arial, sans-serif; color: #56606c; }
.px-head a { color: #0f4c5c; text-decoration: none; } .px-head a:hover { text-decoration: underline; } .px-head b { color: #1b232c; overflow-wrap: anywhere; } .px-right { margin-left: auto; display: flex; align-items: center; gap: 12px; } .px-with { flex: 1 0 100%; font-size: 13px; overflow-wrap: anywhere; min-width: 0; }
.px-head .ok, .px-head .bad { padding: 1px 9px; border-radius: 999px; font-size: 12px; font-weight: 600; } .px-head .ok { background: #e6f4ea; color: #1a6b33; border: 1px solid #b5dcc0; } .px-head .bad { background: #fdeceb; color: #b42318; border: 1px solid #f3c1bc; }
.px-seg { display: inline-flex; border: 1px solid #c3cad2; border-radius: 6px; overflow: hidden; } .px-seg a { padding: 4px 11px; color: #1b232c; } .px-seg a[aria-current] { background: #0f4c5c; color: #fff; }
.px-code { margin: 0 0 4px; scroll-margin-top: 70px; } #error { scroll-margin-top: 70px; } .px-code > summary { cursor: pointer; padding: 4px 0 4px 76px; font: 13px/1.5 -apple-system, "Segoe UI", Roboto, Helvetica, Arial, sans-serif; color: #56606c; }
.px-code > summary:focus-visible, .px-head a:focus-visible { outline: 2px solid #0f4c5c; }
body.jp-Notebook { padding-top: 0; }
.jp-InputPrompt.jp-InputArea-prompt, .jp-OutputPrompt.jp-OutputArea-prompt { color: #5b6470 !important; opacity: 1 !important; }
.highlight :is(.c, .c1, .ch, .cm, .cpf, .cs) { color: #2f6666; }
@media (max-width: 640px) { .px-head { padding: 9px 12px; } .px-right { margin-left: 0; } .px-head a { display: inline-flex; align-items: center; min-height: 40px; } .px-code > summary { padding: calc((40px - 1lh) / 2) 0; } }
@media print { .px-head { position: static; } }
</style>{{ resources.poldrix.dark }}{% endblock html_head_css %}
"""

# (after nbconvert's own dark colours, which are the same variables as its light ones)
_DARK = """
html, body.jp-Notebook { background: #11161c; color-scheme: dark; }
.px-head { background: #1a2028; border-color: #323b46; color: #a9b4c0; } .px-head a, .px-code > summary { color: #5cc9bb; } .px-head b, .px-seg a { color: #e6ebf0; }
.px-seg { border-color: #46515e; } .px-seg a[aria-current] { background: #17695f; color: #fff; }
.px-head .ok { background: #16321f; color: #8fd6a4; border-color: #2c5a3a; } .px-head .bad { background: #401c1c; color: #f3aaa4; border-color: #6e3030; }
.jp-InputPrompt.jp-InputArea-prompt, .jp-OutputPrompt.jp-OutputArea-prompt { color: #a9b4c0 !important; } .highlight :is(.c, .c1, .ch, .cm, .cpf, .cs) { color: #8fb8b8; }
.jp-RenderedImage img, .jp-RenderedSVG svg { background: #fff; }
"""


@functools.cache
def _lab_dark() -> str:
    from pathlib import Path

    from nbconvert import HTMLExporter
    return next((p.read_text() for d in HTMLExporter().template_paths if (p := Path(d) / "static" / "theme-dark.css").is_file()), "")


def _dark(theme: str) -> str:
    """The dark colours: always, never, or when the device is dark (the page has no scripts to find out)."""
    if theme == "light":
        return ""
    css = _lab_dark() + _DARK
    return f"<style>{css if theme == 'dark' else '@media screen and (prefers-color-scheme: dark) {' + css + '}'}</style>"


def ending(nb) -> dict:
    """How an executed notebook ended: {"failed", "error": the cell it stopped at or None, "exit": the value notebook.exit() gave, or None}."""
    last = None
    for c in nb.cells:
        if c.cell_type != "code":
            continue
        status = ((c.metadata or {}).get("papermill") or {}).get("status")
        if status in ("failed", "running"):
            last = (c, next((o for o in reversed(c.get("outputs") or []) if o.get("output_type") == "error"), None))
    if last is None:
        return {"failed": False, "error": None, "exit": None}
    cell, error = last
    if error is not None and str(error.get("ename") or "").rsplit(".", 1)[-1] == EXIT:
        return {"failed": False, "error": cell, "exit": str(error.get("evalue") or "")}
    value = _exited(cell) if error is None else None
    return {"failed": value is None, "error": cell, "exit": value}


def _exited(cell) -> str | None:
    """The value of a cell that ended the notebook by itself: images/notebook/poldrix.py leaves the exit's error text out, so what
    tells is the last line it printed (notebookutils/notebook.py: "Notebook exited: 'value'"). None: it didn't."""
    said = "".join("".join(o.get("text") or "") for o in cell.get("outputs") or [] if o.get("output_type") == "stream" and o.get("name") == "stdout")
    m = re.fullmatch(r"Notebook exited: (.+)", (said.strip().splitlines() or [""])[-1])
    if not m:
        return None
    try:
        return str(ast.literal_eval(m[1]))
    except (ValueError, SyntaxError):
        return m[1]


_SECRET = re.compile(r"pass(word|wd)?|secret|token|api_?key|credential", re.I)


def parameters(nb) -> dict[str, str]:
    """The values a run's notebook started with, as written: its parameters cell's, with the ones the run gave (papermill's record and its
    own cell) in their place. {} without a parameters cell and given ones; a value that isn't a plain one is left out."""
    out: dict[str, str] = {}
    for tag in ("parameters", "injected-parameters"):
        for c in nb.cells:
            if c.cell_type != "code" or tag not in ((c.metadata or {}).get("tags") or []):
                continue
            try:
                body = ast.parse(c.source).body
            except SyntaxError:                          # (SQL, or a line that starts with %)
                continue
            for s in body:
                names = [t.id for t in s.targets if isinstance(t, ast.Name)] if isinstance(s, ast.Assign) else [s.target.id] if isinstance(s, ast.AnnAssign) and isinstance(s.target, ast.Name) else []
                for n in names:
                    out.pop(n, None)
                    try:
                        out[n] = str(ast.literal_eval(s.value))
                    except (ValueError, TypeError, SyntaxError):
                        pass
    given = ((nb.metadata or {}).get("papermill") or {}).get("parameters")
    for n, v in (given.items() if isinstance(given, dict) else ()):
        out[str(n)] = str(v)
    return {n: "•••" if v and _SECRET.search(n) else v for n, v in out.items()}


def _started_with(nb, most: int = 12) -> str:
    """parameters() as a line of the head: "With mode = recent, max_files = 3"; "" without any."""
    got = parameters(nb)
    said = [f"{n} = {(v[:60] + '…' if len(v) > 60 else v) or 'empty'}" for n, v in list(got.items())[:most]]
    more = f" and {len(got) - most} more" if len(got) > most else ""
    return f'<span class="px-with">With {escape(re.sub(r"[ \t\r\n]+", " ", ", ".join(said)))}{more}</span>' if said else ""


MOST_CODE = 200_000                   # characters of cells a page shows (colouring them takes some 80 µs each)


def _shorten(nb) -> None:
    left = MOST_CODE
    for c in nb.cells:
        if len(c.source) > left:
            c.source = c.source[:left] + ("\n# … the rest of this notebook's code isn't shown here: open the notebook" if c.cell_type == "code" else "\n\n…")
        left = max(0, left - len(c.source))


def plain(raw: bytes) -> str:
    """A saved notebook as a page to read."""
    import nbformat
    from nbconvert import HTMLExporter
    nb = nbformat.reads(raw.decode(), as_version=4)
    _shorten(nb)
    return HTMLExporter(template_name="lab").from_notebook_node(nb)[0]


def render(raw: bytes, *, name: str, run_id: str, started: str, back: str, here: str, notebook: str = "", with_code: bool = False, theme: str = "") -> str:
    """The page. back: the run's page; here: this page's own address; notebook: where the notebook itself opens ("" when it's gone);
    theme: the person's setting: light, dark, or "" as their device has it."""
    import nbformat
    from nbconvert import HTMLExporter
    nb = nbformat.reads(raw.decode(), as_version=4)
    end = ending(nb)
    if end["exit"] is not None:                          # (an exit isn't a failure: without its traceback and the red lines)
        end["error"]["outputs"] = [o for o in end["error"]["outputs"] if o.get("output_type") != "error"]
        nb.cells = [c for c in nb.cells if not _ADDED & set((c.metadata or {}).get("tags") or [])]
    for c in nb.cells:
        for k in [k for k in c.metadata if k.startswith("poldrix_")]:
            del c.metadata[k]
        if c.cell_type == "code":
            c.metadata["poldrix_lines"] = len(c.source.splitlines())
            c.metadata["poldrix_error"] = end["failed"] and c is end["error"]
    value = re.sub(r"\s+", " ", end["exit"] or "").strip()
    e, seg = escape, lambda label, url, on: f'<a href="{escape(url)}"{" aria-current=true" if on else ""}>{label}</a>'         # noqa: E731
    head = (f'<div class="px-head" role="navigation" aria-label="This run"><a href="{e(back)}">← Back to the run</a><b>{e(name)}</b>'
            f'<span class="{"bad" if end["failed"] else "ok"}">{"failed" if end["failed"] else "succeeded"}</span>'
            f'<span>run {e(run_id[:8])}{", " + e(started) if started else ""}{", ended with the value " + e(value[:80] + ("…" if len(value) > 80 else "")) if value else ""}</span>'
            + ('<a href="#error">Go to the error</a>' if end["failed"] else "") + '<span class="px-right">'
            + (f'<a href="{e(notebook)}">Open the notebook</a>' if notebook else "")
            + f'<span class="px-seg">{seg("Results", here, not with_code)}{seg("With code", here + "?code=1", with_code)}</span></span>{_started_with(nb)}</div>')
    _shorten(nb)
    nb.metadata["title"] = f"{name}, run {run_id[:8]}"
    body, _ = HTMLExporter(raw_template=_TEMPLATE).from_notebook_node(nb, resources={"poldrix": {"head": head, "with_code": with_code, "dark": _dark(theme)}})
    return body
