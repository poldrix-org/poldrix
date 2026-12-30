"""Guided tours: every tour loads, and every step renders (body, link, snippet) for a fresh run."""
import asyncio
import json

import pytest

from app import tours


def _run(t, state=None):
    v = {k: f"{b}_abc123" for k, b in t.lakehouses.items()}
    v["suffix"] = "abc123"
    if t.extra_vars:
        v.update(t.extra_vars("abc123"))
    return {"id": 1, "sub": "s", "slug": t.slug, "pid": "0000-pid", "ws_name": f"{t.title} (tour)", "vars": v,
            "state": state or {}, "step": 0, "done": [], "status": "active", "panel": "open"}


def test_tours_unique_slugs_and_step_ids():
    ts = tours.all_tours()
    assert [t.slug for t in ts] == ["lakehouse", "medallion", "warehouse", "realtime", "datascience", "fraud", "semanticmodel", "apps"]
    for t in ts:
        ids = [s.id for s in t.steps]
        assert len(ids) == len(set(ids)), t.slug
        assert t.steps[0].id == "workspace" and len(t.steps) >= 7


@pytest.mark.parametrize("state", [{}, {"pipeline": 7, "report_id": 3, "refresh_pipeline": 9, "notebook": "x y.ipynb"}])
def test_every_step_renders(state):
    for t in tours.all_tours():
        ctx = tours.Ctx(user=None, run=_run(t, state))
        for s in t.steps:
            body = ctx.fmt(s.body)
            assert "{" not in body.replace("{{", ""), (t.slug, s.id, body)
            w = tours.where(ctx, s)
            assert not w or (w.startswith("/w/0000-pid") and "{" not in w), (t.slug, s.id, w)
            sn = tours.snippet(ctx, s)
            assert isinstance(sn, str)
            for label, text in tours.snippets(ctx, s):
                assert label and isinstance(text, str) and text, (t.slug, s.id)
            if s.do is not None or s.check is not None:
                assert asyncio.iscoroutinefunction(s.check or s.do)


def test_medallion_notebook_uses_the_runs_lakehouse():
    from app.tours import medallion
    cells = medallion.notebook_cells("saleslakehouse_abc123")
    text = json.dumps(cells)
    assert "SalesLakehouse" not in text and "saleslakehouse_abc123.silver.sales_consolidated" in text
    assert all(src.startswith("%%sql\n") for kind, src in cells if kind == "code")


def test_fraud_notebook_keeps_fabric_code():
    from app.tours import fraud_content as fc
    text = "\n".join(s for _, s in fc.cells("lh_x", "WS"))
    for line in ('mlflow.register_model(smote_model_uri, registered_model_name)', 'modelVersion=smote_version.version,',
                 'from synapse.ml.train import ComputeModelStatistics', 'sm = SMOTE(random_state=42)'):
        assert line in text
    assert 'os.path.exists("/lakehouse/default")' not in text and 'poldrix.lakehouse("lh_x")' in text


def test_medallion_check_finds_a_notebook_made_by_hand(monkeypatch):
    from app import nbstore
    from app.tours import medallion
    nb = json.dumps({"cells": [{"cell_type": "code", "source": "%%sql\nCREATE MATERIALIZED LAKE VIEW x AS SELECT 1"}]})

    async def files(pid):
        return [{"name": "Mine.ipynb"}, {"name": "other.ipynb"}]

    async def read(pid, name):
        return (nb.encode() if name == "Mine.ipynb" else b"{}"), "2026-11-22T00:00:00+00:00"
    monkeypatch.setattr(nbstore, "list_files", files)
    monkeypatch.setattr(nbstore, "read", read)
    ctx = tours.Ctx(user=None, run=_run(medallion.TOUR))
    monkeypatch.setattr(ctx, "save", lambda: None)
    ok, text = asyncio.run(medallion.notebook_check(ctx))
    assert ok and ctx.state["notebook"] == "Mine.ipynb", text


def test_tour_html_is_sanitized():
    h = str(tours.safe_html('Pipeline “<img src=x onerror=alert(1)>” ok: <b>bold</b> <code>x</code> '
                            '<a href="/w/p/pipelines/1/runs/r?a=1&b=2">the run</a> '
                            '<a href="javascript:alert(1)">bad</a> <script>x</script>'))
    assert "<img" not in h and "<script" not in h and 'href="javascript' not in h
    assert "<b>bold</b>" in h and "<code>x</code>" in h
    assert '<a href="/w/p/pipelines/1/runs/r?a=1&amp;b=2">the run</a>' in h


def test_warehouse_pipeline_parts_copy_separately():
    """Each part of the pipeline step goes into a different field: one Copy button each (pasting a
    combined block into the SQL step made it start with a URL)."""
    from app.tours import warehouse
    t = next(t for t in tours.all_tours() if any(s.id == "pipeline" and "COPY INTO" in s.title for s in t.steps))
    step = next(s for s in t.steps if s.id == "pipeline")
    parts = tours.snippets(tours.Ctx(user=None, run=_run(t, {})), step)
    assert [p[1].startswith("https://") for p in parts] == [False, True, True, False]
    assert parts[0][1] == warehouse.PIPELINE and parts[3][1].startswith("CREATE OR REPLACE TABLE dbo.aggregate_sale_by_city")


def test_every_notebook_a_step_asks_for_is_shown():
    """A step that has the person make several notebooks gives the code of each."""
    from app.tours import datascience as ds, lakehouse as lhs
    for tour, names in ((lhs, ["Notebook 01", "Notebook 02"]), (ds, None)):
        ctx = type("C", (), {"vars": {"lh": "mylh"}, "ws": "W", "pid": "p", "state": {}, "fmt": lambda self, x: x})()
        parts = tours.snippets(ctx, next(s for s in tour.TOUR.steps if s.id == "notebooks"))
        got = [(a, code) for a, code in parts if len(code) > 100]
        want = names or [f"Notebook {i + 1}" for i in range(4)]
        assert len(got) == len(want) > 1 and all(a.startswith(w) for (a, _), w in zip(got, want))
        if tour is ds:                                  # each notebook's exact name has a Copy button of its own
            assert [text for a, text in parts if a.endswith(": name")] == [n.removesuffix(".ipynb") for n in ds._nbs(ctx)]


def test_semantic_model_parts():
    """Every step's definition is a valid model, and each adds to the one before."""
    from app import semantic
    from app.tours import semanticmodel as t
    before = None
    for part in ("tables", "measures", "time", "ship", "views"):
        d = semantic.clean(t.definition("lh", part))
        assert len(d["tables"]) == 4 and len(d["relationships"]) == 4 and sum(bool(r.get("inactive")) for r in d["relationships"]) == 1
        if before:
            assert {m["name"] for m in before["measures"]} <= {m["name"] for m in d["measures"]}
        before = d
    for code in (t.CODE_DIMS, t.CODE_FACT):
        compile(code, "cell", "exec")


def test_semantic_model_do_makes_ship_date_inactive(monkeypatch):
    from app import mcp_server, semantic
    from app.tours import semanticmodel as t
    d = t.definition("lh", "tables")
    d["relationships"] = [{k: v for k, v in r.items() if k != "inactive"} for r in d["relationships"]]
    monkeypatch.setattr(semantic, "list_for", lambda pid: [{"id": 1, "name": t.MODEL, "definition": d, "published": []}])
    saved = {}

    async def save(pid, name, definition, id=0):
        saved.update(definition)
        return {"id": 1}
    monkeypatch.setattr(mcp_server, "save_semantic_model", save)
    ctx = type("C", (), {"vars": {"lh": "lh"}, "pid": "p", "state": {}, "save": lambda self: None})()
    asyncio.run(t.build(ctx, "tables"))
    assert [bool(r.get("inactive")) for r in saved["relationships"]] == [False, False, False, True]


def test_the_tours_page_credits_microsoft_as_the_guides_do():
    """Studio's tours show text adapted from Microsoft Learn: the tours page carries the same credit as the generated
    guides (credit_markdown): who holds what, under which licence."""
    from app.web.common import tpl
    for t in tours.all_tours():
        md, text = tours.credit_markdown(t), tours.credit_text(t)
        for word in ("CC BY 4.0", "MIT License", "© Microsoft", "Copyright (c) 2023 Microsoft", "fabric-samples", "mslearn-fabric",
                     "Changed for Poldrix"):
            assert (word.lower() in md.lower()) == (word.lower() in text.lower()), (t.slug, word)
        assert tpl.env.filters["tourcredit"](t) == text
    from pathlib import Path
    page = (Path(tours.__file__).parent.parent / "templates" / "tours.html").read_text()
    assert "map('tourcredit')" in page and "not affiliated with Microsoft" in page


def test_in_order_follows_what_runs_after_what():
    from app.tours import in_order
    nb = lambda n, **k: {"kind": "notebook", "name": n, "notebook": n, **k}
    picks = [lambda s, n=n: s.get("notebook") == n for n in ("1", "2", "3")]
    assert in_order([nb("1"), nb("2"), nb("3")], picks)
    assert in_order([nb("1"), nb("x"), nb("2"), nb("3")], picks)                  # more steps are fine
    assert not in_order([nb("2"), nb("1"), nb("3")], picks)
    assert not in_order([nb("1"), nb("3")], picks)
    side_by_side = [nb("1"), nb("2", after="[]"), nb("3")]                        # 2 starts by itself, not after 1
    assert not in_order(side_by_side, picks)


def test_time_travel_reads_the_row_before_its_own_change():
    """By time when the statements run together, by version when an agent runs them one by one."""
    from app.tours import warehouse
    t = warehouse.TOUR
    ctx = tours.Ctx(user=None, run=_run(t, {}))
    step = next(s for s in t.steps if s.id == "timetravel")
    assert "INTERVAL '10' SECOND" in tours.snippets(ctx, step)[0][1]
    calls = str(tours.mcp_calls(ctx, t, step))
    assert calls.index("$snapshots") < calls.index("SET salesterritory = 'Tour'") < calls.index("FOR VERSION AS OF")


def test_notebooks_install_their_libraries_before_mlflow():
    from app.tours import churn_content, fraud_content
    first = next(src for kind, src in fraud_content.cells("lh", "My space") if kind == "code")
    assert first.index("import imblearn") < first.index("poldrix.mlflow(") and "'My space'" in first
    train = "\n".join(c[1] for c in churn_content.NOTEBOOKS["3 - Train churn models.ipynb"])
    assert train.index("import imblearn") < train.index("poldrix.mlflow(")


def test_a_failed_run_says_why_in_the_panel(monkeypatch):
    from app import runs, tours
    said = {"error": "failed: step1\nstep1: ConnectionError: <script>host: Network is unreachable (cell 2, line 4: r = get())"}
    monkeypatch.setattr(runs, "get", lambda rid: said)
    out = tours.safe_html(tours.why_failed("r"))
    assert "step1: ConnectionError: &lt;script&gt;host: Network is unreachable (cell 2, line 4" in out and "do this step again" in out
    said["error"] = "failed: load\nload: Table 'a.b' does not exist"
    assert "does not exist" in tours.why_failed("r") and "again" not in tours.why_failed("r")
    said["error"] = None
    assert tours.why_failed("r") == ""


def test_the_lakehouse_pipeline_has_to_work_not_just_exist():
    from app.tours import lakehouse as L
    copy = {"kind": "copy", "target": "Files/wwi-raw-data/full"}
    one, two = {"kind": "notebook", "notebook": L.NB1}, {"kind": "notebook", "notebook": L.NB2}
    assert L.pipeline_wrong([copy, one, two]) == ""
    assert "goes to Files/Files/wwi-raw-data/full" in L.pipeline_wrong([{**copy, "target": "Files/Files/wwi-raw-data/full"}, one, two])
    assert "in this order" in L.pipeline_wrong([copy, two, one]) and "needs a Copy step" in L.pipeline_wrong([copy, one])


def test_code_to_paste_runs_as_one_cell():
    """Python snippets are pasted into one cell: a cell magic halfway would break them (after minutes of copying)."""
    import ast
    import types
    from app import tours
    seen = 0
    for t in tours.all_tours():
        ctx = types.SimpleNamespace(vars={**{k: f"{v}_x" for k, v in t.lakehouses.items()}, "topic": "t", "s": "x"}, state={}, ws="w", pid="p")
        for s in t.steps:
            try:
                sn = s.snippet(ctx) if callable(s.snippet) else s.snippet
            except (KeyError, AttributeError):
                continue
            for label, code in (sn if isinstance(sn, list) else []):
                if "import " in code and "code" in label.lower() or "import poldrix" in code:
                    ast.parse("\n".join("" if ln.lstrip().startswith(("%", "!")) and not ln.startswith("%%") else ln for ln in code.splitlines()))
                    seen += 1
    assert seen >= 4, seen
