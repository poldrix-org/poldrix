"""The notebook's library: what an MLflow run records of tables read through lh.sql (looked up in another thread), and the
copies of a named environment that other notebooks still use."""
import importlib
import subprocess
import sys
import threading
import types

import pytest
from support import repo_path

ROOT = repo_path("images/notebook")


@pytest.fixture
def px(monkeypatch):
    monkeypatch.syspath_prepend(str(ROOT))
    for m in ("poldrix", "poldrix_runrecord"):
        monkeypatch.delitem(sys.modules, m, raising=False)
    return importlib.import_module("poldrix")


def test_a_table_read_through_sql_is_in_the_runs_record(px, monkeypatch):
    rr = importlib.import_module("poldrix_runrecord")
    here, tagged, go = threading.local(), [], threading.Event()
    run = types.SimpleNamespace(info=types.SimpleNamespace(run_id="r1"))
    monkeypatch.setitem(sys.modules, "mlflow", types.SimpleNamespace(active_run=lambda: getattr(here, "run", None)))   # (per thread, as MLflow's)
    monkeypatch.setattr(rr, "_set", lambda client, rid, values: tagged.append((rid, values["poldrix.tables"])))
    monkeypatch.setattr(rr, "_snapshot", lambda name, at: "77")
    monkeypatch.setattr(px, "token", lambda: "t")

    def get(*a, **k):
        go.wait(10)
        return types.SimpleNamespace(json=lambda: {"inputs": [{"catalogName": "sales", "schema": "gold", "table": "orders"}]})
    monkeypatch.setattr(px.requests, "get", get)
    rr._last.update(client=None, id="r1")
    here.run = run
    px._sql_read("q1")
    here.run = None                                           # (a short run: it has ended when the look-up comes back)
    go.set()
    for t in list(px._pending):
        t.join(10)
    assert [r for r, _ in tagged] == ["r1"] and "sales.gold.orders" in tagged[0][1] and '"77"' in tagged[0][1]
    px._sql_read("q2")                                        # outside a run: nothing is tagged
    for t in list(px._pending):
        t.join(10)
    assert len(tagged) == 1 and not rr._said


def test_a_look_up_in_the_background_hides_no_reads(px):
    seen = []
    px._quiet[0] += 1
    t = threading.Thread(target=lambda: seen.append(px._quiet[0]))
    t.start()
    t.join()
    px._quiet[0] -= 1
    assert seen == [0] and px._quiet[0] == 0


def test_a_copy_another_notebook_uses_stays(px, tmp_path):
    for v in ("v1", "v2", "v3"):
        (tmp_path / v).mkdir()
    (tmp_path / ".new-x").mkdir()
    other = subprocess.Popen([sys.executable, "-c", "import sys, pathlib; sys.path.insert(0, sys.argv[1]); import poldrix; "
                              "poldrix._env_hold(pathlib.Path(sys.argv[2])); print('held', flush=True); sys.stdin.read()", str(ROOT), str(tmp_path / "v1")],
                             stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True)
    names = lambda: sorted(p.name for p in tmp_path.iterdir() if p.is_dir())            # noqa: E731
    try:
        assert other.stdout.readline() == "held\n"
        px._env_hold(tmp_path / "v3")
        px._env_clear(tmp_path, tmp_path / "v3")
        assert names() == [".new-x", "v1", "v3"]
    finally:
        other.communicate("")
    px._env_clear(tmp_path, tmp_path / "v3")                  # (that notebook has ended)
    assert names() == [".new-x", "v3"]
    page = (ROOT / "poldrix.py").read_text()
    body = page[page.index("def _named_environment("):page.index("_mlflow_refresher = None")]
    assert body.count("_env_hold(site)") == 2 and "_env_clear(root, site)" in body and body.index("_env_hold(site)") < body.index("site.is_dir()")
