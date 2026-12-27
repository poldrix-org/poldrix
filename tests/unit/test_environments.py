"""Named Python environments (app/environments.py, images/notebook/poldrix_envs.py) and what an ML run records by itself
(images/notebook/poldrix_runrecord.py)."""
import asyncio
import importlib.util
import json
import sys
import time
import types

import pytest

from app import aievals, db, environments as ev, gitsync, nbstore, nbversions, objstore, pipelines as pl, recycle
from app.auth import User
from app.services import ApiError
from support import repo_path

run = asyncio.run
U = User(sid="", sub="u", username="ann", name="", token="t")
P = "ws-1"


def _load(name):
    spec = importlib.util.spec_from_file_location(name, repo_path("images/notebook") / f"{name}.py")
    m = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(m)
    return m


envs = _load("poldrix_envs")


@pytest.fixture
def st(monkeypatch):
    db.init()
    pl.init()
    nbversions.init()
    gitsync.init()
    aievals.init()
    s = {"files": {}, "objects": {}, "steps": []}

    async def read(pid, name):
        if name not in s["files"]:
            raise FileNotFoundError(name)
        return s["files"][name], ""

    async def write(pid, name, data, by="", if_match=None):
        s["files"][name] = data

    async def list_files(pid):
        return [{"name": n} for n in sorted(s["files"])]

    async def file(pid, name, user):
        del s["files"][name]

    async def exists(k, bucket=None):
        return k in s["objects"]

    async def put_stream(k, chunks, bucket=None):
        s["objects"][k] = b"".join([c async for c in chunks])

    async def keys_under(prefix, bucket=None):
        return [k for k in s["objects"] if k.startswith(prefix)]

    async def delete(k, bucket=None):
        s["objects"].pop(k)

    async def delete_prefix(prefix, bucket=None):
        for k in await keys_under(prefix):
            await delete(k)

    async def stream(k, bucket=None):
        return s["objects"][k], None
    for m, fs in ((nbstore, (read, write, list_files)), (recycle, (file,)), (objstore, (exists, put_stream, keys_under, delete, delete_prefix, stream))):
        for f in fs:
            monkeypatch.setattr(m, f.__name__, f)
    monkeypatch.setattr(pl, "list_for", lambda pid: [{"name": "pl_churn", "steps": s["steps"]}])
    return s


# ── locked ──
def test_both_sides_agree_on_a_lock():
    req = ev.clean("  --extra-index-url https://example.com/simple\nlightgbm\n# why\n")
    lock = envs.lock_text(req, "numpy==2.1\nlightgbm==4.5\n# comment\n")
    assert ev.locked(req, lock) == ["lightgbm==4.5", "numpy==2.1"] and "--extra-index-url https://example.com/simple" in lock
    assert envs.usable(req, lock) and not envs.usable(req + "x\n", lock) and not envs.usable(req, "") and ev.locked(req + "x\n", lock) == []
    assert not envs.usable(req, lock.replace(f"python {envs.PYTHON}", "python 3.1"))      # (another Python: resolved again)
    assert ev.KEY.match(envs.key(lock)) and envs.key(lock) != envs.key(lock + "x")
    assert ev.files("a") == envs.files("a")
    assert "--no-deps" in envs.pip_install("py", "t", "f", True) and "--no-deps" not in envs.pip_install("py", "t", "f", False)


def test_the_lock_stays_until_the_requirements_change(st):
    e = run(ev.save(P, "churn", "lightgbm"))
    assert e == {"name": "churn", "requirements": "lightgbm", "packages": [], "locked": False}
    lock = envs.lock_text(st["files"]["env-churn.txt"].decode(), "lightgbm==4.5").encode()
    st["files"]["env-churn.lock"] = lock
    assert run(ev.save(P, "churn", "lightgbm"))["locked"] and st["files"]["env-churn.lock"] == lock
    assert not run(ev.save(P, "churn", "lightgbm", relock=True))["locked"]
    st["files"]["env-churn.lock"] = lock
    assert not run(ev.save(P, "churn", "lightgbm\npandas"))["locked"]


@pytest.mark.parametrize("name,text", [("Churn", "a"), ("../x", "a"), ("", "a"), ("a" * 41, "a"), ("ok", ""), ("ok", "# only a comment"), ("ok", "-r other.txt"),
                                       ("ok", "-e ."), ("ok", "a\n" * 201)])
def test_what_isnt_an_environment_is_refused(st, name, text):
    with pytest.raises(ApiError):
        run(ev.save(P, name, text))
    assert not st["files"]


def test_one_a_pipeline_uses_isnt_deleted(st):
    run(ev.save(P, "churn", "lightgbm"))
    st["objects"][f"{ev.ARCHIVES}/{P}/churn/{'0' * 16}.tar.gz"] = b"x"
    st["steps"] = [{"kind": "notebook", "notebook": "a.ipynb", "environment": "churn"}]
    with pytest.raises(ApiError, match="pl_churn"):
        run(ev.remove(U, P, "churn"))
    st["steps"] = []
    run(ev.remove(U, P, "churn"))
    assert not st["files"] and not st["objects"]
    with pytest.raises(ApiError, match="no environment"):
        run(ev.remove(U, P, "churn"))


def test_only_the_newest_copy_is_kept(st):
    async def body():
        yield b"ab"
        yield b"c"
    a, b = "a" * 16, "b" * 16
    run(ev.keep_archive(P, "churn", a, body()))
    run(ev.keep_archive(P, "churn", b, body()))
    assert run(ev.archive(P, "churn", a)) is None and run(ev.archive(P, "churn", b))[0] == b"abc"
    for name, key in (("churn", "../x"), ("../x", a), ("churn", "A" * 16)):
        with pytest.raises(ApiError):
            run(ev.archive(P, name, key))


# ── picked ──
def _nb(*cells):
    return json.dumps({"cells": [{"cell_type": "code", "source": c} for c in cells]}).encode()


@pytest.mark.parametrize("content,want", [
    (_nb("import poldrix", ["%matplotlib inline\n", "poldrix.environment(name='churn')"]), "churn"),
    (_nb("!pip list\nprint(", 'poldrix.environment("Sales", name="b")'), "b"),
    (_nb("# poldrix.environment(name='x')"), ""), (_nb("poldrix.environment()"), ""), (_nb("poldrix.environment(name=n)"), ""),
    (_nb("other.environment(name='x')"), ""), (b"environment( not a notebook", ""), (b"\xff environment(", ""), (b"{}", "")])
def test_a_notebooks_own_pick(content, want):
    assert envs.asked_for(content) == want


def test_a_scripts_own_pick():
    assert envs.asked_for(b"import poldrix\npoldrix.environment(name='churn')\n", notebook=False) == "churn"


def test_a_steps_environment_must_exist(st):
    st["files"] = {"a.ipynb": b"", "env-churn.txt": b"x\n"}
    ok = {"kind": "notebook", "notebook": "a.ipynb", "environment": "churn"}
    pl._validate_rendered(P, [ok], None)
    pl._check_file(1, ok, set(st["files"]))
    with pytest.raises(ApiError, match="no environment called gone"):
        pl._check_file(1, {**ok, "environment": "gone"}, set(st["files"]))
    with pytest.raises(ApiError, match="Environment name"):
        pl._validate_rendered(P, [{**ok, "environment": "../x"}], None)
    assert pl._launch_step(ok, "s")["environment"] == "churn" and "environment" not in pl._launch_step({**ok, "environment": ""}, "s")


# ── what Studio adds to a run's record ──
def test_run_facts(st, monkeypatch):
    for t in ("nb_versions", "git_links", "ai_eval_runs"):
        db.x(f"delete from {t}")
    assert ev.run_facts(P, "a.ipynb") == {"notebook": {}}
    old = db.x("insert into nb_versions (project_id, name, at, by, hash, size, label) values (?,?,?,?,?,?,?)", P, "a.ipynb", 100, "ann", "h1", 1, "")
    new = db.x("insert into nb_versions (project_id, name, at, by, hash, size, label) values (?,?,?,?,?,?,?)", P, "a.ipynb", 200, "bob", "h2", 1, "")
    db.x("insert into git_links (project_id, repo, branch, folder, head, synced) values (?,?,?,?,?,?)", P, "https://example.com/r", "main", "", "c0ffee", 150)
    ran = ev.run_facts(P, "a.ipynb", "h1")
    assert ran["notebook"]["version"] == old and ran["git"] == {"commit": "c0ffee", "branch": "main", "changed_since": False}
    assert ev.run_facts(P, "a.ipynb")["notebook"]["version"] == new and ev.run_facts(P, "a.ipynb")["git"]["changed_since"]
    assert ev.run_facts(P, "a.ipynb", "unseen")["notebook"] == {}            # (not guessed)
    monkeypatch.setattr(aievals, "model_name", lambda s: "m1")
    assert ev.run_facts(P, ai=True) == {"ai": {"model": "m1"}}


# ── the record itself ──
@pytest.fixture
def rr(monkeypatch):
    E = lambda ms, i: types.SimpleNamespace(timestamp_ms=ms, snapshot_id=i)      # noqa: E731
    now = time.time() * 1000
    logs = {"gold.orders": [E(now - 9000, 1), E(now - 1000, 2), E(now + 1e7, 3)], "gold.empty": []}
    looked = []

    def table(n):
        looked.append(n)
        return types.SimpleNamespace(metadata=types.SimpleNamespace(snapshot_log=logs[n]))
    monkeypatch.setitem(sys.modules, "poldrix", types.SimpleNamespace(
        _pending=[], _quiet=[False], STUDIO_URL="https://x", lakehouse=lambda n: types.SimpleNamespace(table=table), looked=looked,
        current_workspace=lambda: {"id": "w"}, current_notebook=lambda: "a.ipynb", _get=lambda u: {"notebook": {"version": 7}}))
    for k in ("POLDRIX_ENVIRONMENT", "POLDRIX_RUN_ID", "POLDRIX_NOTEBOOK_SHA"):
        monkeypatch.delenv(k, raising=False)
    return _load("poldrix_runrecord")


def test_a_table_is_recorded_as_it_was_when_read(rr):
    for t in ("sales.gold.orders", "sales.gold.empty", "sales.gold.a_view"):
        rr.table_read(t)
    assert {x["table"]: x["snapshot"] for x in rr.tables()} == {"sales.gold.orders": "2", "sales.gold.empty": "empty", "sales.gold.a_view": "not known"}
    n = len(sys.modules["poldrix"].looked)
    rr.tables()
    assert len(sys.modules["poldrix"].looked) == n and sys.modules["poldrix"]._quiet == [False]


def test_the_tags(rr, monkeypatch):
    t = rr.tags("a==1\n")
    assert t["poldrix.tables"] == "none read" and json.loads(t["poldrix.notebook"]) == {"name": "a.ipynb", "version": 7}
    assert t["poldrix.git"] == "not linked" and t["poldrix.environment"] == "none picked" and "poldrix.ai" not in t
    monkeypatch.setenv("POLDRIX_ENVIRONMENT", "churn")
    rr.ai_used("classify", {"labels": ["a"], "prompt": "p" * 9000})
    t = rr.tags("a==1\n")
    assert t["poldrix.environment"] == "churn" and json.loads(t["poldrix.ai"])["model"] == "not known" and all(len(v) <= 8000 for v in t.values())


def test_a_long_list_fits_and_says_so(rr):
    text = rr._fit([{"table": "x" * 50, "n": i} for i in range(500)])
    rows = json.loads(text)
    assert len(text) <= 7500 and rows[-1]["more"] == 500 - (len(rows) - 1)


def _mlflow(rr, fail=False):
    class Client:
        def __init__(self):
            self.sent, self.files = [], []

        def create_run(self, exp):
            """made"""
            return types.SimpleNamespace(info=types.SimpleNamespace(run_id="r1"))

        def log_batch(self, run_id, tags):
            if fail:
                raise OSError("down")
            self.sent.append({t.key: t.value for t in tags})

        def log_text(self, run_id, text, path):
            self.files.append(path)
    m = types.ModuleType("mlflow")
    m.MlflowClient, m.genai, m.active = Client, types.SimpleNamespace(load_prompt=lambda uri: types.SimpleNamespace(name="greet", version=3)), None
    m.active_run = lambda: m.active
    m.entities = types.ModuleType("mlflow.entities")
    m.entities.RunTag = lambda k, v: types.SimpleNamespace(key=k, value=v)
    sys.modules["mlflow"], sys.modules["mlflow.entities"] = m, m.entities
    rr.install(m)
    rr.install(m)                                            # (twice: recorded once)
    return m


@pytest.fixture
def no_mlflow_after(monkeypatch):
    for n in ("mlflow", "mlflow.entities"):
        monkeypatch.setitem(sys.modules, n, None)


def test_every_run_is_recorded_and_hears_of_what_comes_later(rr, no_mlflow_after):
    m = _mlflow(rr)
    c = m.MlflowClient()
    r = c.create_run("1")
    rr._pool.shutdown(wait=True)
    assert len(c.sent) == 1 and c.files == ["poldrix/packages.txt"] and c.create_run.__doc__ == "made"
    rr.table_read("sales.gold.orders")                       # (no run going: nothing sent)
    assert len(c.sent) == 1
    m.active = r
    for _ in range(5):
        rr.table_read("sales.gold.empty")                    # (over and over: told once)
    assert len(c.sent) == 2 and "gold.empty" in c.sent[1]["poldrix.tables"]
    m.genai.load_prompt("prompts:/greet/3")
    assert json.loads(c.sent[2]["poldrix.prompts"]) == [{"name": "greet", "version": 3}]


def test_a_record_that_fails_doesnt_stop_the_run(rr, no_mlflow_after, capsys):
    m = _mlflow(rr, fail=True)
    c = m.MlflowClient()
    assert c.create_run("1").info.run_id == "r1" and c.create_run("1").info.run_id == "r1"
    rr._pool.shutdown(wait=True)
    assert capsys.readouterr().err.count("part of this run's record is missing") == 1


# ── the pages ──
def _page(name, **ctx):
    from app.web import common
    env = common.tpl.env
    src = env.loader.get_source(env, name)[0].replace('{% extends "base.html" %}', "")
    return env.from_string(src).render(ws={"project-id": P, "project-name": "W"}, P=P, **ctx)


def test_the_environment_page():
    e = {"name": "churn", "requirements": "a<b>", "packages": ["a==1"], "locked": True}
    ctx = dict(request=types.SimpleNamespace(url=types.SimpleNamespace(path="/")), text="", spark="", saved=0)
    html = _page("environment.html", envs=[e, {**e, "name": "llm", "locked": False, "packages": []}], can_write=True, **ctx)
    assert "a&lt;b&gt;" in html and "1 package, locked" in html and "locked at its first use" in html and html.count('value="relock"') == 1
    html = _page("environment.html", envs=[e], can_write=False, **ctx)                     # (a viewer can look, not change)
    assert 'type="submit"' not in html and "New environment" not in html and html.count("readonly") == 3


def test_the_connections_page_shows_limits():
    from app import connections as cn, sourceguard as sg
    c = {"kind": "postgres", "host": "db.example.com", "port": 5432, "database": "d", "username": "u", "created_at": 0.0, "created_by": "ann"}
    lim = {"at_once": 2, "closed": {"from": "08:00", "to": "18:00", "days": "every"}}
    rows = [{**c, "name": "crm", "options": json.dumps({"limits": lim})}, {**c, "name": "old", "options": ""}, {**c, "name": "key", "kind": "secret", "options": ""}]
    ctx = dict(request=types.SimpleNamespace(url=types.SimpleNamespace(path="/")), connections=rows, limits_of=sg.of, limits_said=sg.said, kinds=cn.KINDS,
               can_write=True, for_functions=set(), query_kinds=cn.QUERY_KINDS, others=[], used={}, shared=[], unverified_warning="")
    html = _page("connections.html", can_manage=True, **ctx)
    assert "2 at once · closed 08:00–18:00" in html and "no limits" in html and html.count('name="at_once"') == 2
    assert 'value="08:00"' in html and '<option value="every" selected>' in html
    assert 'name="at_once"' not in _page("connections.html", can_manage=False, **ctx)


def test_a_named_environment_never_takes_the_place_of_requirements_txt():
    from app import environments as e
    from app.services import ApiError
    with pytest.raises(ApiError, match="pick another name"):
        e.named("requirements-txt")
    assert e._archive("p", "requirements-txt", "0" * 16).endswith("/requirements-txt/" + "0" * 16 + ".tar.gz")
