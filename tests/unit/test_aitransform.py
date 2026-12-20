"""AI transforms on files (aitransform.py): options, private values, what goes to the model, each file once, the step."""
import asyncio
import ast
import datetime as dt
import json
from types import SimpleNamespace

import pytest

from app import aifunctions as af, aitransform as at, db, dlp, lakefiles, objstore, pipelines as pl, shortcuts, triggers
from app.auth import User
from app.services import ApiError
from support import repo_path

U = User(sid="", sub="ai-t", username="u", name="", token="tok")


def test_options_and_columns():
    assert at.options('{"labels": ["a", "b"], "column": "body", "keep": ["id"]}', "classify") == {"labels": ["a", "b"], "column": "body", "keep": ["id"]}
    for raw, fn, msg in (("{", "summarize", "JSON"), ({"nope": 1}, "summarize", "unknown"), ({}, "shout", "function is"),
                         ({"labels": ["a"]}, "classify", "2 to 30"), ({"keep": ["id"]}, "summarize", "keep needs a column"),
                         ({"column": "b", "keep": "id"}, "summarize", "list")):
        with pytest.raises(ApiError, match=msg):
            at.options(raw, fn)
    assert at.columns("extract", {"fields": ["City", "Order no"], "keep": ["ID"], "column": "t"}) == \
        ["file", "row", "src_id", "city", "order_no", "ai_error", "processed_at"]
    assert at.columns("sentiment", {}) == ["file", "row", "sentiment", "ai_error", "processed_at"]
    assert at.form_options("classify", "question, praise ,", "body") == {"labels": ["question", "praise"], "column": "body"}
    assert at.form_options("translate", "Dutch") == {"to": "Dutch"} and at.form_options("sentiment", "x") == {}


def test_private_values():
    t, found = at.private_values("Mail jan.jansen@example.org or call +31 6 12345678; IBAN NL91ABNA0417164300, card 4111 1111 1111 1111, from 10.1.2.3. Order 12345, 2026-11-29.")
    assert found == {"email": 1, "phone": 1, "iban": 1, "card": 1, "ip": 1}, (t, found)
    assert "[email]" in t and "example.org" not in t and "[iban]" in t and "Order 12345, 2026-11-29" in t
    assert at.private_values("version 1.2.3 and 999.1.1.1")[1] == {}


@pytest.fixture
def files(monkeypatch):
    at.init()
    db.x("delete from ai_transform_seen")
    store = {"inbox/a.txt": b"Where is my order? It was due Monday. jan@example.com",
             "inbox/b.html": b"<p>Great <b>service</b>!</p><script>x()</script>",
             "inbox/skip.png": b"\x89PNG", "inbox/_tmp/c.txt": b"hidden",
             "rows/t.csv": b"id,body\n1,refund please\n2,refund please\n3,\n"}
    stamp = dt.datetime(2026, 11, 29, tzinfo=dt.timezone.utc)

    async def resolve(user, pid, catalog, path, write=False):
        return pid, catalog, path

    async def walk(prefix, deep=False, limit=0, bucket=None):
        folder = prefix.split("/Files/", 1)[1]
        return [{"name": k[len(folder):], "size": len(v), "modified": stamp} for k, v in store.items() if k.startswith(folder)]

    async def size_of(pid, catalog, path):
        return len(store[path])

    async def read(pid, catalog, path):
        return store[path]
    asked, written = [], []

    async def run(user, function, texts, options):
        asked.append(list(texts))
        return [{"value": "refund"} if "refund" in t else {"error": "no"} if "Great" in t else {"value": "where"} for t in texts]
    monkeypatch.setattr(shortcuts, "resolve", resolve)
    monkeypatch.setattr(lakefiles, "_files_key", lambda pid, catalog, path="": f"{pid}/{catalog}/Files/{path}")
    monkeypatch.setattr(objstore, "walk", walk)
    monkeypatch.setattr(lakefiles, "size_of", size_of)
    monkeypatch.setattr(lakefiles, "read", read)
    monkeypatch.setattr(af, "run", run)
    monkeypatch.setattr(at, "_write", lambda token, cat, schema, table, cols, rows, replace: written.append((f"{schema}.{table}", cols, rows, replace)))
    monkeypatch.setattr(dlp, "for_table", lambda pid, c, s, t: "block")
    return SimpleNamespace(store=store, asked=asked, written=written)


def test_whole_files_each_once(files):
    o = {"labels": ["where", "refund"]}
    out = asyncio.run(at.run(U, "w", "lh", "Files/inbox/", "dbo.mail", "classify", o))
    assert out["files"] == 2 and out["rows"] == 2 and out["errors"] == 1 and out["left"] == 0 and out["private"] == {"email": 1}
    assert files.asked == [["Where is my order? It was due Monday. [email]"], ["Great service !"]]       # (blocked: replaced; tags, scripts gone)
    (t1, cols, rows, rep), (_, _, rows2, _) = files.written
    assert t1 == "dbo.mail" and cols == ["file", "row", "label", "ai_error", "processed_at"] and rep is None
    assert rows[0]["file"] == "inbox/a.txt" and rows[0]["label"] == "where" and rows2[0]["ai_error"] == "no"
    assert asyncio.run(at.run(U, "w", "lh", "Files/inbox/", "dbo.mail", "classify", o))["files"] == 0      # (seen)
    files.store["inbox/a.txt"] += b" Still waiting."                                                        # (changed: again, its rows replaced)
    asyncio.run(at.run(U, "w", "lh", "Files/inbox/", "dbo.mail", "classify", o))
    assert files.written[-1][3] == "inbox/a.txt"


def test_rows_of_a_csv_and_the_budget(files, monkeypatch):
    out = asyncio.run(at.run(U, "w", "lh", "Files/rows/", "dbo.r", "classify", {"labels": ["where", "refund"], "column": "body", "keep": ["id"]}))
    rows = files.written[0][2]
    assert files.asked == [["refund please"]]                                                            # (the same text once)
    assert [(r["row"], r["src_id"], r["label"]) for r in rows] == [(1, "1", "refund"), (2, "2", "refund"), (3, "3", None)] and out["texts"] == 1
    db.x("delete from ai_transform_seen")
    out = asyncio.run(at.run(U, "w", "lh", "Files/rows/", "dbo.r2", "classify", {"labels": ["a", "b"], "column": "text"}))
    assert out["errors"] == 1 and "no column 'text'" in files.written[-1][2][0]["ai_error"]                 # (a row says why)
    db.x("delete from ai_transform_seen")
    out = asyncio.run(at.run(U, "w", "lh", "Files/inbox/", "dbo.m2", "summarize", {}, budget=1))
    assert out["files"] == 1 and out["left"] == 1                                                          # (the rest: next call)
    for bad in (("Files/../x/", "dbo.t"), ("Files/inbox/", "t"), ("/inbox", "dbo.t")):
        with pytest.raises(ApiError):
            asyncio.run(at.run(U, "w", "lh", bad[0], bad[1], "summarize", {}))


def test_the_step_is_checked_and_described():
    pl.init(); triggers.init()
    from app import alerts, mailer
    alerts.init(); mailer.init()
    step = {"kind": "ai", "lakehouse": "lh", "source_url": "Files/inbox/", "target": "dbo.mail", "mode": "extract", "parameters": {"fields": ["city"]}}
    i = pl.create("w", "ai one", [dict(step)], "", U, {})
    s = pl.get("w", i)["steps"][0]
    assert json.loads(s["parameters"]) == {"fields": ["city"]} and pl.step_summary(s)[0].startswith("AI extract Files/inbox/")
    assert pl.launch_steps([s])[0]["mode"] == "extract"
    for k, v, msg in (("source_url", "https://x/", "source is Files"), ("target", "mail", "schema"), ("mode", "shout", "function is"),
                      ("parameters", {"fields": []}, "1 to 20")):
        with pytest.raises(ApiError, match=msg):
            pl.create("w", "bad", [{**step, k: v}], "", U, {})
    from app import mcp_server as m
    assert '"kind": "ai"' in m.STEP_HELP


def test_the_runner_goes_on_until_done():
    src = repo_path("images/pipelines/poldrix_pipelines/__init__.py")
    tree = ast.parse(src.read_text())
    keep = [n for n in tree.body if (isinstance(n, ast.FunctionDef) and n.name == "_run_ai")
            or (isinstance(n, ast.Assign) and any(getattr(t, "id", "") == "AI_PER_RUN" for t in n.targets))]
    answers, sent, logged = [{"files": 2, "rows": 5, "texts": 100, "left": 3, "private": {"email": 2}, "policy": "block"},
                             {"files": 3, "rows": 3, "texts": 3, "left": 0, "errors": 1}], [], []

    def studio(label, path, body, token, timeout=0):
        sent.append((path, body))
        return answers.pop(0)
    log = SimpleNamespace(info=logged.append, warning=logged.append)
    ns = {"_studio": studio, "_redact": lambda x: x, "json": json, "urllib": __import__("urllib.parse"), "min": min}
    exec(compile(ast.Module(body=keep, type_ignores=[]), "runner", "exec"), ns)
    step = SimpleNamespace(lakehouse="lh", source_url="Files/inbox/", target="dbo.m", mode="summarize", parameters='{"column": "body"}')
    out = ns["_run_ai"](SimpleNamespace(log=log), "tok", step, "Step 1")
    assert out == {"files": 5, "rows": 8, "errors": 1, "texts": 103, "left": 0}
    assert sent[0][0] == "/lakehouses/lh/ai-transform" and sent[0][1]["options"] == {"column": "body"} and sent[1][1]["budget"] == 100
    assert any("replaced before it went" in x for x in logged)
