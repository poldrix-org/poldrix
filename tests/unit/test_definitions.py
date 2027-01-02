"""Items as text, and deployment between workspaces."""
import asyncio
import json

import pytest

from app import agents, alerts, connections, db, definitions as df, deployments as dp, folders, items, marks, nbstore, pipelines as pl, realtime as rt, recycle, services as svc, subs, triggers, variables
from app.auth import User
from app.services import ApiError

U = User(sid="", sub="u", username="u", name="", token="")
run = asyncio.run


def test_names_and_paths():
    for n in ("a b", "x/y", "ü.50%", "..", "a.json"):
        assert df.unsafe(df.safe(n)) == n and "/" not in df.safe(n)
        assert df.split(f"pipelines/{df.safe(n)}.json") == ("pipelines", n)
    assert df.split("notebooks/a.ipynb") == ("notebooks", "a") and df.split("files/a.py") == ("files", "a.py")
    for p in ("workspace.json", "pipelines/a.txt", "x/a.json", "files/a/b.py", "files/"):
        assert df.split(p) == ("", "")


def test_a_notebook_without_its_outputs():
    nb = lambda out, n: json.dumps({"cells": [{"cell_type": "code", "id": str(n), "source": ["a\n", "b"], "outputs": out, "execution_count": n, "metadata": {"execution": {}, "tags": ["parameters"]}}],
                                    "metadata": {"kernelspec": {"name": "python3"}, "poldrix": {"workspace": f"W{n}", "lakehouse": "lh"}, "papermill": n}, "nbformat": 4, "nbformat_minor": 5}).encode()
    a, b = df.notebook_text(nb([], 1)), df.notebook_text(nb([{"x": 1}], 2))
    assert a == b and b'"parameters"' in a and b"papermill" not in a and df.notebook_text(b"not json") == b"not json"


def test_steps_open_and_close():
    steps = [{"kind": "foreach", "items": "[1]", "inner": json.dumps([{"kind": "switch", "cases": '["a"]', "condition": "x"}]), "sql": ""}]
    o = df._open(steps)
    assert o == [{"kind": "foreach", "items": "[1]", "inner": [{"kind": "switch", "cases": ["a"], "condition": "x"}]}]
    assert json.loads(df._close(o)[0]["inner"])[0]["cases"] == '["a"]'


def test_comparing():
    a = {"pipelines/p.json": df.dump({"steps": [1], "schedules": [1]}), "queries/q.sql": b"x", "files/n.py": b"1", "workspace.json": b"1"}
    b = {"pipelines/p.json": df.dump({"steps": [1], "schedules": []}), "queries/q.sql": b"y", "files/o.py": b"1", "workspace.json": b"2"}
    c = lambda **k: {r["path"]: r["change"] for r in df.compare(a, b, **k)}
    assert c() == {"pipelines/p.json": "changed", "queries/q.sql": "changed", "files/n.py": "added", "files/o.py": "removed"} and c(schedules=False)["pipelines/p.json"] == "same"
    assert ("+", "x") in df.diff(b"x\n", b"y\n") and ("-", "y") in df.diff(b"x\n", b"y\n")


@pytest.fixture
def two(monkeypatch):
    db.init()
    for m in (pl, variables, agents, folders, marks, recycle, items, connections, rt, triggers, alerts, subs, dp):
        m.init()
    tables = ("pipelines", "queries", "agents", "variable_libraries", "recycle", "deployments", "deployment_runs", "identities", "lakehouses")
    for t in tables:
        db.x(f"delete from {t}")
    for pid, lh in (("dev", "sales_dev"), ("prod", "sales_prod")):
        db.x("insert into identities (project_id, client_id, client_uuid, secret, sa_user_id, rat) values (?,?,?,?,?,?)", pid, "c", "u", "", "s", "")
        db.x("insert into lakehouses values (?,?,?,?,?,?)", lh, pid, "w" + pid, lh, "u", 0)
    store, writes = {"dev": {}, "prod": {}}, {"dev", "prod"}

    async def workspaces(u):
        return [{"project-id": "dev", "project-name": "Dev"}, {"project-id": "prod", "project-name": "Prod"}]

    async def lakehouses(u, pid):
        return [{"sql_endpoint": r["catalog"]} for r in db.q("select catalog from lakehouses where project_id=?", pid)]

    async def access(u, pid):
        return True, pid in writes

    async def list_files(pid):
        return [{"name": n, "size": len(d)} for n, d in store[pid].items()]

    async def read(pid, n):
        return store[pid][n], ""

    async def write(pid, n, d, by=""):
        store[pid][n] = d

    async def nothing(*a, **k):
        return None
    async def lk(*a, **k):
        return {"projects": [{"project-id": "dev"}, {"project-id": "prod"}]}

    async def ops():
        return U
    monkeypatch.setattr(svc, "lk", lk)
    monkeypatch.setattr(svc, "_ops", ops)
    monkeypatch.setattr(svc, "workspaces", workspaces)
    monkeypatch.setattr(svc, "lakehouses", lakehouses)
    for k, f in (("access", access), ("list_files", list_files), ("read", read), ("write", write)):
        monkeypatch.setattr(nbstore, k, f)
    monkeypatch.setattr(pl, "identity", lambda pid: {"project_id": pid})
    yield store, writes
    for t in tables:
        db.x(f"delete from {t}")


def test_deploying(two):
    store, writes = two
    store["dev"]["Load.ipynb"] = json.dumps({"cells": [{"cell_type": "code", "source": "lh = 'sales_dev'", "outputs": [], "metadata": {}}], "metadata": {}, "nbformat": 4, "nbformat_minor": 5}).encode()
    inner = pl.create("dev", "child", [{"kind": "sql", "lakehouse": "sales_dev", "sql": "SELECT 1 FROM sales_dev.a.b"}], "0 5 * * *", U, {})
    pl.create("dev", "main", [{"kind": "pipeline", "target": str(inner)}], "", U, {})
    items.save_query("dev", None, "q", "lakehouse:sales_dev", "SELECT * FROM sales_dev.a.b", U)
    variables.save("dev", None, "settings", {"sets": ["prod"], "variables": [{"name": "host", "value": "d", "values": {"prod": "p"}}]}, "", U)
    old = pl.create("prod", "child", [{"kind": "wait", "value": "1"}], "0 9 * * *", U, {})
    did = run(dp.save(U, None, "Sales", [{"pid": "dev"}, {"pid": "prod"}]))
    c = run(dp.compare(U, did, 0))
    by = {r["path"]: r for r in c["rows"]}
    assert by["pipelines/child.json"]["change"] == "changed" and by["pipelines/child.json"]["unmapped"] == ["sales_dev"] and by["libraries/settings.json"]["unmapped"] == []
    with pytest.raises(ApiError, match="stands for sales_dev"):
        run(dp.deploy(U, did, 0, list(by)))
    run(dp.set_mapping(U, did, 0, {"sales_dev": "sales_prod"}))
    log = run(dp.deploy(U, did, 0, list(by)))
    assert all(x["ok"] for x in log), log
    here = {p["name"]: p for p in pl.list_for("prod")}
    assert here["child"]["id"] == old and here["child"]["schedule"] == "0 9 * * *" and here["child"]["steps"][0]["sql"] == "SELECT 1 FROM sales_prod.a.b"
    assert here["main"]["steps"][0]["target"] == str(old) and not here["main"]["schedule"]
    assert b"sales_prod" in store["prod"]["Load.ipynb"] and db.q("select target, sql from queries where project_id='prod'")[0] == {"target": "lakehouse:sales_prod", "sql": "SELECT * FROM sales_prod.a.b"}
    lib = variables.list_for("prod")[0]
    variables.save("prod", lib["id"], "settings", {"sets": lib["sets"], "variables": lib["variables"]}, "prod", U)
    assert all(r["change"] == "same" for r in run(dp.compare(U, did, 0))["rows"])
    variables.save("dev", variables.list_for("dev")[0]["id"], "settings", {"sets": ["prod"], "variables": [{"name": "host", "value": "d2", "values": {"prod": "p2"}}]}, "", U)
    run(dp.deploy(U, did, 0, ["libraries/settings.json"]))
    assert variables.resolved("prod")["settings"]["host"] == "p2"                        # (the active set stays prod)
    items.save_query("prod", None, "extra", "lakehouse:sales_prod", "SELECT 1", U)
    assert {r["path"]: r["change"] for r in run(dp.compare(U, did, 0))["rows"]}["queries/extra.sql"] == "removed"
    run(dp.deploy(U, did, 0, [], ["queries/extra.sql"]))
    assert [x["name"] for x in recycle.list_for("prod")] == ["extra"] and len(dp.runs(run(dp.get(U, did)))) == 3


def test_who_may(two):
    store, writes = two
    did = run(dp.save(U, None, "S", [{"pid": "dev"}, {"pid": "prod"}]))
    items.save_query("dev", None, "q", "lakehouse:sales_prod", "SELECT 1", U)
    writes.discard("prod")
    for coro in (lambda: dp.deploy(U, did, 0, ["queries/q.sql"]), lambda: dp.set_mapping(U, did, 0, {}), lambda: dp.save(U, did, "T", [{"pid": "dev"}, {"pid": "prod"}]), lambda: dp.delete(U, did)):
        with pytest.raises(ApiError, match="contributor"):
            run(coro())
    for bad in ([{"pid": "dev"}], [{"pid": "dev"}, {"pid": "dev"}]):
        with pytest.raises(ApiError):
            run(dp.save(U, None, "x", bad))


def test_what_can_not_be_applied_is_said_and_stops_nothing(two):
    log = run(df.apply(U, "prod", "Prod", {"pipelines/a.json": b"[", "queries/q.sql": b"SELECT 1", "pipelines/c.json": df.dump({"steps": [{"kind": "pipeline", "target": "name:gone"}]}),
                                           "pipelines/ok.json": df.dump({"steps": [{"kind": "wait", "value": "1"}]})}))
    ok = {x["path"]: x["ok"] for x in log}
    assert ok == {"pipelines/a.json": False, "queries/q.sql": False, "pipelines/c.json": False, "pipelines/ok.json": True}


def test_nothing_of_stages_one_cant_see(two, monkeypatch):
    store, writes = two
    items.save_query("dev", None, "q", "lakehouse:x_shared", "SELECT 1", U)
    did = run(dp.save(U, None, "S", [{"pid": "dev"}, {"pid": "prod"}]))
    run(dp.set_mapping(U, did, 0, {"sales_dev": "sales_prod"}))
    run(dp.deploy(U, did, 0, ["queries/q.sql"]))

    async def only_dev(u):
        return [{"project-id": "dev", "project-name": "Dev"}]
    monkeypatch.setattr(svc, "workspaces", only_dev)
    writes.discard("prod")
    d = run(dp.get(U, did))
    assert dp.runs(d) == [] and d["maps"] == {} and "prod" not in json.dumps(d["stages"]).lower().replace("production", "")
    with pytest.raises(ApiError, match="contributor"):
        run(dp.delete(U, did))


def test_a_difference_that_is_too_long_is_not_computed():
    import time
    big = "\n".join(str(i % 150) for i in range(200_000)).encode()
    t = time.time()
    assert "Too long" in df.diff(big, big[:-9])[0][1] and time.time() - t < 10        # (refused, not computed for minutes)


def test_only_lakehouse_names_are_renamed_and_back_again():
    from app.bundle import rewrite
    ren, back = {"sales_dev": "sales"}, {"sales": "sales_dev"}
    for s in ("select sales from sales_dev.sales.orders", 'SELECT "sales" FROM "sales_dev"."sales"."orders" AS sales WHERE sales.region = \'sales\'', "-- runs on: lakehouse:sales_dev",
              '{"lakehouse": "sales_dev", "sql": "SELECT \\"a\\" FROM \\"sales_dev\\".\\"b\\".\\"c\\""}', "my_sales_dev.a.b x.sales_dev.a.b"):
        assert rewrite(rewrite(s, ren), back) == s, s
    assert rewrite("select sales from sales_dev.sales.orders", ren) == "select sales from sales.sales.orders"
    for s in ("CREATE SCHEMA IF NOT EXISTS sales_dev.gold; DROP SCHEMA sales_dev.gold", 'create schema "sales_dev"."gold"', "SHOW SCHEMAS FROM sales_dev", "SHOW TABLES IN sales_dev.gold",
              '{"sql": "CREATE SCHEMA IF NOT EXISTS sales_dev.bronze; SELECT 1"}'):
        assert "sales_dev" not in rewrite(s, ren) and rewrite(rewrite(s, ren), back) == s, s
    assert rewrite("select schema from sales.orders", back) == "select schema from sales.orders"
    assert rewrite('{"tables": ["sales_dev.gold.orders"], "table": "sales_dev.gold.x", "n": "sales_dev"}', ren) == '{"tables": ["' + ren["sales_dev"] + '.gold.orders"], "table": "' + ren["sales_dev"] + '.gold.x", "n": "sales_dev"}'
    assert rewrite("a.x.y b.x.y", {"a": "b", "b": "c"}) == "b.x.y c.x.y"                       # (in one pass)
    code = "poldrix.lakehouse('lh_1').sql(q)\nt = 'lh_1'\nspark.read.csv('lh_1/Files/x')\nspark.read.table('lh_1.orders')\nlh_10 = lh_1x\nprint('about lh_1 only')"
    assert rewrite(code, {"lh_1": "lh_2"}, code=True) == code.replace("'lh_1'", "'lh_2'").replace("lh_1/Files", "lh_2/Files").replace("lh_1.orders", "lh_2.orders")
    assert rewrite("where region = 'sales'", {"sales": "sales_prod"}, code=True) == "where region = 'sales'"


def test_fabrics_default_lakehouse_stays():
    nb = {"cells": [], "metadata": {"dependencies": {"lakehouse": {"default_lakehouse_name": "lh_1"}}}, "nbformat": 4, "nbformat_minor": 5}
    out = df.renamed({"notebooks/a.ipynb": df.notebook_text(json.dumps(nb).encode())}, {"lh_1": "lh_2"})["notebooks/a.ipynb"]
    assert b'"default_lakehouse_name": "lh_2"' in out


def test_two_of_one_name(two):
    for _ in range(2):
        pl.create("prod", "p", [{"kind": "wait", "value": "1"}], "", U, {})
        items.save_query("prod", None, "q", "lakehouse:x", "SELECT 1", U)
    log = run(df.apply(U, "prod", "Prod", {"pipelines/p.json": df.dump({"steps": [{"kind": "wait", "value": "2"}]}), "queries/q.sql": b"-- runs on: lakehouse:x\nSELECT 2"}, ["pipelines/p.json"]))
    assert not any(x["ok"] for x in log) and all("two of that name" in x["message"] for x in log) and len(pl.list_for("prod")) == 2


def test_a_reader_of_a_stage_doesnt_compare_its_reports(two, monkeypatch):
    from app import dataroles
    role = ["reader"]

    async def compare(user, did, i):
        return {"source": {"pid": "a"}, "target": {"pid": "b"}, "new": {"reports/Orders.json": b"{}\n"}, "old": {}}

    async def role_of(user, pid):
        return role[0] if pid == "b" else "contributor"
    monkeypatch.setattr(dp, "compare", compare)
    monkeypatch.setattr(dataroles, "role_of", role_of)
    with pytest.raises(dp.Forbidden, match="Readers"):
        run(dp.diff(U, 1, 0, "reports/Orders.json"))
    role[0] = "viewer"
    assert run(dp.diff(U, 1, 0, "reports/Orders.json"))


def test_deploying_copies_nothing_the_source_hides(monkeypatch):
    from app import dataroles
    may, role = [False], ["reader"]

    async def access(user, pid):
        return True, may[0]

    async def role_of(user, pid):
        return role[0]
    monkeypatch.setattr(dp.nbstore, "access", access)
    monkeypatch.setattr(dataroles, "role_of", role_of)
    plain = json.dumps({"steps": [{"kind": "sql", "sql": "select 1"}]}).encode()
    secret = json.dumps({"steps": [{"kind": "web", "url": "https://x", "headers": "Authorization: abc"}]}).encode()
    take = lambda f: run(dp._may_take(U, {"pid": "dev", "name": "Dev"}, f))                                # noqa: E731
    take({"pipelines/a.json": plain, "queries/q.sql": b"select 1"})
    for f in ({"pipelines/b.json": secret}, {"reports/r.json": b"{}"}):
        with pytest.raises(dp.Forbidden, match="more than you may read"):
            take(f)
    role[0] = "viewer"
    take({"reports/r.json": b"{}"})
    may[0] = True
    take({"pipelines/b.json": secret})
