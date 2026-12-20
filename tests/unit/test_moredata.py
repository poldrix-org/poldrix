"""Private data, eventhouse retention, derived streams, the scoring notebook."""
import asyncio
import json

import pytest

from app import db, maintenance, nbstore, pipelines as pl, privatedata as pv, realtime as rt, recycle, retention as rn, scoring as sc, services as svc
from app.auth import User
from app.services import ApiError

U = User(sid="", sub="u", username="u", name="", token="t")
run = asyncio.run


def test_what_private_data_looks_like():
    k = lambda col, vals, typ="varchar": pv.looks_like(col, typ, vals)[0]                          # noqa: E731
    assert k("contact", ["a@b.example.net", "c.d@x.example.org", "e@f.example.com", None]) == "email" and k("x", ["a@b.example.net", "no", "nope", "nada"]) == ""
    assert k("rek", ["NL91ABNA0417164300", "DE89 3704 0044 0532 0130 00", "GB29NWBK60161331926819"]) == "iban" and k("rek", ["NL00ABNA0417164300"] * 3) == ""
    assert k("c", ["4111 1111 1111 1111", "5500-0000-0000-0004", "340000000000009"]) == "card" and k("c", ["4111111111111112"] * 3) == ""
    assert k("phone", ["+31 6 12345678", "0612345678", "020-1234567"]) == "phone" and k("price", ["10.50", "12.00", "0.99"]) == "" and k("id", list(range(100, 120)), "bigint") == ""
    assert k("bsn", ["111222333", "123456782", "010464554"]) == "bsn" and k("number", ["111222333", "123456782", "010464554"]) == ""
    assert k("ip", ["10.0.0.1", "192.168.1.1", "::1"]) == "ip" and k("version", ["1.2", "1.3", "2.0"]) == ""
    assert k("zip", ["1234 AB", "9999ZZ", "1012 JS"]) == "postcode"
    assert k("firstName", ["Ann", "Bob"]) == "name" and k("lastname", ["x"]) == "name" and k("product_name", ["x"]) == "" and k("filename", ["x"]) == "" and k("last_name", []) == ""
    assert k("birth_date", ["1980-01-01"], "date") == "birth" and k("birthrate", ["1.2"], "double") == ""
    assert k("home_address", ["Street 1"]) == "address" and k("order_id", ["A1", "A2", "A3"]) == ""


@pytest.fixture
def w(monkeypatch):
    db.init()
    for m in (pv, rn, recycle, maintenance, rt):
        m.init()
    T = ("private_scans", "private_columns", "eventhouse_retention", "table_maintenance")
    for t in T:
        db.x(f"delete from {t}")
    db.x("delete from lakehouses where catalog='pv'")
    db.x("insert into lakehouses (catalog, warehouse_id, project_id, warehouse_name) values ('pv','w','p','pv')")
    st = {"write": True, "sql": [], "rows": [["a@b.example.net", "x", 1], ["c@d.example.net", "y", 2], ["e@f.example.net", "z", 3]]}

    async def access(user, pid):
        return True, st["write"]

    async def describe(user, *a):
        return [{"name": "mail", "type": "varchar"}, {"name": "v", "type": "varchar"}, {"name": "n", "type": "bigint"}]

    async def run_sql(user, sql, **k):
        st["sql"].append((user.token, sql))
        return [], st["rows"]

    async def token(pid):
        return {"access_token": "identity"}
    monkeypatch.setattr(nbstore, "access", access)
    monkeypatch.setattr(svc, "describe", describe)
    monkeypatch.setattr(svc, "run_sql", run_sql)
    monkeypatch.setattr(pl, "identity", lambda pid: {"x": 1})
    monkeypatch.setattr(pl, "identity_token", token)
    yield st
    for t in T:
        db.x(f"delete from {t}")
    db.x("delete from lakehouses where catalog='pv'")


def test_found_dismissed_and_looked_for_again(w):
    assert [f["column"] for f in run(pv.now(U, "p", "pv", "s", "t"))] == ["mail"] and w["sql"][0][0] == "identity"
    assert pv.tables_with("p") == {"pv.s.t": ["email"]} and "a@b.example.net" not in str(db.q("select * from private_columns"))
    run(pv.dismiss(U, "p", "pv", "s", "t", "mail", True))
    run(pv.now(U, "p", "pv", "s", "t"))
    assert pv.tables_with("p") == {} and pv.columns_of("pv", "s", "t") == [] and pv.columns_of("pv", "s", "t", all_=True)[0]["dismissed_by"] == "u"
    run(pv.dismiss(U, "p", "pv", "s", "t", "mail", False))
    assert pv.tables_with("p")
    import datetime as dt
    n = len(w["sql"])
    db.x("insert into table_maintenance (catalog, schema_name, table_name, changed) values ('pv','s','t2', 5)")
    run(pv.nightly(dt.datetime(2026, 1, 1, 4)))
    assert len(w["sql"]) == n
    run(pv.nightly(dt.datetime(2026, 1, 1, 5)))
    run(pv.nightly(dt.datetime(2026, 1, 1, 5, 15)))
    assert len(w["sql"]) == n + 1                                           # (once, until it changes)
    db.x("update table_maintenance set changed=9 where catalog='pv'")
    run(pv.nightly(dt.datetime(2026, 1, 2, 5)))
    assert len(w["sql"]) == n + 2
    w["write"] = False
    with pytest.raises(ApiError, match="viewer"):
        run(pv.now(U, "p", "pv", "s", "t"))


@pytest.fixture
def ev(w, monkeypatch):
    st = {"ran": [], "topics": ["old"], "fail": "", "id": 5}
    monkeypatch.setattr(rt, "info", lambda pid: {"rw_user": "rw", "rw_password": "x", "ro_user": "ro", "ro_password": "x", "database": "d", "prefix": "ws.x.", "kafka_user": "ws-x"})

    async def rw(user, pw, database, statements, fetch_last=False, limit=500):
        if statements[0].startswith("SELECT id FROM"):
            return [], [(st["id"],)] if st["id"] else []
        if "rw_tables" in statements[0]:
            return [], [("events", "ts", "timestamp with time zone"), ("events", "v", "integer"), ("events", "_rw_timestamp", "timestamptz")]
        if "rw_sinks" in statements[0]:
            return [], [("s", "CREATE SINK s FROM mv WITH (connector = 'kafka', topic = 'ws.x.derived')")]
        if st["fail"]:
            raise ApiError(st["fail"])
        st["ran"].append((user, statements[0]))

    async def columns(pid, name):
        return [{"name": "ts", "type": "timestamp with time zone"}, {"name": "v", "type": "integer"}]

    async def relations(pid):
        return ["mv"]

    async def topics(pid):
        return [{"short": t} for t in st["topics"]]

    async def create(pid, short, partitions=1):
        st["topics"].append(short)
        return "ws.x." + short

    async def drop(pid, short):
        st["topics"].remove(short)
    for n, f in (("rw", rw), ("columns", columns), ("relations", relations), ("topics", topics), ("create_topic", create), ("drop_topic", drop)):
        monkeypatch.setattr(rt, n, f)
    return st


def test_retention(ev):
    run(rn.save("p", "events", "ts", "48", U))
    assert ev["ran"] == [("rw", 'DELETE FROM "events" WHERE "ts" < now() - INTERVAL \'172800 seconds\'')] and rn.list_for("p")[0]["hours"] == 48
    for bad, msg in ((("other", "ts", 5), "no table"), (("events", "v", 5), "no date or time"), (("events", "ts", 0.5), "1 hour"), (("events", "ts", "x"), "1 hour")):
        with pytest.raises(ApiError, match=msg):
            run(rn.save("p", *bad, U))
    run(rn.run())
    assert len(ev["ran"]) == 1
    db.x("update eventhouse_retention set ran=0")
    run(rn.run())
    assert len(ev["ran"]) == 2
    ev["fail"] = "engine away"
    db.x("update eventhouse_retention set ran=0")
    run(rn.run())
    assert rn.list_for("p")[0]["error"] == "engine away"
    ev["fail"] = ""
    run(rn.save("p", "events", "", 5, U))
    assert "_rw_timestamp < now()" in ev["ran"][-1][1]
    run(rn.save("p", "events", "", 0, U))
    assert rn.list_for("p") == []
    run(rn.save("p", "events", "ts", 5, U))
    n, ev["id"] = len(ev["ran"]), 6                                         # dropped and made again
    db.x("update eventhouse_retention set ran=0")
    run(rn.run())
    assert len(ev["ran"]) == n and rn.list_for("p") == []
    run(rn.save("p", "gone", "", 0, U))                                     # (keeping all of one that's gone is fine)
    assert run(rn.tables("p")) == {"events": ["ts"]}


def test_a_derived_stream(ev):
    assert run(rt.derive_stream("p", "mv", "derived")) == "ws.x.derived"
    sql = ev["ran"][-1][1]
    assert sql.startswith("CREATE SINK mv_to_stream_derived FROM mv WITH (") and "secret kafka_password" in sql and "force_append_only = 'true'" in sql and "'ws-x'" in sql
    assert run(rt.feeding_stream("p", "ws.x.derived")) == [("s", "mv")] and run(rt.feeding_stream("p", "ws.x.other")) == []
    for args, msg in ((("nope", "n"), "no table"), (("mv", "old"), "already"), (("mv", "n", "upsert"), "key column"), (("mv", "n", "x"), "mode")):
        with pytest.raises(ApiError, match=msg):
            run(rt.derive_stream("p", *args))
    ev["fail"] = "bad sink"
    with pytest.raises(ApiError, match="bad sink"):
        run(rt.derive_stream("p", "mv", "broken"))
    assert "broken" not in ev["topics"]                                     # (nothing left behind)


def test_the_scoring_notebook():
    d = sc.clean("lh", "Silver.Customers", "gold.scored", "overwrite", "age, income", "", "3", [5, 4])
    assert d == {"source": "silver.customers", "target": "gold.scored", "mode": "overwrite", "columns": ["age", "income"], "output": "prediction", "version": "3"}
    for bad, msg in ((("x", "gold.s"), "Table to score"), (("a.b", "a.b"), "another table"), (("a.b", "gold.s", "merge"), "overwrite or"), (("a.b", "c.d", "append", "x;y"), "Columns"), (("a.b", "c.d", "append", "", "A b"), "lowercase"), (("a.b", "c.d", "append", "", "p", "9"), "version")):
        args = [*bad, *["overwrite", "", "p", "latest"][len(bad) - 2:]]
        with pytest.raises(ApiError, match=msg):
            sc.clean("lh", *args, [5])
    for cols in ([], ["age"]):
        for c in sc.cells("W", "churn 'x'", "latest", "lh", "s.t", "g.o", "append", cols, "p"):
            if c["type"] == "code":
                compile(c["source"], "cell", "exec")
    text = sc.cells("W", "m", "1", "lh", "s.t", "g.o", "append", [], "p")
    assert any("result_type=result" in c["source"] for c in text) and any('"datetime": "timestamp"' in c["source"] for c in text)
