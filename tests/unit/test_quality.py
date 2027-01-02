"""Data quality checks: every check is a population and a test, so each has a % correct (passed of in scope) against its
target; a table shows how many checks pass and a weighted score; history, failing rows, alerts and the schedule."""
import asyncio
import datetime as dt
import json
import time

import pytest

from app import connections, db, lakefiles, mailer, nbstore, notify, pipelines as pl, quality as q, qualitycompare, qualityrules as qr, recycle, services as svc
from app.auth import User
from app.services import ApiError

U = User(sid="", sub="u", username="u", name="", token="t")
run = asyncio.run
TYPES = {"id": "bigint", "name": "varchar", "amount": "decimal(10,2)", "at": "timestamp(6) with time zone", "day": "date", "x": "double",
         "tags": "array(varchar)", 'we"ird': "varchar", "status": "varchar", "region": "varchar", "customer_id": "bigint", "order_id": "bigint"}


@pytest.fixture
def w(monkeypatch):
    db.init()
    q.init()
    recycle.init()
    for t in ("quality_tables", "quality_checks", "quality_results"):
        db.x(f"delete from {t}")
    st = {"write": True, "identity": {"x": 1}, "sql": [], "answers": {}, "told": [], "cols": {}}

    async def access(user, pid):
        return True, st["write"]

    async def describe(user, *a):
        if st.get("gone"):
            raise ApiError("Table does not exist")
        return [{"name": k, "type": v} for k, v in TYPES.items()]

    async def run_sql(user, sql, catalog=None, limit=None, **k):
        st["sql"].append((user.token, sql))
        for part, rows in st["answers"].items():
            if part in sql:
                if isinstance(rows, Exception):
                    raise rows
                return st["cols"].get(part, []), rows
        if "$snapshots" in sql and "snapshot_id" in sql:
            return ["snapshot_id"], [[777]]
        return [], [[10] * 40]

    async def token(pid):
        return {"access_token": "identity"}

    async def post(url, msg, payload):
        st["told"].append((url, msg["title"], msg["text"]))

    async def send(pid, to, subject, text, run_id="", file=None):
        st["told"].append((to, subject, text))

    async def okmail(pid, to):
        pass
    monkeypatch.setattr(nbstore, "access", access)
    monkeypatch.setattr(svc, "describe", describe)
    monkeypatch.setattr(svc, "run_sql", run_sql)
    monkeypatch.setattr(pl, "identity", lambda pid: st["identity"])
    monkeypatch.setattr(pl, "identity_token", token)
    monkeypatch.setattr(notify, "_post", post)
    monkeypatch.setattr(mailer, "send", send)
    monkeypatch.setattr(mailer, "check", okmail)
    monkeypatch.setattr(mailer, "enabled", lambda: True)
    monkeypatch.setattr(lakefiles, "project_of", lambda c: "p")
    yield st


def save(checks, **k):
    return run(q.save(U, "p", "lh", "s", "t", checks, **k))


def sqls(w) -> list[str]:
    return [s for _, s in w["sql"]]


# ── the rules ─────────────────────────────────────────────────────────────
def test_the_rules():
    c = q.clean({"kind": "range", "columns": "amount", "min": 0, "max": "10.5", "max_bad": "2%"})
    assert c == {"kind": "range", "columns": ["amount"], "params": {"min": "0", "max": "10.5", "target": 98.0}, "severity": "fail", "dimension": "validity", "weight": 2}
    assert q.clean({**c, "params": c["params"]}) == c                       # a stored check reads back as it is
    assert q.describe(c) == "amount is between 0 and 10.5 (target 98%)"
    assert q.clean({"kind": "fresh", "hours": 24})["columns"] == [] and q.clean({"kind": "range", "column": "at", "min": "2026-01-01T08:00"})["params"]["min"] == "2026-01-01 08:00:00"
    assert q.clean({"kind": "not_null", "columns": ["id"], "target": 99.5, "dimension": "accuracy", "weight": "high", "name": "Ids"}) == {
        "kind": "not_null", "columns": ["id"], "params": {"target": 99.5}, "severity": "fail", "dimension": "accuracy", "weight": 3, "name": "Ids"}
    assert [q.clean(x)["dimension"] for x in ({"kind": "not_null", "columns": ["a"]}, {"kind": "unique", "columns": ["a"]}, {"kind": "fresh", "hours": 1},
                                               {"kind": "reference", "columns": ["a"], "table": "lh.s.c"})] == ["completeness", "uniqueness", "timeliness", "consistency"]
    for bad, msg in (({"kind": "regex"}, "one of"), ({"kind": "sql"}, "SELECT"), ({"kind": "sql", "columns": ["id"], "sql": "select 1"}, "no columns"),
                     ({"kind": "sql", "sql": "delete from t"}, "a SELECT"),
                     ({"kind": "unique", "columns": ["id"], "expression": "lower(name)"}, "not both"), ({"kind": "unique", "expression": "x; drop table t"}, "expression"),
                     ({"kind": "not_null"}, "one column"), ({"kind": "not_null", "columns": ["a", "b"]}, "one column"), ({"kind": "unique"}, "one or more"),
                     ({"kind": "range", "columns": ["a"]}, "minimum"), ({"kind": "range", "columns": ["a"], "min": "1; drop"}, "a number"), ({"kind": "range", "columns": ["a"], "min": 5, "max": 1}, "above"),
                     ({"kind": "range", "columns": ["a"], "min": 5, "max": "2026-01-01"}, "both"), ({"kind": "fresh", "hours": 0}, "hours"), ({"kind": "fresh", "hours": "nan"}, "hours"),
                     ({"kind": "unique", "columns": ["a"], "max_bad": 100}, "0 and 99"), ({"kind": "unique", "columns": ["a"], "target": 101}, "Target"),
                     ({"kind": "unique", "columns": ["a", "a"]}, "each once"), ({"kind": "unique", "columns": ["a"], "severity": "x"}, "Severity"), ("x", "A check"),
                     ({"kind": "pattern", "columns": ["a"], "pattern": "(["}, "regular expression"), ({"kind": "in_list", "columns": ["a"]}, "allowed values"),
                     ({"kind": "rule"}, "condition"), ({"kind": "rule", "condition": "a -- b"}, "comments"), ({"kind": "group_rule", "columns": ["a"]}, "condition"),
                     ({"kind": "reference", "columns": ["a"], "table": "nope"}, "lakehouse.schema.table"),
                     ({"kind": "reference", "columns": ["a"], "table": "l.s.t", "ref_columns": ["x", "y"]}, "as many"),
                     ({"kind": "reconcile", "columns": ["a"]}, "the other dataset"), ({"kind": "aggregate", "measures": ["median(x)"], "other": {"table": "l.s.t"}}, "A total"),
                     ({"kind": "volume", "min": 5, "max": 1}, "above"), ({"kind": "not_null", "columns": ["a"], "dimension": "beauty"}, "Dimension"),
                     ({"kind": "not_null", "columns": ["a"], "weight": 7}, "Weight"), ({"kind": "query_rule", "sql": "select 1"}, "condition")):
        with pytest.raises(ApiError, match=msg):
            q.clean(bad)


def test_every_kind_reads_back_and_says_what_it_means():
    for raw, said in (
        ({"kind": "pattern", "columns": ["name"], "pattern": "^[A-Z]"}, "name matches ^[A-Z]"),
        ({"kind": "in_list", "columns": ["status"], "values": "open, paid,open"}, "status is one of open, paid"),
        ({"kind": "rule", "condition": "day <= current_date", "where": "status = 'paid'"}, "every row: day <= current_date (where status = 'paid')"),
        ({"kind": "group_rule", "columns": ["order_id"], "condition": "sum(amount) > 0"}, "per order_id: sum(amount) > 0"),
        ({"kind": "reference", "columns": ["customer_id"], "table": "lh.s.customers", "ref_columns": "id"}, "customer_id is found in lh.s.customers (id)"),
        ({"kind": "reconcile", "columns": ["id"], "compare": "amount", "other": {"table": "lh.bronze.t"}}, "the rows match lh.bronze.t by id, comparing amount"),
        ({"kind": "aggregate", "columns": ["day"], "measures": "sum(amount)", "connection": "erp", "sql": "SELECT * FROM x"}, "sum(amount) matches erp per day"),
        ({"kind": "query_rule", "sql": "SELECT 1 AS a", "condition": "a = 1"}, "every row of a query: a = 1"),
        ({"kind": "volume", "min": 10}, "the row count is at least 10"), ({"kind": "volume", "what": "added"}, "rows added each load is as usual (learned from earlier runs)"),
        ({"kind": "ratio", "sql": "SELECT 1 AS total, 1 AS passed"}, "a query's own count: SELECT 1 AS total, 1 AS passed"),
    ):
        c = q.clean(raw)
        assert q.clean(c) == c and q.describe(c) == said, raw


def test_the_sql_of_the_row_checks():
    st = lambda **k: qr.scope_and_test(q.clean(k), TYPES)                   # noqa: E731
    assert st(kind="not_null", columns=["name"]) == ("TRUE", "\"name\" IS NOT NULL AND trim(\"name\") <> ''") and st(kind="not_null", columns=["id"]) == ("TRUE", '"id" IS NOT NULL')
    assert st(kind="not_null", columns=['we"ird'])[1].startswith('"we""ird" IS NOT NULL')
    assert st(kind="range", columns=["amount"], min=0, max=5) == ('"amount" IS NOT NULL', "\"amount\" >= DECIMAL '0' AND \"amount\" <= DECIMAL '5'")   # (NULLs aren't counted)
    assert st(kind="range", columns=["x"], max=5)[1].startswith('NOT is_nan("x")')
    assert st(kind="range", columns=["day"], min="2026-01-01")[1] == "cast(\"day\" AS date) >= DATE '2026-01-01'"
    assert "TIMESTAMP '2026-01-01 08:00:00'" in st(kind="range", columns=["at"], min="2026-01-01 08:00")[1]
    assert st(kind="pattern", columns=["name"], pattern="^a'b") == ('"name" IS NOT NULL', "regexp_like(cast(\"name\" AS varchar), '^a''b')")
    assert st(kind="in_list", columns=["status"], values=["a", "b"])[1] == "cast(\"status\" AS varchar) IN ('a', 'b')"
    assert st(kind="rule", condition="day <= current_date", where="status = 'paid'") == ("(status = 'paid') AND (day <= current_date) IS NOT NULL", "(day <= current_date)")
    assert st(kind="not_null", columns=["id"], where="x > 0")[0] == "(x > 0)"
    scan = qr.scan([q.clean({"kind": "not_null", "columns": ["id"]}), q.clean({"kind": "rule", "condition": "x > 0"})], TYPES, "r")
    assert scan == 'SELECT count(*), count_if(TRUE), count_if((TRUE) AND ("id" IS NOT NULL)), count_if((x > 0) IS NOT NULL), count_if(((x > 0) IS NOT NULL) AND ((x > 0))) FROM r'
    for c, why in ((dict(kind="not_null", columns=["no"]), "no column"), (dict(kind="range", columns=["name"], min=1), "don't fit"), (dict(kind="range", columns=["day"], min=1), "don't fit"),
                   (dict(kind="fresh", columns=["id"], hours=1), "date or timestamp"), (dict(kind="unique", columns=["tags"]), "can't be compared"),
                   (dict(kind="not_null", columns=["id"], slice="nope"), "no column nope")):
        assert why in q.problem(q.clean(c), TYPES)


def test_the_sql_of_the_other_checks():
    m = lambda **k: qr.measure(q.clean(k), "r")                              # noqa: E731
    f = lambda **k: qr.failures(q.clean(k), "r", TYPES, 5)                   # noqa: E731
    assert m(kind="unique", columns=["id"]) == ('SELECT coalesce(sum(n), 0), coalesce(sum(n), 0) - coalesce(sum(n - 1) FILTER (WHERE n > 1), 0) FROM '
                                                '(SELECT count(*) AS n FROM r WHERE ("id") IS NOT NULL GROUP BY "id")')
    assert 'HAVING count(*) > 1' in f(kind="unique", columns=["id"])
    assert m(kind="group_rule", columns=["order_id"], condition="sum(amount) > 0") == 'SELECT count_if(ok IS NOT NULL), count_if(ok) FROM (SELECT (sum(amount) > 0) AS ok FROM r GROUP BY "order_id")'
    ref = m(kind="reference", columns=["customer_id"], table="lh.s.customers", ref_columns=["id"])
    assert ref == ('SELECT count(*), count(r.__found) FROM r t LEFT JOIN (SELECT DISTINCT "id", 1 AS __found FROM "lh"."s"."customers") r ON t."customer_id" = r."id" '
                   'WHERE t."customer_id" IS NOT NULL')
    assert f(kind="reference", columns=["customer_id"], table="lh.s.customers").endswith('AND r.__found IS NULL LIMIT 5')
    assert m(kind="query_rule", sql="SELECT a FROM x", condition="a > 0") == "SELECT count_if((a > 0) IS NOT NULL), count_if(a > 0) FROM (SELECT a FROM x) AS population"
    assert m(kind="sql", sql="SELECT 1") == "SELECT NULL, (SELECT count(*) FROM (SELECT 1) AS failures)"
    assert m(kind="sql", sql="SELECT 1", population="SELECT 2").startswith("SELECT (SELECT count(*) FROM (SELECT 2) AS population)")
    rec = m(kind="reconcile", columns=["id"], compare=["amount"], other={"table": "lh.b.t"}, tolerance=0.01)
    assert 'FULL OUTER JOIN (SELECT "id" AS k0, "amount" AS v0, 1 AS there FROM "lh"."b"."t") b ON a.k0 = b.k0' in rec and "<= 0.01" in rec
    agg = m(kind="aggregate", columns=["day"], measures=["sum(amount)", "count(*)"], other={"table": "lh.b.t"})
    assert 'sum("amount") AS v0, count(*) AS v1' in agg and 'GROUP BY "day"' in agg
    assert "'only here'" in f(kind="aggregate", measures=["count(*)"], other={"table": "lh.b.t"})
    assert qr.slices(q.clean({"kind": "not_null", "columns": ["id"], "slice": "region"}), "r", TYPES).startswith('SELECT cast("region" AS varchar), count_if(TRUE)')
    assert f(kind="fresh", hours=1) == "" and f(kind="ratio", sql="SELECT 1 AS total, 1 AS passed") == ""


def test_the_percent_and_the_target():
    c = q.clean({"kind": "not_null", "columns": ["id"], "target": 95})
    assert q.outcome(c, 100, 100) == {"ok": True, "in_scope": 100, "passed": 100, "pct": 100.0, "value": 0.0, "text": "all 100 rows pass"}
    assert q.outcome(c, 100, 95)["ok"] and q.outcome(c, 100, 95)["text"] == "5 of 100 rows fail (5%)" and not q.outcome(c, 100, 94)["ok"]
    assert q.outcome(c, 1_000_000, 999_999)["text"] == "1 of 1,000,000 rows fail (<0.01%)" and q.outcome(c, 1_000_000, 999_999)["pct"] == 99.9999
    assert q.outcome(c, 0, 0) == {"ok": True, "in_scope": 0, "passed": 0, "pct": None, "value": 0.0, "text": "no rows"}   # (no data: not 0%, not 100%)
    assert qr.fmt_pct(None) == "no data" and qr.fmt_pct(99.999) == ">99.99%" and qr.fmt_pct(97.5) == "97.5%"


def test_a_tables_headline_is_n_of_m_and_a_weighted_score():
    def c(pct, ok, weight=2, dim="validity"):
        return {"weight": weight, "dimension": dim, "last": {"ok": ok, "pct": pct}}
    s = q.score([c(100.0, True, 3, "completeness"), c(90.0, False, 1), c(None, True), {"weight": 2, "dimension": "validity", "last": None}])
    assert s == {"checks": 4, "ran": 3, "passing": 2, "broken": 0, "score": 97.5, "dimensions": {"completeness": 100.0, "validity": 90.0}}
    assert q.score([])["score"] is None


# ── keeping checks ────────────────────────────────────────────────────────
def test_checks_are_kept_with_their_history(w):
    a = save([{"kind": "not_null", "columns": ["id"]}, {"kind": "unique", "columns": ["id", "day"], "severity": "warn"}])
    ids = [c["id"] for c in a["checks"]]
    run(q.run("p", a["id"], U))
    b = save([*a["checks"], {"kind": "fresh", "hours": 1}], schedule="0 6 * * *", emails="a@b.example.com", webhook="https://x.example/y")
    assert [c["id"] for c in b["checks"]][:2] == ids and b["checks"][0]["last"]["ok"] == 1 and b["checks"][2]["last"] is None and b["emails"] == "a@b.example.com"
    assert b["checks"][0]["last"]["in_scope"] == 10 and b["checks"][0]["pct"] == 100.0 and b["checks"][0]["last"]["snapshot"] == "777"
    q.remove("p", "lh", "s", "t", ids[0])
    assert len(q.find("p", "lh", "s", "t")["checks"]) == 2 and not db.q("select 1 from quality_results where check_id=?", ids[0])
    for bad, msg in ((dict(checks=[{"kind": "fresh", "hours": 1}] * 2), "twice"), (dict(checks=[{"kind": "not_null", "columns": ["no"]}]), "no column"), (dict(checks="x"), "as a list"),
                     (dict(checks=[], schedule="x"), "cron"), (dict(checks=[], webhook="ftp://x"), "Webhook")):
        with pytest.raises(ApiError, match=msg):
            save(**bad)
    assert save([])["checks"] == [] and q.find("p", "lh", "s", "t") is None and not db.q("select 1 from quality_results")
    w["identity"] = None
    with pytest.raises(ApiError, match="identity"):
        save([{"kind": "fresh", "hours": 1}], schedule="0 6 * * *")
    w["write"] = False
    with pytest.raises(ApiError, match="viewer"):
        save([])


def test_older_checks_say_target_instead_of_max_bad(w):
    db.x("insert into quality_tables (project_id, catalog, schema_name, table_name) values ('p', 'lh', 's', 'old')")
    tid = db.q("select id from quality_tables where table_name='old'")[0]["id"]
    db.x("insert into quality_checks (table_id, kind, columns, params, severity) values (?, 'not_null', '[\"id\"]', '{\"max_bad\": 2.5}', 'fail')", tid)
    q.init()
    c = q.find("p", "lh", "s", "old")["checks"][0]
    assert c["params"] == {"target": 97.5} and c["dimension"] == "completeness" and c["weight"] == 2


def test_an_alert_when_it_starts_failing_and_when_its_fine_again(w):
    t = save([{"kind": "not_null", "columns": ["id"]}, {"kind": "unique", "columns": ["id"], "severity": "warn"}], emails="a@b.example.com", webhook="https://x.example/y")

    async def go():
        r = await q.run("p", t["id"], U)
        await asyncio.gather(*q._tasks)
        return r
    w["answers"] = {"count_if": [[10, 10, 10]], "coalesce(sum(n)": [[10, 10]]}
    assert run(go())["state"] == "ok" and not w["told"]
    w["answers"] = {"count_if": [[10, 10, 7]], "coalesce(sum(n)": [[10, 8]]}
    r = run(go())
    assert r["failing"] and r["checks"][0]["found"] == "3 of 10 rows fail (30%)" and r["checks"][0]["pct"] == 70.0 and "again" in r["checks"][1]["found"]
    assert r["score"]["passing"] == 0 and r["score"]["score"] == 75.0
    assert len(w["told"]) == 2 and "checks fail" in w["told"][0][1] and "id has no empty values" in w["told"][0][2] and "unique" not in w["told"][0][2]
    run(go())
    assert len(w["told"]) == 2                                              # (once)
    w["answers"] = {"count_if": [[10, 10, 10]], "coalesce(sum(n)": [[10, 8]]}
    assert run(go())["state"] == "warning" and len(w["told"]) == 4 and "fine again" in w["told"][2][1]
    w["gone"] = True
    assert run(go())["failing"] and q.state(q.find("p", "lh", "s", "t")["checks"]) == "broken" and len(w["told"]) == 6
    with pytest.raises(ApiError, match="no quality checks"):
        run(q.run_lakehouse("p", "lh", "s.other", U))
    assert len(run(q.run_lakehouse("p", "lh", "", U))) == 1
    q.forget_lakehouse("lh")
    assert not q.list_for("p")


def test_checks_read_as_the_workspace_identity_or_the_person(w):
    assert run(q._reader("p", U)).token == "identity"
    w["identity"] = None
    assert run(q._reader("p", U)) is U
    with pytest.raises(ApiError):
        run(q._reader("p", None))


def test_the_schedule(w, monkeypatch):
    t = lambda s: dt.datetime.fromisoformat(s)                              # noqa: E731
    for cron, yes, no in (("15 7 * * *", "2026-11-24 07:15", "2026-11-24 07:16"), ("*/20 * * * *", "2026-11-24 01:40", "2026-11-24 01:41"), ("0 9-17/2 * * 1-5", "2026-11-24 11:00", "2026-11-24 12:00"),
                          ("0 0 * * 7", "2026-11-22 00:00", "2026-11-23 00:00"), ("0 0 1 * 1", "2026-11-23 00:00", "2026-11-24 00:00"), ("0 0 1,15 * *", "2026-11-15 00:00", "2026-11-16 00:00"), ("5/10 * * * *", "2026-11-24 00:25", "2026-11-24 00:20")):
        assert q.due(cron, t(yes)) and not q.due(cron, t(no)), cron
    x, ran = save([{"kind": "fresh", "hours": 1}], schedule="*/5 * * * *"), []

    async def fake(pid, tid, *a, **k):
        ran.append(tid)
    monkeypatch.setattr(q, "run", fake)
    run(q.tick(0, 300))
    assert ran == [x["id"]]                                                 # (once, however many minutes were missed)
    run(q.tick(301, 420))
    assert len(ran) == 1


def test_expressions_and_queries(w, monkeypatch):
    from app import apps
    asked = []

    async def checked(user, pid, sql):
        asked.append((user.token, sql))
        if "other_lh" in sql:
            raise ApiError("An app reads its own workspace's lakehouses only, not other_lh.")
        return sql
    monkeypatch.setattr(apps, "checked", checked)
    u = q.clean({"kind": "unique", "expression": "lower(trim(name))"})
    assert u == {"kind": "unique", "columns": [], "params": {"expression": "lower(trim(name))"}, "severity": "fail", "dimension": "uniqueness", "weight": 2} and q.clean(u) == u
    assert q.describe(u) == "lower(trim(name)) is unique" and q.describe(q.clean({"kind": "sql", "sql": "select 1;"})) == "the query finds no rows: select 1"
    with pytest.raises(ApiError, match="A check reads its own workspace"):
        save([{"kind": "sql", "sql": "SELECT * FROM other_lh.s.t"}])
    t = save([u, {"kind": "not_null", "expression": "nullif(name, 'n/a')", "target": 50}, {"kind": "sql", "sql": "SELECT * FROM lh.s.t WHERE amount < 0"},
              {"kind": "sql", "sql": "SELECT * FROM lh.s.t WHERE amount < 0 AND x = 1", "population": "SELECT * FROM lh.s.t"}])
    assert [x[0] for x in asked[-4:]] == ["t"] * 4                          # checked as the person saving
    w["answers"] = {"GROUP BY lower(trim": [[10, 8]], "nullif": [[10, 10, 6]], "x = 1) AS failures": [[200, 3]], "AS failures": [[None, 3]]}
    r = run(q.run("p", t["id"], U))
    assert [c["found"] for c in r["checks"]] == ["2 of 10 rows are there again (20%)", "4 of 10 rows fail (40%)", "3 rows", "3 of 200 rows fail (1.5%)"]
    assert [c["ok"] for c in r["checks"]] == [False, True, False, False] and [c["pct"] for c in r["checks"]] == [80.0, 60.0, None, 98.5] and r["failing"]
    assert ("identity", "SELECT NULL, (SELECT count(*) FROM (SELECT * FROM lh.s.t WHERE amount < 0) AS failures)") in asked   # again, as it runs
    w["answers"] = {"AS failures": [[None, 0]], "GROUP BY": [[10, 10]], "nullif": [[10, 10, 10]], "x = 1": [[200, 0]]}
    assert run(q.run("p", t["id"], U))["state"] == "ok"


def test_slices_say_where_it_fails(w):
    t = save([{"kind": "not_null", "columns": ["id"], "slice": "region"}])
    w["answers"] = {'cast("region"': [["east", 100, 100], ["west", 50, 10], [None, 5, 5]], "count_if": [[155, 155, 115]]}
    run(q.run("p", t["id"], U))
    last = q.find("p", "lh", "s", "t")["checks"][0]["last"]
    assert [s["slice"] for s in last["slices"]] == ["west", "east", "(empty)"] and last["slices"][0]["pct"] == 20.0


def test_fresh_and_row_counts_are_on_time_shares_and_learn_whats_usual(w):
    t = save([{"kind": "fresh", "columns": ["at"], "hours": 2}, {"kind": "volume"}])
    now = time.time()
    for n in (1000, 1010, 990, 1005, 995):
        w["answers"] = {'max("at")': [[now - 600]], "SELECT count(*) FROM": [[n]]}
        r = run(q.run("p", t["id"], U))
    assert r["checks"][0]["pct"] == 100.0 and "on time in 5 of 5 runs" in r["checks"][0]["found"]
    assert "learning" in q.find("p", "lh", "s", "t")["checks"][1]["history"][1]["text"] and "usual" in r["checks"][1]["found"] or r["checks"][1]["ok"]
    w["answers"] = {'max("at")': [[now - 3 * 3600]], "SELECT count(*) FROM": [[40]]}
    r = run(q.run("p", t["id"], U))
    assert not r["checks"][0]["ok"] and r["checks"][0]["pct"] == round(500 / 6, 4) and "3.0 hours old" in r["checks"][0]["found"]
    assert not r["checks"][1]["ok"] and "40 rows; usual" in r["checks"][1]["found"]
    assert q.band([10] * 4) is None and q.band([100, 100, 100, 100, 100]) == (80.0, 120.0)


def test_a_rule_over_a_query_and_a_reference_keep_failing_rows_for_writers(w, monkeypatch):
    from app import apps

    async def checked(user, pid, sql):
        return sql
    monkeypatch.setattr(apps, "checked", checked)
    t = save([{"kind": "reference", "columns": ["customer_id"], "table": "lh.s.customers", "ref_columns": ["id"]},
              {"kind": "query_rule", "sql": "SELECT order_id, total, lines FROM lh.s.v", "condition": "total = lines"}])
    w["answers"] = {"count(r.__found)": [[100, 97]], "count_if((total = lines) IS NOT NULL)": [[50, 49]], "r.__found IS NULL": [[1, 2]], "NOT coalesce((total = lines)": [[7, 10, 9]]}
    w["cols"] = {"NOT coalesce((total = lines)": ["order_id", "total", "lines"], "r.__found IS NULL": ["id", "customer_id"]}
    r = run(q.run("p", t["id"], U))
    assert [c["pct"] for c in r["checks"]] == [97.0, 98.0]
    c = q.find("p", "lh", "s", "t")["checks"]
    assert c[0]["last"]["snapshot"] == "777" and c[1]["last"]["has_sample"] and not c[0]["last"]["has_sample"]
    got = run(q.failing_rows(U, "p", c[1]["id"]))
    assert got["as_of"] == "run" and got["rows"] == [["7", "10", "9"]]
    w["write"] = False                                                      # (a viewer: the rows failing now, read as them)
    w["answers"]["NOT coalesce((total = lines)"] = [[8, 1, 2]]
    assert run(q.failing_rows(U, "p", c[1]["id"]))["rows"] == [["8", "1", "2"]]
    got = run(q.failing_rows(U, "p", c[0]["id"]))
    assert "FOR VERSION AS OF 777" in sqls(w)[-1] and got["as_of"] == "run"


def test_a_source_database_is_compared_key_by_key(w, monkeypatch):
    monkeypatch.setattr(connections, "get", lambda pid, name, with_secret=False: {"kind": "mssql", "name": name})
    t = save([{"kind": "reconcile", "columns": ["id"], "compare": ["amount", "day"], "other": {"connection": "erp", "sql": "SELECT * FROM x"}, "tolerance": 0.01}])
    w["answers"] = {'SELECT "id", "amount", "day"': [[1, 10.5, dt.date(2026, 1, 1)], [2, 3, dt.date(2026, 1, 2)], [3, 1, None]]}
    w["cols"] = {'SELECT "id", "amount", "day"': ["id", "amount", "day"]}
    seen = []

    def query_sync(c, sql, params, max_rows):
        seen.append(sql)
        return {"columns": ["ID", "Amount", "Day"], "rows": [[1, "10.504", "2026-01-01"], [2, "4", "2026-01-02T00:00:00"], [4, "1", None]], "truncated": False}
    monkeypatch.setattr(connections, "query_sync", query_sync)
    r = run(q.run("p", t["id"], U))["checks"][0]
    assert seen == ["SELECT * FROM x"] and r["pct"] == 25.0 and r["found"] == "3 of 4 keys fail (75%) (1 only here, 1 only there, 1 different)"
    c = q.find("p", "lh", "s", "t")["checks"][0]
    assert c["last"]["extra"] == {"only_here": 1, "only_there": 1, "different": 1}
    rows = run(q.failing_rows(U, "p", c["id"]))
    assert rows["columns"][:3] == ["id", "amount here", "day here"] and sorted(x[-1] for x in rows["rows"]) == ["different", "only here", "only there"]
    # totals per group: the source query is grouped in its own dialect
    t = save([{"kind": "aggregate", "columns": ["day"], "measures": ["sum(amount)"], "other": {"connection": "erp", "sql": "SELECT * FROM x"}}])
    w["answers"] = {'sum("amount") AS "sum_amount"': [[dt.date(2026, 1, 1), 10]]}
    w["cols"] = {'sum("amount") AS "sum_amount"': ["day", "sum_amount"]}
    seen.clear()
    monkeypatch.setattr(connections, "query_sync", lambda c, sql, p, m: seen.append(sql) or {"columns": ["day", "sum_amount"], "rows": [["2026-01-01", "10.00"]], "truncated": False})
    assert run(q.run("p", t["id"], U))["checks"][0]["pct"] == 100.0
    assert seen == ["SELECT [day], sum([amount]) AS [sum_amount] FROM (SELECT * FROM x) src GROUP BY [day]"]
    monkeypatch.setattr(connections, "query_sync", lambda *a: {"columns": ["day"], "rows": [], "truncated": True})
    assert "more than" in run(q.run("p", t["id"], U))["checks"][0]["found"]
    assert qualitycompare.same(qualitycompare._norm("1.005"), qualitycompare._norm(1), {"tolerance_pct": 1})


def test_a_preview_runs_the_check_without_saving_it(w):
    w["answers"] = {"count_if": [[10, 10, 8]], "NOT coalesce": [[5, "x"]]}
    w["cols"] = {"NOT coalesce": ["id", "name"]}
    p = run(q.preview(U, "p", "lh", "s", "t", {"kind": "pattern", "columns": ["name"], "pattern": "^[a-z]+$", "target": 90}))
    assert p["pct"] == 80.0 and not p["ok"] and p["failing_rows"] == {"columns": ["id", "name"], "rows": [["5", "x"]]} and q.find("p", "lh", "s", "t") is None
    w["write"] = False
    with pytest.raises(ApiError, match="viewer"):
        run(q.preview(U, "p", "lh", "s", "t", {"kind": "pattern", "columns": ["name"], "pattern": "a"}))


def test_workspace_definitions_keep_what_a_check_says(w):
    t = save([{"kind": "not_null", "columns": ["id"], "target": 99, "dimension": "accuracy", "weight": 3, "name": "Ids"}])
    assert q.portable(t["checks"][0]) == {"kind": "not_null", "columns": ["id"], "params": {"target": 99.0}, "severity": "fail", "dimension": "accuracy", "weight": 3, "name": "Ids"}
    assert json.dumps(q.portable(t["checks"][0]))


def test_older_results_get_their_percent_from_what_they_found(w):
    t = save([{"kind": "not_null", "columns": ["id"]}])
    cid = t["checks"][0]["id"]
    for text in ("none of 3,400 rows", "12 of 3,400 rows (0.35%)", "2 of 10 rows are there again (20%)", "3 rows", "no rows"):
        db.x("insert into quality_results (table_id, check_id, run, at, ok, value, text) values (?,?,?,?,?,?,?)", t["id"], cid, "r", time.time(), 1, 0, text)
    q.init()
    got = [(r["in_scope"], r["passed"], r["pct"]) for r in db.q("select * from quality_results where check_id=? order by id", cid)]
    assert got == [(3400, 3400, 100.0), (3400, 3388, 99.6471), (10, 8, 80.0), (None, None, None), (None, None, None)]


def test_the_engines_message_without_the_value():
    f = q.without_values
    assert f("Cannot cast 'it's 5000 euro' to INTEGER") == "Cannot cast a value to INTEGER"
    assert "1984" not in f("Value cannot be cast to date: 1984-13-45") and f("Column 'x' cannot be resolved") == "Column 'x' cannot be resolved"
