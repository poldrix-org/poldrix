"""Row and column security: rules, who sees what, and the catalog's guard."""
import asyncio
import base64
import json
import os

import pytest

from app import catalogguard as cg, config, db, lakefiles, services as svc, tablesecurity as ts
from app.auth import User
from app.services import ApiError

U = User(sid="", sub="u", username="u", name="", token="t")
run = asyncio.run
TYPES = {"region": "varchar", "salary": "decimal(10,2)", "born": "date", "email": "varchar", 'a"b': "varchar"}
M = {"oidc~v1", "oidc~v2", "oidc~c", "oidc~a"}
ROLES = {"oidc~v1": "viewer", "oidc~v2": "viewer", "oidc~c": "contributor", "oidc~a": "admin", "oidc~mem": "member", "oidc~odd": ""}


def test_rules_are_checked():
    d = ts.clean({"rows": [{"people": ["v1"], "filter": "region = 'north'"}, {"people": ["*", "v2"], "filter": "lower(email) = {{ email }}"}, {"people": [], "filter": ""}],
                  "columns": [{"column": "salary", "mask": "null", "except": ["oidc~v1"]}, {"column": ""}]}, TYPES, M)
    assert d == {"rows": [{"people": ["oidc~v1"], "filter": "region = 'north'"}, {"people": ["*"], "filter": "lower(email) = {{ email }}"}], "columns": [{"column": "salary", "mask": "null", "except": ["oidc~v1"]}]}
    for bad, msg in (({"rows": [{"people": ["zz"], "filter": "x"}]}, "members"), ({"rows": [{"people": [], "filter": "x = 1"}]}, "needs people"), ({"rows": [{"people": ["*"], "filter": "region in (select 1)"}]}, "can't be in"),
                     ({"rows": [{"people": ["*"], "filter": "1=1) or (1=1"}]}, "brackets|quotes"), ({"rows": [{"people": ["*"], "filter": "a -- b"}]}, "comments"), ({"rows": [{"people": ["*"], "filter": ""}]}, "expression"),
                     ({"columns": [{"column": "no"}]}, "no column"), ({"columns": [{"column": "salary", "mask": "redact"}]}, "for text"), ({"columns": [{"column": "region", "mask": "year"}]}, "for dates"),
                     ({"columns": [{"column": "region", "mask": "sha"}]}, "A mask is"), ({"columns": [{"column": "region"}, {"column": "region"}]}, "twice")):
        with pytest.raises(ApiError, match=msg):
            ts.clean(bad, TYPES, M)
    assert ts.expression('a"b', "last4", "varchar") == "CAST(CASE WHEN length(\"a\"\"b\") > 4 THEN '***' || substr(\"a\"\"b\", -4) ELSE '***' END AS varchar)"
    assert ts.filled("e = {{ email }} or u = {{username}}", {"email": "O'Neil@X.example.net"}) == "e = 'o''neil@x.example.net' or u = ''"


def test_a_quoted_placeholder_is_taken_as_meant():
    """'{{ email }}' as people write it: the placeholder is a quoted value already, so the quotes go (else Trino reads ''a@b.c'')."""
    d = ts.clean({"rows": [{"people": ["*"], "filter": "manager = '{{ email }}' or owner = \"{{username}}\" or region = 'north'"}]}, TYPES, M)
    assert d["rows"][0]["filter"] == "manager = {{ email }} or owner = {{username}} or region = 'north'"
    assert ts.filled(d["rows"][0]["filter"], {"email": "a@b.c", "username": "a"}) == "manager = 'a@b.c' or owner = 'a' or region = 'north'"


def test_who_sees_what():
    d = {"rows": [{"people": ["oidc~v1"], "filter": "region = 'north'"}, {"people": ["*"], "filter": "email = {{ email }}"}], "columns": [{"column": "salary", "mask": "null", "except": ["oidc~v2"]}]}
    r = ts.resolve(d, TYPES, ROLES, {"oidc~v1": {"email": "v1@x.example.net"}}, ["identity"])
    assert r["exempt"] == ["a", "c", "identity", "mem"]
    assert r["users"]["v1"]["rows"] == ["(region = 'north') OR (email = 'v1@x.example.net')"] and "salary" in r["users"]["v1"]["masks"] and r["users"]["v2"]["masks"] == {} and r["users"]["odd"]["rows"] == ["(email = '')"]
    assert r["default"]["rows"] == ["false"] and r["default"]["masks"] == {"salary": "CAST(NULL AS decimal(10,2))"}
    r = ts.resolve({**d, "rows": d["rows"][:1]}, TYPES, ROLES, {}, [])
    assert r["users"]["v2"]["rows"] == ["false"]                             # rules, but none for this one: no rows
    assert ts.resolve({"rows": [], "columns": d["columns"]}, TYPES, ROLES, {}, [])["users"]["v1"]["rows"] == []


@pytest.fixture
def w(monkeypatch, tmp_path):
    db.init()
    ts.init()
    db.x("delete from table_security")
    db.x("delete from lakehouses where catalog='lh'")
    st = {"roles": dict(ROLES), "sql": []}

    async def roles(user, pid):
        return st["roles"]

    async def ops():
        return U

    async def known(user):
        return [{"id": "oidc~v1", "email": "v1@x.example.net"}]

    async def require(user, pid, act, what):
        if st.get("denied"):
            raise ApiError("not an admin")

    async def describe(user, *a):
        return [{"name": k, "type": v} for k, v in TYPES.items()]

    async def run_sql(user, sql, **k):
        st["sql"].append(sql)
        return [], []

    async def wait(*a):
        pass
    for n, f in (("roles", roles), ("_ops", ops), ("known_users", known), ("require", require), ("describe", describe), ("run_sql", run_sql)):
        monkeypatch.setattr(svc, n, f)
    monkeypatch.setattr(ts, "_wait_opa", wait)
    monkeypatch.setattr(lakefiles, "project_of", lambda c: "p" if c == "lh" else None)
    monkeypatch.setattr(config, "OPA_DATA_FILE", str(tmp_path / "poldrix" / "data.json"))
    db.x("insert into lakehouses (catalog, warehouse_id, project_id, warehouse_name) values ('lh', '0f0f0f0f-0000-4000-8000-000000000001', 'p', 'lh')")
    st["file"] = lambda: json.load(open(config.OPA_DATA_FILE))
    yield st
    db.x("delete from table_security")
    db.x("delete from lakehouses where catalog='lh'")


D = {"rows": [{"people": ["v1"], "filter": "region = 'north'"}], "columns": [{"column": "salary", "mask": "null"}]}


def test_saved_worked_out_and_kept_up_to_date(w):
    run(ts.save(U, "p", "lh", "S", "T", D))
    x = w["file"]()["security"]["lh"]["s"]["t"]
    assert x["users"]["v1"]["rows"] == ["(region = 'north')"] and x["exempt"][:2] == [config.OPS_SUB, svc.TRINO_PRINCIPAL[5:]] or "c" in x["exempt"]
    assert any("TYPE VALIDATE" in s and "region = 'north'" in s for s in w["sql"]) and w["file"]()["guard"]["warehouses"] == {"0f0f0f0f-0000-4000-8000-000000000001": "lh"}
    w["roles"]["oidc~c"] = "viewer"                                          # no contributor any more
    run(ts.members_changed("p"))
    x = w["file"]()["security"]["lh"]["s"]["t"]
    assert "c" not in x["exempt"] and x["users"]["c"]["rows"] == ["false"]
    assert run(ts.refresh()) is False
    db.x("update table_security set resolved=''")                            # not worked out: nobody sees anything
    svc.write_opa_data()
    assert w["file"]()["security"]["lh"]["s"]["t"] == ts.NOBODY
    for a, msg in ((("p", "other", "s", "t", D), "Not a lakehouse"), (("p", "lh", "s", "t", {"rows": [{"people": ["zz"], "filter": "x"}]}), "members")):
        with pytest.raises(ApiError, match=msg):
            run(ts.save(U, *a))
    del w["roles"]["oidc~v1"]                                                # somebody in a rule left
    d = ts.get("p", "lh", "s", "t")["definition"]
    run(ts.save(U, "p", "lh", "s", "t", {**d, "columns": [{"column": "email", "mask": "redact"}]}))
    with pytest.raises(ApiError, match="members"):
        run(ts.save(U, "p", "lh", "s", "t", {**d, "rows": [{"people": ["never"], "filter": "true"}]}))
    w["denied"] = True
    with pytest.raises(ApiError, match="admin"):
        run(ts.save(U, "p", "lh", "s", "t", {}))
    w["denied"] = False
    run(ts.save(U, "p", "lh", "s", "t", {}))
    assert w["file"]()["security"] == {} and ts.list_for("p") == []


def tok(sub, kind="Bearer"):
    b = lambda d: base64.urlsafe_b64encode(json.dumps(d).encode()).decode().rstrip("=")     # noqa: E731
    return [f"{kind} {b({'alg': 'RS256'})}.{b({'sub': sub})}.sig"]


def test_the_catalogs_guard():
    W = "0f0f0f0f-0000-4000-8000-000000000001"
    d = {"security": {"lh": {"s": {"t": {"exempt": ["c", "identity"], "users": {}, "default": {}}}}}, "guard": {"warehouses": {W: "lh"}, "services": ["trino"]}}
    base = f"/catalog/v1/{W}"
    no = lambda uri, who="v1", auth=None: bool(cg.refused(d, "GET", uri, tok(who) if auth is None else auth))          # noqa: E731
    T = f"{base}/namespaces/s/tables/t"
    assert no(T) and no(T + "?snapshots=all") and no(T + "/credentials") and no(T.upper().replace("CATALOG", "catalog").replace("NAMESPACES", "namespaces").replace("TABLES", "tables"))
    for who in ("c", "identity", "trino"):
        assert not no(T, who)
    for uri in (f"{base}/namespaces", f"{base}/namespaces/s", f"{base}/namespaces/s/tables?pageSize=1", f"{base}/namespaces/s/tables/other", f"{base}/namespaces/s/tables/other/credentials", "/catalog/v1/config?warehouse=p/lh",
                f"{base}/namespaces/s/views/v", f"/catalog/v1/{'1' * 8}-0000-4000-8000-000000000009/namespaces/s/tables/t"):
        assert not no(uri), uri
    # however it's written
    for wid in (W.replace("-", ""), W.upper(), "{" + W + "}", "urn:uuid:" + W, W.replace("0f", "%30f", 1)):
        assert no(f"/catalog/v1/{wid}/namespaces/s/tables/t"), wid
    for uri in (f"{base}/namespaces/%73/tables/%74", f"{base}/namespaces/s/t%61bles/t", f"{base}/namespaces/s//tables/t", f"{base}/namespaces/s/tables/x%2F..%2Ft", f"{base}/namespaces/s/tables/../tables/t", f"{base}/namespaces/s/tables/t/",
                f"{base}/namespaces/s/tables/t/plan", f"{base}/transactions/commit", f"{base}/tables/rename", f"/catalog/v1/signer/{W}/tabular-id/x/v1/aws/s3/sign", f"{base}/namespaces/s/tables/a+b", f"{base}/namespaces/s/register", f"{base}/v1/aws/s3/sign"):
        assert no(uri), uri
    assert no("/catalog/v1/aws/s3/sign") and not no("/catalog/v1/aws/s3/sign", "c")
    # who: not to be told, two of them, or none
    for auth in ([], tok("c") + tok("v1"), ["Basic abc"], ["Bearer a.b.c"], ["Bearer x"]):
        assert no(T, auth=auth), auth
    assert not no(f"{base}/namespaces/s/tables/other", auth=[]) and not cg.refused({"security": {}}, "GET", T, [])


def test_the_guards_data(tmp_path, monkeypatch):
    f = tmp_path / "d.json"
    monkeypatch.setattr(cg, "DATA", str(f))
    monkeypatch.setattr(cg, "_seen", {"at": None, "data": {}})
    with pytest.raises(OSError):
        cg.data()
    f.write_text('{"a": 1}')
    assert cg.data() == {"a": 1}
    g = tmp_path / "n"
    g.write_text('{"a": 2}')
    os.replace(g, f)
    assert cg.data() == {"a": 2}


def test_what_a_person_has_left_of_a_table(w):
    """The data agent is told this (agents._limits): masked columns hold no real values for the asker."""
    from app import sharing
    sharing.init()                                                           # (saving reads the table's shares)
    run(ts.save(U, "p", "lh", "s", "t", {"rows": [{"people": ["v1"], "filter": "region = 'north'"}],
                                          "columns": [{"column": "salary", "mask": "null", "except": ["oidc~v2"]}, {"column": "email", "mask": "last4"}]}))
    lim = ts.for_person("oidc~v1", "lh.s.t")
    assert {k: v for k, v in lim.items() if k != "why"} == {"rows": True, "masked": {"salary": "empty", "email": "the last four characters (text)"}}
    assert "rows: the table's own row rules (its workspace's admins)" in lim["why"] and "salary: masked by the table's own rules (its workspace's admins)" in lim["why"]
    assert {k: v for k, v in ts.for_person("v2", "LH.S.T").items() if k != "why"} == {"rows": True, "masked": {"email": "the last four characters (text)"}}      # (no rule of theirs: no rows)
    assert ts.for_person("oidc~c", "lh.s.t") is None and ts.for_person("oidc~v1", "lh.s.other") is None              # (a contributor; a table without rules)
    from app import agents
    text = agents._limits(User(sid="", sub="v1", username="v1", name="", token="t"), ["lh.s.t", "lh.s.other"])
    assert "lh.s.t: only some of its rows" in text and "salary (shows empty)" in text and "don't sort, rank, total" in text and "lh.s.other" not in text
    assert agents._limits(User(sid="", sub="c", username="c", name="", token="t"), ["lh.s.t"]) == ""


def test_an_agent_doesnt_rank_by_what_is_masked():
    from app import agents
    m = {"revenue_90d", "phone_number"}
    assert agents.masked_use("SELECT customer_name, revenue_90d FROM t ORDER BY revenue_90d DESC LIMIT 5", m) == ["revenue_90d"]
    assert agents.masked_use("SELECT sales_territory, sum(revenue_90d) AS r FROM t GROUP BY 1", m) == ["revenue_90d"]
    assert agents.masked_use("SELECT * FROM t WHERE revenue_90d > 1000", m) == ["revenue_90d"]
    assert agents.masked_use("SELECT customer_name, rank() OVER (ORDER BY revenue_90d) FROM t", m) == ["revenue_90d"]
    assert agents.masked_use("SELECT customer_name, phone_number, revenue_90d FROM t ORDER BY customer_name", m) == []   # (shown, not used)
    assert agents.masked_use("SELECT 1 FROM t ORDER BY revenue_90d", set()) == [] and agents.masked_use("not sql ((", m) == []


def test_masks_that_fit_the_data():
    """An e-mail address keeps its first letter and domain, an IP address its network; empty stays empty; each kind of private
    data gets the mask that fits it suggested, and only masks that fit a column's type are offered."""
    e = ts.expression("contact_email", "email", "varchar")
    assert "substr(\"contact_email\", 1, 1) || '***' || substr(\"contact_email\", strpos(\"contact_email\", '@'))" in e and "IS NULL THEN NULL" in e
    i = ts.expression("client_ip", "ipnet", "varchar")
    assert r"regexp_replace(\"client_ip\", '\.\d{1,3}$', '.x')".replace("\\\"", '"') in i and "regexp_extract" in i
    with pytest.raises(ApiError, match="for text"):
        ts.expression("n", "email", "integer")
    assert [ts.suggested(k, "varchar") for k in ("email", "ip", "phone", "card", "name", "address")] == ["email", "ipnet", "last4", "last4", "redact", "redact"]
    assert ts.suggested("birth", "date") == "year" and ts.suggested("birth", "varchar") == "redact" and ts.suggested("email", "bigint") == "null"
    assert ts.fits("ipnet", "varchar(45)") and not ts.fits("year", "varchar") and ts.fits("null", "decimal(18,2)")


def test_one_tables_rules_that_dont_work_out_leave_the_others(w, monkeypatch):
    run(ts.save(U, "p", "lh", "s", "a", {"rows": [], "columns": [{"column": "email", "mask": "redact"}]}))
    run(ts.save(U, "p", "lh", "s", "b", D))
    run(ts.save(U, "p", "lh", "s", "z", D))
    db.x("update table_security set types=? where table_name='a'", json.dumps({**TYPES, "email": "bigint"}))      # (another type since)
    db.x("update table_security set definition='{\"rows\": 5}' where table_name='b'")
    w["roles"]["oidc~c"] = "viewer"
    run(ts.refresh())
    x = w["file"]()["security"]["lh"]["s"]
    assert x["a"]["users"]["v1"]["masks"]["email"] == "CAST(NULL AS bigint)"                # (its mask is for text: nothing shows)
    assert x["b"]["users"]["v1"]["rows"] == ["(false)"] and x["b"]["default"]["rows"] == ["false"] and "c" not in x["b"]["exempt"]
    assert x["z"]["users"]["v1"]["rows"] == ["(region = 'north')"] and "c" not in x["z"]["exempt"]

    async def away(user, pid):
        raise ApiError("away")
    monkeypatch.setattr(svc, "roles", away)
    with pytest.raises(ApiError, match="away"):
        run(ts.refresh())


def test_a_workspace_that_cant_be_read_leaves_the_others(w, monkeypatch):
    from app import sharing
    for t in ("a", "b"):
        run(ts.save(U, "p", "lh", "s", t, D))
    monkeypatch.setattr(ts, "_view_readers", lambda c, s, t: ["gone", "sub"] if t == "a" else [])

    async def readers(ops, pid):
        if pid == "gone":
            raise ApiError("404")
        return {"oidc~s1"}
    monkeypatch.setattr(sharing, "readers", readers)
    w["roles"]["oidc~c"] = "viewer"
    run(ts.refresh())
    x = w["file"]()["security"]["lh"]["s"]
    assert "c" not in x["a"]["exempt"] and "c" not in x["b"]["exempt"] and x["a"]["users"]["s1"]["rows"] == ["false"]
    monkeypatch.setattr(sharing, "of_table", lambda *a: 1 / 0)
    run(ts.refresh())                                                        # (closed for its viewers, whatever it is)
    assert w["file"]()["security"]["lh"]["s"]["b"]["users"]["v1"]["rows"] == ["(false)"]
