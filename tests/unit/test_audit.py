"""The audit log."""
import asyncio
import json
import time

import pytest

from app import audit, db, main
from app.auth import User


@pytest.fixture
def a():
    db.init(); audit.init()
    db.x("delete from audit"); db.x("delete from sessions")
    db.x("insert into sessions values (?,?,?,?,?,?,?,?)", "s1", "ann-sub", "ann", "Ann", "", "", 0, 0)
    yield audit
    db.x("delete from audit"); db.x("delete from sessions")


class Route:
    def __init__(self, path):
        self.path = path


def call(method, path, route, params, body=b"", ctype=b"application/x-www-form-urlencoded", status=303, cookie=True, error="", query=b""):
    scope = {"type": "http", "method": method, "path": path, "query_string": query,
             "headers": [(b"content-type", ctype)] + ([(b"cookie", f"{main.auth.COOKIE}=s1".encode())] if cookie else [])}

    async def app(scope, receive, send):
        scope.update(route=Route(route), path_params=params)
        await receive()
        if cookie:                                        # (what current_user does)
            audit.seen(User(sid="s1", sub="ann-sub", username="ann", name="", token=""))
        if error:
            audit.failed(error)
        await send({"type": "http.response.start", "status": status, "headers": []})

    async def receive():
        return {"type": "http.request", "body": body}

    async def send(m):
        pass
    asyncio.run(audit.Middleware(app)(scope, receive, send))


def test_changes_are_noted_with_who_and_what(a):
    call("POST", "/w/p1/members/role", "/w/{pid}/members/role", {"pid": "p1"}, b"member=bob&role=admin&password=hunter2")
    e, = a.entries()
    assert (e["who"], e["sub"], e["action"], e["project_id"], e["ok"]) == ("ann", "ann-sub", "Changed a member's role", "p1", 1)
    assert e["detail"] == {"member": "bob", "role": "admin"}                        # only the fields on the list
    call("POST", "/w/p1/items/delete", "/w/{pid}/items/delete", {"pid": "p1"}, b"ref=query%3A1", error="still used")
    assert not a.entries("p1")[0]["ok"] and a.entries("p1", failed=True)[0]["detail"]["error"] == "still used"
    assert a.entries("p2") == [] and len(a.entries("p1", q="role")) == 1 and a.entries(who="%") == []


def test_what_is_left_out(a):
    for m, r in (("POST", "/w/{pid}/lh/{catalog}/sql"), ("POST", "/account/theme"), ("POST", "/tours/{slug}/start"), ("GET", "/w/{pid}"),
                 ("POST", "/api/v1/pipelines/redeem"), ("POST", "/api/v1/events/{key}"), ("PUT", "/api/v1/pipelines/runs/{run_id}/record")):
        call(m, r, r, {})
    call("POST", "/w/p/queries", "/w/{pid}/queries", {"pid": "p"}, cookie=False)     # nobody
    call("POST", "/w/p/queries", "/w/{pid}/queries", {"pid": "p"}, status=401)
    assert a.entries() == []
    call("GET", "/w/p/lh/l/files/download", "/w/{pid}/lh/{catalog}/files/download", {"pid": "p", "catalog": "l"}, status=200, query=b"path=a.csv")
    assert a.entries()[0]["action"] == "Downloaded a file" and a.entries()[0]["detail"]["path"] == "a.csv"


def test_repeats_are_one_line_and_old_ones_go(a):
    for _ in range(3):
        call("PUT", "/api/v1/workspaces/p/files/n.ipynb", "/api/v1/workspaces/{pid}/files/{name}", {"pid": "p", "name": "n.ipynb"}, b"{}", b"application/json", 200)
    e, = a.entries()
    assert e["n"] == 3 and e["action"] == "Saved a file" and e["target"] == "n.ipynb" and e["via"] == "api"
    a.prune(time.time() + 91 * 86400)
    assert a.entries() == []


def test_csv_runs_nothing(a):
    a.record("=cmd", "s", "studio", "Signed in")
    out = a.to_csv(a.entries(), {}).decode("utf-8-sig")
    assert "'=cmd" in out and out.startswith("time (UTC)")


def test_mcp_tools(a):
    class U:
        username, sub = "bob", "b"
    a.workspace("p9")
    a.tool(U, "delete_query", False, {"workspace": "W", "query_id": 3, "sql": "secret"}, "")
    a.tool(U, "list_tables", True, {}, "")
    a.tool(U, "run_sql", False, {"sql": "select 1"}, "")
    a.tool(U, "eventhouse_sql", False, {"sql": "select 1"}, "")
    e, = a.entries()
    assert (e["action"], e["via"], e["project_id"]) == ("Delete query", "mcp", "p9") and "secret" not in json.dumps(e)
    a.workspace("")


def test_refused_sign_ins(a):
    import time as t
    db.x("delete from audit_signins")
    now = t.time()
    ev = lambda i, err, typed, uid=None, kind="LOGIN_ERROR": {"id": i, "time": now * 1000, "type": kind, "error": err, "userId": uid, "clientId": "studio",
                                                             "ipAddress": "192.0.2.4", "details": {"username": typed}}
    events = [ev("1", "invalid_user_credentials", "ann", "u1"), ev("2", "user_not_found", "hunter2!"), ev("3", "user_not_found", "x@y.example.net"),
              ev("4", "expired_code", "ann", "u1"), ev("5", None, "ann", "u1", "USER_DISABLED_BY_TEMPORARY_LOCKOUT")]
    assert a.signins(events) == 4 and a.signins(events) == 0
    got = {(e["who"], e["action"], e["detail"].get("error")) for e in a.entries()}
    assert got == {("ann", "Sign-in refused", "wrong password or code"), ("someone", "Sign-in refused", "no such person"), ("x@y.example.net", "Sign-in refused", "no such person"),
                   ("ann", "Locked out for a while (too many tries)", None)}
    assert "hunter2" not in json.dumps(a.entries()) and not a.entries()[0]["ok"] and a.entries(via="keycloak")
    assert a.entries("w") == []                               # the platform's: not in any workspace's log
    db.x("delete from audit_signins")


def test_a_made_up_token_is_nobody(a):
    import jwt
    tok = jwt.encode({"sub": "victim", "preferred_username": "victim"}, "x" * 32, algorithm="HS256")

    async def app(scope, receive, send):                          # a cookie route that sends the person to sign in
        scope.update(route=Route("/w/{pid}/delete"), path_params={"pid": "p1"})
        await send({"type": "http.response.start", "status": 307, "headers": []})

    async def receive():
        return {"type": "http.request", "body": b""}

    async def send(m):
        pass
    scope = {"type": "http", "method": "POST", "path": "/w/p1/delete", "query_string": b"", "headers": [(b"authorization", f"Bearer {tok}".encode())]}
    asyncio.run(audit.Middleware(app)(scope, receive, send))
    assert a.entries() == []


def test_renames_show_both_names():
    from app import audit as a, folders, items
    from app.auth import User
    db.init()
    a.init(); items.init(); folders.init()
    db.x("delete from audit")
    u = User(sid="", sub="s", username="ann", name="", token="")
    qid = items.save_query("w", None, "Old", "lakehouse:l", "SELECT 1", u)
    a.renaming()
    items.save_query("w", qid, "Old", "lakehouse:l", "SELECT 2", u)
    assert a.with_renames({"name": "Old"}) == {"name": "Old"}                # saved, not renamed
    items.save_query("w", qid, "New", "lakehouse:l", "SELECT 2", u)
    assert a.with_renames({"name": "New", "ref": "query:1", "new_name": "New", "to": "x"}) == {"ref": "query:1", "old_name": "Old", "new_name": "New"}
    fid = folders.create("w", None, "A")
    folders.rename("w", fid, "B")
    assert a.with_renames({}) == {"renamed": "Old → New; A → B"}
    a.renaming()
    assert a.with_renames({"to": "x"}) == {"to": "x"}                        # the next request's are its own
    # a tool that renames; one that's refused says nothing happened
    a.renamed("x", "y")
    a.tool(u, "rename_item", False, {"workspace": "w", "name": "x", "new_name": "y"})
    a.tool(u, "rename_item", False, {"workspace": "w", "name": "x", "new_name": "y"}, "no")
    d = [(r["ok"], __import__("json").loads(r["detail"])) for r in db.q("select * from audit order by id")]
    assert d[0] == (1, {"workspace": "w", "old_name": "x", "new_name": "y"}) and d[1][0] == 0 and d[1][1]["error"] == "no" and "old_name" not in d[1][1]


# ── kinds of entries ──
def test_what_an_action_is():
    k = audit.kind_of
    for action in ("Read through the OData feed", "Downloaded query results", "Read unmasked private data", "Export query result", "Previewed a visual query", "Read data in an app"):
        assert k(action) == "read", action
    for action in ("Added a member", "Shared an item", "Share table", "Changed row and column security", "Created an access token", "Signed in", "Signed in: Excel add-in", "Put a person in a group",
                   "Let an app call a function", "Set the private data policy", "Subscribed to a data product", "Save table security"):
        assert k(action) == "access", action
    for action in ("Dropped a table", "Changed a data product", "Ran a pipeline", "Deleted a workspace as platform admin", "Something nobody named yet", "Write notebook", "Took an alert"):
        assert k(action) == "change", action
    assert k("Formatted a query") == k("Drafted quality checks with AI") == ""                       # (nothing read, nothing changed)
    assert k("POST /members") == k(audit.NAMES["POST /members"]) == "access"                         # (older entries: by address)


def test_kinds_are_chosen_in_the_query_so_pages_add_up(a, monkeypatch):
    monkeypatch.setattr(audit, "PAGE", 2)
    for i, action in enumerate(("Dropped a table", "Read data in an app", "Added a member", "Brand new thing", "Formatted a query") * 3):
        audit.record("ann", "u1", "studio", action, "p", f"t{i}")
    audit.record("ann", "u1", "studio", "Signed in")
    seen = [e["action"] for p in range(3) for e in audit.entries(kind="change", page=p, limit=2)]
    assert len(seen) == 6 and set(seen) == {"Dropped a table", "Brand new thing"} and [e["action"] for e in audit.entries(kind="change", limit=99)] == seen
    n = {k: len(audit.entries(kind=k, limit=99)) for k in ("", *audit.KINDS, "nonsense")}
    assert n == {"": 16, "read": 3, "change": 6, "access": 4, "nonsense": 16}
    assert len(audit.entries(sign_ins=False, limit=99)) == 15 and audit.signed() == 1


def test_an_entry_names_its_table_in_full():
    e = lambda target, **d: audit.on({"target": target, "detail": d}, {"sales"})                     # noqa: E731
    assert e("sales", schema="gold", table="orders", kind="rule") == ("sales.gold.orders", [("kind", "rule")])
    assert e("sales / gold / orders") == ("sales.gold.orders", []) and e("report / 3") == ("report / 3", [])
    assert e("", table="sales.gold.orders", keep_days="3") == ("sales.gold.orders", [("keep days", "3")])
    assert e("76", error="no") == ("#76", []) and e("", format="xlsx") == ("", [("format", "xlsx")])
