"""A workspace a person reaches only through a table shared with them (or a shortcut's source) is in Lakekeeper's list for
them, but none of its items, jobs or metadata are theirs: deployment pipelines over it, its background jobs, its glossary
columns, domain health, product subscriptions and broken subscriptions stay hidden.
A member of the workspace still sees all of it."""
import asyncio
import base64
import json
import time

import pytest

from app import auth, datagov, db, dataroles, definitions as df, deployments, jobs, mcp_server as M, services as svc
from app.services import ApiError

MINE, SRC = "w-mine", "w-src"            # P has a role in MINE; SRC shares a table with MINE: in P's Lakekeeper list, no role


def _user(sub):
    claims = base64.urlsafe_b64encode(json.dumps({"sub": sub, "groups": []}).encode()).decode().rstrip("=")
    return auth.User(sid="s", sub=sub, username=sub, name=sub, token=f"x.{claims}.y")


P, MEMBER = _user("p"), _user("m")      # MEMBER: a role in both


@pytest.fixture
def platform(monkeypatch):
    roles = {MINE: {"oidc~p": "contributor", "oidc~m": "contributor"}, SRC: {"oidc~m": "contributor", "oidc~bob": "admin"}}

    async def workspaces(user):
        return [{"project-id": MINE, "project-name": "Sales [dev]"}, {"project-id": SRC, "project-name": "Sales"}]

    async def workspace_roles(pid):
        return roles[pid]

    async def role_of(user, pid):
        return roles[pid].get(user.lakekeeper_id, "")

    async def allowed(user, pid):
        return {"create_warehouse"} if role_of_now(user, pid) else set()

    def role_of_now(user, pid):
        return roles[pid].get(user.lakekeeper_id, "")

    async def lakehouses(user, pid):
        return []
    monkeypatch.setattr(svc, "workspaces", workspaces)
    monkeypatch.setattr(dataroles, "workspace_roles", workspace_roles)
    monkeypatch.setattr(dataroles, "role_of", role_of)
    monkeypatch.setattr(svc, "allowed", allowed)
    monkeypatch.setattr(svc, "lakehouses", lakehouses)
    from app import nbstore
    monkeypatch.setattr(nbstore, "workspaces", workspaces)
    return roles


# ── deployment pipelines ──────────────────────────────────────────────────────────────────────────────────────────────
@pytest.fixture
def pipeline(platform, monkeypatch):
    deployments.init()
    did = db.x("insert into deployments (name, stages, maps, created_by, at) values (?,?,?,?,?)", "Sales flow",
               json.dumps([{"pid": MINE, "label": "Development"}, {"pid": SRC, "label": "Production"}]), "{}", "bob", time.time())
    items = {MINE: {"notebooks/x.ipynb": b'{"cells": ["mine"]}'}, SRC: {"notebooks/x.ipynb": b'{"cells": ["their secret"]}',
                                                                        "files/creds.txt": b"password=hunter2"}}
    read = []

    async def export(user, pid, items_only=False):
        read.append(pid)
        return dict(items[pid]), []
    monkeypatch.setattr(df, "export", export)
    applied = []

    async def apply(user, pid, name, files, drop, **kw):
        applied.append(pid)
        return [{"path": p, "ok": True} for p in files]
    monkeypatch.setattr(df, "apply", apply)
    yield {"id": did, "read": read, "applied": applied}
    db.x("delete from deployments where id=?", did)
    db.x("delete from deployment_runs where deployment_id=?", did)


def test_a_share_only_person_doesnt_see_a_deployment_pipelines_stage(pipeline):
    got = next(d for d in asyncio.run(deployments.list_for(P)) if d["id"] == pipeline["id"])     # (MINE is a stage: listed)
    assert [s["name"] for s in got["stages"]] == ["Sales [dev]", None] and got["stages"][1]["pid"] == ""


def test_a_share_only_person_cant_compare_or_deploy_another_workspaces_stage(pipeline):
    for call in (lambda: deployments.compare(P, pipeline["id"], 0),
                 lambda: deployments.diff(P, pipeline["id"], 0, "files/creds.txt"),
                 lambda: deployments.deploy(P, pipeline["id"], 0, ["files/creds.txt"])):
        with pytest.raises(ApiError):
            asyncio.run(call())
    assert SRC not in pipeline["read"] and pipeline["applied"] == []


def test_the_mcp_tools_refuse_the_stage_too(pipeline):
    with M.acting_as(P):
        listed = next(d for d in asyncio.run(M.list_deployments())["deployments"] if d["id"] == pipeline["id"])
        assert [s["workspace"] for s in listed["stages"]] == ["Sales [dev]", None] and SRC not in json.dumps(listed)
        for call in (lambda: M.compare_stages(pipeline["id"], 0, diff_of="files/creds.txt"),
                     lambda: M.compare_stages(pipeline["id"], 0),
                     lambda: M.deploy_items(pipeline["id"], ["files/creds.txt"])):
            with pytest.raises((M.ToolError, ApiError)):
                asyncio.run(call())
    assert SRC not in pipeline["read"] and pipeline["applied"] == []


def test_compare_needs_a_role_in_both_stages_even_when_the_roles_cant_be_listed(pipeline, monkeypatch):
    """my_workspaces keeps a workspace whose roles couldn't be read; compare asks for a role in each stage itself."""
    async def workspace_roles(pid):
        raise RuntimeError("lakekeeper down")
    monkeypatch.setattr(dataroles, "workspace_roles", workspace_roles)
    with pytest.raises(ApiError, match="need a role in Sales"):
        asyncio.run(deployments.compare(P, pipeline["id"], 0))
    assert SRC not in pipeline["read"]


def test_a_member_of_both_stages_compares_and_deploys(pipeline):
    got = next(d for d in asyncio.run(deployments.list_for(MEMBER)) if d["id"] == pipeline["id"])
    assert [s["name"] for s in got["stages"]] == ["Sales [dev]", "Sales"]
    c = asyncio.run(deployments.compare(MEMBER, pipeline["id"], 0))
    assert {r["path"]: r["change"] for r in c["rows"]}["notebooks/x.ipynb"] == "changed"
    lines = asyncio.run(deployments.diff(MEMBER, pipeline["id"], 0, "notebooks/x.ipynb"))
    assert any("their secret" in t for _, t in lines)
    log = asyncio.run(deployments.deploy(MEMBER, pipeline["id"], 0, ["notebooks/x.ipynb"]))
    assert log == [{"path": "notebooks/x.ipynb", "ok": True}] and pipeline["applied"] == [SRC]


# ── background jobs ───────────────────────────────────────────────────────────────────────────────────────────────────
@pytest.fixture
def job(platform):
    jobs.init()
    jid = db.x("insert into jobs (project_id, kind, title, url, status, message, who, started, finished) values (?,?,?,?,?,?,?,?,?)",
               SRC, "download", "Download secrets.csv", "/x", "failed", "https://host/secrets.csv?sig=abc: 403", "bob",
               time.time() - 5, time.time())
    yield jid
    db.x("delete from jobs where id=?", jid)


def test_a_share_only_person_cant_read_the_workspaces_jobs(job):
    with M.acting_as(P):
        with pytest.raises(M.ToolError, match="no such job"):
            asyncio.run(M.get_job(job))


def test_a_member_reads_the_workspaces_jobs(job):
    with M.acting_as(MEMBER):
        got = asyncio.run(M.get_job(job))
    assert got["job"] == job and got["status"] == "failed"


# ── governance metadata ───────────────────────────────────────────────────────────────────────────────────────────────
@pytest.fixture
def gov(platform, monkeypatch):
    datagov.init()
    seen = {}
    monkeypatch.setattr(datagov, "terms", lambda did="", q="": [{"id": 1, "name": "Revenue", "definition": "", "synonyms": "",
                                                                 "status": "approved", "domain_id": None}])
    monkeypatch.setattr(datagov, "term_uses", lambda tid: [{"pid": MINE, "catalog": "sales_dev", "schema": "gold", "table": "t", "col": "amount"},
                                                           {"pid": SRC, "catalog": "sales", "schema": "gold", "table": "secret_t", "col": "amount"}])
    monkeypatch.setattr(datagov, "table_domain", lambda pid, ref: None)
    monkeypatch.setattr(datagov, "domains", lambda: [{"id": 9, "name": "Sales", "description": "", "owners": [], "stewards": []}])
    monkeypatch.setattr(datagov, "may_view_domain", lambda user, d: False)

    async def names(pid=None):
        return {MINE: "Sales [dev]", SRC: "Sales"}

    async def health(did, names, known=None, only=None):
        seen["health_only"] = only
        return {p: {"tables": 1, "described": 0, "owned": 0, "certified": 0, "expired": 0, "problems": []}
                for p in (MINE, SRC) if only is None or p in only}

    async def todo(user, names, known=None):
        return []

    async def share_todo(user, names, **kw):
        return {"shares": [], "products": []}
    monkeypatch.setattr(datagov, "workspace_names", names)
    monkeypatch.setattr(datagov, "domain_health", health)
    monkeypatch.setattr(datagov, "todo", todo)
    monkeypatch.setattr(M.sharing, "todo", share_todo)
    from app import productsubs, productwarranty
    monkeypatch.setattr(productwarranty, "to_do", lambda user: [])

    def broken(pids):
        seen["broken"] = list(pids)
        return [{"sub": {"to_pid": p, "lakehouse": "lh"}, "product": f"Product of {p}", "missing": ["Base"]} for p in pids]

    def of_workspaces(pids, statuses=None):
        seen["subs"] = list(pids)
        return []
    monkeypatch.setattr(productsubs, "broken", broken)
    monkeypatch.setattr(productsubs, "of_workspaces", of_workspaces)
    return seen


def test_a_share_only_person_sees_none_of_the_workspaces_governance_metadata(gov):
    with M.acting_as(P):
        cols = asyncio.run(M.search_glossary())["terms"][0]["columns"]
        doms = asyncio.run(M.list_domains())["domains"]
        asyncio.run(M.list_product_subscriptions())
        todo = asyncio.run(M.governance_todo())
    assert cols == ["sales_dev.gold.t.amount"]
    assert gov["health_only"] == {MINE} and doms[0]["workspaces"] == ["Sales [dev]"]
    assert gov["subs"] == [MINE]
    assert gov["broken"] == [MINE] and [b["workspace"] for b in todo["broken_subscriptions"]] == ["Sales [dev]"]


def test_a_member_sees_the_workspaces_governance_metadata(gov):
    with M.acting_as(MEMBER):
        cols = asyncio.run(M.search_glossary())["terms"][0]["columns"]
        doms = asyncio.run(M.list_domains())["domains"]
        asyncio.run(M.list_product_subscriptions())
        asyncio.run(M.governance_todo())
    assert cols == ["sales_dev.gold.t.amount", "sales.gold.secret_t.amount"]
    assert gov["health_only"] == {MINE, SRC} and sorted(doms[0]["workspaces"]) == ["Sales", "Sales [dev]"]
    assert sorted(gov["subs"]) == [MINE, SRC] and sorted(gov["broken"]) == [MINE, SRC]


def test_the_governance_pages_open_only_the_workspaces_with_a_role(platform):
    from app.web import governance as g
    assert asyncio.run(g._member_of(P)) == {MINE}
    assert asyncio.run(g._member_of(MEMBER)) == {MINE, SRC}


# ── sharing out: only to a workspace the person has a role in ────────────────────────────────────────────────────────
def test_sharing_out_needs_a_role_in_the_target(platform, monkeypatch):
    from app import connections
    connections.init()
    platform[MINE]["oidc~p"] = "admin"

    async def require(user, pid, perm, what=""):
        if platform[pid].get(user.lakekeeper_id) != "admin":
            raise ApiError("admins only")
    monkeypatch.setattr(svc, "require", require)
    db.x("delete from connections where project_id=? and name=?", MINE, "shop-db")
    db.x("insert into connections values (?,?,?,?,?,?,?,?,?,?,?)", MINE, "shop-db", "postgres", "db.local", 5432, "shop", "shop",
         "", "", time.time(), "p")
    try:
        with pytest.raises(ApiError, match="Pick a workspace you're in"):
            asyncio.run(connections.share(P, MINE, "shop-db", SRC))          # SRC: only reached through a shared table
        platform[SRC]["oidc~p"] = "viewer"                                    # a role there: allowed
        asyncio.run(connections.share(P, MINE, "shop-db", SRC))
    finally:
        db.x("delete from connections where project_id=? and name=?", MINE, "shop-db")
