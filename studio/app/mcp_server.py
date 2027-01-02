"""The Poldrix MCP server: the whole platform as tools, at https://<domain>/mcp.

Streamable HTTP (stateless, JSON responses). Every request carries a bearer token: a Studio
personal access token (poldrix_pat_..., Studio > Access tokens) or a Keycloak access token. Tools
run as that person, through the same code paths as Studio's pages, so Lakekeeper/OpenFGA,
Trino/OPA, Superset and workspace roles decide what they may see and change; the MCP server
grants nothing by itself.

Naming follows Fabric: workspaces hold lakehouses (tables + Files), notebooks, pipelines,
SQL queries, reports, eventstreams + the eventhouse, alerts, connections, mirrors, an
environment and ML experiments/models. A workspace is named by its id or its name;
lakehouse names are global.
"""
import asyncio
import base64
import contextlib
import contextvars
import decimal
import functools
import ipaddress
import html
import json
import re
import time
import urllib.parse
import uuid
from datetime import datetime, timezone
from urllib.parse import urljoin, urlparse

import httpx
from fastapi import HTTPException
from mcp.server.mcpserver import MCPServer
from mcp.server.mcpserver.exceptions import ToolError
from mcp.server.transport_security import TransportSecuritySettings
from mcp.types import ToolAnnotations

from . import limits, sqldb
from . import (alerts, audit, datagov, wsevents, bundle, chartalerts, config, eventkeys, kafkakeys, filesql, history, connections as cn, db, folders, gitsync, items as itm, jobs, localgit, lakefiles, deployments, dropped, mailer, maintenance, marks, ml, modeling, ossie, procedures, sharing, nbstore, overview, pipelines as pl, privatedata, retention, scoring, quality, recycle, scorecards, semantic, shortcuts, storageuse, streamrules, subs, tablesecurity, triggers, udf, variables,
               realtime as rt, reports as rpt, samples, services as svc, tokens)
from .auth import User
from .services import ApiError
from . import aidocs

INSTRUCTIONS = """poldrix is a self-hosted data platform (its features map to Microsoft Fabric's). Everything runs as the person
whose token you use, with their workspace roles. Start with list_workspaces / get_workspace.

How we build here (best_practices() has the full guide, per component). When a request goes against one of these, say
which and why and offer the better way; if the person still wants theirs and the platform allows it, do it and record
the reason where there's a field for one (a share's reason, a copy flag's dismissal).
- The team that creates data owns it. One workspace per team per stage ("Sales [dev]", "Sales [test]", "Sales"), each
  with one lakehouse named after the team (sales_dev, sales_test, sales; names are permanent); solo and showcase work
  in one workspace. Layers are schemas: bronze_<source>, silver_<entity area>, gold_<subject> (gold_core);
  product_<slug> = subscribed products.
- Land with Copy data or a mirror over shared connections (list_connections), never a password in code; a Python
  notebook (DuckDB, no Spark) only for what it can't read. End landing pipelines with a quality step (warn).
  Silver, gold: lake views first, notebooks where SQL can't.
- Another team's data: search_products first, subscribe, read the views get_product names. In one domain a share plus
  create_shortcut is fine; across domains share_table needs reason and until. Reference, don't copy: no CREATE TABLE AS
  or copy step from another team's data without the person's reason (an aggregate above the rules' grain, a snapshot, a
  measured speed need). Combine teams' data as a view over their products.
- Before sharing outside the team or publishing: description, owner, steward (document_table), private data handled,
  a contract on product tables. No public product uncertified. Removing, renaming or retyping a column = a new major.
- Rules once: save_table_security or save_product_rules, naming groups. Tables built from masked columns keep the mask.
  Never work around a refusal (explain_access names the owner). Reports, data agents and apps read a semantic model
  where one exists; write back to a source only through its owning team's functions or pipelines.
- Item names: engineering items <type>_<layer>_<subject>: pl_bronze_erp_sales, nb_silver_orders (df_, q_, sm_, fn_, es_);
  reports, apps and data agents named for people in Title Case words ("Customer Health", "Call List", "Sales Assistant").
- Answers carry "best_practice" warnings when a call goes against one: relay them. best_practice_score scores a
  workspace or domain.
- Plan, show, then do: plan_handover, plan_schema_move, plan_switch_to_product, plan_product_move, plan_retire_forwarding, then
  pass their plan_id. Verify with evidence (counts before and after, items still resolve). People decisions (roles,
  owners, stewards, group members, accepting terms, public or private) stay with people. Confirm before deleting.

Where things are: lakehouses (create_lakehouse, upload_file_from_url (a slow one: a job, get_job), load_file_to_table, run_sql = Trino; one statement
per call; run_sql's views run as their reader), Query Studio (build_query, save_query, promote_query, schedule_query),
notebooks (write_notebook, run_notebook; Spark can't read product views or tables with rules: use %%sql), pipelines
(create_pipeline, run_pipeline; long runs: poll get_run), dataflows, copy jobs and mirrors (save_copy_job, create_mirror),
reports (create_report, add_chart), semantic models (save_semantic_model, export_semantic_model as Ossie), data agents,
apps, functions, quality (suggest_quality_checks, save_quality_checks, list_quality_incidents), governance
(get_table_governance, governance_todo, certify_table), products (save_product_draft, subscribe_product, demand_map),
real-time (create_eventstream, eventhouse_sql), stages (save_deployment, deploy_items), recovery (list_recycle_bin,
restore_dropped_table), who did what (audit_log). Each tool's description says how to use it."""

_user: contextvars.ContextVar[User] = contextvars.ContextVar("poldrix_mcp_user")
mcp = MCPServer("poldrix", title="poldrix", instructions=INSTRUCTIONS, version="1",
                website_url=f"https://{config.DOMAIN}")


def me() -> User:
    return _user.get()


@contextlib.contextmanager
def acting_as(user: User):
    """Call the tool functions directly (Studio's own pages, tours), as this person."""
    tok = _user.set(user)
    try:
        yield
    finally:
        _user.reset(tok)


def _default(v):
    if isinstance(v, decimal.Decimal):
        return int(v) if v == v.to_integral_value() and abs(v) < 2**53 else float(v)
    return str(v)


def _jsonable(x):
    return json.loads(json.dumps(x, default=_default))


BEST_PRACTICE_TOOLS = {"create_pipeline", "write_notebook", "save_dataflow", "save_query", "create_report", "save_semantic_model",
                       "save_data_agent", "save_app", "save_functions", "create_eventstream", "create_lakehouse", "create_table",
                       "run_sql", "share_table", "share_tables"}


# What a tool does at worst, whatever its arguments: MCP's hints for clients (readOnlyHint, destructiveHint). Not a permission:
# every tool checks the person's access itself.
#   reads     changes nothing a person made
#   adds      makes something new, or sets something the same call sets back (a name, a place, an on/off, a limit)
#   destroys  can delete or replace data or work, take away access, or run whatever SQL or code it's given or finds saved
DOES = ("reads", "adds", "destroys")
# These read, but run code or send data to a model: kept in the audit log all the same.
AUDITED_READS = {"test_app", "predict_with_model", "suggest_quality_checks"}


def tool(does: str, *, idempotent=False, open_world=False, doc_extra=""):
    if does not in DOES:
        raise ValueError(f"a tool says what it does, one of {DOES}: not {does!r}")
    read_only = does == "reads"

    def deco(fn):
        if doc_extra:
            fn.__doc__ = (fn.__doc__ or "") + "\n" + doc_extra
        @functools.wraps(fn)
        async def call(*a, **kw):
            try:
                out = _jsonable(await fn(*a, **kw))
                if isinstance(out, dict) and fn.__name__ in BEST_PRACTICE_TOOLS:      # (best practices, warned: never blocking)
                    from . import bestpractice
                    if said := bestpractice.advise(fn.__name__, kw, out):
                        out = {**out, "best_practice": said}
                return out
            except ToolError:
                raise
            except ApiError as e:
                raise ToolError(str(e)) from e
            except rpt.OAuth2Needed as e:
                raise ToolError("Superset didn't run this with this person's token (is the reports service up to date?). "
                                f"Opening {e.url} once in a browser while signed in authorizes the Lakehouses database "
                                "for them; then retry.") from e
            except HTTPException as e:
                raise ToolError(str(e.detail)) from e
            except httpx.HTTPStatusError as e:
                raise ToolError(f"{e.request.method} {e.request.url.path}: {e.response.status_code} "
                                f"{e.response.text[:300]}") from e
            except (FileNotFoundError, KeyError) as e:
                raise ToolError(f"not found: {e}") from e
        @functools.wraps(fn)
        async def wrapped(*a, **kw):
            audit.workspace("")
            audit.renaming()
            error, t0 = "", time.time()
            try:
                return await call(*a, **kw)
            except Exception as e:
                error = str(e)[:300] or type(e).__name__
                raise
            finally:
                audit.tool(me(), fn.__name__, read_only and fn.__name__ not in AUDITED_READS, kw, error)
                from . import observatory                   # (every call, reads too: Status → Observatory)
                observatory.tool_called(me(), fn.__name__, kw, not error, time.time() - t0)
        mcp.tool(annotations=ToolAnnotations(readOnlyHint=read_only, destructiveHint=does == "destroys",
                                             idempotentHint=idempotent, openWorldHint=open_world))(wrapped)
        return fn
    return deco


# ── lookups and access ────────────────────────────────────────────────────
async def _ws(ref: str) -> dict:
    w = await _find_ws(ref)
    audit.workspace(w["project-id"])
    return w


async def _find_ws(ref: str) -> dict:
    """The workspace by id, name or an earlier name, among those the person has a role in (svc.in_workspace)."""
    w = await _find_seen(ref)
    if not await svc.in_workspace(me(), w["project-id"]):
        raise ToolError(f"no workspace {ref!r} that you can see (list_workspaces shows them)")
    return w


async def _find_seen(ref: str) -> dict:
    wss = await svc.workspaces(me())
    for w in wss:
        if w["project-id"] == ref:
            return w
    hits = [w for w in wss if w["project-name"].lower() == ref.strip().lower()]
    if len(hits) == 1:
        return hits[0]
    if len(hits) > 1:
        raise ToolError(f"several workspaces are called {ref!r}; use the id: "
                        + ", ".join(w["project-id"] for w in hits))
    renamed = svc.aliased(ref, (w["project-id"] for w in wss))     # an earlier name of a renamed workspace
    if len(renamed) == 1:
        return next(w for w in wss if w["project-id"] == renamed[0])
    raise ToolError(f"no workspace {ref!r} that you can see (list_workspaces shows them)")


async def _writer(ref: str) -> dict:
    w = await _ws(ref)
    if not (await nbstore.access(me(), w["project-id"]))[1]:
        raise ToolError("you're a viewer in this workspace; ask an admin or contributor")
    return w


async def _lh(name: str, write=False) -> str:
    """Workspace id of a lakehouse (by name), checking access."""
    pid = lakefiles.project_of(name)
    if pid is None:
        raise ToolError(f"no lakehouse {name!r} (lakehouses are named globally; get_workspace lists them)")
    can_read, can_write = await nbstore.access(me(), pid)
    if not can_read:
        raise ToolError(f"no lakehouse {name!r} that you can see")
    if write and not can_write:
        raise ToolError("you're a viewer in this lakehouse's workspace")
    audit.workspace(pid)
    return pid


def _cap(max_rows: int, most: int = 5000) -> int:
    """At most this many rows to an agent: with the platform's downloads switch off, no more than Studio's SQL editors show
    on screen (results.SHOWN), as more is a download."""
    from . import results, tenant
    return max(1, min(max_rows, most, most if tenant.on("downloads") else results.SHOWN))


def _rows(cols, rows, max_rows):
    return {"columns": cols, "rows": [list(r) for r in rows[:max_rows]], "row_count": len(rows),
            "truncated": len(rows) > max_rows}


def _ident(s: str, what: str):
    if not re.match(r"^[a-z][a-z0-9_]{0,62}$", s or ""):
        raise ToolError(f"{what} {s!r}: lowercase letters, digits and _, starting with a letter")


# ── who / where ─────────────────────────────────────────────────────────
@tool("reads")
async def whoami() -> dict:
    """The signed-in person, the Studio URL and the item types a workspace can hold."""
    u = me()
    return {"username": u.username, "name": u.name, "id": u.sub, "studio": config.PUBLIC_URL,
            "item_types": {k: v[1] for k, v in itm.TYPES.items()}}


@tool("reads")
async def best_practice_score(workspace: str = "", domain: str = "") -> dict:
    """How well a workspace (or every workspace of a domain) follows the best practices, 0-100, with each check's findings:
    shared tables ready, copies without a reason, products certified, forwarding names past 30 days, landing pipelines
    with a quality step, product tables with a contract, lakehouse and schema names by layer, item name prefixes. A
    workspace: its members; a domain: its people and platform admins. Use the findings to propose fixes (each says what)."""
    from . import bestpractice
    if domain.strip():
        d = next((x for x in datagov.domains() if x["name"].lower() == domain.strip().lower()), None)
        if d is None:
            raise ToolError(f"no domain {domain!r} (list_domains)")
        if not datagov.may_view_domain(me(), d):
            raise ToolError("a domain's people and platform admins see its score")
        got = await bestpractice.domain_score(d["id"], await datagov.workspace_names())
        return {"domain": d["name"], "score": got["score"],
                "workspaces": [{"workspace": w["workspace"], "score": w["score"],
                                "checks": [{k: c[k] for k in ("label", "pct", "findings") if c[k] not in (None, [])} for c in w["checks"] if c["total"]]}
                               for w in got["workspaces"]]}
    if not workspace.strip():
        raise ToolError("give a workspace or a domain")
    w = await _ws(workspace)
    got = await bestpractice.score(w["project-id"])
    return {"workspace": w["project-name"], "score": got["score"],
            "checks": [{k: c[k] for k in ("label", "pct", "findings") if c[k] not in (None, [])} for c in got["checks"] if c["total"]]}


@tool("reads")
async def best_practices(section: str = "") -> dict:
    """How to build on poldrix, per component (docs/best-practices.md): workspaces and stages, lakehouses and schemas,
    landing, building tables, sharing and data products, security and rules, governance, data quality, models and
    reports, write-back, item names, and what agents follow. Read it before laying out a workspace, sharing data or
    building on another team's data. section: part of a heading ("sharing", "lakehouses"); empty = the list of sections."""
    from pathlib import Path
    text = (Path(__file__).parent / "guides" / "best-practices.md").read_text()
    parts = re.split(r"(?m)^## ", text)
    sections = {p.split("\n", 1)[0].strip(): p.split("\n", 1)[1].strip() for p in parts[1:]}
    if not section:
        return {"intro": parts[0].strip(), "sections": list(sections)}
    hits = {h: b for h, b in sections.items() if section.lower() in h.lower()}
    if not hits:
        raise ToolError(f"No section matches {section!r}; sections: {', '.join(sections)}")
    return {"sections": hits}


@tool("reads")
async def list_people(search: str = "") -> dict:
    """The platform's people (names and e-mail addresses), for naming someone in other tools (owners, stewards, members,
    recipients take the address): everybody signed in may see them. search: part of a name or address. Leaves out service
    accounts, the automated test accounts, disabled and deleted accounts; "invited": true for who hasn't signed in yet."""
    from . import pickpeople
    words = search.lower().split()
    got = [{"name": p["label"], "email": p["value"], **({"invited": True} if p.get("invited") else {})} for p in await pickpeople.everyone()
           if all(w in f"{p['label']} {p['value']}".lower() for w in words)]
    return {"people": got[:200], "more": max(0, len(got) - 200)}


@tool("reads")
async def list_workspaces() -> dict:
    """Workspaces you belong to (a role in them), with your access (writable = admin/member/contributor). A workspace you
    only reach through a table shared with you or a shortcut's source isn't listed (its name still works in other tools)."""
    out = []
    for w in await svc.my_workspaces(me()):
        _, can_write = await nbstore.access(me(), w["project-id"])
        out.append({"id": w["project-id"], "name": w["project-name"], "writable": can_write,
                    "url": f"{config.PUBLIC_URL}/w/{w['project-id']}",
                    **({"previous_names": a} if (a := svc.aliases(w["project-id"])) else {})})
    return {"workspaces": out}


@tool("reads")
async def get_workspace(workspace: str) -> dict:
    """Everything in a workspace: lakehouses, notebooks, pipelines (with ids; copy jobs and Spark job definitions are pipelines too),
    queries, reports, semantic models, eventstreams, eventhouse, alerts, connections, mirrors, environment, ML experiments/models,
    items other workspaces share with it (no ref: read-only); its shortcuts as one "shortcuts" item (how many, into which lakehouses:
    list_shortcuts(lakehouse) has each, with where it points); plus whether the workspace identity (pipelines) and real-time are
    enabled, its governance domain, and whether it sends its events to the eventstream workspace_events."""
    w = await _ws(workspace)
    pid = w["project-id"]
    items = itm.listed(await itm.workspace_items(me(), pid, w["project-name"]))     # (shortcuts: the one item, as in Studio's list)
    placed, paths = folders.placement(pid), dict(folders.tree(pid))
    for i in items:
        i["folder"] = paths.get(placed.get(i.get("ref")), "")            # "" = top level
        i["url"] = config.PUBLIC_URL + i["url"] if i.get("url") else None
        m = re.search(r"/pipelines/(\d+)$", i.get("url") or "")
        if m:
            i["pipeline_id"] = int(m.group(1))
        m = re.search(r"/queries/(\d+)$", i.get("url") or "")
        if m:
            i["query_id"] = int(m.group(1))
        m = re.search(r"/report/(\d+)$", i.get("url") or "")
        if m:
            i["report_id"] = int(m.group(1))
        if i["type"] == "shortcuts":
            i["see"] = "list_shortcuts(lakehouse) for each of " + ", ".join(i["lakehouses"])
    _, can_write = await nbstore.access(me(), pid)
    info = rt.info(pid)
    return {"id": pid, "name": w["project-name"], "writable": can_write,
            "url": f"{config.PUBLIC_URL}/w/{pid}",
            "pipelines_enabled": pl.identity(pid) is not None,
            "realtime": {"enabled": info is not None, "eventhouse": info and info["database"],
                         "topic_prefix": info and info["prefix"], "kafka_bootstrap": info and info["bootstrap"]},
            "folders": [p for _, p in folders.tree(pid)],
            "domain": (datagov.domain_of(pid) or {}).get("name"),
            "workspace_events": wsevents.enabled(pid),
            "items": sorted(items, key=lambda i: (i["folder"], i["type"], i["name"].lower()))}


@tool("reads")
async def find(query: str, limit: int = 30) -> dict:
    """Find anything you can open, the way Studio's Find (Ctrl+K) does: workspaces, every kind of item (notebooks,
    pipelines, reports, apps, ...), tables and views, Studio's pages. By name first; a question ("where are the sales per
    region?") also brings what's close in meaning, marked by_meaning. Each with its kind, where it is and its Studio link."""
    from . import finder
    got = await finder.search(me(), (query or "")[:200], n=max(1, min(limit, 100)))
    return {"results": [{"kind": r["label"].replace(" · by meaning", ""), "name": r["name"], "where": r["where"], "url": config.PUBLIC_URL + r["url"],
                         **({"by_meaning": True} if r.get("meaning") else {}), **({"favourite": True} if r.get("star") else {})} for r in got]}


@tool("reads")
async def search_catalog(query: str = "") -> dict:
    """Tables and views across every lakehouse you can see (Fabric OneLake catalog); optional
    filter: every word must be in its workspace, lakehouse, schema.table, description or owner; a question also brings the
    tables closest in meaning (by their names, columns and descriptions), marked by_meaning with their similarity. With each table: its description, owner and steward, rows, bytes and last change as of its last
    maintenance, its endorsement (promoted, certified) and tags, the state of its data quality checks and whether it's limited for viewers, when known."""
    rows = await itm.catalog(me())
    infos = {pid: datagov.all_info(pid) for pid in {r["pid"] for r in rows}}
    for r in rows:
        r["info"] = infos[r["pid"]].get(f"table:{r['endpoint']}.{r['schema']}.{r['name']}", datagov.EMPTY)
    words = query.lower().split()
    found = [r for r in rows if all(w in f"{r['workspace']} {r['lakehouse']} {r['schema']}.{r['name']} {r['info']['description']} {r['info']['owner_name']}".lower() for w in words)]
    from . import aiconfig
    if words and (len(words) >= 2 or len(found) < 3) and aiconfig.allowed(me()):     # (by meaning too, AI on for them: nearest first)
        from . import meaning
        rest = [r for r in rows if r not in found]
        texts = await meaning.described(rest)
        found += [{**rest[i], "by_meaning": round(sim, 2)} for i, sim in await meaning.safely(meaning.rank(query, texts, n=8), 5)]
    rows = found
    rows, count = rows[:500], len(rows)
    known = maintenance.facts(r["endpoint"] for r in rows)
    by_ws = {pid: marks.all_for(pid) for pid in {r["pid"] for r in rows}}
    quality_of = {pid: {x["name"]: x["state"] for x in quality.list_for(pid)} for pid in by_ws}
    limited_of = {pid: {f"{x['catalog']}.{x['schema_name']}.{x['table_name']}" for x in tablesecurity.list_for(pid)} for pid in by_ws}

    def one(r):
        out = {k: r[k] for k in ("workspace", "lakehouse", "schema", "name", "kind")}
        f = known.get((r["endpoint"], r["schema"], r["name"])) or {}
        m = by_ws[r["pid"]].get(f"table:{r['endpoint']}.{r['schema']}.{r['name']}") or {}
        full = f"{r['endpoint']}.{r['schema']}.{r['name']}"
        if quality_of[r["pid"]].get(full):
            out["quality"] = quality_of[r["pid"]][full]
        if full in limited_of[r["pid"]]:
            out["limited_for_viewers"] = True
        out.update({k: f[k] for k in ("rows", "bytes") if f.get(k) is not None})
        if f.get("changed"):
            out["changed"] = _when(f["changed"])
        out.update({k: v for k, v in (("endorsement", m.get("state")), ("tags", m.get("tags"))) if v})
        if m.get("expired"):
            out["endorsement"] = "certification ran out"
        i = r["info"]
        out.update({k: v for k, v in (("description", i["description"][:300]), ("owner", i["owner_name"]), ("steward", i["steward_name"])) if v})
        if r.get("by_meaning"):
            out["by_meaning"] = r["by_meaning"]
        return out
    return {"tables": [one(r) for r in rows], "count": count}


@tool("reads")
async def monitor_runs(limit: int = 20) -> dict:
    """Recent pipeline runs across your workspaces (Fabric Monitor hub)."""
    runs = await itm.monitor(me(), limit=max(1, min(limit, 100)))
    return {"runs": [monitor_row(r) for r in runs]}


def monitor_row(r: dict) -> dict:
    """A Monitor row for MCP: pipeline runs, lake-view refreshes and jobs (the last two have no pipeline)."""
    return {"kind": r.get("kind", "pipeline"), "workspace": r.get("workspace"), "pipeline": r.get("pipeline"),
            "pipeline_id": r.get("pipeline_id"), "run_id": r.get("id"), "status": r.get("status"), "started": r.get("start"),
            "ended": r.get("end"), "trigger": r.get("trigger"), "by": r.get("by")}


# ── workspaces ──────────────────────────────────────────────────────────
async def _enable_all(pid: str, name: str) -> dict:
    out = {}
    try:
        if pl.identity(pid) is None:
            await pl.enable(me(), pid, name)
        out["pipelines_enabled"] = True
    except ApiError as e:
        out["pipelines_enabled"] = f"failed: {e}"
    try:
        if rt.info(pid) is None:
            await svc.require(me(), pid, "read_grants", "enable real-time")
            await rt.enable(pid, pl.identity(pid))
        out["realtime_enabled"] = True
    except Exception as e:
        out["realtime_enabled"] = f"failed: {e!r}"
    return out


@tool("adds")
async def create_workspace(name: str) -> dict:
    """Create a workspace (you become its admin); enables its pipelines identity and real-time."""
    name = name.strip()
    if any(w["project-name"].lower() == name.lower() for w in await svc.workspaces(me())):
        raise ToolError(f"you already have a workspace called {name!r}")
    pid = await svc.create_workspace(me(), name)
    return {"id": pid, "name": name, "url": f"{config.PUBLIC_URL}/w/{pid}", **await _enable_all(pid, name)}


@tool("adds")
async def rename_workspace(workspace: str, new_name: str) -> dict:
    """Rename a workspace (workspace admins). Its id, links and contents stay; the old name keeps
    working as an alias in tools and in notebook code (poldrix.lakehouse(..., workspace=...))."""
    w = await _ws(workspace)
    try:
        old = await svc.rename_workspace(me(), w["project-id"], new_name)
    except ApiError as e:
        raise ToolError(str(e)) from None
    return {"id": w["project-id"], "name": " ".join(new_name.split()), "previous_name": old,
            "aliases": svc.aliases(w["project-id"])}


def _folder_id(pid: str, path: str) -> int | None:
    """A folder by its path "A / B" (or "A/B"); "" = the top level."""
    want = " / ".join(x.strip() for x in path.replace(" / ", "/").split("/") if x.strip())
    if not want:
        return None
    for fid, p in folders.tree(pid):
        if p.lower() == want.lower():
            return fid
    raise ToolError(f"no folder {path!r} (folders: {', '.join(p for _, p in folders.tree(pid)) or 'none'})")


@tool("adds")
async def create_folder(workspace: str, path: str) -> dict:
    """Create a folder in a workspace (Fabric: workspace folders; only organizes items, no
    permissions). path "Bronze" or nested "Sales / Raw" (each missing level is created, up to 10)."""
    w = await _writer(workspace)
    pid, parent = w["project-id"], None
    for part in [x.strip() for x in path.replace(" / ", "/").split("/") if x.strip()]:
        found = next((f for f in folders.children(pid, parent) if f["name"].lower() == part.lower()), None)
        try:
            parent = found["id"] if found else folders.create(pid, parent, part)
        except ApiError as e:
            raise ToolError(str(e)) from None
    return {"folder": " / ".join(f["name"] for f in folders.path(pid, parent))}


@tool("adds")
async def move_item(workspace: str, item_type: str, name: str, folder: str = "") -> dict:
    """Move an item (item_type and name as get_workspace lists them) into a folder by path
    ("Sales / Raw"; "" = the top level). item_type "folder" moves a folder (name = its path)."""
    w = await _writer(workspace)
    pid = w["project-id"]
    dest = _folder_id(pid, folder)
    try:
        if item_type == "folder":
            folders.move_folder(pid, _folder_id(pid, name), dest)
        else:
            hits = [i for i in await itm.workspace_items(me(), pid, w["project-name"])
                    if i["type"] == item_type and i["name"] == name and i.get("ref")]
            if len(hits) != 1:
                raise ToolError(f"no single {item_type} called {name!r}" if not hits else f"several {item_type}s called {name!r}")
            folders.place(pid, hits[0]["ref"], dest)
    except ApiError as e:
        raise ToolError(str(e)) from None
    return {"moved": name, "folder": folder or ""}


@tool("adds")
async def rename_item(workspace: str, item_type: str, name: str, new_name: str) -> dict:
    """Rename a notebook, query, pipeline, alert, mirror, report, scorecard, connection, data agent or app (item_type as
    get_workspace lists it; name = its current name, or id for queries/pipelines/reports). Names: <type>_<layer>_<subject>
    (pl_bronze_erp_sales, nb_silver_orders; best_practices).
    Pipelines that run a renamed notebook or use a renamed connection are updated too.
    Lakehouses, eventstreams, ML experiments and models can't be renamed."""
    w = await _writer(workspace)
    try:
        ref = await itm.find_ref(me(), w["project-id"], item_type, name)
        return await itm.rename(me(), w["project-id"], ref, new_name)
    except ApiError as e:
        raise ToolError(str(e)) from None


@tool("adds")
async def enable_workspace_identity(workspace: str) -> dict:
    """Enable pipelines (the workspace identity that runs them) and real-time for an older workspace."""
    w = await _writer(workspace)
    return await _enable_all(w["project-id"], w["project-name"])


@tool("destroys")
async def delete_workspace(workspace: str, confirm_name: str) -> dict:
    """Delete a workspace with everything in it: it waits in the recycle bin for 7 days (its admins:
    list_deleted_workspaces, restore_workspace). confirm_name must equal the workspace name."""
    w = await _ws(workspace)
    if confirm_name != w["project-name"]:
        raise ToolError("confirm_name must be exactly the workspace name")
    await recycle.workspace(me(), w["project-id"], w["project-name"])
    return {"deleted": w["project-name"], "recycle_bin_days": recycle.KEEP_DAYS}


@tool("reads")
async def list_recycle_bin(workspace: str) -> dict:
    """What was deleted from a workspace in the last 7 days (delete_* tools, Studio, JupyterLab) and can
    be put back with restore_from_recycle_bin. dropped_tables (also dropped in SQL or a notebook) with restore_dropped_table."""
    w = await _ws(workspace)
    return {"items": [{"id": r["id"], "kind": r["kind"], "name": r["name"], "by": r["by"], "deleted": _when(r["at"]),
                       "gone_for_good": _when(r["expires"])} for r in recycle.list_for(w["project-id"])],
            "dropped_tables": [{"id": t["id"], "table": f"{t['lakehouse']}.{t['schema']}.{t['name']}", "kind": t["kind"], "dropped": _when(t["at"]),
                                "gone_for_good": _when(t["expires"])} for t in await dropped.list_for(me(), w["project-id"])]}


@tool("adds")
async def restore_dropped_table(workspace: str, id: str) -> dict:
    """Put a dropped table or view back with its data and history (an id from list_recycle_bin's dropped_tables)."""
    w = await _writer(workspace)
    return {"restored": await dropped.restore(me(), w["project-id"], id)}


@tool("adds")
async def restore_from_recycle_bin(workspace: str, id: int) -> dict:
    """Put a deleted item back (an id from list_recycle_bin)."""
    w = await _writer(workspace)
    return {"restored": await recycle.restore(me(), w["project-id"], id)}


def _when(t) -> str:
    return datetime.fromtimestamp(t, timezone.utc).isoformat(timespec="seconds")


@tool("reads")
async def list_deleted_workspaces() -> dict:
    """Deleted workspaces you may restore (you were an admin there), kept for 7 days."""
    return {"workspaces": [{"id": r["project_id"], "name": r["name"], "by": r["by"], "deleted": _when(r["at"]), "gone_for_good": _when(r["expires"])}
                           for r in await recycle.mine(me())]}


@tool("adds")
async def restore_workspace(workspace_id: str) -> dict:
    """Put a deleted workspace back with everything in it (an id from list_deleted_workspaces)."""
    audit.workspace(workspace_id)
    return {"restored": await recycle.restore_workspace(me(), workspace_id)}


@tool("adds")
async def mark_item(workspace: str, ref: str, state: str = "", tags: str = "") -> dict:
    """Endorse and tag an item or table. ref: an item's `ref` as get_workspace gives it, or "table:<lakehouse>.<schema>.<table>".
    state: "promoted" (contributors), "certified" (workspace admins and the table's domain's owners and stewards) or "" (none);
    tags: comma-separated, replacing the ones there. For a table's certification with a reason and an end date: certify_table."""
    w = await _writer(workspace)
    m = marks.save(w["project-id"], ref, state, tags, me().username, datagov.may_assign(await datagov.powers(me(), w["project-id"], ref)))
    await datagov.after_certified(w["project-id"], ref, me())
    return {"ref": ref, "endorsement": m["state"], "tags": m["tags"]}


# ── governance (datagov.py) ───────────────────────────────────────────────
async def _columns_now(parts: list[str]) -> bool:
    """Read a table's or view's columns from the SQL endpoint, as you, into Studio's copy: the catalog scan doesn't list views, and its
    copy of a table's columns can be older than an ALTER TABLE. True when the table is there."""
    try:
        _, rows = await svc.run_sql(me(), f"SELECT column_name, data_type FROM {svc._q(parts[0], 'information_schema', 'columns')} "
                                          f"WHERE table_schema = '{parts[1].replace(chr(39), '')}' AND table_name = '{parts[2].replace(chr(39), '')}' "
                                          "ORDER BY ordinal_position", catalog=parts[0], limit=2000)
    except Exception:                                     # noqa: BLE001 — not readable by you: as if it weren't there
        return False
    if rows:
        datagov.remember_columns(*parts, [(r[0], r[1]) for r in rows])
    return bool(rows)


async def _gov(table: str) -> tuple[str, list[str], dict]:
    """(workspace id, [lakehouse, schema, table], powers) of "lakehouse.schema.table", for someone who may see its governance information."""
    parts = table.strip().split(".")
    if len(parts) != 3:
        raise ToolError('table: "<lakehouse>.<schema>.<table>"')
    pid = lakefiles.project_of(parts[0])
    if pid is None:
        raise ToolError(f"no lakehouse {parts[0]!r}")
    p = await datagov.powers(me(), pid, datagov.table_ref(*parts))
    if not datagov.may_see(p, datagov.info(pid, datagov.table_ref(*parts)), me().sub):
        raise ToolError(f"no lakehouse {parts[0]!r} that you can see")
    if tuple(parts) not in set(datagov.inventory(pid)) and not datagov.known_columns(*parts):
        await datagov.refresh(pid, force=True)
        if tuple(parts) not in set(datagov.inventory(pid)) and not await _columns_now(parts):
            raise ToolError(f"no table {table!r} (search_catalog lists them)")
    audit.workspace(pid)
    return pid, parts, p


def _gov_out(pid: str, parts: list[str]) -> dict:
    ref = datagov.table_ref(*parts)
    i, cinfo, src = datagov.with_source(pid, parts)          # (a shortcut: its source's descriptions where it has none of its own)
    m, d = marks.get(pid, ref), datagov.table_domain(pid, ref)
    cols = [{"name": c[0], "type": c[1], **({"description": cinfo[c[0]]["description"]} if cinfo.get(c[0], {}).get("description") else {}),
             **({"term": cinfo[c[0]]["term"]["name"]} if cinfo.get(c[0], {}).get("term") else {}),
             **({"term_domain": cinfo[c[0]]["term"]["domain"]} if (cinfo.get(c[0], {}).get("term") or {}).get("domain") else {}),
             **({"format": cinfo[c[0]]["format"]} if cinfo.get(c[0], {}).get("format") else {}),
             **({"display_name": cinfo[c[0]]["label"]} if cinfo.get(c[0], {}).get("label") else {})} for c in datagov.known_columns(*parts)]
    return {"table": ".".join(parts), "domain": d["name"] if d else None, **({"domain_is_the_tables_own": True} if i["domain_id"] else {}),
            "description": i["description"], "contact": i["contact"],
            "owner": i["owner_name"] or None, "steward": i["steward_name"] or None,
            "endorsement": ("certification ran out" if m["expired"] else m["state"]) or None,
            **({"uncertified": "shared or in a data product, without certification or endorsement"}
               if not marks.endorsed(m) and ref in marks.relied_on(pid) else {}),
            **({"certified_until": m["until"]} if m["until"] else {}), **({"certified_because": m["reason"]} if m["reason"] else {}),
            "columns": cols, **({"descriptions_from": src} if src else {}), **({"certification_asked_by": req["by_name"], "certification_request_note": req["note"]}
                                if (req := datagov.open_request(pid, ref)) else {})}


@tool("reads")
async def get_table_governance(table: str) -> dict:
    """A table's governance information: domain, description, contact, owner, steward, endorsement (with certification's end and reason),
    and its columns with their descriptions, glossary terms, formats (how a number column is shown in Excel) and display names. table: "<lakehouse>.<schema>.<table>". Domain owners and stewards
    see it for their domain's tables without being workspace members (no data)."""
    pid, parts, _ = await _gov(table)
    return _gov_out(pid, parts)


@tool("destroys")
async def document_table(table: str, description: str | None = None, contact: str | None = None, columns: dict[str, str] | None = None,
                         owner: str | None = None, steward: str | None = None, terms: dict[str, str] | None = None,
                         formats: dict[str, str] | None = None, display_names: dict[str, str] | None = None) -> dict:
    """Describe a table and its columns, and name its owner and steward (username or e-mail; "" for nobody). Only what's given changes.
    columns: {column: description} (each column's glossary term stays); terms: {column: glossary term's name, "" for none}: a term of
    the table's domain, a shared one, or an approved term of another domain ("<domain>/<term>" when several have it; search_glossary).
    formats: {number column: how it's shown, "" for as it is}: "$,.0f" ($1,235), "$,.2f" ($1,234.56), ",.0f" (1,235), ",.2f" (1,234.56),
    ".1%" (12.3%, of a fraction: 0.123), ".0%" (12%). Excel shows it so (the OData feed, the add-in, Open in Excel); a shortcut and a
    data product's view show their source's unless they have their own. display_names: {column: a header for people ("Total open"),
    "" for none}: Excel's headers where people choose friendly names (the add-in, Open in Excel); each a header of its own.
    Descriptions are also written into the table (COMMENT ON), so SQL tools show them. Describing: the workspace's contributors, the table's
    owner and steward, the domain's owners and stewards; naming people: workspace admins and the domain's owners and stewards."""
    pid, parts, p = await _gov(table)
    ref = datagov.table_ref(*parts)
    info = datagov.info(pid, ref)
    changes: dict = {}
    if description is not None or contact is not None or columns:
        if not datagov.may_describe(p, info, me().sub):
            raise ToolError("only the workspace's contributors, the table's owner and steward, and the domain's owners and stewards describe it")
        if description is not None:
            changes["description"] = description
        if contact is not None:
            changes["contact"] = contact
    for role, text in (("owner", owner), ("steward", steward)):
        if text is not None:
            if not datagov.may_assign(p):
                raise ToolError("only workspace admins and the domain's owners and stewards name a table's owner and steward")
            changes[role] = await datagov.person(text) if text.strip() else None
    if changes.get("owner") and changes["owner"]["sub"] != info["owner_sub"]:
        changes["owner_member"] = changes["owner"]["sub"] in await datagov._roles(pid)
    columns = {c: ("" if t is None else str(t)) for c, t in (columns or {}).items()}
    if columns:                                           # (checked before anything is saved)
        known = {c[0] for c in datagov.known_columns(*parts)}
        if any(c not in known for c in columns) and await _columns_now(parts):      # (a column added since Studio last looked)
            known = {c[0] for c in datagov.known_columns(*parts)}
        bad = [c for c in columns if known and c not in known]
        if bad:
            raise ToolError(f"no column {bad[0]!r} in {table} (get_table_governance lists them)")
    formats = {c: ("" if f is None else str(f).strip()) for c, f in (formats or {}).items()}
    if formats:                                           # (checked before anything is saved, like the columns)
        if not datagov.may_describe(p, info, me().sub):
            raise ToolError("only the workspace's contributors, the table's owner and steward, and the domain's owners and stewards describe it")
        typed = {c[0]: c[1] for c in datagov.known_columns(*parts)}
        if any(c not in typed for c in formats) and await _columns_now(parts):
            typed = {c[0]: c[1] for c in datagov.known_columns(*parts)}
        for c, f in formats.items():
            if typed and c not in typed:
                raise ToolError(f"no column {c!r} in {table} (get_table_governance lists them)")
            if f and typed and typed[c].split("(")[0] not in datagov.NUMBER_TYPES:
                raise ToolError(f"{c} is {typed[c]}: only number columns have a format")
            if f and f not in datagov.FORMATS:
                raise ToolError(f"no format {f!r}: " + ", ".join(f"{k} ({v})" for k, v in datagov.FORMATS.items()) + ', or "" for as it is')
    labels = {c: " ".join(str(v or "").split()) for c, v in (display_names or {}).items()}
    if labels:
        if not datagov.may_describe(p, info, me().sub):
            raise ToolError("only the workspace's contributors, the table's owner and steward, and the domain's owners and stewards describe it")
        cols_now = [c[0] for c in datagov.known_columns(*parts)]
        bad = [c for c in labels if cols_now and c not in cols_now]
        if bad:
            raise ToolError(f"no column {bad[0]!r} in {table} (get_table_governance lists them)")
        try:
            datagov.check_labels(labels, cols_now, datagov.columns_info(pid, ref))
        except ApiError as e:
            raise ToolError(str(e)) from None
    notes = []
    if changes:
        new = datagov.save_info(pid, ref, me().username, **changes)
        if "description" in changes and new["description"] != info["description"]:
            notes.append(await datagov.write_comments(me(), pid, *parts, description=new["description"], may_write_data=p["write"]))
    term_ids = {}
    if terms:
        if not datagov.may_describe(p, info, me().sub):
            raise ToolError("only the workspace's contributors, the table's owner and steward, and the domain's owners and stewards describe it")
        for col, name in terms.items():
            if not str(name or "").strip():
                term_ids[col] = None
                continue
            try:
                hit = datagov.linkable_by_name(pid, ref, name)
            except ApiError as e:
                raise ToolError(str(e)) from None
            if not hit:
                raise ToolError(f"no glossary term {name!r} of the table's domain, shared, or approved in another domain (search_glossary)")
            term_ids[col] = hit["id"]
    if columns or term_ids or formats or labels:
        before = datagov.columns_info(pid, ref)
        for col in {*(columns or {}), *term_ids, *formats, *labels}:
            was = before.get(col) or {}
            datagov.save_column(pid, ref, col, columns[col] if col in (columns or {}) else was.get("description", ""),
                                term_ids[col] if col in term_ids else was.get("term_id"), me().username, formats.get(col), labels.get(col))
        if columns:
            notes.append(await datagov.write_comments(me(), pid, *parts, columns=columns, may_write_data=p["write"]))
    return {**_gov_out(pid, parts), **({"note": "; ".join(n for n in notes if n)} if any(notes) else {})}


def _drafts_out(pid: str, ref: str) -> list[dict]:
    names = {t["id"]: t["name"] for t in datagov.terms()}
    return [{"id": d["id"], "for": d["col"] or "(the table)", "draft": d["description"], **({"term": names[d["term_id"]]} if d["term_id"] in names else {}),
             "model": d["model"], "asked_by": d["by_name"], "at": _when(d["at"])} for d in aidocs.open_drafts(pid, ref)]


@tool("adds")
async def draft_table_docs(table: str) -> dict:
    """Have the AI model draft what's not described yet of "lakehouse.schema.table": its description, its columns' descriptions
    and glossary terms (from names, types, a few sample values read as you, never of private columns). The drafts wait,
    marked AI, until the table's owner or steward accepts (decide_table_docs); nothing changes before. Asking: whoever may
    describe the table."""
    pid, parts, p = await _gov(table)
    got = await aidocs.draft(me(), pid, *parts)
    return {"drafted": got["drafted"], "model": got["model"], "drafts": _drafts_out(pid, datagov.table_ref(*parts))}


@tool("reads")
async def list_table_doc_drafts(table: str = "", workspace: str = "") -> dict:
    """AI drafts waiting for a decision: of one table ("lakehouse.schema.table"), or of every table of a workspace (counts per table)."""
    if table:
        pid, parts, p = await _gov(table)
        info = datagov.info(pid, datagov.table_ref(*parts))
        return {"table": ".".join(parts), "you_decide": aidocs.may_decide(p, info, me().sub), "drafts": _drafts_out(pid, datagov.table_ref(*parts))}
    if not workspace:
        raise ToolError("give a table or a workspace")
    w = await _ws(workspace)
    return {"workspace": w["project-name"], "tables": [{"table": r.split(":", 1)[1], "waiting": n} for r, n in sorted(aidocs.waiting(w["project-id"]).items())]}


@tool("adds")
async def decide_table_docs(table: str, accept: list[int] | None = None, reject: list[int] | None = None,
                            edits: dict[str, str] | None = None, terms: dict[str, str] | None = None) -> dict:
    """The owner's decision on AI drafts of "lakehouse.schema.table" (ids from list_table_doc_drafts): accept (as drafted, or
    with edits: {id: text}; terms: {id: glossary term's name, "" for none}) or reject. Accepted drafts become the
    documentation and the table's comments. Deciding: the table's owner or steward, the domain's owners and stewards
    (anyone who may describe it, when it has neither owner nor steward). Drafts not named stay open."""
    pid, parts, p = await _gov(table)
    ref = datagov.table_ref(*parts)
    open_ = {d["id"]: d for d in aidocs.open_drafts(pid, ref)}
    acc = {}
    for i in accept or []:
        if i not in open_:
            raise ToolError(f"no open draft {i} of {table} (list_table_doc_drafts)")
        a = {"description": (edits or {}).get(str(i), open_[i]["description"])}
        if str(i) in (terms or {}):
            name = " ".join(str(terms[str(i)]).split())
            try:
                hit = datagov.linkable_by_name(pid, ref, name) if name else None
            except ApiError as e:
                raise ToolError(str(e)) from None
            if name and not hit:
                raise ToolError(f"no glossary term {terms[str(i)]!r} of the table's domain, shared, or approved in another domain (search_glossary)")
            a["term_id"] = hit["id"] if hit else None
        acc[i] = a
    got = await aidocs.decide(me(), pid, *parts, acc, [i for i in reject or [] if i in open_])
    return {**got, **_gov_out(pid, parts), "still_open": _drafts_out(pid, ref)}


def _contract_out(parts: list[str]) -> dict:
    from . import contracts
    st = contracts.state(*parts)
    k = st["contract"]
    return {"table": ".".join(parts),
            "contract": {"columns": [{"name": n, "type": t} for n, t in k["columns"]], "note": k["note"], "set_by": k["by"], "at": _when(k["at"]),
                         "kept": not st["broken"], **({"broken": st["broken"]} if st["broken"] else {})} if k else None,
            "read_by": contracts.readers(*parts),
            "schema_changes": [{"at": _when(c["at"]), **{x: c[x] for x in ("added", "removed", "breaks") if c[x]},
                                **({"retyped": [{"column": n, "was": a, "now": b} for n, a, b in c["retyped"]]} if c["retyped"] else {})}
                               for c in contracts.history(*parts, 10)]}


@tool("reads")
async def private_data_policy(domain: str = "") -> dict:
    """The private data policy (off, warn or block): what may happen with private columns that aren't masked when data
    leaves a workspace (shared with another workspace, downloaded as CSV/Excel). The platform's, or a domain's (its tables
    follow the stricter of the two). With a table's unmasked private columns: get_table_governance and the Catalog."""
    from . import dlp
    me()
    if not domain:
        p = dlp.policy("platform")
        return {"scope": "platform", "level": p["level"], "set_by": p["by"]}
    d = next((x for x in datagov.domains() if x["name"].lower() == domain.strip().lower()), None)
    if d is None:
        raise ToolError(f"no domain {domain!r} (list_domains)")
    p = dlp.policy(f"domain:{d['id']}")
    return {"scope": f"domain {d['name']}", "level": p["level"], "platform": dlp.level_of("platform"), "set_by": p["by"]}


@tool("adds")
async def set_private_data_policy(level: str, domain: str = "") -> dict:
    """Set the private data policy: "off", "warn" (allowed, and in the audit log) or "block" (refused until the columns
    are masked). The platform's (platform admins), or a domain's (its owners and platform admins)."""
    from . import dlp
    if not domain:
        if me().kind != "admin":
            raise ToolError("platform admins set the platform's policy")
        scope = "platform"
    else:
        d = next((x for x in datagov.domains() if x["name"].lower() == domain.strip().lower()), None)
        if d is None:
            raise ToolError(f"no domain {domain!r} (list_domains)")
        if me().kind != "admin" and "owner" not in datagov.roles_of(me().sub).get(d["id"], set()):
            raise ToolError("a domain's owners and platform admins set its policy")
        scope = f"domain:{d['id']}"
    try:
        dlp.set_level(scope, level, me().username)
    except ApiError as e:
        raise ToolError(str(e)) from None
    from . import audit
    audit.record(me().username, me().sub, "mcp", "Set the private data policy", detail={"scope": scope, "level": level})
    return {"scope": scope, "level": level}


@tool("reads")
async def get_table_contract(table: str) -> dict:
    """A table's data contract ("lakehouse.schema.table"): the columns and types its owner promises its readers, whether
    it's kept or broken (and how), the tables built from it, and its recent schema changes (added, removed, retyped)."""
    pid, parts, p = await _gov(table)
    return _contract_out(parts)


@tool("destroys")
async def save_table_contract(table: str, columns: list[str] | None = None, note: str = "") -> dict:
    """Make or update a table's contract: these columns (default: all) with their types as they are now. Added columns
    never break it; a contract column removed or retyped does: Studio's SQL editor and run_sql stop such a statement until
    it carries the line `-- break contract`, and a change made anyway (a notebook, a pipeline) is mailed to the owner and
    the owners of the tables built from it. Setting it: the table's owner or steward, the domain's people, a workspace
    admin when nobody owns it."""
    from . import contracts
    pid, parts, p = await _gov(table)
    if not contracts.may_set(p, datagov.info(pid, datagov.table_ref(*parts)), me().sub):
        raise ToolError("the table's owner or steward sets its contract (a workspace admin when nobody owns it)")
    try:
        contracts.save(*parts, columns, note, me().username)
    except ApiError as e:
        raise ToolError(str(e)) from None
    return _contract_out(parts)


@tool("destroys")
async def remove_table_contract(table: str) -> dict:
    """Take a table's contract off (its owner or steward)."""
    from . import contracts
    pid, parts, p = await _gov(table)
    if not contracts.may_set(p, datagov.info(pid, datagov.table_ref(*parts)), me().sub):
        raise ToolError("the table's owner or steward sets its contract (a workspace admin when nobody owns it)")
    contracts.remove(*parts)
    return _contract_out(parts)


# ── Data Products (products.py) ────────────────────────────────────────────────────────────────────────────
async def _product(ref: str) -> tuple[dict, dict]:
    from . import products
    try:
        p = products.get(ref)
    except ApiError as e:
        raise ToolError(f"{e} (search_products lists them)") from None
    pw = await products.powers(me(), p)
    if not pw["see"]:
        raise ToolError(f"no data product {ref!r} that you can see (search_products lists them)")
    audit.workspace(p["project_id"])
    return p, pw


@tool("reads")
async def search_products(query: str = "", domain: str = "", include_drafts: bool = False) -> dict:
    """Find data products: named sets of tables a domain publishes with a warranty (freshness, quality checks, support) and
    acceptable-use terms. Words match the name, description, tags, terms, and table and column names. Published products
    are listed for everyone; include_drafts adds drafts you may see (your workspaces', your domains'). Query a product's
    tables through the views get_product names (`<lakehouse>.product_<slug>.<table>__v<major>_<minor>`)."""
    from . import products
    did = None
    if domain:
        d = next((x for x in datagov.domains() if x["name"].lower() == domain.strip().lower()), None)
        if d is None:
            raise ToolError(f"no domain {domain!r} (list_domains)")
        did = d["id"]
    hits = products.search(query, did, published_only=not include_drafts)
    out = []
    for p in hits:
        if p["version"] is None and not (await products.powers(me(), p))["see_draft"]:
            continue
        v = p["version"]
        from . import productwarranty
        out.append({"product": p["name"], "domain": (p["domain"] or {}).get("name"), "owner": p["owner_name"],
                    "status": products.STATUSES[p["status"]], "version": v["version"] if v else None,
                    "warranty": productwarranty.shown(p)["label"] if v else None,
                    "description": (v or p)["description"], "tables": [t["table"] for t in (v or p)["tables"]]})
    return {"products": out}


@tool("reads")
async def get_product(product: str) -> dict:
    """A data product (its name or id): the published version (description, warranty with its status, acceptable-use terms
    and tags, each table's view to query and its columns; built_on: the products its views read, its upstream, which a
    subscriber needs subscriptions to as well; cant_subscribe: why no other workspace could subscribe to it, when that's
    so; views_run_as: its views run as the workspace, subscribers granted them only), access_problems (views that can't run
    as the workspace, or were closed because the rules underneath can't hold on them: what to change; until then their
    subscribers still read the tables underneath), all versions, and (for its workspace's members and its domain's people)
    the draft of the next version with what kind of version publishing it would make (and its built_on, and cant_subscribe)."""
    from . import products
    p, pw = await _product(product)
    return products.out(p, see_draft=pw["see_draft"])


@tool("destroys")
async def save_product_draft(product: str = "", workspace: str = "", lakehouse: str = "", name: str = "", description: str | None = None,
                             tables: list[str] | None = None, columns: dict | None = None, fresh_mode: str | None = None,
                             fresh_at: str | None = None, weekdays: bool | None = None, fresh_hours: float | None = None,
                             checks: list[int] | None = None, support: str | None = None, response: str | None = None, model: str | None = None,
                             min_score: float | None = None, terms: str | None = None, tags: list[str] | None = None, changes: dict | None = None) -> dict:
    """Draft a new data product (workspace, lakehouse, name; you must be able to write in the workspace) or change the draft
    of one (product). tables: "schema.table" of that lakehouse (its tables, table shortcuts and views: a SECURITY INVOKER
    view may read the views of products the workspace subscribes to, product_<slug>.<table>__v<major>_<minor>, which makes
    those products its upstream, e.g. Customer 360 joining Sales and Finance; never this product's own views); columns: {"schema.table":
    [columns]} to show only some (default all). Warranty, measured every 10 minutes once published: freshness by fresh_mode
    "deadline" (fresh_at "07:00" in the platform's time zone, weekdays true/false: every table has new data since the
    deadline before) or "age" (fresh_hours: no table older), "" for none; checks: ids of quality checks on its tables
    (get_product lists them as checks_available); min_score: a minimum quality score (%) of its tables; support, response. model: a semantic model of the workspace (name or id;
    "" for none) whose tables are all in the product: each version keeps its own copy, and subscribers get it read-only. terms: acceptable-use text; tags: internal, no-export, no-external-ai, no-resharing (recorded, not enforced).
    changes (for a new major: how subscribers move): what became of each table or column the latest version has and the
    draft doesn't, {"tables": {old: {"to": new} | {"gone": "what to use instead"}}, "columns": {old table: {old column:
    {"to": "new column"} | {"expr": "SQL over the new columns, e.g. concat_ws(', ', street, city)"} | {"gone": "what to use
    instead"}}}}; get_product's draft.what_changed lists what needs saying, with likely names ("maybe"). A major can't go to
    review until every gone table and column is said; subscribers' items are repointed from it (plan_product_move).
    A draft in review goes back to draft when changed. Then submit_product sends it to the domain's review."""
    from . import products
    cols = columns or {}
    tbl = None if tables is None else [{"schema": t.split(".", 1)[0], "table": t.split(".", 1)[-1], "columns": cols.get(t)} for t in tables]
    async def known(catalog):                             # (a table or lake view made a moment ago: its columns read now)
        from . import productviews
        if tables and lakefiles.project_of(catalog):
            await productviews.try_refresh(lakefiles.project_of(catalog), force=True)      # (its views, and what they read)
        for t in tables or []:
            parts = [catalog] + t.split(".", 1)
            if len(parts) == 3 and not products.columns_of(*parts):
                await _columns_now(parts)
    warranty = {k: v for k, v in (("fresh_mode", fresh_mode), ("fresh_at", fresh_at), ("weekdays", weekdays), ("fresh_hours", fresh_hours),
                                       ("checks", checks), ("min_score", min_score), ("support", support), ("response", response)) if v is not None}
    try:
        if product:
            p, pw = await _product(product)
            if not pw["edit"]:
                raise ToolError("people who may write in its workspace change the draft")
            await known(p["catalog"])
            p = products.update(me(), p, name=name or None, description=description, tables=tbl, warranty=warranty or None, terms=terms, tags=tags,
                                changes=changes, **({"model": model or "0"} if model is not None else {}))
        else:
            if not (workspace and lakehouse and name):
                raise ToolError("a new product needs workspace, lakehouse and name (or name an existing product)")
            w = await _ws(workspace)
            _, write = await nbstore.access(me(), w["project-id"])
            if not write:
                raise ToolError("you draft products in workspaces where you may write")
            await known(lakehouse)
            p = products.create(me(), w["project-id"], lakehouse, name, description or "", tbl, warranty, terms or "", tags, model or None)
            audit.record(me().username, me().sub, "mcp", "Drafted a data product", pid=w["project-id"], detail={"product": p["name"]})
    except ApiError as e:
        raise ToolError(str(e)) from None
    p, pw = await _product(str(p["id"]))
    return products.out(p, see_draft=True)


@tool("adds")
async def submit_product(product: str) -> dict:
    """Send a data product's draft to its domain's owners and stewards for review (needs a description, tables and terms, and
    the workspace in a domain). draft.not_ready lists its tables lacking a description, an owner, a steward, or with
    private data not handled: a warning, not a block (fix them with document_table / save_table_security first, or tell
    the reviewer)."""
    from . import products
    p, pw = await _product(product)
    if not pw["edit"]:
        raise ToolError("people who may write in its workspace send it to review")
    try:
        products.send(me(), p)
    except ApiError as e:
        raise ToolError(str(e)) from None
    audit.record(me().username, me().sub, "mcp", "Sent a data product to review", pid=p["project_id"], detail={"product": p["name"]})
    return products.out(products.get(p["id"]), see_draft=True)


@tool("adds")
async def review_product(product: str, publish: bool, reason: str = "") -> dict:
    """Answer a data product's review: publish=true publishes the draft as its next version (major.minor.patch, worked out from
    what changed; new versions get their own views, older ones stay), publish=false sends it back with a reason. The domain's
    owners and stewards, not whoever sent it. A domain owner may publish their own draft without review (the version says so)."""
    from . import products
    p, pw = await _product(product)
    try:
        if publish:
            if not (pw["review"] or pw["self_publish"]):
                raise ToolError("a domain owner or steward publishes it once it's in review (not whoever sent it)")
            got = await products.publish(me(), p, reason)
            what = "Published a data product"
        else:
            if not pw["review"]:
                raise ToolError("the domain's owners and stewards answer a review")
            products.decline(me(), p, reason)
            got, what = None, "Sent a data product back"
    except ApiError as e:
        raise ToolError(str(e)) from None
    audit.record(me().username, me().sub, "mcp", what, pid=p["project_id"], detail={"product": p["name"], "version": (got or {}).get("published"),
                                                                                    **({"not_ready": got["not_ready"]} if (got or {}).get("not_ready") else {})})
    from . import readiness
    out = products.out(products.get(p["id"]), see_draft=True)
    return {**out, "warning": readiness.said(got["not_ready"])} if (got or {}).get("not_ready") else out


async def _writable(pid: str) -> bool:
    try:
        return (await nbstore.access(me(), pid))[1]
    except ApiError:
        return False


@tool("adds")
async def subscribe_product(product: str, workspace: str, lakehouse: str, accept_terms: bool, version: str = "", note: str = "") -> dict:
    """Use a data product in one of your workspaces (where you may write): its version's views go into the lakehouse's schema
    product_<slug> (`<lakehouse>.product_<slug>.<table>__v<major>_<minor>`). accept_terms must be true: you accept the
    product's acceptable-use terms (get_product shows them; tell the person what they say first) on the workspace's behalf.
    version: "major" or "major.minor" (default the latest); the subscription follows its major: patches reach it, and a
    new minor (which only adds) moves it within 10 minutes, the items Studio can rewrite repointed and the workspace's
    admins mailed; a new major is the workspace's to move to (plan_product_move). A public
    product subscribes at once; otherwise its owner approves (the status says "Requested"). The product's views run as its
    workspace (owner's rights): the workspace is granted those views only, never the tables underneath, and the rules of
    what they read hold on them for each reader. A product built on other products (get_product's built_on) needs the
    workspace's own subscriptions to them too (each owner approves the workspace): accepting its terms accepts theirs as
    well (tell the person what they say: get_product on each), and once approved it asks for the ones the workspace lacks
    (their owners approve) and stays "waiting" until they're all active (upstream_subscriptions shows them)."""
    from . import productsubs
    p, _ = await _product(product)
    w = await _ws(workspace)
    if not await _writable(w["project-id"]):
        raise ToolError("subscribe a workspace where you may write")
    try:
        s = await productsubs.request(me(), p, w["project-id"], lakehouse, version, accept_terms, note)
    except ApiError as e:
        raise ToolError(str(e)) from None
    audit.record(me().username, me().sub, "mcp", "Subscribed to a data product" if s["status"] == "active" else "Asked for a data product",
                 pid=w["project-id"], detail={"product": p["name"], "version": s["version"], "terms": s["terms_version"]})
    return productsubs.out(s, {w["project-id"]: w["project-name"]})


@tool("reads")
async def list_product_subscriptions(product: str = "", workspace: str = "") -> dict:
    """Subscriptions to a data product (its owner and the domain's owners see them all) or of a workspace you're in: status
    (Requested, Approved and waiting for the products it's built on, Active, Declined, Ended), version, who accepted which
    terms, the views to query; built_on and upstream_subscriptions for a product built on others."""
    from . import productsubs, products
    names = await datagov.workspace_names()
    if product:
        p, _ = await _product(product)
        if not await productsubs.decides(me(), p):
            mine = {w["project-id"] for w in await svc.my_workspaces(me())}
            rows = [x for x in productsubs.of_product(p["id"], ("requested", "waiting", "active", "declined", "ended")) if x["to_pid"] in mine]
        else:
            rows = productsubs.of_product(p["id"], ("requested", "waiting", "active", "declined", "ended"))
    elif workspace:
        w = await _ws(workspace)
        rows = productsubs.of_workspaces([w["project-id"]], ("requested", "waiting", "active", "declined", "ended"))
    else:
        rows = productsubs.of_workspaces([w["project-id"] for w in await svc.my_workspaces(me())])
    return {"subscriptions": [{"product": products.get(x["product_id"])["name"], **productsubs.out(x, names),
                               "terms_changed": productsubs.terms_changed(x, products.get(x["product_id"]))} for x in rows]}


@tool("adds")
async def answer_product_request(product: str, workspace: str, approve: bool, reason: str = "") -> dict:
    """Approve or decline a workspace's request for your data product (its owner, or the domain's owners). Declining needs a
    reason. Approving shares the product's tables with that workspace and makes its views there; for a product built on
    other products, it first asks for that workspace's subscriptions to them (or reuses those it has) and stays "waiting"
    until they're active. Approving a waiting one again tries to make it active (and says why it can't)."""
    from . import productsubs
    p, _ = await _product(product)
    if not await productsubs.decides(me(), p):
        raise ToolError("the product's owner answers requests")
    w = await _find_ws_any(workspace)
    s = productsubs.current(p["id"], w)
    if s is None or s["status"] != "requested" and not (approve and s["status"] == "waiting"):
        raise ToolError("no request from that workspace is waiting (list_product_subscriptions)")
    try:
        s = await productsubs.approve(me(), s, p, me().name or me().username) if approve else productsubs.decline(me(), s, reason)
    except ApiError as e:
        raise ToolError(str(e)) from None
    audit.record(me().username, me().sub, "mcp", "Approved a data product request" if approve else "Declined a data product request",
                 pid=w, detail={"product": p["name"], "reason": reason[:300]})
    return productsubs.out(s, await datagov.workspace_names())


@tool("destroys")
async def end_product_subscription(product: str, workspace: str, reason: str = "") -> dict:
    """End a workspace's subscription to a data product (or withdraw its request): its views there go, and the shares only it
    needed. The workspace itself (someone who may write there), or the product's owner or the domain's owners (with a
    reason, mailed to the workspace's admins). Reports and notebooks using its views stop working. Ending one that another of
    the workspace's subscriptions is built on is allowed; the answer's warning names those, whose views then fail too (and
    governance_todo lists them)."""
    from . import productsubs
    p, _ = await _product(product)
    w = await _find_ws_any(workspace)
    s = productsubs.current(p["id"], w)
    if s is None:
        raise ToolError("that workspace has no subscription to it (list_product_subscriptions)")
    consumer = await _writable(w)
    if not (consumer or productsubs.may_end(me(), p)):
        raise ToolError("the subscribing workspace, the product's owner or the domain's owners end a subscription")
    try:
        s = await productsubs.end(me(), s, p, reason, by_consumer=consumer and (not productsubs.may_end(me(), p) or not reason.strip()))
    except ApiError as e:
        raise ToolError(str(e)) from None
    audit.record(me().username, me().sub, "mcp", "Ended a data product subscription", pid=w, detail={"product": p["name"], "reason": reason[:300]})
    return productsubs.out(s, await datagov.workspace_names())


@tool("adds")
async def accept_product_terms(product: str, workspace: str) -> dict:
    """Accept a data product's changed acceptable-use terms for a workspace that subscribes to it (list_product_subscriptions
    shows terms_changed). Someone who may write in the subscribing workspace accepts them on its behalf: tell the person what
    the new terms say first (get_product)."""
    from . import productsubs
    p, _ = await _product(product)
    w = await _find_ws_any(workspace)
    s = productsubs.current(p["id"], w)
    if s is None or s["status"] != "active":
        raise ToolError("that workspace has no active subscription to it (list_product_subscriptions)")
    if not await _writable(w):
        raise ToolError("someone who may write in the subscribing workspace accepts the terms for it")
    if not productsubs.terms_changed(s, p):
        raise ToolError("its terms haven't changed since they were accepted")
    s = productsubs.accept_again(me(), s, p)
    audit.record(me().username, me().sub, "mcp", "Accepted a data product's new terms", pid=w, detail={"product": p["name"]})
    return productsubs.out(s, await datagov.workspace_names())


@tool("adds")
async def certify_product(product: str, state: str = "certified", reason: str | None = None, until: str | None = None) -> dict:
    """Endorse a published data product: state "certified" (its domain's owners and stewards; reason: why it can be relied
    on; until YYYY-MM-DD, a year from today when left out), "promoted" (its owner too) or "" (none). A product without
    certification or endorsement shows as Uncertified; only a certified one can be made public, and taking certification
    back makes a public product ask first again. Certifying is a person's decision: don't certify on your own initiative."""
    from . import products
    p, _ = await _product(product)
    if state not in ("certified", "promoted", ""):
        raise ToolError('state: "certified", "promoted" or ""')
    try:
        m = products.certify(me(), p, state, reason, until)
    except ApiError as e:
        raise ToolError(str(e)) from None
    audit.record(me().username, me().sub, "mcp", {"certified": "Certified a data product", "promoted": "Promoted a data product"}.get(state, "Took back a data product's endorsement"),
                 pid=p["project_id"], detail={"product": p["name"], "until": m["until"], "reason": m["reason"]})
    return products.out(products.get(p["id"]))


@tool("adds")
async def set_product_public(product: str, public: bool) -> dict:
    """Make a published data product public (anyone who accepts its terms subscribes at once, no approval) or ask first again.
    Its owner, or the domain's owners. Only a certified product goes public (certify_product). Data Governance's masks and
    row rules still hold underneath."""
    from . import productsubs, products
    p, _ = await _product(product)
    if not await productsubs.decides(me(), p):
        raise ToolError("its owner (or the domain's owners) makes it public")
    try:
        productsubs.set_public(p, public)
    except ApiError as e:
        raise ToolError(str(e)) from None
    audit.record(me().username, me().sub, "mcp", "Made a data product public" if public else "Made a data product ask first",
                 pid=p["project_id"], detail={"product": p["name"]})
    return products.out(products.get(p["id"]))


@tool("adds")
async def watch_product(product: str, workspace: str, on: bool = True) -> dict:
    """Get a mail when a data product your workspace subscribes to breaks its warranty (late data, a failing promised quality
    check, a column of its version gone or retyped), and when it keeps it again; on=false stops it. For you only."""
    from . import productsubs, productwarranty
    p, _ = await _product(product)
    w = await _ws(workspace)
    s = productsubs.current(p["id"], w["project-id"])
    if s is None or s["status"] != "active":
        raise ToolError("that workspace doesn't subscribe to it (subscribe_product)")
    productwarranty.watch(s, me(), on)
    return {"product": p["name"], "workspace": w["project-name"], "mail_when_it_breaks": on}


@tool("destroys")
async def set_product_owner(product: str, person: str) -> dict:
    """Hand a data product to someone else (their e-mail address or exact username): its owner, or the domain's owners
    (for when the owner left its workspace: the domain's owners act for it until then)."""
    from . import productsubs, productwarranty, products
    p, _ = await _product(product)
    if not await productsubs.decides(me(), p):
        raise ToolError("its owner, or the domain's owners, hand it to someone else")
    try:
        who = await datagov.person(person)
    except ApiError as e:
        raise ToolError(str(e)) from None
    productwarranty.set_owner(p, who)
    audit.record(me().username, me().sub, "mcp", "Handed a data product to someone", pid=p["project_id"], detail={"product": p["name"], "to": datagov.label(who)})
    return products.out(products.get(p["id"]))


@tool("adds")
async def measure_product(product: str) -> dict:
    """Measure a published data product's warranty now (Studio does every 10 minutes): kept or degraded, with what's wrong
    (late tables, failing promised quality checks, versions' columns gone or retyped)."""
    from . import productwarranty, products
    p, _ = await _product(product)
    await productwarranty.measure(p)
    return products.out(products.get(p["id"]))["warranty_status"] if products.latest(p["id"]) else {"state": "not published"}


@tool("destroys")
async def deprecate_product_version(product: str, version: str, retire_on: str, notice: str = "", ends_product: bool = False) -> dict:
    """Deprecate a data product version ("major.minor"): it can't be subscribed to any more, and it's retired on retire_on
    (YYYY-MM-DD, after today). Its subscribers' workspace admins are mailed now (with notice), two weeks and two days before.
    On the date its views go and its subscriptions move to the newest version of the same major, or end when there's none.
    Another live version must exist, unless ends_product (the product ends with it: on the date its subscriptions end and
    it leaves the catalog). Its owner, or the domain's owners."""
    from . import productlife, productsubs
    p, _ = await _product(product)
    if not await productsubs.decides(me(), p):
        raise ToolError("its owner, or the domain's owners, deprecate a version")
    try:
        x = await productlife.deprecate(me(), p, version, retire_on, notice, ends_product=ends_product)
    except ApiError as e:
        raise ToolError(str(e)) from None
    audit.record(me().username, me().sub, "mcp", "Deprecated a data product version", pid=p["project_id"], detail={"product": p["name"], "version": x["mm"], "retire_on": x["retire_on"]})
    return {"version": x["mm"], "state": x["state"], "retire_on": x["retire_on"]}


@tool("adds")
async def extend_product_version(product: str, version: str, retire_on: str, reason: str) -> dict:
    """Move a deprecated version's retirement date later, with a reason its subscribers are mailed (and the scorecard counts).
    Its owner, or the domain's owners."""
    from . import productlife, productsubs
    p, _ = await _product(product)
    if not await productsubs.decides(me(), p):
        raise ToolError("its owner, or the domain's owners, move the date")
    try:
        x = await productlife.extend(me(), p, version, retire_on, reason)
    except ApiError as e:
        raise ToolError(str(e)) from None
    audit.record(me().username, me().sub, "mcp", "Moved a data product version's retirement", pid=p["project_id"], detail={"product": p["name"], "version": x["mm"], "reason": reason[:300]})
    return {"version": x["mm"], "retire_on": x["retire_on"], "extensions": len(x["extensions"])}


async def _sub_of(product: str, workspace: str, write: bool = True):
    from . import productsubs
    p, _ = await _product(product)
    w = await _ws(workspace)
    if write and not await _writable(w["project-id"]):
        raise ToolError("someone who may write in the subscribing workspace moves it")
    s = productsubs.current(p["id"], w["project-id"])
    if s is None:
        raise ToolError("that workspace doesn't subscribe to it")
    return p, w, s


@tool("reads")
async def plan_product_move(product: str, workspace: str, version: str) -> dict:
    """What moving a workspace's subscription to another version ("major.minor") would do, changing nothing: the views
    (old → new, with the owner's changes: renamed, made from, removed), and every item in the workspace that names the old
    views (saved queries, notebooks, pipelines, lake views, semantic models, data agents, apps, reports, table shortcuts,
    views), each with its diff
    and a state: "moves" (repointed), "needs you" (uses something removed: listed with the owner's note), "check" (worth a
    look). Pass plan_id to move_product_subscription to move exactly this. Someone who may write in the workspace."""
    from . import productmigrate
    p, _w, s = await _sub_of(product, workspace)
    try:
        return await productmigrate.plan(me(), s, p, version)
    except ApiError as e:
        raise ToolError(str(e)) from None


@tool("destroys")
async def move_product_subscription(product: str, workspace: str, version: str, repoint: bool = True, plan_id: str = "",
                                    leave_broken: bool = False) -> dict:
    """Move a workspace's subscription to another live version ("major.minor"; within a major Studio does it by itself:
    subscriptions follow the newest minor, and can't go back to an older one): that version's views are made, the
    workspace's items naming the old views are repointed to the new ones (repoint; see plan_product_move: renamed columns
    keep their old output names), then the old views go; its semantic model copy follows. An item that can't be written
    puts the others back and nothing moves. plan_id (from plan_product_move): refused if anything changed since. Items using
    something the new version removed stop the move unless leave_broken (then they're listed to change by hand). Undo
    with undo_product_move while the old version isn't retired. repoint false: only the views move. Someone who may write
    there."""
    from . import productlife, productmigrate, productsubs
    p, w, s = await _sub_of(product, workspace)
    try:
        if repoint:
            out = await productmigrate.apply(me(), s, p, version, plan_id=plan_id, leave_broken=leave_broken)
            s = out["subscription"]
        else:
            s = await productlife.move(s, p, version, me())
            out = {}
    except ApiError as e:
        raise ToolError(str(e)) from None
    audit.record(me().username, me().sub, "mcp", "Moved a data product subscription" + (" and its items" if repoint else ""), pid=w["project-id"],
                 detail={"product": p["name"], "version": s["version"], "items": out.get("rewritten", [])[:50]})
    res = productsubs.out(s, {w["project-id"]: w["project-name"]})
    if repoint:
        res.update({k: out[k] for k in ("migration", "rewritten", "change_by_hand", "check")})
    return res


@tool("destroys")
async def purge_product(product: str, reason: str, confirm_name: str) -> dict:
    """Remove a data product altogether: platform admins only, for a demo reset or one published by mistake. Its active
    subscriptions end (views, model copies and the shares only they needed go; the workspaces' admins are mailed the reason),
    every version's views go, and its records (versions, subscriptions, history) are deleted; the name is free again.
    confirm_name: the product's exact name. To stop offering a product the governed way, deprecate its versions instead
    (deprecate_product_version, ends_product for the last). Never do this without the person asking for it."""
    from . import productlife
    _platform_admin("purge_product")
    p, _ = await _product(product)
    if confirm_name.strip().lower() != p["name"].lower():
        raise ToolError(f"confirm_name must be the product's name: {p['name']}")
    try:
        out = await productlife.purge(me(), p, reason)
    except ApiError as e:
        raise ToolError(str(e)) from None
    audit.record(me().username, me().sub, "mcp", "Removed a data product", pid=p["project_id"],
                 detail={"product": p["name"], "reason": reason[:300], "subscriptions_ended": out["subscriptions_ended"]})
    return out


@tool("destroys")
async def undo_product_move(product: str, workspace: str, migration: int = 0) -> dict:
    """Undo a workspace's last move of a data product subscription (migration: its id from move_product_subscription; 0:
    the last): back to the version before, with the items repointed then put back as they were (an item changed since is
    left as it is, and listed). Not once the old version is retired. Someone who may write in the workspace."""
    from . import productmigrate, productsubs
    p, w, s = await _sub_of(product, workspace)
    ms = [m for m in productmigrate.migrations(s["id"]) if not m["undone_at"]]
    mid = migration or (ms[0]["id"] if ms else 0)
    try:
        out = await productmigrate.undo(me(), s, p, mid)
    except ApiError as e:
        raise ToolError(str(e)) from None
    audit.record(me().username, me().sub, "mcp", "Undid a data product move", pid=w["project-id"],
                 detail={"product": p["name"], "back_to": out["subscription"]["version"], "left": out["left_as_they_are"]})
    return {**productsubs.out(out["subscription"], {w["project-id"]: w["project-name"]}), "left_as_they_are": out["left_as_they_are"]}


@tool("reads")
async def product_scorecard(product: str = "", domain: str = "") -> dict:
    """The Data Products scorecard (last 30 days): for a product, the warranty kept (share of measurements, breaks,
    interface breaks), subscribers per version, queries through its views per workspace, what's built on it (reports,
    pipelines, notebooks, data agents), retirement extensions, whether it's unused, its tables' readiness gaps
    (not_ready: no description, owner or steward, private data not handled); for a domain, its products together and
    coverage (of its tables shared with other workspaces, how many are in a product). Product: anyone who can see it in
    its workspace or domain; domain: its people and platform admins."""
    from . import productscore
    if product:
        p, pw = await _product(product)
        from . import productsubs
        if not (pw["see_draft"] or await productsubs.decides(me(), p)):
            raise ToolError("its workspace's members and its domain's people see its scorecard")
        try:
            await productscore.refresh_product(p)
        except Exception:                                 # noqa: BLE001 — the hourly figures will do
            pass
        return productscore.card(p)
    d = next((x for x in datagov.domains() if x["name"].lower() == domain.strip().lower()), None)
    if d is None:
        raise ToolError(f"no domain {domain!r} (list_domains)")
    if not datagov.may_view_domain(me(), d):
        raise ToolError("a domain's people and platform admins see its scorecard")
    return productscore.domain_card(d["id"])


async def _find_ws_any(ref: str) -> str:
    """A workspace id from its id or exact name, among all workspaces (an owner answers requests from workspaces they aren't in)."""
    names = await datagov.workspace_names()
    if ref in names:
        return ref
    hits = [pid for pid, n in names.items() if n.lower() == ref.strip().lower()]
    if len(hits) != 1:
        raise ToolError(f"no workspace {ref!r}" if not hits else f"several workspaces are called {ref!r}: use its id")
    return hits[0]


@tool("destroys")
async def delete_product_draft(product: str) -> dict:
    """Delete a data product that was never published (someone who may write in its workspace)."""
    from . import products
    p, pw = await _product(product)
    if not pw["delete"]:
        raise ToolError("only a draft that was never published is deleted, by someone who may write in its workspace")
    products.delete(p)
    audit.record(me().username, me().sub, "mcp", "Deleted a data product draft", pid=p["project_id"], detail={"product": p["name"]})
    return {"deleted": p["name"]}


@tool("adds")
async def certify_table(table: str, state: str = "certified", reason: str | None = None, until: str | None = None) -> dict:
    """Endorse a table: state "certified", "promoted" or "" (none); reason and until (YYYY-MM-DD, after which it shows as run out)
    count for certified (after the end date it shows that it ran out); left out, they stay as they are. Certifying: workspace admins and the domain's owners and stewards."""
    pid, parts, p = await _gov(table)
    ref = datagov.table_ref(*parts)
    if not datagov.may_endorse(p):
        raise ToolError("only the workspace's contributors promote; workspace admins and the domain's owners and stewards certify")
    marks.save(pid, ref, state, marks.get(pid, ref)["tags"], me().username, datagov.may_assign(p), reason=reason, until=until)
    await datagov.after_certified(pid, ref, me())
    return _gov_out(pid, parts)


@tool("adds")
async def set_table_domain(table: str, domain: str = "") -> dict:
    """Put one table in another domain than its workspace's, for a workspace that holds data of several business areas; "" puts it back
    with the workspace's domain. That domain's owners and stewards then look after this table. The workspace's admins decide."""
    pid, parts, p = await _gov(table)
    if not (p["admin"] or p["platform_admin"]):
        raise ToolError("the workspace's admins choose a table's domain")
    did = None
    if domain.strip():
        hits = [d for d in datagov.domains() if d["name"].lower() == domain.strip().lower()]
        if not hits:
            raise ToolError(f"no domain {domain!r} (list_domains)")
        did = hits[0]["id"]
    cur = p["domain"]
    if cur and cur["id"] != (did or (p["ws_domain"] or {}).get("id")) and not p["platform_admin"] \
            and "owner" not in datagov.roles_of(me().sub).get(cur["id"], set()):
        raise ToolError(f"the table is in {cur['name']}: its owners let it go (or a platform admin)")
    datagov.set_table_domain(pid, datagov.table_ref(*parts), did, me().username)
    return _gov_out(pid, parts)


@tool("adds")
async def request_certification(table: str, note: str = "") -> dict:
    """Ask for a table to be certified, with a note on why it's ready (its owner or steward, or a contributor). The domain's stewards
    (or workspace admins) see it in their to-do and answer with answer_certification_request."""
    pid, parts, p = await _gov(table)
    ref = datagov.table_ref(*parts)
    if not datagov.may_describe(p, datagov.info(pid, ref), me().sub):
        raise ToolError("the table's owner and steward, and the workspace's contributors, ask for certification")
    datagov.ask_certification(pid, ref, me(), note)
    return {**_gov_out(pid, parts), "certification_requested": True}


@tool("adds")
async def answer_certification_request(table: str, certify: bool, reason: str, until: str = "") -> dict:
    """Answer a request to certify a table: certify (until YYYY-MM-DD, a year from today if left out) or decline; reason is what
    the person who asked reads (they get a mail). Workspace admins and the domain's owners and stewards."""
    pid, parts, p = await _gov(table)
    if not datagov.may_assign(p):
        raise ToolError("workspace admins and the domain's owners and stewards answer certification requests")
    req = datagov.answer_request(pid, datagov.table_ref(*parts), me(), certify, reason, until)
    mailed = await datagov.tell_requester(req, ".".join(parts), (await datagov.workspace_names()).get(pid, ""))
    return {**_gov_out(pid, parts), "answered": req["status"], "requester_mailed": mailed}


@tool("reads")
async def list_domains() -> dict:
    """Domains (groups of workspaces under owners and stewards), with their workspaces and how documented their tables are."""
    names = await datagov.workspace_names()
    mine = {w["project-id"] for w in await svc.my_workspaces(me())}      # (a role there: not one a shared table puts in Lakekeeper's list)
    out, known = [], {}
    for d in datagov.domains():
        full = datagov.may_view_domain(me(), d)          # (others: the workspaces they're members of)
        by_ws = await datagov.domain_health(d["id"], names, known, only=None if full else mine)
        pids, hs = list(by_ws), list(by_ws.values())
        tot = datagov.total(hs)
        out.append({"id": d["id"], "name": d["name"], "description": d["description"] or "", "owners": [x["name"] for x in d["owners"]],
                    "stewards": [x["name"] for x in d["stewards"]], "workspaces": [names[x] for x in pids], **tot,
                    "tables_needing_attention": sum(len(h["problems"]) for h in hs)})
    return {"domains": out}


@tool("reads")
async def governance_todo() -> dict:
    """What needs you as a domain's owner or steward, or a table's owner or steward: tables without description or owner, owners who
    left, certification running out, private data not masked, failing quality checks, certification requests waiting for you
    ("asked": answer_certification_request), tables shared with another domain for 60+ days on a share running beyond 90
    days and still uncertified (certify_table), "products" needing you (degraded, owner left, or relied on by 3+ workspaces
    and uncertified after 60 days: certify_product), tables written from data whose rules they lack ("rules_lost": the
    source's row rules, or masked columns copied unmasked, in any domain or workspace: add the rules with
    save_table_security, or a view), and tables copied from another domain's data ("copied_from": a shared table, a
    shortcut to one, or a product's views written into a table; its rules and freshness don't follow the copy: use a view,
    or dismiss_copy_flag with a reason; workspace admins see these too). broken_subscriptions: your workspaces'
    product subscriptions whose views fail because the workspace no longer subscribes to a product they're built on. As a
    workspace admin also: table shares ending within 14 days or ended lately, of your workspace's tables (renew_share) or shared
    with your workspace ("shares"), and tables your workspace shares with 3 or more workspaces, or across domains, to make a data
    product of ("make_a_product": save_product_draft; only a hint)."""
    from . import copyflags, productsubs
    names = await datagov.workspace_names()
    rows = await datagov.todo(me(), names)
    sh = await sharing.todo(me(), names)
    todo = []
    for r in rows[:300]:
        x = {"table": f"{r['catalog']}.{r['schema']}.{r['table']}", "workspace": r["workspace"], "needs": r["issues"], "why": r["why"]}
        if "copied" in r["kinds"]:
            fl = copyflags.open_for(r["pid"]).get(x["table"], [])
            x["copied_from"] = [f["source"] for f in fl]
            if lost := {f["source"]: f["lost"] for f in fl if f.get("lost")}:
                x["rules_lost"] = lost
        todo.append(x)
    out = {"todo": todo, "count": len(rows)}
    from . import productwarranty
    if prods := productwarranty.to_do(me()):
        out["products"] = [{"product": x["product"]["name"], "needs": x["why"]} for x in prods]
    mine = [w["project-id"] for w in await svc.my_workspaces(me())]
    broken = [{"product": b["product"], "workspace": names.get(b["sub"]["to_pid"], b["sub"]["to_pid"]), "lakehouse": b["sub"]["lakehouse"],
               "needs": f"a subscription to {', '.join(b['missing'])} again (its views read them)"} for b in productsubs.broken(mine)]
    if broken:
        out["broken_subscriptions"] = broken
    if sh["shares"]:
        out["shares"] = [{"table": f"{s['catalog']}.{s['schema_name']}.{s['table_name']}", "workspace": s["workspace"], "with": s["with"],
                          "until": s["until"], "state": s["state"], **({"days_left": s["days_left"]} if s["days_left"] is not None else {}),
                          "you": "the sharing workspace's admin (renew_share)" if s["side"] == "owner" else "an admin of the workspace it's shared with"}
                         for s in sh["shares"]]
    if sh["products"]:
        out["make_a_product"] = [{"table": f"{h['catalog']}.{h['schema']}.{h['table']}", "workspace": h["workspace"], "why": h["why"],
                                  **({"in_product": h["product"]["name"]} if h["product"] else {})} for h in sh["products"]]
    return out


@tool("reads")
async def demand_map(lakehouse: str = "", workspace: str = "", domain: str = "") -> dict:
    """What other workspaces need from a lakehouse's tables (give one of lakehouse, workspace = its lakehouses, domain = its
    workspaces' lakehouses): every table they read (shared, through a shortcut, a product's views, or by full name) with its
    consumers (workspaces; people, queries and runs over 90 days of the query history; their items by kind), the columns each
    uses (columns_unused: none does), the joins they make (keys, which workspaces), measures rebuilt in two or more workspaces
    (the same expression over the same columns), and candidate products: tables the same consumers join together, with the
    joins as relationships, the repeated measures and the consumers (tables all in a published product already aren't
    suggested: in_products names them). Start a product from one with save_product_draft
    (in the tables' workspace and lakehouse). For the workspace's admins, its domain's owners and stewards, platform admins;
    names and counts only, never the consumers' data or SQL. "limits" says what it can't see."""
    from . import demand
    given = [(k, v.strip()) for k, v in (("lakehouse", lakehouse), ("workspace", workspace), ("domain", domain)) if v.strip()]
    if len(given) != 1:
        raise ToolError("give one of lakehouse, workspace or domain")
    kind, ref = given[0]
    if kind == "workspace":
        names = await datagov.workspace_names()
        hits = [p for p, n in names.items() if p == ref or n.lower() == ref.lower()]
        if len(hits) != 1:
            raise ToolError(f"no workspace {ref!r} (list_workspaces)")
        ref = hits[0]
    elif kind == "domain":
        hits = [d for d in datagov.domains() if d["name"].lower() == ref.lower() or str(d["id"]) == ref]
        if not hits:
            raise ToolError(f"no domain {ref!r} (list_domains)")
        ref = str(hits[0]["id"])
    try:
        m = await demand.demand_map(me(), f"{kind}:{ref}")
    except ApiError as e:
        raise ToolError(str(e)) from None
    for t in m["tables"]:
        for c in t["consumers"]:
            c["last"] = _when(c["last"]) if c["last"] else None
    return m


@tool("adds")
async def dismiss_copy_flag(table: str, source: str, reason: str) -> dict:
    """Dismiss a copy flag (governance_todo's copied_from): table ("lakehouse.schema.table") was written from source, another
    domain's data, and that's on purpose, e.g. an aggregate above every rule's grain. reason is required and kept (the
    table's governance page shows who dismissed it and why). The table's workspace admins, its owner or steward, or its
    domain's owners and stewards."""
    from . import copyflags
    pid, parts, p = await _gov(table)
    info = datagov.info(pid, datagov.table_ref(*parts))
    if not copyflags.may_dismiss(p, info, me().sub):
        raise ToolError("the table's workspace admins, its owner or steward, or its domain's owners and stewards dismiss its copy flags")
    try:
        f = copyflags.dismiss(me(), *parts, source, reason)
    except ApiError as e:
        raise ToolError(str(e)) from None
    audit.record(me().username, me().sub, "mcp", "Dismissed a copy flag", pid=pid, target=".".join(parts), detail={"source": source, "reason": reason[:300]})
    return {"table": ".".join(parts), "source": f["source"], "dismissed_by": f["dismissed_by"], "reason": f["reason"]}


@tool("reads")
async def search_glossary(query: str = "", domain: str = "") -> dict:
    """Glossary terms (the business's words, their definitions and synonyms), with the columns that hold them. domain: a domain's name, or "" for all."""
    did = ""
    if domain.strip():
        hits = [d for d in datagov.domains() if d["name"].lower() == domain.strip().lower()]
        if not hits:
            raise ToolError(f"no domain {domain!r} (list_domains)")
        did = hits[0]["id"]
    rows = datagov.terms(did, query)
    mine, roles = {w["project-id"] for w in await svc.my_workspaces(me())}, datagov.roles_of(me().sub)

    def seen(u):                                          # (the columns of workspaces this person may see, as the term page)
        d = datagov.table_domain(u["pid"], datagov.table_ref(u["catalog"], u["schema"], u["table"]))
        return u["pid"] in mine or bool(d and roles.get(d["id"]))
    return {"terms": [{"name": t["name"], "definition": t["definition"], "synonyms": t["synonyms"], "status": t["status"],
                       "domain": next((d["name"] for d in datagov.domains() if d["id"] == t["domain_id"]), None),
                       "columns": [f"{u['catalog']}.{u['schema']}.{u['table']}.{u['col']}" for u in datagov.term_uses(t["id"]) if seen(u)][:50]} for t in rows[:200]]}


@tool("destroys")
async def save_glossary_term(name: str, definition: str = "", synonyms: str = "", domain: str = "", status: str = "draft", new_name: str = "") -> dict:
    """Add or replace a glossary term (by name, within its domain): what's left out is emptied (definition, synonyms) or set to draft.
    new_name: renames it (its uses stay). domain: a domain's name ("" = shared by all: domain owners and platform admins);
    status: "draft" or "approved". A domain's terms: its owners and stewards."""
    did = None
    if domain.strip():
        hits = [d for d in datagov.domains() if d["name"].lower() == domain.strip().lower()]
        if not hits:
            raise ToolError(f"no domain {domain!r} (list_domains)")
        did = hits[0]["id"]
    if not datagov.may_edit_term(me(), did):
        raise ToolError("a domain's terms: its owners and stewards; shared terms: domain owners and platform admins")
    same = [t for t in datagov.terms() if (t["domain_id"] or None) == did and t["name"].lower() == " ".join(name.split()).lower()]
    if new_name.strip() and not same:
        raise ToolError(f"no term {name!r} to rename there")
    tid = datagov.save_term(same[0]["id"] if same else None, new_name.strip() or name, definition, synonyms, did, status, me().username)
    return {"term": {k: v for k, v in datagov.term(tid).items() if k in ("id", "name", "definition", "synonyms", "status")}}


def _domain_named(domain: str | int) -> dict:
    hits = [d for d in datagov.domains() if str(d["id"]) == str(domain) or d["name"].lower() == str(domain).strip().lower()]
    if not hits:
        raise ToolError(f"no domain {domain!r} (list_domains)")
    return datagov.domain(hits[0]["id"])


def _domain_powers(d: dict) -> set[str]:
    out = set(datagov.roles_of(me().sub).get(d["id"], set()))
    if me().kind == "admin":
        out.add("admin")
    return out


@tool("destroys")
async def delete_glossary_term(name: str, domain: str = "") -> dict:
    """Delete a glossary term (columns linked to it lose the link). A domain's terms: its owners and stewards; shared ones: domain owners and platform admins."""
    did = _domain_named(domain)["id"] if domain.strip() else None
    if not datagov.may_edit_term(me(), did):
        raise ToolError("a domain's terms: its owners and stewards; shared terms: domain owners and platform admins")
    same = [t for t in datagov.terms() if (t["domain_id"] or None) == did and t["name"].lower() == " ".join(name.split()).lower()]
    if not same:
        raise ToolError(f"no term {name!r} there")
    return {"deleted": datagov.delete_term(same[0]["id"])}


@tool("destroys")
async def save_domain(name: str, description: str = "", owner: str = "", id: int = 0) -> dict:
    """Make a governance domain (platform admins; owner: username or e-mail, default you), or change one's name and description
    (id: the domain's; its owners and platform admins)."""
    if id:
        d = datagov.domain(id)
        if not _domain_powers(d) & {"owner", "admin"}:
            raise ToolError("only the domain's owners and platform admins change it")
        datagov.save_domain(id, name, description, me().username)
        return {"domain": datagov.domain(id)}
    if me().kind != "admin":
        raise ToolError("only platform admins make domains")
    p = await datagov.person(owner) if owner.strip() else {"sub": me().sub, "name": me().name or me().username, "username": me().username}
    did = datagov.save_domain(None, name, description, me().username)
    datagov.set_person(did, p, "owner", True, me().username)
    return {"domain": datagov.domain(did)}


@tool("destroys")
async def delete_domain(domain: str) -> dict:
    """Delete a domain (platform admins): refused while workspaces, given tables or terms are in it."""
    if me().kind != "admin":
        raise ToolError("only platform admins delete domains")
    return {"deleted": datagov.delete_domain(_domain_named(domain)["id"])}


@tool("destroys")
async def set_domain_person(domain: str, person: str, role: str = "steward", on: bool = True) -> dict:
    """Name a domain's owner (platform admins) or steward (its owners and platform admins), or take them off (on=false).
    person: username or e-mail address."""
    d = _domain_named(domain)
    powers = _domain_powers(d)
    if role == "owner" and "admin" not in powers:
        raise ToolError("only platform admins name a domain's owners")
    if role == "steward" and not powers & {"owner", "admin"}:
        raise ToolError("only the domain's owners and platform admins name its stewards")
    if on:
        p = await datagov.person(person)
    else:
        p = next((x for x in d["owners"] + d["stewards"] if x["role"] == role and person.lower() in
                  (x["sub"].lower(), str(x.get("username", "")).lower(), str(x.get("email", "")).lower(), str(x.get("name", "")).lower())), None)
        if p is None:
            raise ToolError(f"not a {role} of {d['name']}")
    datagov.set_person(d["id"], p, role, on, me().username)
    return {"domain": d["name"], "owners": [x["name"] for x in datagov.domain(d["id"])["owners"]], "stewards": [x["name"] for x in datagov.domain(d["id"])["stewards"]]}


@tool("adds")
async def set_workspace_domain(workspace: str, domain: str = "") -> dict:
    """Put a workspace in a domain, or take it out (domain ""). Its admins choose among the domains; taking it out of one needs
    that domain's owners (or a platform admin). Tables can have their own domain (set_table_domain)."""
    w = await _ws(workspace)
    pid = w["project-id"]
    await svc.require(me(), pid, "read_grants", "choose the workspace's domain")
    cur = datagov.domain_of(pid)
    new = _domain_named(domain) if domain.strip() else None
    if cur and (not new or new["id"] != cur["id"]) and "owner" not in datagov.roles_of(me().sub).get(cur["id"], set()) and me().kind != "admin":
        raise ToolError(f"the workspace is in {cur['name']}: its owners move it out")
    d = datagov.set_workspace_domain(pid, new["id"] if new else None, me().username)
    return {"workspace": w["project-name"], "domain": d["name"] if d else None}


@tool("reads")
async def list_brands(svg: bool = False) -> dict:
    """Brands (one look for every app and report of a company or brand on the platform): colours, font, chart palette, logo,
    the brand's rules for reports and numbers, and the domains that carry it. A workspace's brand is its domain's. svg: include
    the logo and icon SVGs."""
    from . import brands
    me()
    names = {d["id"]: d["name"] for d in datagov.domains()}
    return {"brands": [{**brands.public(b, svg), "domains": [names[x] for x in b["domains"] if x in names]} for b in brands.brands()]}


@tool("destroys")
async def save_brand(name: str, primary: str, palette: list[str], base: str = "", font: str = "sans serif", background: str = "",
                     secondary_background: str = "", text: str = "", logo: str = "", icon: str = "", rules: str = "", id: int = 0) -> dict:
    """Make a brand, or change one (id: the brand's; the whole brand is given each time) — platform admins. Colours #RRGGBB:
    primary (required), background, secondary_background, text (optional). base: "" (as the viewer's browser has it), "light" or
    "dark". font: "sans serif", "serif" or "monospace". palette: 3 to 10 colours for charts, in order. logo / icon: SVG text
    (up to 50 KB; only shapes, text, groups, gradients and clip paths: no scripts, event handlers, images, external links or
    url(...) other than url(#id); refused with the reason otherwise). rules: the brand's rules for reports and numbers (Markdown,
    up to 5,000 characters; given to the app builder). Workspaces of domains with this brand get it in their apps at once and in
    their reports in the background."""
    from . import brands
    if me().kind != "admin":
        raise ToolError("only platform admins make and change brands")
    bid = brands.save(id or None, name, primary, me().username, base=base, font=font, background=background,
                      secondary_background=secondary_background, text=text, palette=palette, logo=logo, icon=icon, rules=rules)
    audit.record(me().username, me().sub, "mcp", "Changed a brand" if id else "Made a brand", detail={"brand": name})
    brands.later(brands.workspaces_with(bid))
    return {"brand": brands.public(brands.brand(bid))}


@tool("destroys")
async def delete_brand(brand: str) -> dict:
    """Delete a brand (platform admins): its domains' workspaces go back to the company theme (apps at once, reports in the background)."""
    from . import brands
    if me().kind != "admin":
        raise ToolError("only platform admins delete brands")
    b = brands.named(brand)
    pids = brands.workspaces_with(b["id"])
    out = brands.delete(b["id"])
    audit.record(me().username, me().sub, "mcp", "Deleted a brand", detail={"brand": b["name"]})
    rpt._soon(brands.after_delete(b["id"], pids))
    return {"deleted": out["name"], "domains_unbranded": len(out["domains"])}


@tool("adds")
async def set_domain_brand(domain: str, brand: str = "") -> dict:
    """Give a domain a brand (brand "": none, back to the company theme) — the domain's owners and platform admins. Its workspaces'
    apps get the brand at once (next time they're opened), their reports in the background (apply_brand does it at once)."""
    from . import brands
    d = _domain_named(domain)
    if not _domain_powers(d) & {"owner", "admin"}:
        raise ToolError("only the domain's owners and platform admins choose its brand")
    b = brands.set_domain(d["id"], brands.named(brand)["id"] if brand.strip() else None, me().username)
    audit.record(me().username, me().sub, "mcp", "Set a domain's brand", detail={"domain": d["name"], "brand": b["name"] if b else ""})
    brands.later(datagov.workspaces_of(d["id"]))
    return {"domain": d["name"], "brand": b["name"] if b else None, "workspaces": len(datagov.workspaces_of(d["id"]))}


@tool("adds")
async def apply_brand(workspace: str) -> dict:
    """(Re)apply the workspace's brand (its domain's) to all its reports now: the brand's chart palette as the dashboards' colour
    scheme, its theme (primary colour, font, colours) and the logo in the title area; without a brand, takes a brand's look off
    them. Reports made before the brand get it this way. Workspace admins, the domain's owners and platform admins. (Apps follow
    the brand by themselves.)"""
    from . import brands
    w = await _ws(workspace)
    pid = w["project-id"]
    d = datagov.domain_of(pid)
    if me().kind != "admin" and not (d and "owner" in datagov.roles_of(me().sub).get(d["id"], set())):
        await svc.require(me(), pid, "read_grants", "apply the brand to the workspace's reports")
    out = await brands.apply_reports(pid)
    return {"workspace": w["project-name"], "domain": d["name"] if d else None, **out}


async def _admin_ws(workspace: str, what: str) -> str | None:
    """The workspace of an admin tool ("": the whole platform, platform admins)."""
    if not workspace:
        if me().kind != "admin":
            raise ToolError(f"{what} of the whole platform are for platform admins: name a workspace you administer")
        return None
    w = await _ws(workspace)
    await svc.require(me(), w["project-id"], "read_grants", f"see {what}")
    return w["project-id"]


@tool("reads")
async def audit_log(workspace: str = "", person: str = "", search: str = "", since: str = "", until: str = "", failed_only: bool = False,
                    limit: int = 100) -> dict:
    """Who did what in Studio, its API and MCP (90 days): changes, downloads, sign-ins, newest first. Workspace admins: their workspace;
    platform admins: workspace "" = everything. search: in action, item and details; since / until: YYYY-MM-DD."""
    pid = await _admin_ws(workspace, "the audit log")
    rows = audit.entries(pid, person, search, since, until, "", failed_only, limit=max(1, min(limit, 500)), tests=pid is not None)
    return {"entries": [{"at": _when(r["at"]), "person": r["who"], "via": r["via"], "action": r["action"], "workspace_id": r["project_id"],
                         "target": r["target"], "ok": bool(r["ok"]), "times": r["n"], **r["detail"]} for r in rows]}


def _platform_admin(what: str):
    if me().kind != "admin":
        raise ToolError(f"{what} is for platform admins")


@tool("destroys")
async def reset_second_factor(person: str) -> dict:
    """When someone lost their second factor (a new laptop, a lost phone): removes their passkeys, authenticator apps and
    recovery codes and signs them out everywhere; at their next sign-in they set up a new one (their password stays).
    person: their email or username. Guests and creators only (a platform admin's is reset on the server: ./poldrix
    reset-2fa). Platform admins only; confirm with the person who's asking, and that it's really them, before calling it.
    Recorded in the audit log."""
    from . import people
    _platform_admin("reset_second_factor")
    want = person.strip().lower()
    match = [p for p in await people.people() if want and want in ((p.get("email") or "").lower(), (p.get("username") or "").lower())]
    if not match:
        raise ToolError(f"No guest or creator {person!r} (a platform admin's second factor: ./poldrix reset-2fa on the server)")
    res = await people.reset_second_factor(match[0]["sub"])
    audit.record(me().username, me().sub, "mcp", f"Reset the second factor of {res['email'] or res['username']}",
                 detail={"sub": match[0]["sub"], "removed": res["removed"]})
    return res


@tool("reads")
async def admin_list_workspaces(offset: int = 0, limit: int = 100, search: str = "", domain: str = "") -> dict:
    """Admin API (Fabric: Admin - Workspaces): every workspace of the platform, whether you're in it or not, by name: its domain, owner,
    members (how many, admins), lakehouses and contents counted. Paged: limit up to 200, next_offset for the next page (null: the last).
    search: in the name (or the id); domain: a domain's name. Platform admins only; read-only, recorded in the audit log."""
    from . import adminapi
    _platform_admin("admin_list_workspaces")
    try:
        r = await adminapi.workspaces(offset, limit, search, domain)
    except ApiError as e:
        raise ToolError(str(e)) from None
    audit.record(me().username, me().sub, "mcp", "Listed every workspace (admin API)", detail={"offset": offset, "search": search, "domain": domain})
    return r


@tool("reads")
async def admin_list_items(workspace: str = "", type: str = "", offset: int = 0, limit: int = 100) -> dict:
    """Admin API (Fabric: Admin - Items): the items of every workspace (workspace "": all, in workspace name order; or a workspace id),
    each with its workspace, type, name and Studio link; type: one kind (whoami's item_types). Paged: limit up to 200, next_offset (null:
    the last page). Platform admins only; read-only, recorded in the audit log."""
    from . import adminapi
    _platform_admin("admin_list_items")
    try:
        r = await adminapi.items(workspace.strip() or None, type.strip(), offset, limit)
    except ApiError as e:
        raise ToolError(str(e)) from None
    for i in r["items"]:
        i["url"] = config.PUBLIC_URL + i["url"] if i.get("url") else None
    audit.record(me().username, me().sub, "mcp", "Listed every item (admin API)", pid=workspace.strip(), detail={"offset": offset, "type": type})
    return r


@tool("reads")
async def admin_scan_workspaces(workspaces: list[str], lineage: bool = True, users: bool = True, schema: bool = False) -> dict:
    """Admin API scanner (Fabric: WorkspaceInfo getInfo): metadata of 1 to 100 workspaces (ids or names; admin_list_workspaces pages
    them): items with their governance (description, owner, steward, endorsement, tags), tables (rows, bytes, governance, private
    columns, row and column rules, which workspaces they're shared with, a domain of their own; schema=true: their columns), data
    sources (connections, without secrets), users=true: members and roles, lineage=true: the edges Studio knows of (lake views, writes,
    shortcuts, shares, semantic models, data agents). No rows of data. Platform admins only; read-only, recorded in the audit log."""
    from . import adminapi
    _platform_admin("admin_scan_workspaces")
    try:
        r = await adminapi.scan(workspaces, users=users, lineage=lineage, schema=schema)
    except ApiError as e:
        raise ToolError(str(e)) from None
    audit.record(me().username, me().sub, "mcp", "Scanned workspaces (admin API)",
                 detail={"workspaces": ", ".join(w["id"] for w in r["workspaces"]), "lineage": lineage, "users": users, "schema": schema})
    return r


@tool("reads")
async def query_insights(workspace: str = "", view: str = "frequent", days: int = 7, search: str = "", limit: int = 30) -> dict:
    """SQL queries on the lakehouses (Studio, notebooks, pipelines, reports; 90 days): view heaviest | frequent | slow | failed | recent | people;
    seconds (wall, cpu) and bytes read. Workspace admins: their workspace; platform admins: workspace "" = everything."""
    from . import insights
    if view not in insights.VIEWS:
        raise ToolError("view: " + ", ".join(insights.VIEWS))
    pid = await _admin_ws(workspace, "query insights")
    days, n = max(1, min(days, 90)), max(1, min(limit, 100))
    rows = (await asyncio.to_thread(insights.rows, view, pid, days, search, "", pid is not None))[:n]
    seen = None if pid is None else {w["project-id"]: w["project-name"] for w in await svc.workspaces(me())}
    people_ = await insights.names({r["sub"] for r in rows if r.get("sub")}, seen)
    out = []
    for r in rows:
        r = {k: v for k, v in r.items() if k not in ("shape", "projects", "query_id", "own", "checks")}
        if "sub" in r:
            r["person"] = people_.get(r.pop("sub"), "")
        if r.get("sql"):
            r["sql"] = r["sql"][:1500]
        out.append({**r, "at": _when(r["at"])})
    return {"totals": await asyncio.to_thread(insights.totals, pid, days, search, "", pid is not None), view: out}


@tool("destroys")
async def copy_workspace(source: str, target: str, lakehouse_suffix: str = "", lakehouse_renames: str = "",
                         overwrite: bool = False) -> dict:
    """Export a workspace and import it into another (created if `target` doesn't exist):
    lakehouses (empty), notebooks and files, pipelines, queries, eventstreams, connection
    definitions (passwords are not copied). Lakehouse names are global, so give a suffix
    (e.g. "_test") or renames "old=new, old2=new2". Data is not copied: rerun the pipelines. Contributors and up of the source."""
    src = await _writer(source)                            # (the export holds what only writers see: saved outputs, step headers)
    data = await bundle.export(me(), src["project-id"], src["project-name"])
    try:
        dst = await _writer(target)
        created = {}
    except ToolError:
        try:                                               # (only a workspace that isn't there is made: one they can't
            await _find_seen(target)                       #  write in, or several of that name, is said, not doubled)
        except ToolError as e:
            if "several" in str(e):
                raise
        else:
            raise
        pid = await svc.create_workspace(me(), target.strip())
        created = await _enable_all(pid, target.strip())
        dst = await _ws(pid)
    log = await bundle.import_(me(), dst["project-id"], dst["project-name"], data, lakehouse_suffix,
                               lakehouse_renames, overwrite)
    return {"target": dst["project-name"], "target_id": dst["project-id"], **created, "log": log}


ROLES_HELP = "admin (everything, manage access), member (write + share), contributor (write), viewer (read)"


@tool("reads")
async def list_members(workspace: str) -> dict:
    """Members of a workspace (name, email, role), and for those who manage its people the open invitations (people
    invited who haven't signed in yet, so aren't members yet: revoke_invitation takes one back). Add people by their exact email.
    "service" marks an account that isn't a person: the workspace's identity, the platform operator and the governance scanner
    (leave these: without the identity no pipeline or stream runs), or another program."""
    from . import people
    w = await _ws(workspace)
    members = await svc.members(me(), w["project-id"])
    out = {"members": members, "roles": ROLES_HELP}
    try:
        await svc.require(me(), w["project-id"], "read_grants", "see invitations")
        out["invitations"] = people.pending_for(w["project-id"])
    except ApiError:
        pass
    from .directory import manage
    out["group_roles"] = manage.group_roles(w["project-id"])
    return out


@tool("destroys", idempotent=True)
async def set_group_role(workspace: str, group: str, role: str = "") -> dict:
    """Give everybody in a group (a name, an id or "group:<id>": list_groups; made in Poldrix or brought in from the directory)
    a role in a workspace: admin, member, contributor, viewer or reader; "" takes the group's role away. Who joins the group gets
    the role and who leaves loses it, within a minute; a role someone also has by hand stays as it is. Workspace admins. Audited."""
    from . import groups
    from .directory import manage
    w = await _ws(workspace)
    g = groups.find(group)
    if not g:
        raise ToolError(f"no group {group!r} (list_groups)")
    return await manage.set_group_role(me(), w["project-id"], g["id"], role.strip() or None)


@tool("destroys", idempotent=True)
async def set_domain_group(domain: str, group: str, role: str = "steward", on: bool = True) -> dict:
    """Make everybody in a group (list_groups; made in Poldrix or brought in from the directory) a domain's owners or stewards
    (role "owner" or "steward"), or stop (on=false). Each member gets the role within a minute, recorded as given by the group;
    who leaves the group stops having it (one named by hand, set_domain_person, stays). A domain that loses its last owner this
    way gets a to-do for the platform admins (directory_status). Owners: platform admins name them; stewards: the domain's
    owners and platform admins. Audited."""
    from . import groups
    from .directory import manage
    d = _domain_named(domain)
    g = groups.find(group)
    if not g:
        raise ToolError(f"no group {group!r} (list_groups)")
    return await manage.set_domain_group(me(), d["id"], g["id"], role.strip().lower(), on)


@tool("reads")
async def directory_status() -> dict:
    """Where people and groups come from (source: builtin = Poldrix's own accounts; scim = a
    directory pushing by SCIM; sim = the test directory), when Studio last applied it and what it found (people, groups,
    admins, creators), people whose account couldn't be made (a clash), the groups brought in, the to-dos for platform admins
    (hand-overs of people who left, domains left without an owner) and, for SCIM, the endpoint and the tokens that work now.
    Platform admins."""
    from .directory import manage
    _platform_admin("directory_status")
    return manage.status()


@tool("reads")
async def search_directory_groups(name: str) -> dict:
    """The directory's groups with a word in their name starting with `name` (two letters at least), to bring one in
    (bring_in_group). Platform admins."""
    from .directory import manage
    _platform_admin("search_directory_groups")
    return {"groups": await manage.search_groups(name)}


async def _dir_ref(dir_group: str) -> str:
    """A directory group's id, from its id or its exact name (the one group called that)."""
    from .directory import manage
    ref = dir_group.strip()
    if ref and not re.fullmatch(r"[0-9a-fA-F-]{20,}", ref):
        same = [x for x in await manage.search_groups(ref) if x["name"].casefold() == ref.casefold()]
        if len(same) != 1:
            raise ToolError(f"{'No' if not same else 'More than one'} directory group is called {ref!r}: "
                            "give its id (search_directory_groups)")
        ref = same[0]["id"]
    return ref


async def _bring_in(dir_group: str, name: str, domain: str) -> dict:
    from .directory import manage
    did = None
    if domain.strip():
        did = _domain_named(domain)["id"]
        if me().kind != "admin" and "owner" not in datagov.roles_of(me().sub).get(did, set()):
            raise ToolError("only platform admins, or the domain's owners for their domain, bring in a group")
    elif me().kind != "admin":
        raise ToolError("only platform admins bring in a platform-wide group (a domain's owners: name their domain)")
    g = await manage.bring_in(me(), await _dir_ref(dir_group), name.strip(), did)
    return {"id": g["ref"], "name": g["name"], "dir_group": g["dir_group"], "dir_name": g["dir_name"], "domain": domain or None}


@tool("adds")
async def bring_in_group(dir_group: str, name: str = "", domain: str = "") -> dict:
    """Bring in a directory group (its id, or its exact name: search_directory_groups): a Poldrix group whose members follow the directory group's
    (nested groups too; people who have an account here), within a minute, named like it unless `name` says otherwise, in a
    domain or platform-wide. Give it a workspace role (set_group_role), make it a domain's owners or stewards (set_domain_group),
    or name it in row rules and masks (save_table_security, "group:<name>"). Its members change in the directory only. Platform
    admins, or a domain's owners for their domain. Audited."""
    return await _bring_in(dir_group, name, domain)


@tool("destroys")
async def adopt_directory_group(group: str, dir_group: str, apply: bool = False, plan_id: str = "") -> dict:
    """Make a group made here (list_groups: its name or id) follow a directory group (its id, or its exact name:
    search_directory_groups), keeping the group itself: its row rules, masks, workspace roles and domain roles stay. Its
    members then change in the directory only. Without apply: the plan (who would join, who would leave, what the group
    gives its members: grants) and a plan_id; apply=True with that plan_id. A group that gives nothing is linked at once;
    one that gives roles or is named in rules is proposed, and someone else answers it (answer_adoption). Platform admins,
    or a domain's owners for their domain's group. Audited."""
    from .directory import manage
    return await manage.adopt(me(), group, await _dir_ref(dir_group), apply, plan_id)


@tool("reads")
async def list_adoptions(status: str = "open") -> list[dict]:
    """Proposed links of groups to directory groups (adopt_directory_group) you may answer or proposed, with what each
    group gives its members and who would join or leave. status: open, approved, declined, outdated."""
    from .directory import manage
    return manage.adoption_requests(me(), status)


@tool("destroys")
async def answer_adoption(request: int, approve: bool, reason: str = "") -> dict:
    """Approve (the group follows the directory group at once) or decline (reason required) a proposed link of a group to a
    directory group (list_adoptions). The domain's owners and stewards, or a platform admin; never the person who proposed
    it; refused when the group's grants or the directory group's people changed since. A person's decision: don't answer
    on your own initiative."""
    from .directory import manage
    return await manage.answer_adoption(me(), request, approve, reason)


@tool("destroys")
async def scim_token(retire: int = 0) -> dict:
    """A bearer token for the directory that pushes to this platform by SCIM (DIRECTORY_SOURCE scim or sim), shown once: put it,
    with the endpoint, in the directory's provisioning settings. The newest token before it stays valid (the directory switches
    over without a gap); any older one stops working. retire: a token's id (directory_status) to stop it now instead.
    Platform admins. Audited."""
    from .directory import scim
    _platform_admin("scim_token")
    if retire:
        return scim.retire_token(me(), retire)
    return scim.make_token(me())


async def _break_glass(accounts: dict, members: dict) -> list[str]:
    """Who link_directory_accounts never links: the first admin, every platform admin and every local account
    (poldrix-local; when Studio can't list it, the admins are kept all the same)."""
    from .directory import kc
    subs = set(members.get("poldrix-admins", set()))
    try:
        local = await kc.group_members("poldrix-local")
    except svc.ApiError:
        local = {}
    names = [config.ADMIN_USER] + [a.get("username") or "" for s, a in local.items()]
    return names + [accounts[s].get("username") or "" for s in subs if s in accounts]


@tool("destroys")
async def link_directory_accounts(apply: bool = False, check: str = "") -> dict:
    """Link the accounts of a platform that already runs to its newly connected directory, by username (never by e-mail alone):
    the plan first (apply=false: who'd be linked, who stays local, what to look at, and what the directory would then change),
    then apply=true with the plan's `check` value. Linked accounts keep everything they own; their dir_id is the directory's id
    for them, and they sign in through the directory from then on. Studio links guests and creators only: platform admins and
    local accounts stay local here (the first admin always); the admins who should be linked are linked on the server,
    ./poldrix link-directory. Platform admins. Audited."""
    from . import db as _db
    from .directory import copy, engine, kc, link
    _platform_admin("link_directory_accounts")
    people_ = [{"id": r["ext_id"], "username": r["username"], "email": r["email"]}
               for r in _db.q("select * from dir_people where ext_id is not null and deleted=0")]
    if not people_:
        raise ToolError("the directory hasn't sent anybody yet: connect it first (DIRECTORY_SOURCE, its SCIM token), then plan")
    accounts, members, _ = await link.read(kc.call)
    p = link.plan(accounts, people_, members, await _break_glass(accounts, members))
    p["after_linking"] = link.after(p, copy(), members.get("poldrix-admins", set()), members.get("poldrix-creators", set()))
    if apply:
        try:
            p["applied"] = await link.apply(kc.call, p, check.strip())
        except ValueError as e:
            raise ToolError(str(e)) from e
        audit.record(me().username, me().sub, "mcp", f"Linked {sum(1 for x in p['applied'] if x['ok'])} accounts to the directory",
                     detail={"check": p["check"]})
        engine.soon()
    return p


@tool("adds")
async def done_directory_todo(key: str) -> dict:
    """Mark a to-do of the directory's as done (its key: directory_status), once a leaver's things are handed over or a domain
    has an owner again. Platform admins."""
    from .directory import engine
    _platform_admin("done_directory_todo")
    engine.done(key, me().username)
    return {"done": key}


async def _member_id(member: str) -> str:
    if member.startswith("oidc~"):
        return member
    person = await svc.find_person(me(), member)
    if person is None:
        raise ToolError(f"nobody with the email {member!r} has an account (use their exact email, "
                        "or an id from list_members)")
    return person["id"]


@tool("adds")
async def add_member(workspace: str, member: str, role: str) -> dict:
    """Give a person a role in a workspace. member: their exact email, or an id (oidc~...).
    Roles: admin, member, contributor, viewer, reader (no data except what data access roles give: save_data_role)."""
    w = await _ws(workspace)
    if role not in svc.ROLE_GRANTS:
        raise ToolError(f"role: {ROLES_HELP}")
    mid = await _member_id(member)
    await svc.add_member(me(), w["project-id"], mid, role)
    return {"added": mid, "role": role}


@tool("destroys")
async def set_member_role(workspace: str, member: str, role: str) -> dict:
    """Change a member's role (replaces their other role grants)."""
    w = await _ws(workspace)
    mid = await _member_id(member)
    await svc.set_role(me(), w["project-id"], mid, role)
    return {"member": mid, "role": role}


@tool("destroys")
async def remove_member(workspace: str, member: str) -> dict:
    """Remove a person from a workspace."""
    w = await _ws(workspace)
    mid = await _member_id(member)
    await svc.remove_member(me(), w["project-id"], mid)
    return {"removed": mid}


@tool("destroys")
async def revoke_invitation(workspace: str, email: str) -> dict:
    """Take back an invitation into a workspace that hasn't been used yet (a mistyped address, say): the invitation
    goes, and so does the account it made while it was never set up. Workspace admins and members (who manage people)."""
    from . import people
    w = await _ws(workspace)
    await svc.require(me(), w["project-id"], "read_grants", "revoke invitations to this workspace")
    return await people.revoke(email, w["project-id"])


# ── lakehouses, tables, SQL ─────────────────────────────────────────────
@tool("adds")
async def create_lakehouse(workspace: str, name: str) -> dict:
    """Create a lakehouse (Iceberg warehouse + SQL endpoint + Files area). Names are global (unique
    across all workspaces) and lowercase (letters, digits, _), and can't be changed later: every
    query, notebook and report addresses tables as <name>.<schema>.<table>."""
    w = await _writer(workspace)
    name = name.strip().lower()
    await svc.create_lakehouse(me(), w["project-id"], name)
    return {"lakehouse": name, "sql_endpoint": name, "url": f"{config.PUBLIC_URL}/w/{w['project-id']}/lh/{name}"}


@tool("destroys")
async def delete_lakehouse(lakehouse: str, confirm_name: str) -> dict:
    """Delete a lakehouse with all its tables (recycle bin: 7 days). confirm_name must equal the lakehouse name."""
    pid = await _lh(lakehouse, write=True)
    if confirm_name != lakehouse:
        raise ToolError("confirm_name must be exactly the lakehouse name")
    wh = next((x for x in await svc.lakehouses(me(), pid) if x.get("sql_endpoint") == lakehouse), None)
    if wh is None:
        raise ToolError("lakehouse not found")
    await recycle.lakehouse(me(), pid, wh["id"])
    return {"deleted": lakehouse}


@tool("reads")
async def list_tables(lakehouse: str) -> dict:
    """Schemas of a lakehouse with their tables and views."""
    await _lh(lakehouse)
    return {"lakehouse": lakehouse, "schemas": await svc.explore(me(), lakehouse)}


@tool("reads")
async def describe_table(lakehouse: str, schema: str, table: str, preview_rows: int = 10) -> dict:
    """Columns (name, type) of a table or view, and its first rows. The rows follow the private data policy like any result
    leaving the platform: when it refuses them (unmasked private columns), the columns still come, with preview_withheld
    saying why."""
    from . import dlp
    pid = await _lh(lakehouse)
    cols = await svc.describe(me(), lakehouse, schema, table)
    out = {"table": f"{lakehouse}.{schema}.{table}", "columns": cols}
    if preview_rows > 0:
        sql = f"SELECT * FROM {svc._q(lakehouse, schema, table)}"
        try:
            warned = await dlp.check_download_now(pid, sql, lakehouse, svc.DEFAULT_SCHEMA, sub=me().sub)
        except ApiError as e:
            out["preview_withheld"] = f"{e} The first rows are left out; the columns are above."
            return out
        c, r = await svc.run_sql(me(), sql, limit=min(preview_rows, 100))
        out["preview"] = _rows(c, r, preview_rows)
        if warned:                                        # (the private data policy only warns: kept in the audit log)
            audit.record(me().username, me().sub, "mcp", "Read unmasked private data", pid=pid, target=out["table"], detail={"why": warned[:500]})
            out["warning"] = warned
    return out


@tool("destroys", open_world=True)
async def run_sql(sql: str, lakehouse: str = "", max_rows: int = 200) -> dict:
    """Run Trino SQL on the lakehouses (SQL endpoint), as you. `lakehouse` sets the default
    catalog (then schema.table works; otherwise use lakehouse.schema.table). Iceberg supports
    SELECT, CREATE TABLE [AS], INSERT, UPDATE, DELETE, MERGE, CREATE [OR REPLACE] VIEW (SECURITY INVOKER unless it says
    SECURITY DEFINER: each reader needs their own access to what it reads; a DEFINER view over a shortcut or another
    INVOKER view only works for its maker), time travel (FOR TIMESTAMP AS OF / FOR VERSION AS OF) and cross-lakehouse joins.
    Fabric's materialized lake views work too (Spark SQL accepted): CREATE [OR REPLACE] MATERIALIZED
    LAKE VIEW [IF NOT EXISTS] schema.name [(CONSTRAINT c CHECK (cond) ON MISMATCH DROP|FAIL)] AS SELECT ...,
    REFRESH MATERIALIZED LAKE VIEW schema.name, REFRESH MATERIALIZED LAKE VIEWS (all, lineage order),
    DROP MATERIALIZED LAKE VIEW schema.name; list_lake_views shows lineage and the data quality report.
    A statement that would break a table's data contract (get_table_contract) is refused, saying what and who reads it.
    Trino lowercases unquoted identifiers. One statement per call. User SQL functions (Fabric warehouse scalar UDFs) are inline,
    per query: WITH FUNCTION net(p decimal(18,2), t decimal(5,2)) RETURNS decimal(18,2) RETURN p * (1 - t) SELECT net(price, tax) FROM …
    (not in views or lake views; keep them in a saved query, save_query, to reuse them). A result leaving the platform follows its rules: the private data
    policy (unmasked private columns refused or warned about), and with downloads turned off at most 500 rows."""
    max_rows = _cap(max_rows)
    from . import contracts, dlp, results
    warned = ""
    try:
        contracts.check_sql(svc.short(sql), lakehouse or None, svc.DEFAULT_SCHEMA)
        if results.reads(sql):
            warned = await dlp.check_download_now(None, sql, lakehouse or "", svc.DEFAULT_SCHEMA, sub=me().sub)
    except ApiError as e:
        raise ToolError(str(e)) from None
    cols, rows = await svc.run_sql(me(), sql.strip().rstrip(";"), catalog=lakehouse or None, limit=max_rows + 1)
    if warned:                                            # (the private data policy only warns: kept in the audit log)
        audit.record(me().username, me().sub, "mcp", "Read unmasked private data", detail={"why": warned[:500]})
        return {**_rows(cols, rows, max_rows), "warning": warned}
    return _rows(cols, rows, max_rows)


@tool("destroys", open_world=True)
async def query_files(lakehouse: str, sql: str, max_rows: int = 200, save_schema: str = "", save_table: str = "", mode: str = "overwrite") -> dict:
    """SQL over the files in a lakehouse's Files/, where they are (no table needed), as you: one SELECT in DuckDB's SQL.
    Paths are 'Files/folder/*.csv' (patterns, ** for subfolders): FROM 'Files/x.parquet', read_csv('Files/x/*.csv', header = true, delim = ';'),
    read_parquet, read_json (JSON and JSON lines), read_xlsx, DESCRIBE / SUMMARIZE, or Fabric's
    OPENROWSET(BULK 'Files/x.csv', FORMAT = 'CSV', HEADER_ROW = TRUE, FIELDTERMINATOR = ';'). Files of one lakehouse (and its Files shortcuts) can be
    joined with each other, not with tables: for that, save_schema + save_table write the whole result to a table of this
    lakehouse (mode overwrite or append; 256 MB at most), and run_sql takes it from there."""
    pid = await _lh(lakehouse, write=bool(save_table))
    if save_table:
        n = await filesql.save(me(), pid, lakehouse, sql, save_schema, save_table, mode)
        return {"table": f"{lakehouse}.{save_schema}.{save_table}", "rows_written": n}
    max_rows = _cap(max_rows)
    cols, rows = await filesql.run(me(), pid, lakehouse, sql, limit=max_rows + 1)
    return _rows(cols, rows, max_rows)


@tool("reads")
async def get_table_security(lakehouse: str, schema: str = "", table: str = "") -> dict:
    """Row and column security: which of a lakehouse's tables are limited for viewers, and (workspace admins) how."""
    pid = await _lh(lakehouse)
    admin = "read_grants" in await svc.allowed(me(), pid)
    rows = [x for x in tablesecurity.list_for(pid) if x["catalog"] == lakehouse and (not table or (x["schema_name"], x["table_name"]) == (schema, table))]
    out = {"tables": [{"table": f"{x['schema_name']}.{x['table_name']}", **({"rules": x["definition"]} if admin else {})} for x in rows]}
    if admin:
        from . import groups
        ops = await svc._ops()
        roles = await svc.roles(ops, pid)
        out["viewers"] = [{"id": m["id"], "name": m["name"]} for m in await svc.members(ops, pid) if m["id"] in roles and roles[m["id"]] not in tablesecurity.WRITERS]
        viewers = {v["id"] for v in out["viewers"]}
        out["groups"] = [{"id": g["ref"], "name": g["name"], "viewers_here": sum(f"oidc~{m['sub']}" in viewers for m in g["members"]),
                          "people": [{"name": m.get("name") or m.get("email"), "email": m.get("email"), "views_here": f"oidc~{m['sub']}" in viewers}
                                     for m in g["members"]]} for g in groups.listing()]
    return out


@tool("destroys")
async def save_table_security(lakehouse: str, schema: str, table: str, rows: list[dict] | None = None, columns: list[dict] | None = None) -> dict:
    """Set a table's row and column security, all of it (nothing: it isn't limited any more); workspace admins only. It limits the workspace's viewers in SQL,
    reports, data agents and semantic models; contributors and admins see everything. Spark and PyIceberg don't give viewers the table at all.
    rows: [{"people": ["<member id>" or "group:<id or name>", …] or ["*"], "filter": "region = 'north'"}] (a viewer sees the rows of every filter that's theirs; with rows set,
    one without a filter sees none; {{ email }} and {{ username }} are the viewer's own). columns: [{"column": "salary", "mask": "null" | "redact" | "last4" | "email" | "ipnet" | "year",
    "except": ["<member id>" or "group:<id or name>"]}]. Prefer groups ("group:Sales managers") to people one by one: a group is those of its people who view the
    workspace, and the rule follows when people join or leave it (list_groups; platform admins keep them). get_table_security lists the viewers' and groups' ids."""
    pid = await _lh(lakehouse, write=True)
    x = await tablesecurity.save(me(), pid, lakehouse, schema, table, {"rows": rows or [], "columns": columns or []})
    return {"table": f"{lakehouse}.{schema}.{table}", "rules": x["definition"] if x else None}


# ── groups of people, for row and column security (groups.py) ──
def _group_out(g: dict, used: dict, open_: list[dict]) -> dict:
    from . import groups
    d = groups.domain(g)
    return {"id": g["ref"], "name": g["name"], "domain": d["name"] if d else None,
            "people": [{"email": m["email"], "name": m["name"]} for m in g["members"]],
            "used_in": [{"table": f"{u['catalog']}.{u['schema']}.{u['table']}", "workspace_id": u["project_id"], "in": u["how"]} for u in used.get(g["ref"], [])],
            **({"waiting": [{"request": r["id"], "change": r["action"], "person": r["email"] or r["name"], "proposed_by": r["by_name"],
                             **({"note": r["note"]} if r["note"] else {})} for r in open_ if r["group_id"] == g["id"]]}
               if any(r["group_id"] == g["id"] for r in open_) else {})}


@tool("reads")
async def list_groups() -> dict:
    """Groups of people (Sales managers, Finance, …) that row rules and masks can name instead of people one by one: each with
    its domain (none: platform-wide), its people, the tables whose rules name it, and member changes waiting for an answer
    (request ids for answer_group_request). Platform admins see every group; others the groups of domains they look after
    or whose workspaces they're in."""
    from . import groups
    try:
        await groups.sync()
    except ApiError:
        pass                                              # (as Studio last read them)
    gs = await groups.visible(me())
    return {"groups": [_group_out(g, groups.used_in(), groups.requests({x["id"] for x in gs})) for g in gs]}


@tool("adds")
async def create_group(name: str, domain: str = "") -> dict:
    """Make a group of people ("Sales managers") in a domain (its owners make its groups), or platform-wide with no domain
    (platform admins); then add_group_member, and name it in save_table_security ("group:Sales managers"). Audited."""
    from . import datagov, groups
    did = None
    if domain.strip():
        d = next((x for x in datagov.domains() if x["name"].lower() == domain.strip().lower()), None)
        if d is None:
            raise ToolError(f"no domain {domain!r} (list_domains)")
        did = d["id"]
    g = await groups.create(me(), name, did)
    audit.record(me().username, me().sub, "mcp", "Made a group", target=g["name"], detail={"domain": domain or None})
    return {"id": g["ref"], "name": g["name"], "domain": domain or None}


@tool("adds", idempotent=True)
async def set_group_domain(group: str, domain: str = "") -> dict:
    """Give a group to a domain ("" = platform-wide): its owners then make and rename it, and its members change by proposal
    (add_group_member), answered by the domain's owners and stewards. Platform admins only."""
    from . import groups
    _platform_admin("set_group_domain")
    g = groups.set_domain(me(), group, domain.strip() or None)
    d = groups.domain(g)
    return {"id": g["ref"], "name": g["name"], "domain": d["name"] if d else None}


@tool("adds", idempotent=True)
async def rename_group(group: str, new_name: str) -> dict:
    """Rename a group (its id or name); the rules that name it keep holding. Its domain's owners, or platform admins."""
    from . import groups
    g = await groups.rename(me(), group, new_name)
    audit.renamed(group, g["name"])
    return {"id": g["ref"], "name": g["name"]}


@tool("destroys")
async def delete_group(group: str) -> dict:
    """Delete a group (its id or name). Refused while a table's rules name it (list_groups says where): take it out of them first.
    Its domain's owners, or platform admins."""
    from . import groups
    g = await groups.delete(me(), group)
    audit.record(me().username, me().sub, "mcp", "Deleted a group", target=g["name"])
    return {"deleted": g["name"]}


@tool("adds", idempotent=True)
async def add_group_member(group: str, person: str, note: str = "") -> dict:
    """Put a person (email) in a group. A domain's group: this PROPOSES it (anyone in the domain's workspaces may), and one of
    the domain's owners or stewards, not you, approves it (answer_group_request); the answer says "proposed". A
    platform-wide group: platform admins, at once. The rules that name the group hold for them from the next query. Guests
    and creators only. Adding someone to a group is a person's decision: propose only what you were asked to."""
    from . import groups
    return await groups.add_member(me(), group, person, note)


@tool("destroys")
async def remove_group_member(group: str, person: str, note: str = "") -> dict:
    """Take a person (email) out of a group: its rules no longer hold for them, from the next query (they may see fewer rows, or a
    column masked; or more, where the group's rule lets its people see more). A domain's group: proposed, as add_group_member."""
    from . import groups
    return await groups.remove_member(me(), group, person, note)


@tool("destroys")
async def answer_group_request(request: int, approve: bool, reason: str = "") -> dict:
    """Approve (made at once) or decline (reason required) a proposed member change of a domain's group (list_groups'
    waiting). The domain's owners and stewards, or a platform admin; never the person who proposed it. A person's decision:
    don't answer on your own initiative."""
    from . import groups
    return await groups.answer(me(), request, approve, reason)


@tool("reads")
async def list_alerts(workspace: str = "", state: str = "") -> dict:
    """Every alert across your workspaces (or one): on SQL, streaming, data quality; state firing, error, warning, watching or off, and when it last fired."""
    pid = (await _ws(workspace))["project-id"] if workspace else ""
    return {"alerts": [{k: a[k] for k in ("kind", "name", "workspace", "what", "state", "on", "last", "last_text")} | {"url": config.PUBLIC_URL + a["url"]} for a in await overview.all_alerts(me(), pid, "", state)]}


@tool("reads")
async def list_all_eventstreams() -> dict:
    """The real-time hub: every eventstream in your workspaces, with the alerts on it and the pipelines it starts."""
    return {"eventstreams": [{k: s[k] for k in ("name", "workspace", "alerts", "pipelines")} for s in await overview.streams(me())]}


@tool("reads")
async def storage_report(workspace: str) -> dict:
    """How much room a workspace's lakehouses take (bytes): tables now, kept for them (earlier states), Files; the largest tables and folders, what grew in 30 days."""
    w = await _ws(workspace)
    r = await asyncio.to_thread(storageuse.report, w["project-id"])
    return {"total": r["total"], "lakehouses": [{"lakehouse": x["catalog"], "total": x["total"], "tables_now": x["current"], "kept": x["kept"], "files": x["now"]["files"] if x["now"] else None, "grew_30_days": x["grew"],
                                                 "counted": x["now"]["day"] if x["now"] else None} for x in r["lakehouses"]], "largest_tables": r["tables"][:20], "largest_folders": r["folders"][:20]}


@tool("adds")
async def scan_new_pii(lakehouse: str, schema: str, table: str, auto_mask: bool = False) -> dict:
    """Scan a table now for private data, in its columns and inside JSON payloads (SSN, IBAN, email, phone, card, BSN, IP): what it holds, what came with new
    columns, and which columns no mask hides yet. auto_mask=True (workspace admins) masks those, next to the rules the table has; a JSON column is hidden
    whole. It scans when called, not on each load (tables are also scanned nightly)."""
    pid = await _lh(lakehouse, write=True)
    return await privatedata.scan_new_columns(me(), pid, lakehouse, schema, table, auto_mask=auto_mask)


@tool("adds")
async def create_table_branch(lakehouse: str, schema: str, table: str, branch: str, note: str = "") -> dict:
    """Create a zero-copy Iceberg table branch at the table's current snapshot for production-shape PR testing with zero data duplication."""
    from . import tablebranch
    await _lh(lakehouse, write=True)
    return await tablebranch.create_branch(me(), lakehouse, schema, table, branch, note)


@tool("reads")
async def list_table_branches(lakehouse: str, schema: str = "", table: str = "") -> dict:
    """List zero-copy Iceberg table branches on a lakehouse or specific table."""
    from . import tablebranch
    await _lh(lakehouse)
    return {"branches": tablebranch.list_branches(lakehouse, schema, table)}


@tool("reads")
async def diff_table_branch(lakehouse: str, schema: str, table: str, branch: str) -> dict:
    """Compare row counts and schema between a zero-copy Iceberg branch and main before merging."""
    from . import tablebranch
    await _lh(lakehouse)
    return await tablebranch.diff_branch(me(), lakehouse, schema, table, branch)


@tool("destroys")
async def merge_table_branch(lakehouse: str, schema: str, table: str, branch: str, allow_breaking: bool = False) -> dict:
    """Fast-forward main to a zero-copy Iceberg branch. Refused when main has changes the branch doesn't (they would be lost: make a new branch from the current state), and for breaking schema changes unless allow_breaking=True. Show the person diff_table_branch first."""
    from . import tablebranch
    await _lh(lakehouse, write=True)
    return await tablebranch.merge_branch(me(), lakehouse, schema, table, branch, allow_breaking=allow_breaking)


@tool("destroys")
async def drop_table_branch(lakehouse: str, schema: str, table: str, branch: str) -> dict:
    """Drop a zero-copy Iceberg table branch."""
    from . import tablebranch
    await _lh(lakehouse, write=True)
    return await tablebranch.drop_branch(me(), lakehouse, schema, table, branch)


@tool("destroys")
async def run_table_backfill(lakehouse: str, schema: str, table: str, sql_template: str, start_date: str, end_date: str, step: str = "day", pause_pipeline_id: int = 0, dry_run: bool = False, force: bool = False, wait_seconds: int = 30) -> dict:
    """Replay a table window by window (day, week, month): the template runs once per window with {{start}}, {{end}} (the day after it: use <) and
    {{partition}}. Each statement must write this table only, by MERGE on a key, or by DELETE then INSERT of just the window; others are refused unless
    force=True (CREATE OR REPLACE over more than one window always: it would keep only the last). pause_pipeline_id: that pipeline's schedules are off
    meanwhile. A background job: what isn't done within wait_seconds (up to 50) answers status "running" with a job id for get_job. dry_run first."""
    from . import tablebranch
    pid = await _lh(lakehouse, write=True)
    return await tablebranch.run_backfill(me(), pid, lakehouse, schema, table, sql_template, start_date, end_date,
                                          step=step, pause_pipeline_id=pause_pipeline_id or None, dry_run=dry_run, force=force, wait_seconds=wait_seconds)


@tool("reads")
async def list_backfill_runs(workspace: str, limit: int = 20) -> dict:
    """List recent partition-aware table backfill runs for a workspace (detail, the SQL and errors per window: contributors)."""
    from . import tablebranch
    w = await _ws(workspace)
    runs_ = tablebranch.list_backfills(w["project-id"], limit)
    if not (await nbstore.access(me(), w["project-id"]))[1]:
        runs_ = [{k: v for k, v in r.items() if k != "detail"} for r in runs_]
    return {"runs": runs_}


@tool("reads")
async def list_period_locks(lakehouse: str, schema: str = "", table: str = "") -> dict:
    """List Period-Locked Iceberg snapshot tags (e.g. 2026-Q3-CLOSE) on a lakehouse or specific table."""
    from . import history
    await _lh(lakehouse)
    return {"locks": history.list_period_locks(lakehouse, schema, table)}


@tool("adds")
async def lock_period_snapshot(lakehouse: str, schema: str, table: str, tag: str, snapshot_id: str = "", note: str = "", retention_days: int = 3650) -> dict:
    """Create an immutable Period Lock (Apache Iceberg named snapshot tag, e.g. '2026-Q3-CLOSE') on a table's current or named snapshot so closed accounting periods never silently shift."""
    from . import history
    await _lh(lakehouse, write=True)
    return await history.lock_period(me(), lakehouse, schema, table, tag, snapshot=snapshot_id or None, note=note, retention_days=retention_days)


@tool("destroys")
async def unlock_period_snapshot(lakehouse: str, schema: str, table: str, tag: str, reason: str) -> dict:
    """Unlock (remove) a Period Lock tag on a table, recording an audited reason."""
    from . import history
    await _lh(lakehouse, write=True)
    return await history.unlock_period(me(), lakehouse, schema, table, tag, reason)


@tool("reads")
async def compare_period_variance(lakehouse: str, schema: str, table: str, tag: str, key_columns: list[str], measure_column: str, group_by: str = "", compare_to: str = "", limit: int = 10) -> dict:
    """'Why Did History Move?' variance diff: compare a Period Lock tag against current main (or another tag/snapshot), decomposing movement into added/backdated rows, deleted rows, attribute/territory remaps, value restatements, and schema changes. key_columns must name one row each. Counts and totals are of every difference; limit: how many examples of each kind."""
    from . import history
    pid = await _lh(lakehouse)
    shown = ", ".join(history._col_ident(c) for c in dict.fromkeys([*key_columns, measure_column, *([group_by] if group_by else [])]))
    warned = await _leaves(pid, f"SELECT {shown} FROM {'.'.join(history._col_ident(x) for x in (lakehouse, schema, table))}", lakehouse)      # (the examples' values)
    out = await history.variance_diff(me(), lakehouse, schema, table, tag, key_columns, measure_column,
                                      group_by=group_by, compare_to=compare_to or None, limit=limit)
    return {**out, **({"warning": warned} if warned else {})}


@tool("reads")
async def column_impact(target: str, max_depth: int = 10) -> dict:
    """Upstream schema blast-radius analysis (CORE-05): given 'lakehouse.schema.table.column' (or 'lakehouse.schema.table'),
    traces downstream column lineage across materialized lake views, OpenLineage writes, semantic model measures/dimensions/relationships,
    published Data Products, data quality checks, and Data Agents, returning severity ('breaking'|'warning'|'none') and a PR-ready Markdown report.
    Columns only filtered, joined or grouped by count too. Consumers in workspaces you don't belong to count in the severity and are only a number ("hidden").
    It can't see SQL that was never run or saved here, or ordinary views: "none" isn't proof that nothing uses it."""
    from . import columnlineage
    table, _ = columnlineage.parse_target(target)
    await _lh(table.split(".")[0])
    readable = {w["project-id"] for w in await svc.my_workspaces(me())}
    return await asyncio.to_thread(columnlineage.impact, target, max_depth=max(1, min(int(max_depth), 20)), allowed_projects=readable)


@tool("reads")
async def column_lineage(target: str, max_depth: int = 10) -> dict:
    """End-to-end column lineage (upstream origins + downstream impact) for 'lakehouse.schema.table.column' or 'lakehouse.schema.table'."""
    from . import columnlineage
    table, _ = columnlineage.parse_target(target)
    await _lh(table.split(".")[0])
    readable = {w["project-id"] for w in await svc.my_workspaces(me())}
    return await asyncio.to_thread(columnlineage.lineage_of, target, max_depth=max(1, min(int(max_depth), 20)), allowed_projects=readable)


@tool("reads")
async def morning_confidence_digest(workspace: str = "") -> dict:
    """Morning Confidence Digest (pre-meeting readiness): overall quality & freshness status, score, open business-meaning
    drift incidents (picklist drift, reconciliation mismatches, rules — routed to Stewards/Owners), open pipeline/freshness
    health incidents (routed to Data Engineering), and unusual statistical drops. Leave workspace empty for all of yours."""
    from . import qualityincidents
    pids = [(await _ws(workspace))["project-id"]] if workspace.strip() else [w["project-id"] for w in await svc.my_workspaces(me())]
    return qualityincidents.morning_digest(pids)


@tool("reads")
async def list_quality(workspace: str, lakehouse: str = "") -> dict:
    """Data quality: the workspace's tables with checks; per table how many checks pass and its quality score (the checks'
    % correct, weighted), per dimension; per check its % correct (passed of in scope), target, what it found, and the trend.
    A table's state: failing, broken (a check can't run, so it says nothing about the data), warning, ok or new."""
    w = await _ws(workspace)
    writer = (await nbstore.access(me(), w["project-id"]))[1]
    return {"tables": [{"table": t["name"], "state": t["state"], "checked": t["checked"], "schedule": t["schedule"], "checks_pass": f"{t['score']['passing']} of {t['score']['checks']}",
                        "score": t["score"]["score"], "dimensions": t["score"]["dimensions"], **({"emails": t["emails"], "webhook": t["webhook"]} if writer else {}),
                        "checks": [{"id": c["id"], "kind": c["kind"], "columns": c["columns"], **c["params"], "severity": c["severity"], "dimension": c["dimension"],
                                    "weight": c["weight"], **({"name": c["name"]} if c.get("name") else {}), **({"template": c["template_id"]} if c.get("template_id") else {}),
                                    "text": c["text"], "pct": c["pct"], "target": c["target"], **({"target_learned": True} if c["params"].get("target") == "learned" else {}),
                                    "in_scope": c["last"]["in_scope"] if c["last"] else None, "passed": c["last"]["passed"] if c["last"] else None,
                                    "ok": None if not c["last"] else bool(c["last"]["ok"]), "found": c["last"]["text"] if c["last"] else "",
                                    "trend": [round(x, 2) for x in c["trend"][-20:]]} for c in t["checks"]]}
                       for t in quality.list_for(w["project-id"], lakehouse)]}


CHECK_DOC = """
    Every check counts what's in scope and what passes, so it has a % correct, compared with its "target" (% that must pass,
    default 100). Kinds (all take "where": a filter, "slice": a column for the % per value, "target", "severity": "fail" or "warn",
    "dimension": completeness | validity | uniqueness | consistency | accuracy | timeliness, "weight": 1 low, 2 medium, 3 high, "name"):
      "target" may also be "learned": the lower edge of what's usual for the check, from its last runs.
      {"kind": "not_null", "columns": ["id"]}  (or "expression": "...")       {"kind": "unique", "columns": ["id", "day"]}
      {"kind": "range", "columns": ["amount"], "min": 0, "max": 1000}  (also dates)
      {"kind": "pattern", "columns": ["vat"], "pattern": "^[A-Z]{2}[0-9]{8,12}$"}   {"kind": "in_list", "columns": ["status"], "values": ["open", "paid"]}
      {"kind": "drift", "column": "stage"} (a picklist: fails on values not seen before or a share that drops by more than "max_drop_pct", 50; "expected": [..] instead of learning them)
      {"kind": "rule", "condition": "ship_date >= order_date"}   (any condition on a row; rows where it's NULL aren't counted)
      {"kind": "group_rule", "columns": ["order_id"], "condition": "sum(line_total) = max(order_total)"}   (per group)
      {"kind": "reference", "columns": ["customer_id"], "table": "lh.dbo.customers", "ref_columns": ["id"]}   (every key is found there)
      {"kind": "reconcile", "columns": ["order_id"], "compare": ["amount", "status"], "other": {"table": "lh.bronze.orders"}, "tolerance": 0.01}
      {"kind": "reconcile", "columns": ["order_id"], "other": {"connection": "erp", "sql": "SELECT OrderID AS order_id FROM Sales.Orders"}}
        (the source database's rows, named as this table's columns; up to 100,000 rows: bigger, compare totals)
      {"kind": "aggregate", "columns": ["day"], "measures": ["sum(amount)", "count(*)"], "other": {...}, "tolerance_pct": 0.1}   (totals per group)
      {"kind": "query_rule", "sql": "SELECT o.total, sum(l.amount) AS lines FROM ... GROUP BY ...", "condition": "total = lines"}   (any SELECT over the lakehouses)
      {"kind": "fresh", "columns": ["loaded_at"], "hours": 24}  (no column: the table's last change; its % = runs on time, 30 days)
      {"kind": "volume", "what": "rows" | "added", "min": 1000, "max": 50000}  (no min/max: learns what's usual from earlier runs)
      {"kind": "sql", "sql": "SELECT ... (rows that fail)", "population": "SELECT ... (what's counted)"}   (no population: a count, no %)
      {"kind": "ratio", "sql": "SELECT count(*) AS total, count_if(ok) AS passed FROM ..."}
    SQL reads this workspace's lakehouses only, read-only, checked when saved and before each run."""


def _doc(extra: str):
    """Add text to a tool's description (one text shared by several tools)."""
    def deco(fn):
        head, sep, tail = (fn.__doc__ or "").partition("{CHECKS}")
        fn.__doc__ = head + extra + tail if sep else (fn.__doc__ or "") + extra
        return fn
    return deco


@tool("destroys")
@_doc(CHECK_DOC)
async def save_quality_checks(lakehouse: str, schema: str, table: str, checks: list[dict], schedule: str = "", emails: str = "", webhook: str = "") -> dict:
    """Set a table's data quality checks (all of them: replaces what was there, except those from templates; an empty list removes them).
    Try one first with preview_quality_check.{CHECKS}
    schedule: 5-field cron ("" = by hand or in a pipeline). emails (members) and webhook hear it when it starts failing and when it's fine again."""
    pid = await _lh(lakehouse, write=True)
    q = await quality.save(me(), pid, lakehouse, schema, table, checks, schedule, emails, webhook)
    return {"checks": [quality.describe(c) for c in q["checks"]], "url": f"{config.PUBLIC_URL}/w/{pid}/quality"}


@tool("reads")
@_doc(CHECK_DOC)
async def preview_quality_check(lakehouse: str, schema: str, table: str, check: dict) -> dict:
    """Run one check now without saving it: its % correct, what it found, the % per slice and up to 20 failing rows (as you may
    see them). Use it to show a person a check before save_quality_checks. The failing rows follow the private data policy
    like any result leaving the platform: when it refuses them, the rest still comes, with failing_rows.withheld saying why."""
    from . import dlp
    pid = await _lh(lakehouse, write=True)

    async def leaving(sql, catalog):                      # (rows leaving the platform: the private data policy)
        return await dlp.check_download_now(pid, sql, catalog, svc.DEFAULT_SCHEMA, sub=me().sub)
    out = await quality.preview(me(), pid, lakehouse, schema, table, check, leaving=leaving)
    if out.get("warning"):
        audit.record(me().username, me().sub, "mcp", "Read unmasked private data", pid=pid, detail={"why": out["warning"][:500]})
    return out


@tool("reads")
async def quality_failing_rows(lakehouse: str, check_id: int, run_id: int = 0) -> dict:
    """The rows a check found failing (list_quality gives the check ids): on its own table as they were at that run (the
    last one by default), read as you, under your row and column security; for checks over other datasets, what differed.
    The rows follow the private data policy like any result leaving the platform: when it refuses them, what the check
    found still comes, with rows_withheld saying why."""
    from . import dlp
    pid = await _lh(lakehouse)

    async def leaving(sql, catalog):                      # (rows leaving the platform: the private data policy)
        return await dlp.check_download_now(pid, sql, catalog, svc.DEFAULT_SCHEMA, sub=me().sub)
    out = await quality.failing_rows(me(), pid, check_id, run_id or None, leaving=leaving)
    if out.get("warning"):
        audit.record(me().username, me().sub, "mcp", "Read unmasked private data", pid=pid, detail={"why": out["warning"][:500], "check": check_id})
    return out


@tool("adds")
async def run_quality_checks(lakehouse: str, table: str = "") -> dict:
    """Run the checks of one table ("schema.table") or of all that have checks, now: each check's % correct and the table's score."""
    pid = await _lh(lakehouse, write=True)
    return {"tables": await quality.run_lakehouse(pid, lakehouse, table, me(), "mcp", me().name or me().username)}


@tool("reads")
async def quality_scores(workspace: str = "", domain: str = "", product: str = "") -> dict:
    """Data quality scores above a table, for one workspace, domain or data product (give one): the score (its tables' scores
    averaged, each table once; a table's is its checks' % correct, weighted), tables clean (every check passing), checks
    passing, the score per dimension, the lowest tables and the daily trend over 30 days. With nothing given: every domain
    you can see, with its score."""
    from . import qualityscores
    if workspace:
        return qualityscores.workspace((await _ws(workspace))["project-id"])
    if domain:
        d = _domain_named(domain)
        if not datagov.may_view_domain(me(), d):
            raise ToolError("a domain's people and platform admins see its scores")
        return qualityscores.domain(d["id"])
    if product:
        p, _ = await _product(product)
        from . import products
        v = products.latest(p["id"])
        return qualityscores.product({**p, "tables": v["tables"] if v else p["tables"]})
    return {"domains": [{k: v for k, v in x.items() if k != "trend"} for x in qualityscores.domains() if datagov.may_view_domain(me(), datagov.domain(x["id"]))]}


@tool("reads")
async def list_quality_templates() -> dict:
    """Data quality rule templates: checks written once and applied to every column of a glossary term, every table of a
    domain (or those with a named column) or columns of a table; where each is applied, how many checks it made, and where it
    didn't fit."""
    from . import qualitytemplates
    return {"templates": [{"id": t["id"], "name": t["name"], "text": t["text"], "description": t["description"], "check": t["definition"],
                           "domain": t["domain_id"], "checks": t["checks"], "applied_to": [{"id": u["id"], "to": u["label"]} for u in t["uses"]],
                           "skipped": t["skipped"]} for t in qualitytemplates.all_templates()]}


@tool("destroys")
async def save_quality_template(name: str, check: dict, description: str = "", domain: str = "") -> dict:
    """Make or change (same name) a data quality rule template: a check without a table, as in save_quality_checks but no
    "columns"; write {column} where the column goes ("condition": "{column} >= 0"). Kinds that fit: not_null, range, pattern,
    in_list, unique, rule, fresh, volume. domain: only for that domain's tables (platform admins may leave it empty: every
    domain). Platform admins make templates; a domain's owners and stewards make their domain's. A change reaches every
    check it made (their history stays)."""
    from . import qualitytemplates
    old = next((t for t in qualitytemplates.all_templates() if t["name"].lower() == name.strip().lower()), None)
    try:
        t = qualitytemplates.save(me(), name, check, description, _domain_named(domain)["id"] if domain else None, old["id"] if old else None)
    except ApiError as e:
        raise ToolError(str(e)) from None
    return {"id": t["id"], "name": t["name"], "check": t["definition"]}


@tool("adds")
async def apply_quality_template(template: str, to: str, term: str = "", domain: str = "", column: str = "", table: str = "",
                                 columns: list[str] | None = None) -> dict:
    """Apply a rule template (id or name). to = "term" (every column linked to the glossary term, now and later), "domain"
    (every table of the domain, or those with a column named `column`: now and later) or "columns" (`columns` of `table`,
    lakehouse.schema.table). The checks it makes are ordinary checks on those tables (they run with each table's schedule),
    marked as the template's. Returns how many were added and skipped (a check that doesn't fit the column's type)."""
    from . import qualitytemplates
    try:
        t = qualitytemplates.get(template)
        return await qualitytemplates.use(me(), t["id"], to, term=term, domain=_domain_named(domain)["id"] if domain else None,
                                          column=column, table=table, columns=columns or [])
    except ApiError as e:
        raise ToolError(str(e)) from None


@tool("destroys")
async def remove_quality_template(template: str, use_id: int = 0) -> dict:
    """Remove a rule template with every check it made, or with use_id (list_quality_templates' applied_to) take it off one
    place only."""
    from . import qualitytemplates
    try:
        if use_id:
            qualitytemplates.unuse(me(), use_id)
            return {"removed_use": use_id}
        qualitytemplates.delete(me(), qualitytemplates.get(template)["id"])
    except ApiError as e:
        raise ToolError(str(e)) from None
    return {"removed": template}


@tool("reads")
async def suggest_quality_checks(lakehouse: str, table: str, ask: str = "") -> dict:
    """AI: quality checks drafted for a table ("schema.table") from what's asked in words, or (ask empty) from its columns,
    sample values, descriptions and glossary terms. Each comes measured on the data now (% correct, what it found) or with
    why it doesn't work. Nothing is saved: show them to the person, then save_quality_checks with the ones they keep."""
    from . import qualityai
    pid = await _lh(lakehouse, write=True)
    schema, _, name = table.partition(".")
    try:
        got = await qualityai.suggest(me(), pid, lakehouse, schema, name, ask)
    except ApiError as e:
        raise ToolError(str(e)) from None
    return {"suggestions": [{"check": s["check"], "text": s["text"], "why": s["why"], "error": s["error"],
                             **({"pct": s["preview"]["pct"], "found": s["preview"]["found"], "ok": s["preview"]["ok"]} if s["preview"] else {})} for s in got]}


@tool("reads")
async def explain_quality_failure(lakehouse: str, check_id: int) -> dict:
    """Why a quality check fails: since which run, where the failures concentrate (values of the table's grouping columns,
    read as you), what writes the table (lineage) and how its sources' checks do, and what's downstream (tables, data
    products)."""
    from . import dlp, qualityexplain
    pid = await _lh(lakehouse)
    try:
        async def leaving(sql, catalog):                  # (values leaving the platform: the private data policy)
            return await dlp.check_download_now(pid, sql, catalog, svc.DEFAULT_SCHEMA, sub=me().sub)
        return await qualityexplain.explain(me(), pid, check_id, leaving=leaving)
    except ApiError as e:
        raise ToolError(str(e)) from None


@tool("reads")
async def list_quality_incidents(workspace: str) -> dict:
    """Data quality incidents of a workspace: open, accepted (until a date) and closed in the last 30 days. At most one per
    table; a table written from one with an open incident joins it as affected; they close by themselves after two
    passing runs; warnings open none."""
    from . import qualityincidents
    w = await _ws(workspace)
    return {"incidents": [{"id": i["id"], "title": i["title"], "state": i["state"], "table": f"{i['catalog']}.{i['schema_name']}.{i['table_name']}",
                           "owner": i["owner_name"], "opened_at": i["opened_at"], "closed_at": i["closed_at"], "closed_how": i["closed_how"],
                           "accepted_until": i["accepted_until"], "note": i["note"], "affected": i["affected"],
                           "checks": [{"check_id": c["check_id"], "table": c["table"], "check": c["text_check"], "role": c["role"], "failing": bool(c["failing"]),
                                       "first_pct": c["first_pct"], "now_pct": c["last_pct"], "worst_pct": c["worst_pct"]} for c in i["checks"]]}
                          for i in qualityincidents.for_workspace(w["project-id"])]}


@tool("adds")
async def act_on_quality_incident(workspace: str, incident: int, action: str, until: str = "", note: str = "") -> dict:
    """action "accept" (known: until a date YYYY-MM-DD, with a note; it leaves the to-do and comes back if it gets worse or the
    date passes), "reopen" (an accepted one) or "take" (make it yours). For its owner, the table's steward and the
    workspace's writers. "accept_values" (writers): the values its picklist (drift) checks found are fine and expected from now on;
    show the person which first (quality_failing_rows)."""
    from . import qualityincidents
    w = await _ws(workspace)
    i = qualityincidents.get(incident)
    if not i or i["project_id"] != w["project-id"]:
        raise ToolError(f"no incident #{incident} in this workspace (list_quality_incidents)")
    if not await qualityincidents.may_act(me(), i):
        raise ToolError("its owner, the table's steward and the workspace's writers act on it")
    try:
        if action == "accept":
            i = qualityincidents.accept(me(), incident, until, note)
        elif action == "reopen":
            i = qualityincidents.reopen(me(), incident)
        elif action == "take":
            i = qualityincidents.assign(incident, me().sub, me().name or me().username)
        elif action == "accept_values":
            mine = [c["check_id"] for c in i["checks"] if c["failing"] and (quality.check(c["check_id"]) or {}).get("kind") == "drift"]
            if not mine:
                raise ToolError("none of its failing checks is a picklist (drift) check")
            for cid in mine:
                await quality.accept_values(me(), w["project-id"], cid)
            i = qualityincidents.get(incident)
        else:
            raise ToolError('action: "accept", "reopen", "take" or "accept_values"')
    except ApiError as e:
        raise ToolError(str(e)) from None
    return {"id": i["id"], "state": i["state"], "owner": i["owner_name"], "accepted_until": i["accepted_until"]}


@tool("reads")
async def export_quality_contract(lakehouse: str, table: str) -> dict:
    """A table's ("schema.table") quality checks as an Open Data Contract Standard v3 document (YAML): library metrics and SQL
    where ODCS has words for them, and every check as Poldrix's own too (a round trip loses nothing)."""
    from . import qualityodcs
    pid = await _lh(lakehouse)
    schema, _, name = table.partition(".")
    return {"yaml": qualityodcs.export(quality.find(pid, lakehouse, schema, name), lakehouse, schema, name)}


@tool("adds")
async def import_quality_contract(lakehouse: str, table: str, yaml_text: str) -> dict:
    """Add a table's checks from an ODCS v3 document's quality (the object named like the table): nullValues,
    duplicateValues, invalidValues (validValues or pattern), rowCount, SQL counts that must be 0, and Poldrix's own. Checks
    the table has already stay; what can't be read is listed in skipped."""
    from . import qualityodcs
    pid = await _lh(lakehouse, write=True)
    schema, _, name = table.partition(".")
    try:
        new, skipped = qualityodcs.parse(yaml_text, lakehouse, schema, name)
        q = quality.find(pid, lakehouse, schema, name) or {"checks": [], "schedule": "", "emails": "", "webhook": ""}
        have = {quality._key(quality.qr.clean(c)) for c in q["checks"]}
        add = [c for c in new if quality._key(quality.qr.clean(c)) not in have]
        if add:
            await quality.save(me(), pid, lakehouse, schema, name, [*q["checks"], *add], q["schedule"], q["emails"], q["webhook"])
    except ApiError as e:
        raise ToolError(str(e)) from None
    return {"added": len(add), "skipped": skipped}


@tool("adds", idempotent=True)
async def set_lake_view_refresh(lakehouse: str, on_change: bool) -> dict:
    """Refresh a lakehouse's materialized lake views when what they read changes (checked every 2 minutes; the views that read a
    changed table and the views that read those; as the workspace identity), or stop that. Schedules stay as they are."""
    from . import lakeviews
    pid = await _lh(lakehouse, write=True)
    if on_change and pl.identity(pid) is None:
        raise ToolError("refreshing on change runs as the workspace identity: enable_workspace_identity first")
    lakeviews.set_on_change(lakehouse, on_change, me().username)
    return {"lakehouse": lakehouse, "on_change": on_change}


@tool("reads")
async def list_lake_views(lakehouse: str) -> dict:
    """A lakehouse's materialized lake views: definition, constraints, what each reads (lineage, in
    refresh order), last refresh (status, rows, rows dropped per constraint = the data quality report)
    and recent refresh runs. Create/refresh/drop them with run_sql."""
    from . import lakeviews
    await _lh(lakehouse)
    views = lakeviews.order(lakeviews.list_for(lakehouse))
    return {"lake_views": [{"view": f"{v['schema']}.{v['name']}", "reads": [".".join(d[1:]) if d[0] == lakehouse else ".".join(d) for d in v["deps"]],
                            "constraints": [{"name": c["name"], "check": c["check"], "on_mismatch": c["action"]} for c in v["constraints"]],
                            "status": v["status"], "message": v["message"], "rows": v["row_count"],
                            "mismatches": {k: d["mismatches"] for k, d in v["dropped"].items()},
                            "refreshed_at": v["refreshed_at"], "definition": v["source"]} for v in views],
            "recent_runs": [{"started": r["started"], "status": r["status"], "trigger": r["trigger"], "who": r["who"],
                             "views": [(d["view"], d["status"], d.get("rows")) for d in r["detail"]]}
                            for r in lakeviews.runs_for(lakehouse, 10)]}


@tool("adds")
async def create_table(lakehouse: str, schema: str, table: str, columns: str) -> dict:
    """Create an empty Iceberg table. columns: "id bigint, name varchar, price decimal(10,2),
    created timestamp(6)". (CREATE TABLE ... AS SELECT via run_sql works too.)"""
    await _lh(lakehouse, write=True)
    await svc.create_table(me(), lakehouse, schema, table, columns)
    return {"created": f"{lakehouse}.{schema}.{table}"}


@tool("destroys")
async def drop_table(lakehouse: str, schema: str, table: str, is_view: bool = False) -> dict:
    """Drop a table (and its data) or a view/shortcut."""
    await _lh(lakehouse, write=True)
    await svc.drop_table(me(), lakehouse, schema, table, view=is_view)
    return {"dropped": f"{lakehouse}.{schema}.{table}"}


@tool("reads")
async def plan_handover(source_lakehouse: str, tables: list[str], target_lakehouse: str, items: list[str] | None = None) -> dict:
    """What handing tables over to another team would do, changing nothing (docs/sharing.md). tables: "schema.table"
    of source_lakehouse; target_lakehouse: a lakehouse of the workspace that will own them. items: pipelines and notebooks to move
    along beyond the ones lineage finds writing these tables ("pipeline:<name>", "notebook:<name>"). You must administer both
    workspaces. Returns the items that move, shortcuts and shares the moved items need in the target, the consumers (shares,
    shortcuts) that are carried over, `problems` (anything there blocks it) and `notes`; pass its plan_id to hand_over."""
    from . import handover
    return handover.shown(await handover.plan(me(), source_lakehouse, tables, target_lakehouse, items))


@tool("destroys")
async def hand_over(source_lakehouse: str, tables: list[str], target_lakehouse: str, plan_id: str, items: list[str] | None = None,
                    rewrite_consumers: bool = True) -> dict:
    """Hand tables (and the pipelines and notebooks that build them) over to another workspace, as plan_handover showed (plan_id
    from it; refused when things changed since). The tables are made in the target and their rows copied; their rules,
    quality checks, descriptions, owners and certification move with them; every workspace they were shared with keeps
    reading (shares and shortcuts carried over); the old name becomes a forwarding shortcut (the old table goes to the
    dropped tables); the items move with their schedules (the source's go to the recycle bin). rewrite_consumers: other
    workspaces' items (you can write in) that name a table in full are changed to its new name. A moved table starts a new
    history."""
    from . import handover
    return await handover.apply(me(), source_lakehouse, tables, target_lakehouse, items, plan_id, rewrite_consumers)


@tool("reads")
async def plan_schema_move(lakehouse: str, moves: list[dict]) -> dict:
    """What moving tables to another schema of the same lakehouse would do, changing nothing: to put a lakehouse's layout
    right (layers are schemas: bronze_<source>, silver_<area>, gold_<subject>). moves: [{"from": "schema" (all its tables) or
    "schema.table", "to": "new_schema"}]. Returns each table's new place and what it is, the data products, lake views and
    the lakehouse's own views it touches, the schemas that move whole and the mirrors that follow them (a fresh copy), and
    `problems` (a mirror into a schema that moves only in part, among others); pass its plan_id to move_to_schema. You must
    administer the workspace."""
    from . import schemamove
    return await schemamove.plan(me(), lakehouse, moves)


@tool("destroys")
async def move_to_schema(lakehouse: str, moves: list[dict], plan_id: str) -> dict:
    """Move tables to another schema, as plan_schema_move showed (plan_id from it). Tables are renamed (their history stays),
    lake views and views are made again there; descriptions, owners, rules, quality, shares, data access roles and data
    products follow; each old name keeps working as a forwarding name (retire it later: plan_retire_forwarding); items and
    dataflows naming the old names, the lakehouse's views reading them, copy steps landing in them, and mirrors, CREATE
    SCHEMA and names built in code (lakehouse.schema.{name}) for a schema that moved whole, are rewritten to the new place."""
    from . import schemamove
    return await schemamove.apply(me(), lakehouse, moves, plan_id)


@tool("reads")
async def get_product_rules(product: str) -> dict:
    """A data product's rules (row rules and masks on its semantic model) and where each holds: holds_on lists, per table of
    the product, the filter a rule becomes there (through the model's relationships), not_reached the tables a row rule
    can't reach (no relationship path: not limited by it)."""
    from . import productrules
    p, _ = await _product(product)
    return productrules.shown(p)


@tool("destroys", idempotent=True)
async def save_product_rules(product: str, rows: list[dict] | None = None, columns: list[dict] | None = None) -> dict:
    """Set a data product's rules, all of them (none: its tables aren't limited by it any more): its owner, its workspace's
    admins and its domain's owners (writing in its workspace). Written once on the product's semantic model, they hold on every table of the product
    and on its versions' views (which run as the workspace: the tables' own rules are held on them too, the stricter wins), for everyone who
    reads it (subscribers through its views; SQL, reports, agents, downloads):
      rows: [{"name": "Territory", "on": "<model table>", "people": ["group:<name>"] or ["*"], "filter": "sales_territory = 'Southeast'"}]
        a row rule holds on its table and on every table related to it (many to one, active relationships): a rule on
        customers filters sales through customer_id. A person sees the rows of every rule that's theirs; one in no rule's
        people sees none of a limited table. {{ email }} / {{ username }} in a filter become the reader's own.
      columns: [{"name": "No names", "on": "<model table>", "column": "customer_name", "mask": "redact", "except": ["group:<name>"]}]
    People are groups (list_groups), workspaces ("workspace:<name>": its own identity, which its pipelines and the lake
    views it refreshes on change run as; groups hold people only) or everyone (*). The tables' own rules (save_table_security) hold as well. Every limit
    is explained to whoever meets it (explain_access): the rule's name, the product and its owner."""
    from . import productrules
    p, _ = await _product(product)
    try:
        await productrules.save(me(), p, {"rows": rows or [], "columns": columns or []})
    except ApiError as e:
        raise ToolError(str(e)) from None
    return productrules.shown(p)


@tool("reads")
async def explain_access(table: str) -> dict:
    """Why you see fewer rows of a table, or some of its columns masked: which rules limit you (the table's own, its
    workspace's admins; or a data product's, by rule name with the product and its owner), and so whom to ask. table:
    lakehouse.schema.table: a table, a table shortcut or a data product's view (followed to the table under it: "reads")."""
    from . import tablesecurity
    parts = [x.strip().strip('"') for x in str(table).split(".")]
    if len(parts) != 3 or not all(parts):
        raise ToolError("table: lakehouse.schema.table")
    try:                                   # (only for a table you can read: its chain and rules name other teams' tables)
        await svc.run_sql(me(), f"SELECT * FROM {svc._q(*parts)} LIMIT 0", limit=1)
    except ApiError:
        raise ToolError(f"no table {table!r} that you can read") from None
    table = ".".join(parts)
    chain = tablesecurity.underlying(table)
    lim = tablesecurity.for_person(me().sub, table)
    via = {"reads": chain[1:]} if len(chain) > 1 else {}
    if not lim:
        return {"table": table, **via, "limited": False, "note": "nothing limits you here (or the table has no rules)"}
    return {"table": table, **via, "limited": True, "rows_limited": lim["rows"], "masked": lim["masked"], "why": lim.get("why", [])}


@tool("reads")
async def plan_switch_to_product(product: str, workspace: str) -> dict:
    """What switching a workspace from plain table shares to a data product it subscribes to would do, changing nothing: its
    table shortcuts that read the product's tables (they'd read the subscription's views, same names), its items naming
    those tables in full (they'd name the views), the plain shares that become the subscription's, columns a shortcut
    would lose (the product shows fewer), Spark notebooks reading a shortcut that switches (Spark can't read a product's
    view: they'd fail), and tables still shared outside the product. Pass plan_id to switch_to_product."""
    from . import productswitch
    pid = (await _ws(workspace))["project-id"]
    try:
        return productswitch.shown(await productswitch.plan(me(), product, pid))
    except ApiError as e:
        raise ToolError(str(e)) from None


@tool("destroys")
async def switch_to_product(product: str, workspace: str, plan_id: str, lose_columns: bool = False, spark_breaks: bool = False) -> dict:
    """Switch a workspace from plain table shares to its subscription of a data product, as plan_switch_to_product showed
    (plan_id): shortcuts read the product's views (queries, reports and notebooks keep their names), items naming its
    tables in full name the views, and the plain shares end (the product's views run as its workspace: the subscription needs
    nothing underneath; while its version's views can't, they become the subscription's and end with it). lose_columns: switch
    even when a shortcut loses columns the product doesn't show. spark_breaks: switch even though Spark notebooks read a
    shortcut (they'll fail: Spark can't read a product's view). You must be able to write in the workspace."""
    from . import productswitch
    pid = (await _ws(workspace))["project-id"]
    try:
        return await productswitch.apply(me(), product, pid, plan_id, lose_columns, spark_breaks)
    except ApiError as e:
        raise ToolError(str(e)) from None


@tool("reads")
async def list_handovers(workspace: str) -> dict:
    """Hand-overs from or to a workspace: when, by whom, which tables and items, and what was done."""
    from . import handover
    pid = (await _ws(workspace))["project-id"]
    await svc.require(me(), pid, "read_grants", "see its hand-overs")
    from . import forwarding
    return {"handovers": handover.history(pid),
            "retired_forwarding": [r for c in (x["catalog"] for x in db.q("select catalog from lakehouses where project_id=?", pid)) for r in forwarding.retired(c)]}


@tool("reads")
async def plan_retire_forwarding(lakehouse: str, days: int = 30, since: str = "") -> dict:
    """What retiring a lakehouse's forwarding names would do, changing nothing. A hand-over leaves each moved table's old
    name in the source lakehouse as a shortcut to it (and shares the moved table back so the name reads); this lists every
    such name with what still uses it: queries since the hand-over (at most `days` back; who ran them), lineage, lake views,
    views and table shortcuts reading it, items naming it (in full, or as schema.table in its own workspace), data
    products holding it. Names nothing uses are to_retire; the share back is kept when the source workspace reads the moved
    table by its new name. Names reading a data product's view (the workspace's subscription), with no share behind them,
    are product_reads: they can stay (shortcuts switched to the workspace's subscription, plan_switch_to_product, are listed
    too). since (ISO time, e.g. when the users were repointed): only uses after then count. Retiring leaves no empty old
    schema behind.
    Admins of the lakehouse's workspace. Pass plan_id (and the same days and since) to retire_forwarding."""
    from . import forwarding
    try:
        return await forwarding.plan(me(), lakehouse, days, _since_ts(since))
    except ApiError as e:
        raise ToolError(str(e)) from None


@tool("destroys")
async def retire_forwarding(lakehouse: str, plan_id: str, names: list[str] | None = None, days: int = 30, since: str = "") -> dict:
    """Retire the forwarding names plan_retire_forwarding found unused (names: only these, lakehouse.schema.table): each
    shortcut goes, and the share back of the moved table when nothing else needs it. Recorded and audited; put back with
    put_back_forwarding. Refused when anything changed since the plan (same days)."""
    from . import forwarding
    try:
        return await forwarding.retire(me(), lakehouse, plan_id, names, days, _since_ts(since))
    except ApiError as e:
        raise ToolError(str(e)) from None


def _since_ts(since: str) -> float | None:
    if not since:
        return None
    import datetime as _dt
    try:
        d = _dt.datetime.fromisoformat(since.replace("Z", "+00:00"))
    except ValueError:
        raise ToolError("since: an ISO time, e.g. 2026-12-06T23:10:00+01:00") from None
    return (d if d.tzinfo else d.astimezone()).timestamp()


@tool("destroys")
async def repoint_forwarding(lakehouse: str, names: list[str], apply: bool = False) -> dict:
    """Rewrite the items that name forwarding names (lakehouse.schema.table, from plan_retire_forwarding's in_use) to name
    the moved tables instead: in full in every workspace you can write in, and as schema.table in the old lakehouse's own
    workspace; dataflows too. A schema that moved whole: CREATE SCHEMA of it and names built in code from it follow. `kept`
    says what stays and why (a Spark notebook where the name now reads a product's view; names built from a schema that
    moved in part). apply=false shows each item's changed lines; apply=true rewrites them. Then plan_retire_forwarding with
    since= the time you repointed. Lake views and views naming them are listed by the plan, not rewritten here."""
    from . import forwarding
    try:
        return await forwarding.repoint(me(), lakehouse, names, apply)
    except ApiError as e:
        raise ToolError(str(e)) from None


@tool("adds")
async def put_back_forwarding(lakehouse: str, names: list[str]) -> dict:
    """Make retired forwarding names again (lakehouse.schema.table): the shortcut reading what it read, and the share back
    as it was. retired lists them: list_handovers."""
    from . import forwarding
    try:
        return await forwarding.put_back(me(), lakehouse, names)
    except ApiError as e:
        raise ToolError(str(e)) from None


@tool("reads")
async def list_data_roles(lakehouse: str) -> dict:
    """A lakehouse's data access roles (Fabric: OneLake security): what the workspace's readers may read there. Readers (a workspace
    role: set_member_role "reader") see items but no data except what a role gives: schemas (all their tables), tables, Files folders.
    Viewers and up read everything. Members show by name to workspace admins."""
    from . import dataroles
    pid = await _lh(lakehouse)
    names = {}
    if "read_grants" in await svc.allowed(me(), pid):
        names = {x["id"]: x["name"] for x in await svc.members(await svc._ops(), pid)}
    return {"lakehouse": lakehouse, "roles": [{k: v for k, v in dataroles.described(r, names).items() if k != "member_ids" or names}
                                              for r in dataroles.of_lakehouse(lakehouse)]}


@tool("destroys", idempotent=True)
async def save_data_role(lakehouse: str, name: str, tables: list[str] | None = None, folders: list[str] | None = None,
                         members: list[str] | None = None, id: int = 0) -> dict:
    """Create or change (id) a data access role, as a workspace admin: tables as "schema" (the whole schema, new tables too) or
    "schema.table"; folders as "Files/raw/sales" ("Files" for all of it); members as e-mail addresses of the workspace's readers.
    The grants follow within a minute; names that aren't there yet are granted once they are ("missing")."""
    from . import dataroles
    pid = await _lh(lakehouse)
    try:
        r = await dataroles.save(me(), pid, lakehouse, name, tables or [], folders or [], members or [], id)
    except ApiError as e:
        raise ToolError(str(e)) from None
    return {"id": r["id"], "name": r["name"], "tables": r["tables"], "folders": r["folders"], "members": len(r["members"]), "missing": r["missing"],
            "url": f"{config.PUBLIC_URL}/w/{pid}/lh/{lakehouse}?pane=access"}


@tool("destroys")
async def delete_data_role(lakehouse: str, role: int | str) -> dict:
    """Delete a data access role (its id or name): its readers stop reading what it gave."""
    from . import dataroles
    pid = await _lh(lakehouse)
    r = next((x for x in dataroles.of_lakehouse(lakehouse) if str(x["id"]) == str(role) or x["name"].lower() == str(role).lower()), None)
    if not r:
        raise ToolError(f"no data access role {role!r} in {lakehouse}")
    try:
        return await dataroles.delete(me(), pid, lakehouse, r["id"])
    except ApiError as e:
        raise ToolError(str(e)) from None


async def _shortcut_target(other: dict, shortcut_into: str) -> str:
    """The lakehouse of the other workspace to make shortcuts in (checked: theirs, and you may change it)."""
    target = shortcut_into.strip()
    if target and lakefiles.project_of(target) != other["project-id"]:
        raise ToolError(f"shortcut_into: no lakehouse {target!r} in {other['project-name']}")
    if target:
        await _lh(target, write=True)
    return target


async def _shortcut_to(target: str, lakehouse: str, schema: str, table: str) -> str:
    """A shortcut <target>.<schema>.<table> to the shared table: "made", or "kept" when it's there already."""
    source = f"{lakehouse}.{schema}.{table}"
    had = shortcuts.get(target, "table", f"{schema}.{table}")
    if had:
        if had["source"].get("table") != source:
            raise ApiError(f"{target}.{schema}.{table} is a shortcut to {had['source'].get('table')} already.")
        return "kept"
    await svc.create_shortcut(me(), target, schema, table, source)
    return "made"


@tool("adds")
async def share_table(workspace: str, lakehouse: str, schema: str, table: str, with_workspace: str, shortcut_into: str = "",
                      reason: str = "", until: str = "") -> dict:
    """Share a table read-only with another workspace (as a workspace admin): everyone there, and its pipelines, may read this one
    table, also through a shortcut (create_shortcut there with source "<lakehouse>.<schema>.<table>", or shortcut_into="<a lakehouse
    there>" makes it now, same schema and name). Its row and column rules hold for them. Several tables at once: share_tables.
    The share policy: when with_workspace is in another domain than the table (its own domain, else its workspace's), reason
    (why they need it) is REQUIRED and the share ends after until (an ISO date, YYYY-MM-DD; 90 days from today when not given,
    at most a year ahead); the sharing workspace's admins renew it (renew_share). In the same domain, or both workspaces without
    a domain: reason and until are optional (until: the share ends after that day). For lasting use across domains, publish a
    data product and let them subscribe (subscribe_product) instead."""
    w, other = await _ws(workspace), await _ws(with_workspace)
    target = await _shortcut_target(other, shortcut_into)
    s = await sharing.share(me(), w["project-id"], lakehouse, schema, table, other["project-id"], reason=reason, until=until or None)
    out = {"shared": f"{lakehouse}.{schema}.{table}", "with": s["with"], "id": s["id"], "policy": s.get("policy") or "within",
           **({"reason": s["reason"]} if s.get("reason") else {}), **({"until": s["until"]} if s.get("until") else {}),
           **({"warning": s["warning"]} if s.get("warning") else {})}
    if target:
        schema, table = schema.strip().lower(), table.strip().lower()
        try:
            await _shortcut_to(target, lakehouse, schema, table)
        except ApiError as e:
            raise ToolError(f"Shared, but the shortcut wasn't made: {e}") from None
        out["shortcut"] = f"{target}.{schema}.{table}"
    return out


@tool("adds")
async def share_tables(workspace: str, lakehouse: str, with_workspace: str, tables: list[str] | None = None, schema: str = "",
                       shortcut_into: str = "", reason: str = "", until: str = "") -> dict:
    """share_table for several tables in one go: tables ["<schema>.<table>", …] or every table of a schema, with a shortcut to
    each in shortcut_into (a lakehouse of with_workspace; same schema and name) when given. What fails is listed, the rest goes on.
    reason and until (ISO date) as for share_table, for every table: reason is REQUIRED for tables shared across domains
    (with_workspace in another domain than the table's); until defaults to 90 days from today there, at most a year ahead."""
    w, other = await _ws(workspace), await _ws(with_workspace)
    target = await _shortcut_target(other, shortcut_into)
    if bool(tables) == bool(schema.strip()):
        raise ToolError("Give tables or a schema (all its tables).")
    if tables:
        names = []
        for t in tables:
            parts = str(t).strip().lower().split(".")
            if len(parts) != 2 or not all(parts):
                raise ToolError(f"{t!r}: tables as <schema>.<table>")
            names.append(tuple(parts))
    else:
        await _lh(lakehouse)
        sch = schema.strip().lower()
        found = next((x for x in await svc.explore(me(), lakehouse) if x["schema"] == sch), None)
        if found is None:
            raise ToolError(f"no schema {sch!r} in {lakehouse}")
        names = [(sch, t["name"]) for t in found["tables"] if t["kind"] == "table"]
    if len(names) > 200:
        raise ToolError("At most 200 tables in one go.")
    shared, made, failed, not_ready = [], [], [], []
    for sch, t in dict.fromkeys(names):
        try:
            s = await sharing.share(me(), w["project-id"], lakehouse, sch, t, other["project-id"], reason=reason, until=until or None)
            not_ready += s.get("not_ready") or []
        except ApiError as e:
            failed.append({"table": f"{sch}.{t}", "error": str(e)})
            continue
        shared.append(f"{sch}.{t}")
        if target:
            try:
                made.append({"shortcut": f"{target}.{sch}.{t}", "is": await _shortcut_to(target, lakehouse, sch, t)})
            except ApiError as e:
                failed.append({"table": f"{sch}.{t}", "error": f"shared, but no shortcut: {e}"})
    from . import readiness
    return {"with": other["project-name"], "shared": shared, **({"shortcuts": made} if target else {}), "failed": failed,
            **({"warning": readiness.said(not_ready), "not_ready": not_ready} if not_ready else {})}


@tool("destroys")
async def unshare_table(workspace: str, lakehouse: str, schema: str, table: str, with_workspace: str) -> dict:
    """Stop sharing a table with a workspace: its people can't read it any more (shortcuts to it there stop working)."""
    w, other = await _ws(workspace), await _ws(with_workspace)
    s = next((x for x in sharing.of_table(lakehouse, schema, table) if x["to_pid"] == other["project-id"] and x["project_id"] == w["project-id"]), None)
    if not s:
        raise ToolError("That table isn't shared with that workspace.")
    out = await sharing.unshare(me(), w["project-id"], s["id"])
    if out.get("kept_for_subscription"):
        return {"kept": f"{lakehouse}.{schema}.{table}", "with": other["project-name"],
                "why": "a data product subscription of that workspace reads it through this share: it stays as the subscription's "
                       "and goes when the subscription ends"}
    return {"stopped": f"{lakehouse}.{schema}.{table}", "with": other["project-name"]}


@tool("adds")
async def renew_share(workspace: str, lakehouse: str, schema: str, table: str, with_workspace: str, until: str = "", reason: str = "") -> dict:
    """Renew a table share (as an admin of the sharing workspace): a new end date (until, ISO date YYYY-MM-DD; 90 days from today
    when not given, at most a year ahead), and a new reason when given (else it keeps its own; across domains a share needs
    one). A share from before the share policy gets a reason and an end date this way. A share that has ended is shared again
    with share_table. Audited."""
    w, other = await _ws(workspace), await _ws(with_workspace)
    s = next((x for x in sharing.of_table(lakehouse, schema, table) if x["to_pid"] == other["project-id"] and x["project_id"] == w["project-id"]), None)
    if not s:
        raise ToolError("That table isn't shared with that workspace (any more): share_table shares it again.")
    r = await sharing.renew(me(), w["project-id"], s["id"], until=until or None, reason=reason or None)
    return {"renewed": f"{lakehouse}.{schema}.{table}", "with": other["project-name"], "until": r["until"], "reason": r["reason"], "policy": r["policy"]}


@tool("reads")
async def list_shared_tables(workspace: str) -> dict:
    """Tables this workspace shares with others, and tables others share with it (use those through create_shortcut). Each with
    its share policy: policy ("across" domains: has a reason and an end date; "within" a domain; "before": shared before the
    policy, kept as it is; "exempt": a data product subscription or a hand-over keeps it), reason, until (the last day it holds),
    ending_soon (within 14 days: renew_share). make_a_product: tables shared with 3 or more workspaces, or across domains,
    better published as a data product (save_product_draft); only a hint. ended: shares that ended in the last 30 days."""
    w = await _ws(workspace)
    pid = w["project-id"]
    names = {x["project-id"]: x["project-name"] for x in await svc.workspaces(me())}

    def terms(s):
        x = sharing.listed(s, names)
        return {"policy": x["policy"], **({"reason": s["reason"]} if s.get("reason") else {}),
                **({"until": s["until"], "days_left": x["days_left"]} if s.get("until") else {}),
                **({"ending_soon": True} if x["ending_soon"] else {}), **({"across_domains": True} if x["across"] else {}),
                **({"suspended": "the table was dropped or made anew: share it again"} if not s.get("table_id") else {})}
    rows = db.q("select * from table_shares where project_id=? order by catalog, schema_name, table_name", pid)
    mine = [{"table": f"{s['catalog']}.{s['schema_name']}.{s['table_name']}", "with": names.get(s["to_pid"], "a workspace you're not in"), **terms(s)} for s in rows]
    theirs = [{"table": f"{s['catalog']}.{s['schema_name']}.{s['table_name']}", "from": names.get(s["project_id"], "another workspace"), **terms(s)}
              for s in sharing.shared_with(pid)]
    product = []
    for t in dict.fromkeys((s["catalog"], s["schema_name"], s["table_name"]) for s in rows):
        f = sharing.flags(*t)
        if f:
            product.append({"table": ".".join(t), "why": f["why"], **({"in_product": f["product"]["name"]} if f["product"] else {})})
    ended = [{"table": f"{s['catalog']}.{s['schema_name']}.{s['table_name']}", "with": names.get(s["to_pid"], "a workspace"),
              "from": names.get(s["project_id"], "another workspace"), "until": s["until"],
              "ended": time.strftime("%Y-%m-%d", time.localtime(s["ended_at"]))} for s in sharing.ended_for(pid)]
    return {"shares": mine, "shared_with_this_workspace": theirs, **({"make_a_product": product} if product else {}), **({"ended": ended} if ended else {})}


@tool("adds")
async def grant_pipeline_trigger(workspace: str, pipeline: str | int, to_workspace: str) -> dict:
    """Let another workspace start one of this workspace's pipelines (as a workspace admin here; you must be in the other one too).
    Its Run pipeline steps, alerts and streaming alerts may then name it as "<this workspace>/<pipeline>". The run runs here, as
    this workspace's identity: they give its parameters and get back only the run's id and how it ended, none of its data. The grant
    is for the pipeline as it is now: once it's changed, they can't start it until an admin grants it again (or saves it)."""
    from . import pipelinegrants as pg
    w, other = await _ws(workspace), await _ws(to_workspace)
    p = _pipeline_by(w["project-id"], pipeline)
    g = await pg.grant(me(), w["project-id"], p["id"], other["project-id"])
    return {"pipeline": p["name"], "may_start_it": g["with"], "ref": f"{w['project-id']}/{p['id']}", "id": g["id"]}


@tool("destroys")
async def revoke_pipeline_trigger(workspace: str, pipeline: str | int, to_workspace: str) -> dict:
    """Stop another workspace starting this pipeline: its steps and alerts that start it fail from their next run on."""
    from . import pipelinegrants as pg
    from . import datagov
    w = await _ws(workspace)
    p = _pipeline_by(w["project-id"], pipeline)
    await datagov.workspace_names()                          # (also one you're not in any more)
    want = to_workspace.strip().lower()
    g = next((x for x in pg.of_pipeline(p["id"]) if want in (x["from_pid"].lower(), pg.ws_name(x["from_pid"]).lower())), None)
    if not g:
        raise ToolError("That workspace may not start it.")
    await pg.revoke(me(), w["project-id"], g["id"])
    return {"pipeline": p["name"], "stopped": pg.ws_name(g["from_pid"])}


@tool("reads")
async def list_pipeline_triggers(workspace: str) -> dict:
    """Pipelines of this workspace that other workspaces may start, and other workspaces' pipelines this one may start (name those in a
    Run pipeline step's target or an alert's pipeline action as "<workspace>/<pipeline>", with ref or names)."""
    from . import datagov, pipelinegrants as pg
    w = await _ws(workspace)
    pid = w["project-id"]
    await datagov.workspace_names()
    mine = {p["id"]: p["name"] for p in pl.list_for(pid)}
    given = [{"pipeline": mine.get(g["pipeline_id"], str(g["pipeline_id"])), "may_be_started_by": pg.ws_name(g["from_pid"]), "by": g["by"],
              **({"changed_since": "the pipeline was changed since: grant_pipeline_trigger again (as an admin) to let them start it"} if pg.changed(g) else {})}
             for g in pg.given(pid)]
    theirs = [{"ref": g["ref"], "workspace": g["workspace"], "pipeline": g["pipeline"], "parameters": g["parameters"]} for g in pg.granted_to(pid)]
    return {"others_may_start": given, "this_workspace_may_start": theirs}


@tool("adds")
async def create_shortcut(lakehouse: str, schema: str, name: str, source: str) -> dict:
    """Table shortcut (no copy) to a table in another lakehouse: source "<lakehouse>.<schema>.<table>".
    Readable from SQL, reports and Spark notebooks (`spark.table("<schema>.<name>")`); readers
    still need access to the source."""
    await _lh(lakehouse, write=True)
    try:
        await svc.create_shortcut(me(), lakehouse, schema, name, source)
    except ApiError as e:
        raise ToolError(str(e)) from None
    return {"shortcut": f"{lakehouse}.{schema}.{name}", "source": source}


@tool("adds")
async def create_files_shortcut(lakehouse: str, path: str, source_lakehouse: str = "", source_path: str = "",
                                connection: str = "", bucket: str = "", prefix: str = "") -> dict:
    """Files shortcut (no copy): a folder Files/<path> that shows either a folder of another
    lakehouse (source_lakehouse + source_path; read with each reader's own access), or an S3
    bucket (connection = an S3 connection, bucket, prefix; mounted on the server, keys stay there,
    everyone who can read this lakehouse reads it). Read-only. Notebooks read it as
    "Files/<path>/..." (Spark, lh.files()), Load to table and read_file work on it too."""
    pid = await _lh(lakehouse, write=True)
    try:
        if connection:
            await shortcuts.create_files_external(me(), pid, lakehouse, path.removeprefix("Files/"), connection,
                                                  bucket, prefix)
        else:
            await shortcuts.create_files_internal(me(), pid, lakehouse, path.removeprefix("Files/"),
                                                  source_lakehouse, source_path)
    except ApiError as e:
        raise ToolError(str(e)) from None
    return {"shortcut": "Files/" + path.removeprefix("Files/").strip("/"),
            "source": f"{source_lakehouse}/Files/{source_path}" if not connection else f"s3://{bucket}/{prefix}"}


@tool("reads")
async def list_shortcuts(lakehouse: str, check: bool = False) -> dict:
    """A lakehouse's shortcuts: tables (schema.name -> source table) and Files folders. check: also whether each still works as you
    read it (state ok, stale (its source's columns changed: reading it makes it again), unshared, unreadable, gone (its source),
    missing (the shortcut was dropped outside Studio: remove_shortcut), unknown; with a note), as the workspace's Shortcuts page shows."""
    pid = await _lh(lakehouse)
    tables, files = shortcuts.list_for(lakehouse, "table"), shortcuts.list_for(lakehouse, "files")
    health = await shortcuts.check(me(), pid, tables + files) if check else {}

    def state(s):
        h = health.get(shortcuts.key_of(s))
        return {"state": h["state"], **({"note": h["note"]} if h.get("note") else {})} if h else {}
    return {"tables": [{"table": s["path"], "source": s["source"]["table"], **state(s)} for s in tables],
            "files": [{"path": "Files/" + s["path"], "source": s["source"], **state(s)} for s in files]}


@tool("destroys")
async def remove_shortcut(lakehouse: str, path: str, force: bool = False) -> dict:
    """Remove a shortcut (never its source's data): "Files/<folder>" for a Files shortcut, or
    "<schema>.<name>" for a table shortcut. A table shortcut that items still name (apps, notebooks, queries, pipelines,
    dataflows, reports, views, lake views) isn't removed: the answer lists them; point them at the table's new place
    first (a subscribed product's view: get_product), or force=true to remove it anyway (they break)."""
    pid = await _lh(lakehouse, write=True)
    try:
        if path.startswith("Files/"):
            await shortcuts.remove_files(pid, lakehouse, path.removeprefix("Files/"))
        else:
            if not shortcuts.get(lakehouse, "table", path):
                raise ApiError(f"{path} isn't a table shortcut of {lakehouse}")
            if not force:
                from . import forwarding
                s_, _, t_ = path.lower().partition(".")
                uses = await forwarding.items_naming(me(), lakehouse.lower(), s_, t_)
                if uses:
                    raise ApiError(f"Not removed: {lakehouse}.{path} is still named by " + "; ".join(uses[:20])
                                   + (f" (and {len(uses) - 20} more)" if len(uses) > 20 else "")
                                   + ". Point them at the table's new place first, or force=true to remove it anyway (they break).")
            await itm.delete(me(), pid, f"shortcut:{lakehouse}:table:{path}")      # (as Studio's Remove: also one dropped outside Studio)
    except ApiError as e:
        raise ToolError(str(e)) from None
    return {"removed": path}


# ── lakehouse Files ─────────────────────────────────────────────────────
@tool("reads")
async def list_files(lakehouse: str, path: str = "") -> dict:
    """A folder in the lakehouse's Files area (path relative to Files/)."""
    pid = await _lh(lakehouse)
    path = path.removeprefix("Files/").removeprefix("Files").strip("/")
    spid, scat, spath = await _files_at(pid, lakehouse, path)
    entries = shortcuts.decorate(lakehouse, path, await lakefiles.listing(spid, scat, spath),
                                 listed_from=scat if scat != lakehouse else None)
    from . import dataroles
    entries = dataroles.filter_listing(entries, "Files/" + spath, await dataroles.files_scope(me(), spid, scat))
    return {"path": "Files/" + path, "entries": entries}


async def _files_at(pid, lakehouse, path, write=False):
    """Where a Files path really is (Files shortcuts: their source; read-only)."""
    try:
        return await shortcuts.resolve(me(), pid, lakehouse, path, write=write)
    except ApiError as e:
        raise ToolError(str(e)) from None


@tool("reads")
async def read_file(lakehouse: str, path: str, max_bytes: int = 200_000) -> dict:
    """Read a file from Files/ (text, or base64 for binary), up to max_bytes."""
    pid = await _lh(lakehouse)
    part, size = await lakefiles.read_head(*await _files_at(pid, lakehouse, path.removeprefix("Files/")),
                                           max(1, min(max_bytes, 5_000_000)))
    # (data leaving through MCP is in the audit log, as the same download through REST or Studio is)
    audit.record(me().username, me().sub, audit.VIA.get(), "Downloaded a file", pid, f"{lakehouse}/Files/{path.removeprefix('Files/')}")
    truncated = size > len(part)
    for cut in range(4 if truncated else 1):       # a cut may split a UTF-8 character
        try:
            return {"path": path, "size": size, "text": part[:len(part) - cut].decode(), "truncated": truncated}
        except UnicodeDecodeError:
            continue
    return {"path": path, "size": size, "base64": base64.b64encode(part).decode(), "truncated": truncated}


@tool("destroys")
async def write_file(lakehouse: str, path: str, text: str = "", base64_content: str = "") -> dict:
    """Write a file into Files/ (text, or base64 for binary; up to ~20 MB through MCP; use
    upload_file_from_url or a pipeline Copy step for big files)."""
    pid = await _lh(lakehouse, write=True)
    data = base64.b64decode(base64_content) if base64_content else text.encode()
    await _files_at(pid, lakehouse, path.removeprefix("Files/"), write=True)
    await lakefiles.write(pid, lakehouse, path.removeprefix("Files/"), data)
    return {"written": "Files/" + path.removeprefix("Files/"), "size": len(data)}


async def _resolve_public(url: str, gateway_ok: bool = False) -> tuple[httpx.URL, dict, dict]:
    """A URL a tool fetches, checked and aimed at its checked address (netguard.resolve): public addresses only, or with
    gateway_ok also a private host:port a platform admin allowed."""
    from . import netguard
    try:
        return await netguard.resolve(url, "gateway" if gateway_ok else "public")
    except netguard.Refused as e:
        raise ToolError(str(e)) from None


UPLOAD_MAX = 300 * 1024 * 1024
DOWNLOAD_TRIES = 5          # (tries in a row without getting further; every try that gets further starts the count again)
DOWNLOADS_AT_ONCE = 5       # (a workspace's downloads running in the background)


class _Retry(Exception):
    """A download that broke off in a way worth trying again (a server error, a cut connection, too few bytes)."""


class _StartOver(Exception):
    """A download that can't go on from where it broke off: nothing says the file is still the same one (no validator, or a
    different one now), so the bytes already got might belong to another version. It starts again from byte 0."""


DOWNLOAD_STARTS = 3         # (a download started over at most this many times)


@contextlib.asynccontextmanager
async def _get_public(h: httpx.AsyncClient, url: str, headers: dict | None = None):
    """GET a public URL as a stream, following up to 5 redirects: every hop is checked (_resolve_public) and so is the
    address actually connected to (DNS can change between the check and the connection)."""
    for _ in range(6):
        target, host, ext = await _resolve_public(url)
        async with h.stream("GET", target, headers={**host, **(headers or {})}, extensions=ext) as r:
            stream = r.extensions.get("network_stream")
            peer = stream.get_extra_info("server_addr") if stream else None
            if not peer or not _public_peer(peer[0]):
                raise ToolError("only public internet addresses")
            if r.is_redirect:
                url = urljoin(url, r.headers["location"])
                continue
            yield r
            return
    raise ToolError("too many redirects")


def _public_peer(ip: str) -> bool:
    from . import gateway
    a = ipaddress.ip_address(ip.split("%")[0])
    return a.is_global and not gateway._platform_own(a)


def _plain_client(**kw) -> httpx.AsyncClient:
    """A client for requests aimed at an address Studio checked: never through a proxy from the environment (HTTP(S)_PROXY,
    ALL_PROXY), which would make the connection somewhere the check didn't look, and no .netrc credentials."""
    return httpx.AsyncClient(trust_env=False, **kw)


def _not_encoded(r: httpx.Response):
    """Asked for the file as it is (Accept-Encoding: identity): a compressed answer would be unpacked in memory before any
    size check (a few KB of zstd become gigabytes), so it's refused."""
    enc = r.headers.get("content-encoding", "").strip().lower()
    if enc not in ("", "identity"):
        raise ToolError(f"the server sent the file compressed ({enc[:30]}) although it was asked not to: download it another way "
                        "(a pipeline Copy step)")


DOWNLOAD_DEADLINE = 3 * 3600    # (a whole download, every try: a server trickling a byte a minute doesn't hold a slot for ever)


def _shown_url(url: str) -> str:
    """A URL as errors, the audit log and job records show it: its host and path, without a user, password, query or
    fragment (a signed download URL's token lives there)."""
    u = urlparse(url)
    return f"{u.scheme}://{u.hostname or ''}{u.path[:200]}" + (" (query left out)" if u.query else "")


def _validator(r: httpx.Response) -> str:
    """What says the file is still the same one when a download resumes (If-Range): a strong ETag, else Last-Modified."""
    etag = r.headers.get("etag", "")
    return etag if etag and not etag.startswith("W/") else r.headers.get("last-modified", "")


async def _download(url: str, state: dict):
    """A public URL's bytes, as a stream straight into storage (never all in memory), at most UPLOAD_MAX. A cut
    connection, a stalled read (60 s) or a server error is tried again, waiting 2, 4, 8, 16 s, from where it stopped:
    an HTTP Range request when the server takes them, else the whole file again with the part already written skipped;
    either only when the answer carries the same validator (strong ETag or Last-Modified) as the first. Without one, or with
    another, _StartOver: the caller starts the whole download again from byte 0.
    state: bytes (so far), total (when known), retries, job (a background job's id: its progress)."""
    sleep, fails, noted = 1, 0, 0.0
    state.setdefault("deadline", time.monotonic() + DOWNLOAD_DEADLINE)
    async with _plain_client(timeout=httpx.Timeout(60, connect=15), follow_redirects=False) as h:
        while True:
            got = state["bytes"]
            ask = {"Accept-Encoding": "identity"}            # (byte offsets of the file itself, not of a compressed copy)
            if got and not state.get("validator"):          # (nothing to tell the same file by: don't stitch versions together)
                raise _StartOver()
            if got and state.get("ranges"):
                ask["Range"] = f"bytes={got}-"
                ask["If-Range"] = state["validator"]
            try:
                async with _get_public(h, url, ask) as r:
                    if r.status_code >= 500 or r.status_code in (408, 429):
                        raise _Retry(f"the server answered {r.status_code}")
                    if r.status_code >= 400:
                        raise ToolError(f"{urlparse(url).hostname} answered {r.status_code} {str(r.reason_phrase)[:60]} for {_shown_url(url)}")
                    _not_encoded(r)
                    skip = 0
                    if not got:
                        state["validator"] = _validator(r)
                        state["ranges"] = r.headers.get("accept-ranges", "").lower() == "bytes" and not r.headers.get("content-encoding")
                        n = r.headers.get("content-length", "")
                        state["total"] = int(n) if n.isdigit() and not r.headers.get("content-encoding") else None
                        if state["total"] and state["total"] > UPLOAD_MAX:
                            raise ToolError("larger than 300 MB: use a pipeline Copy step into Files/")
                    elif _validator(r) != state["validator"]:  # (resumed or sent again: only the very same version goes on)
                        raise _StartOver()
                    elif r.status_code == 206:
                        m = re.match(r"bytes (\d+)-", r.headers.get("content-range", ""))
                        if not m or int(m[1]) != got:
                            raise ToolError("the server resumed the download at the wrong place: start it again")
                    else:
                        skip = got                                # (the whole file again: what's written already is skipped)
                    async for chunk in r.aiter_bytes():          # (identity only: nothing unpacked; pieces as the network gives them)
                        if time.monotonic() > state["deadline"]:
                            raise ToolError(f"the download took more than {DOWNLOAD_DEADLINE // 3600} hours: use a pipeline Copy step")
                        if skip:
                            if len(chunk) <= skip:
                                skip -= len(chunk)
                                continue
                            chunk, skip = chunk[skip:], 0
                        state["bytes"] += len(chunk)
                        if state["bytes"] > UPLOAD_MAX:
                            raise ToolError("larger than 300 MB: use a pipeline Copy step into Files/")
                        if state.get("job") and time.time() - noted > 2:
                            noted = time.time()
                            jobs.progress(state["job"], _download_progress(state))
                        yield chunk
                    if skip or (state.get("total") and state["bytes"] < state["total"]):
                        raise _Retry("the connection ended before the whole file came")
                    return
            except (_Retry, httpx.TransportError) as e:
                fails = 1 if state["bytes"] > got else fails + 1
                if fails >= DOWNLOAD_TRIES:
                    raise ToolError(f"the download broke off {fails} times in a row ({e or type(e).__name__}) after "
                                    f"{state['bytes']:,} bytes: try again later, or use a pipeline Copy step") from None
                state["retries"] = state.get("retries", 0) + 1
                if state.get("job"):
                    jobs.progress(state["job"], _download_progress(state) + f"; trying again ({e or type(e).__name__})")
                sleep = 2 if state["bytes"] > got else min(sleep * 2, 16)
                await asyncio.sleep(sleep)


def _download_progress(state: dict) -> str:
    mb = state["bytes"] / 1e6
    of = f" of {state['total'] / 1e6:.1f}" if state.get("total") else ""
    return f"{mb:.1f}{of} MB" + (f", {state['retries']} retries" if state.get("retries") else "")


_downloading: dict[str, int] = {}                          # (workspace: downloads under way in this Studio)


async def fetch_to_files(pid: str, lakehouse: str, dest: str, url: str, wait_seconds: int) -> dict:
    """Download a URL into Files/<dest>; what isn't done within wait_seconds goes on as a background job (jobs.py,
    Monitor) and its id comes back instead. Nothing is written until the whole file is there (a failed download
    leaves no partial file). A workspace has at most DOWNLOADS_AT_ONCE at a time, in the foreground or the background:
    the slot is taken before the download starts and given back when it ends, however it ends."""
    state: dict = {"bytes": 0, "total": None, "retries": 0}
    if _downloading.get(pid, 0) >= DOWNLOADS_AT_ONCE:
        raise ToolError(f"this workspace has {DOWNLOADS_AT_ONCE} downloads running already: wait for one (get_job, Monitor), "
                        "then start this one")
    _downloading[pid] = _downloading.get(pid, 0) + 1

    async def work():
        try:
            return await fetch()
        finally:
            _downloading[pid] -= 1
            if _downloading[pid] <= 0:
                _downloading.pop(pid, None)

    async def fetch():
        for start in range(DOWNLOAD_STARTS):
            try:
                await lakefiles.write(pid, lakehouse, dest, _download(url, state))
                break
            except _StartOver:                              # (the upload of the broken try is dropped: from byte 0)
                if start == DOWNLOAD_STARTS - 1:
                    raise ToolError("the download broke off and the server gives no way to tell the file didn't change "
                                    f"meanwhile, {DOWNLOAD_STARTS} times: try again later, or use a pipeline Copy step") from None
                state.update(bytes=0, total=None, validator="", ranges=False, retries=state.get("retries", 0) + 1)
                if state.get("job"):
                    jobs.progress(state["job"], "starting again from the beginning (the file can't be resumed safely)")
        return f"Files/{dest} written: {state['bytes']:,} bytes" + (f" ({state['retries']} retries)" if state["retries"] else "")
    task = asyncio.create_task(work())
    done, _ = await asyncio.wait({task}, timeout=max(0, min(int(wait_seconds), 50)))
    if task in done:
        task.result()                                      # (its error, as it is)
        return {"written": f"Files/{dest}", "size": state["bytes"]}
    name = urlparse(url).netloc
    state["job"] = jobs.follow(pid, "download", f"Download {dest.rsplit('/', 1)[-1]} from {name} → Files/{dest}"[:200],
                                f"/w/{pid}/lh/{lakehouse}?pane=files", me().username, task)
    jobs.progress(state["job"], _download_progress(state))
    return {"job": state["job"], "status": "running", "written_so_far": state["bytes"], "size": state["total"],
            "to": f"Files/{dest}",
            "note": "still downloading in the background (it goes on without you): get_job(job, wait_seconds=50) follows it; "
                    "the file appears in Files/ only when it's complete"}


@tool("destroys", open_world=True)
async def upload_file_from_url(lakehouse: str, url: str, path: str = "", wait_seconds: int = 30) -> dict:
    """Download a public URL into Files/ (Fabric: upload). path: target file path under Files/
    (default: the URL's file name at the root). Up to 300 MB; for whole folders of files or
    scheduled loads use a pipeline Copy step. A download that takes longer than wait_seconds (max 50) goes on in the
    background: the answer then has a job id instead of written/size; follow it with get_job (Monitor shows it too).
    A broken-off download is tried again from where it stopped; the file appears only once it's complete."""
    pid = await _lh(lakehouse, write=True)
    dest = (path.removeprefix("Files/").strip("/") or urlparse(url).path.rsplit("/", 1)[-1] or "download")
    await _files_at(pid, lakehouse, dest, write=True)
    await _resolve_public(url)                             # (a URL that can't be downloaded says so now, not in a job)
    return await fetch_to_files(pid, lakehouse, dest, url, wait_seconds)


@tool("reads")
async def get_job(job: int, wait_seconds: int = 0) -> dict:
    """A Studio background job (a download upload_file_from_url left running, maintain_tables, a Load to table, a lake
    view refresh; monitor_runs lists them as kind "job" with run_id = the job): status running, success, failed or
    interrupted (Studio restarted while it ran: start it again), and its message (how far it got while running; the
    result or the error once ended). wait_seconds (max 50) waits until it ends or the time is up."""
    j = jobs.get(int(job))
    # a live workspace they have a role in, as Monitor: not one a shared table or a shortcut's source puts in Lakekeeper's list
    if not j or not any(w["project-id"] == j["project_id"] for w in await svc.workspaces(me())) or not await svc.in_workspace(me(), j["project_id"]):
        raise ToolError("no such job (monitor_runs lists yours)")
    end = time.time() + max(0, min(int(wait_seconds), 50))
    while j["status"] == "running" and time.time() < end:
        await asyncio.sleep(1)
        j = jobs.get(int(job))
    at = lambda t: datetime.fromtimestamp(t, timezone.utc).isoformat(timespec="seconds") if t else None  # noqa: E731
    return {"job": j["id"], "kind": j["kind"], "title": j["title"], "status": j["status"], "message": j["message"],
            "started": at(j["started"]), "ended": at(j["finished"]),
            "seconds": round((j["finished"] or time.time()) - j["started"]) if j["started"] else None}


@tool("adds")
async def make_folder(lakehouse: str, path: str) -> dict:
    """Create a folder in Files/."""
    pid = await _lh(lakehouse, write=True)
    await _files_at(pid, lakehouse, path.removeprefix("Files/"), write=True)
    await lakefiles.mkdir(pid, lakehouse, path.removeprefix("Files/"))
    return {"created": "Files/" + path.removeprefix("Files/")}


@tool("destroys")
async def delete_file(lakehouse: str, path: str) -> dict:
    """Delete a file or folder (recursively) in Files/."""
    pid = await _lh(lakehouse, write=True)
    p = path.removeprefix("Files/").strip("/")
    if not p:
        raise ToolError("refusing to delete the whole Files/ area")
    if shortcuts.get(lakehouse, "files", p):
        raise ToolError(f"Files/{p} is a shortcut: remove it with remove_shortcut (its source stays)")
    await _files_at(pid, lakehouse, p, write=True)
    await lakefiles.delete(pid, lakehouse, p)
    return {"deleted": "Files/" + p}


@tool("destroys")
async def load_file_to_table(lakehouse: str, path: str, schema: str, table: str, mode: str = "overwrite",
                             leading_zeros: str = "text") -> dict:
    """Fabric "Load to table": a CSV / Parquet / JSON / Excel (.xlsx: its first sheet, first row as names) file (or a folder of
    one type) in Files/ into an Iceberg table (created if needed; mode overwrite or append). CSV columns whose values have
    leading zeros (01234) become text (leading_zeros "text", for codes); "number" reads them as numbers (zero-padded numbers,
    as Fabric does). Excel columns that mix kinds become text. A table that exists keeps its types. For files over ~100 MB use a
    pipeline Copy step."""
    pid = await _lh(lakehouse, write=True)
    src = await _files_at(pid, lakehouse, path.removeprefix("Files/"))
    n = await lakefiles.load_to_table(me(), pid, lakehouse, path.removeprefix("Files/"), schema, table, mode, src=src,
                                      leading_zeros=leading_zeros)
    return {"table": f"{lakehouse}.{schema}.{table}", "rows_loaded": n}


@tool("destroys", open_world=True)
async def ai_transform_files(lakehouse: str, folder: str, table: str, function: str, options: dict | None = None,
                             keep_going: bool = True) -> dict:
    """An AI function on the files of a Files folder (also a shortcut's), into a table (Fabric: AI shortcut transformations).
    function: summarize, classify, sentiment, extract, translate, fix_grammar, generate; options: {"labels": [...]} (classify),
    {"fields": [...]} (extract: a column each), {"to": "Dutch"} (translate), {"prompt": "..."} (generate), {"instructions"}
    (summarize); "column": "body" takes every row of CSV / JSON lines / Parquet / Excel files (that column's text; "keep":
    ["id"] carries columns along as src_<name>), without it each .txt/.md/.eml/.log/.html/.xml/.json file's whole text is one.
    table "<schema>.<table>": file, row, the answer column(s), ai_error, processed_at. keep_going (default): a pipeline as the
    workspace identity, started by new files (another lakehouse's shortcut: every 15 minutes), each file once, at most 1,000
    texts a run; false: about 100 texts now, as you (call again for more). Bounded: 8,000 characters a text, 300 rows a
    file, 5 MB a file, 5,000 texts a day per person. A blocking private data policy replaces e-mail addresses, phone numbers,
    IBANs, cards and IP addresses before a text goes to the model; warn sends and audits them."""
    from . import aiconfig, aitransform
    pid = await _lh(lakehouse, write=True)
    if not aiconfig.allowed(me()):
        raise ToolError("AI isn't available to you (a platform admin sets that up in Configuration › AI)")
    folder = folder.strip().removeprefix("Files/").strip("/")
    try:
        if keep_going:
            pipeline_id = await aitransform.watch(me(), pid, lakehouse, folder, table.strip().lower(), function, options or {})
            return {"pipeline_id": pipeline_id, "url": f"{config.PUBLIC_URL}/w/{pid}/pipelines/{pipeline_id}",
                    "note": "It runs now for what's there, then for new files; get_run / list_pipelines show how it went."}
        src = f"Files/{folder}/" if not folder.lower().endswith(aitransform.TEXT_FILES + aitransform.ROW_FILES) else f"Files/{folder}"
        return await aitransform.run(me(), pid, lakehouse, src, table.strip().lower(), function, options or {})
    except ApiError as e:
        raise ToolError(str(e)) from None


# ── workspace files: notebooks, scripts, environment ────────────────────
@tool("reads")
async def list_workspace_files(workspace: str) -> dict:
    """Notebooks (.ipynb), scripts (.py), requirements.txt and other files stored in the workspace
    (shared by every member; JupyterLab shows them under shared/<workspace>/)."""
    w = await _ws(workspace)
    return {"files": await nbstore.list_files(w["project-id"])}


def _cell(c: dict) -> dict:
    kind = (c.get("type") or c.get("cell_type") or "code").lower()
    src = c.get("source", "")
    if isinstance(src, list):
        src = "".join(src)
    if kind == "sql":
        kind, src = "code", "%%sql\n" + src
    cid = uuid.uuid4().hex[:8]              # nbformat 4.5: every cell has an id
    meta = dict(c.get("metadata") or {})
    tags = list(dict.fromkeys([*(meta.get("tags") or []), *(c.get("tags") or [])]))
    if tags:                                # "parameters": the cell a run's parameters override (Fabric's parameter cell)
        meta["tags"] = tags
    if kind in ("md", "markdown"):
        return {"id": cid, "cell_type": "markdown", "metadata": meta, "source": src}
    return {"id": cid, "cell_type": "code", "metadata": meta, "source": src, "outputs": [], "execution_count": None}


def _nb_name(name: str) -> str:
    name = name.strip()
    return name if name.endswith(".ipynb") else name + ".ipynb"


def _outputs_text(outputs: list, limit=3000) -> tuple[str, str | None]:
    text, error = [], None
    for o in outputs or []:
        t = o.get("output_type")
        if t == "stream":
            text.append("".join(o.get("text", "")))
        elif t in ("execute_result", "display_data"):
            d = o.get("data", {})
            text.append("".join(d.get("text/plain", "")) if "text/plain" in d else f"[{', '.join(d)}]")
        elif t == "error":
            tb = re.sub(r"\x1b\[[0-9;]*m", "", "\n".join(o.get("traceback", [])[-6:]))
            error = f"{o.get('ename')}: {o.get('evalue')}\n{tb}"[-limit:]
    s = "".join(text)
    return (s[:limit] + ("…" if len(s) > limit else "")), error


async def _cells_of(pid: str, name: str) -> list[dict]:
    """[{index, id, excerpt}] of a notebook's cells (ids: nbformat 4.5; an older notebook gets them when saved in JupyterLab)."""
    nb = json.loads(limits.light((await nbstore.read(pid, name))[0]))
    out = []
    for i, c in enumerate(nb.get("cells", [])):
        src = c.get("source", "")
        src = "".join(src) if isinstance(src, list) else src
        out.append({"index": i, "id": c.get("id") or "", "excerpt": next((x.strip() for x in src.split("\n") if x.strip()), "")[:80]})
    return out


@tool("reads")
async def list_notebook_comments(workspace: str, notebook: str, resolved: bool = False) -> dict:
    """Comments on a notebook's cells (Fabric: notebook comments): threads, each on a cell (its index now, or null when the cell
    is gone; and the code it was on), with replies; open ones only unless resolved=true."""
    from . import nbcomments
    w = await _ws(workspace)
    name = _nb_name(notebook)
    where = {c["id"]: c["index"] for c in await _cells_of(w["project-id"], name) if c["id"]}
    pick = lambda c: {k: c[k] for k in ("id", "author", "body", "created", "edited")}   # noqa: E731
    return {"notebook": name, "threads": [{**pick(t), "cell": where.get(t["cell_id"]), "cell_id": t["cell_id"], "code": t["excerpt"],
                                            "resolved_by": t["resolved_by"], "replies": [pick(r) for r in t["replies"]]}
                                           for t in nbcomments.threads(w["project-id"], name, resolved=resolved)]}


@tool("adds")
async def comment_on_notebook(workspace: str, notebook: str, text: str, cell: int = -1, reply_to: int = 0) -> dict:
    """Comment on a cell of a notebook (cell: its index, as read_notebook gives it), or reply to a thread (reply_to: a comment's
    id, from list_notebook_comments). @username in the text mails that member of the workspace. Members comment, viewers too."""
    from . import nbcomments
    w = await _ws(workspace)
    pid, name = w["project-id"], _nb_name(notebook)
    cell_id, excerpt = "", ""
    if not reply_to:
        cells = await _cells_of(pid, name)
        if not 0 <= cell < len(cells):
            raise ToolError(f"cell: 0 to {len(cells) - 1} (the cell's index, as read_notebook gives it)")
        cell_id, excerpt = cells[cell]["id"], cells[cell]["excerpt"]
        if not cell_id:
            raise ToolError("This notebook's cells have no ids yet (an older format): open and save it in Studio once, then comment.")
    try:
        c = nbcomments.add(pid, name, me(), text, cell_id, excerpt, reply_to or None)
    except ApiError as e:
        raise ToolError(str(e)) from None
    return {"id": c["id"], "thread": c["parent_id"] or c["id"], "mailed": await nbcomments.notify(pid, name, c, me())}


@tool("adds")
async def resolve_notebook_comment(workspace: str, notebook: str, comment: int, reopen: bool = False) -> dict:
    """Resolve a comment thread (its author, or a contributor or admin), or open it again (reopen=true)."""
    from . import nbcomments
    w = await _ws(workspace)
    pid = w["project-id"]
    try:
        if nbcomments._get(pid, int(comment))["notebook"] != _nb_name(notebook):
            raise ApiError("That comment is on another notebook.")
        t = nbcomments.resolve(pid, int(comment), me(), (await nbstore.access(me(), pid))[1], not reopen)
    except ApiError as e:
        raise ToolError(str(e)) from None
    return {"thread": t["id"], "resolved": bool(t["resolved_at"])}


@tool("reads")
async def read_notebook(workspace: str, notebook: str) -> dict:
    """A notebook's cells (index, type, source, and saved outputs/errors if any: for contributors, members and admins)."""
    w = await _ws(workspace)
    data, modified = await nbstore.read(w["project-id"], _nb_name(notebook))
    etag = nbstore.etag(data)
    nb = json.loads(limits.light(await nbstore.for_reader(me(), w["project-id"], _nb_name(notebook), data)))
    cells = []
    for i, c in enumerate(nb.get("cells", [])):
        src = c.get("source", "")
        cell = {"index": i, "type": c["cell_type"], "source": "".join(src) if isinstance(src, list) else src}
        if c["cell_type"] == "code" and c.get("outputs"):
            cell["output"], err = _outputs_text(c["outputs"])
            if err:
                cell["error"] = err
        cells.append(cell)
    return {"notebook": _nb_name(notebook), "modified": modified, "etag": etag,
            "default_lakehouse": (nb.get("metadata", {}).get("poldrix") or {}).get("lakehouse"), "cells": cells}


@tool("destroys")
async def write_notebook(workspace: str, notebook: str, cells: list[dict], lakehouse: str = "",
                         attach_lakehouse: bool = True, other_lakehouses: list[str] | None = None,
                         kernel: str = "pyspark", if_match: str = "") -> dict:
    """Create or replace a workspace notebook. cells: [{"type": "code"|"markdown"|"sql", "source": "..."}]
    ("sql" = a %%sql Spark SQL cell; "tags": ["parameters"] marks the parameter cell, whose values a run's parameters override). With `lakehouse` set and attach_lakehouse, a first cell
    `import poldrix; spark = poldrix.lakehouse("<lakehouse>").spark()` is added (Fabric's default
    lakehouse): then spark.read.parquet("Files/..."), df.write.format("delta").save("Tables/x")
    (-> <lakehouse>.dbo.x), spark.read.table("<lakehouse>.x") and %%sql work as in Fabric.
    Other helpers: poldrix.lakehouse(lh).sql("...") (Trino), .files("Files/x") (path), .fs (s3fs),
    poldrix.mlflow("<experiment>", workspace="<ws>") (MLflow tracking), poldrix.environment().
    AI functions (the platform's model): pdf["text"].ai.summarize() / classify("a", "b") / analyze_sentiment() / extract("city") /
    translate("Dutch") / fix_grammar() / generate_response("instruction"); Spark: df.ai.classify(labels=[…], input_col=…, output_col=…).
    other_lakehouses: more lakehouses attached to the notebook (Fabric's lakehouse list): Spark reads
    their Files as "<lakehouse>/Files/...". kernel: "pyspark" (default), "python" (no Spark: pandas,
    polars, duckdb; %%sql runs on the SQL endpoint) or "sql" (Spark SQL: every cell is SQL).
    if_match: the `etag` read_notebook returned: the write fails if someone saved the notebook since
    (re-read it and merge) instead of overwriting their changes."""
    w = await _writer(workspace)
    kernels = {"pyspark": ("python3", "PySpark (Python)"), "python": ("poldrix-python", "Python (no Spark)"),
               "sql": ("poldrix-sql", "Spark SQL")}
    if kernel not in kernels:
        raise ToolError("kernel: pyspark, python or sql")
    body = [_cell(c) for c in cells]
    if lakehouse and attach_lakehouse and not any("poldrix.lakehouse(" in "".join(c["source"]) for c in body
                                                  if c["cell_type"] == "code"):
        body.insert(0, _cell({"type": "code", "source": f'import poldrix\nspark = poldrix.lakehouse("{lakehouse}").spark()'}))
    nb = {"nbformat": 4, "nbformat_minor": 5,
          "metadata": {"kernelspec": {"name": kernels[kernel][0], "display_name": kernels[kernel][1], "language": "python"},
                       "poldrix": {"workspace": w["project-name"], "lakehouse": lakehouse,
                                 "lakehouses": [{"name": str(x)} for x in (other_lakehouses or []) if x and x != lakehouse]}},
          "cells": body}
    name = _nb_name(notebook)
    try:
        await nbstore.write(w["project-id"], name, json.dumps(nb, indent=1).encode(), by=me().username + " (MCP)",
                            if_match=if_match or None)
    except nbstore.Conflict:
        raise ToolError(f"{name} was saved by someone else since you read it: read_notebook again and redo your change")
    return {"notebook": name, "cells": len(body),
            "url": f"{config.PUBLIC_URL}/w/{w['project-id']}/nb/{name}"}


@tool("destroys")
async def edit_notebook_cell(workspace: str, notebook: str, index: int, source: str, type: str = "",
                             insert: bool = False, delete: bool = False) -> dict:
    """Change one cell: replace cell `index`'s source (and optionally type), insert a new cell at
    `index` (insert=true), or delete it (delete=true)."""
    w = await _writer(workspace)
    name = _nb_name(notebook)
    raw = (await nbstore.read(w["project-id"], name))[0]
    nb = json.loads(limits.light(raw))
    cells = nb["cells"]
    if delete:
        cells.pop(index)
    elif insert:
        cells.insert(index, _cell({"type": type or "code", "source": source}))
    else:
        old = cells[index]
        cells[index] = _cell({"type": type or old["cell_type"], "source": source, "metadata": old.get("metadata") or {}})
    try:                    # only onto the copy just read: a save in between isn't overwritten
        await nbstore.write(w["project-id"], name, json.dumps(nb, indent=1).encode(), by=me().username + " (MCP)",
                            if_match=nbstore.etag(raw))
    except nbstore.Conflict:
        raise ToolError(f"{name} was saved by someone else just now: try the edit again")
    return {"notebook": name, "cells": len(cells)}


@tool("reads")
async def read_workspace_file(workspace: str, name: str) -> dict:
    """A text file stored in the workspace (scripts, requirements.txt, SQL)."""
    w = await _ws(workspace)
    data, modified = await nbstore.read(w["project-id"], name)
    data = await nbstore.for_reader(me(), w["project-id"], name, data)
    audit.record(me().username, me().sub, audit.VIA.get(), "Downloaded a workspace file", w["project-id"], name)
    return {"name": name, "modified": modified, "text": data.decode(errors="replace")[:500_000]}


@tool("destroys")
async def write_workspace_file(workspace: str, name: str, text: str) -> dict:
    """Create or replace a workspace file, e.g. a Python script for a pipeline script step
    (runs as the workspace identity with POLDRIX_* env and the poldrix helper importable)."""
    w = await _writer(workspace)
    await nbstore.write(w["project-id"], name, text.encode(), by=me().username + " (MCP)")
    return {"written": name, "size": len(text.encode())}


@tool("destroys")
async def delete_workspace_file(workspace: str, name: str) -> dict:
    """Delete a notebook or other workspace file (recycle bin: 7 days)."""
    w = await _writer(workspace)
    await recycle.file(w["project-id"], name, me())
    return {"deleted": name}


@tool("reads")
async def list_notebook_versions(workspace: str, notebook: str) -> dict:
    """A notebook's earlier saves (the newest 50, and named ones), newest first."""
    from . import nbversions
    w = await _ws(workspace)
    return {"versions": [{"id": v["id"], "at": _when(v["at"]), "by": v["by"], "size": v["size"], "name": v["label"]}
                         for v in nbversions.list_for(w["project-id"], _nb_name(notebook))]}


@tool("adds")
async def restore_notebook_version(workspace: str, notebook: str, version_id: int) -> dict:
    """Make an earlier version the saved notebook (a new save: the current one stays in the versions)."""
    from . import nbversions
    w = await _writer(workspace)
    name = _nb_name(notebook)
    await nbstore.write(w["project-id"], name, await nbversions.read(w["project-id"], name, version_id), by=f"{me().username} (restored, MCP)")
    return {"restored": name, "version": version_id}


@tool("reads")
async def get_environment(workspace: str) -> dict:
    """A workspace's Python environments: "requirements", its own (requirements.txt, installed for pipeline runs and by
    poldrix.environment() in notebooks), and "named": the ones a notebook or step can pick instead, each with its requirements
    and, once used, the exact versions it's locked to."""
    from . import environments
    w = await _ws(workspace)
    try:
        text = (await nbstore.read(w["project-id"], "requirements.txt"))[0].decode()
    except FileNotFoundError:
        text = ""
    return {"requirements": text, "named": await environments.listing(w["project-id"])}


@tool("destroys")
async def set_environment(workspace: str, requirements: str = "", name: str = "", newer_versions: bool = False) -> dict:
    """Replace the workspace's requirements.txt (package requirements, one per line; index URLs allowed), or, with `name`, make or
    change a named environment ("churn-lgbm"): for work whose versions mustn't move with the others'. List everything it
    needs: the workspace's own packages aren't added. A notebook picks it with poldrix.environment(name="churn-lgbm") in its
    first cell, a pipeline's notebook or script step with "environment". Its first use locks the exact versions and they stay
    until the requirements change; newer_versions=true (requirements left out) has the next use resolve them again."""
    from . import environments
    w = await _writer(workspace)
    pid = w["project-id"]
    try:
        if not name:
            if newer_versions:
                raise ApiError("newer_versions is for a named environment: give its name.")
            text = environments.clean(requirements)
            await nbstore.write(pid, "requirements.txt", text.encode())
            return {"requirements": text.strip()}
        if newer_versions and not requirements.strip():
            requirements = next((e["requirements"] for e in await environments.listing(pid) if e["name"] == name.strip()), "")
        return await environments.save(pid, name, requirements, by=me().username, relock=newer_versions)
    except ApiError as e:
        raise ToolError(str(e)) from None


@tool("destroys")
async def delete_environment(workspace: str, name: str) -> dict:
    """Delete a named environment (to the recycle bin). Refused while a pipeline step uses it."""
    from . import environments
    w = await _writer(workspace)
    try:
        await environments.remove(me(), w["project-id"], name)
    except ApiError as e:
        raise ToolError(str(e)) from None
    return {"deleted": name}


# ── pipelines and runs ──────────────────────────────────────────────────
STEP_HELP = """Steps (run in order, as the workspace identity):
- {"kind": "notebook", "notebook": "<name>.ipynb", "parameters": {"run_date": "2026-11-23"}}  (parameters optional:
  they replace the values in the notebook's cell tagged "parameters", papermill; "environment": "<name>" on a notebook or
  script step: a named Python environment, set_environment; default: the one the notebook names, else requirements.txt)
- {"kind": "sql", "lakehouse": "<lh>", "sql": "<a Trino statement, or several separated by ;>"}  (EXEC <saved query>(value, …) runs a stored procedure: see save_query)
- {"kind": "sql", "connection": "<a postgres, mysql or mssql connection>", "sql": "<statement(s) in its own SQL>", "mode": "" | "batch",
   "target": "<schema.procedure>", "parameters": {"name": "value"}}  (Fabric's Script / Stored procedure activity on an outside database: it WRITES
   there, with the connection's login. The statements (split at ;, or mode batch: sent as one batch, e.g. T-SQL or a DO block), then the
   procedure if target is given (parameters bound by name; MySQL: in their order), run in one transaction: committed when all succeed, rolled
   back when one fails. Put values into statements with {{ x | sql }}. Outputs rows (of the last query, up to 1,000), row, value, count, changed)
- {"kind": "script", "script": "<name>.py"}  (a workspace file)
- {"kind": "copy", "lakehouse": "<lh>", "source_url": "https://.../file.parquet|.csv|.json|.xlsx or a folder URL ending in /",
   "target": "<schema>.<table>" or "Files/<folder>", "mode": "overwrite"|"append"|"upsert",
   "keys": "order_id" (upsert: the columns that identify a row, comma-separated; matching rows are updated, others inserted)}
  source_url may also be "Files/<path>" (one file of the lakehouse, into a table); outputs rows, and for upsert changed
  "watermark": "new": skip files copied before and unchanged since; source_url may then be a folder, "Files/<folder>/" (its data
  files, into a table, append or upsert); outputs files
  "leading_zeros": "number": CSV values written with leading zeros (01, 0042) are read as numbers; default: those columns stay
  text (codes such as postcodes). A table that exists keeps its column types. Also on an SFTP copy into a table.
  "file_options": {"delimiter": "|" or "tab", "quote": "'", "comment": "#", "skip_rows": 2, "null": "-" or ["-", "NA"], "all_text": true,
  "header": false, "encoding": "latin-1", "file": "*.csv"}: how CSV files are written, each only when it differs (URL, Files or SFTP, into a
  table). A .gz or .zip is unpacked by itself; "file" picks from a .zip with several (a wildcard: all that match, same columns)
  "headers": {"User-Agent": "our-team"}: request headers of a copy from a URL (no credentials: those go in a REST connection)
- {"kind": "refresh", "lakehouse": "<lh>", "target": "<schema>.<lake view>"}  (target empty: every materialized lake view)
- {"kind": "dataflow", "target": "<dataflow name or id>"}  (Fabric's Dataflow activity: runs the dataflow's steps inside this run and waits; outputs ran)
- {"kind": "semantic", "target": "<semantic model name or id>"}  (Fabric's Semantic model refresh: publishes the model again where it was last
  published (publish_semantic_model once first), so its views follow its definition and the tables' columns and reports get its measures; the
  views read the tables live, there is no data cache; outputs views, dropped)
- {"kind": "pipeline", "target": "<pipeline id>", "parameters": {...}}  (runs another pipeline's steps inside this run and waits; outputs vars)
  target "<workspace>/<pipeline>" (names or ids): a pipeline of another workspace that lets this one start it (list_pipeline_triggers); a run of
  its own there, as that workspace's identity; "mode": "" (start it and go on) | "wait" (until it ends; fails when it fails); outputs run_id, status
- {"kind": "until", "inner": [<steps, as in foreach>], "condition": "steps.check.json.status == 'done'", "tries": 10, "value": "30"}  (repeats the inner
  steps, value seconds apart, until the condition holds; fails after that many tries; outputs tries)
- {"kind": "switch", "condition": "<a value: steps.x.value, region, …>", "cases": ["EU", "US"]}  (later steps run after it on
  "case:EU" or "default"; outputs result, value)
- {"kind": "function", "target": "<item>.<function>", "parameters": {...}}  (a user data function; outputs result)
- {"kind": "quality", "lakehouse": "<lh>", "target": "<schema>.<table>" (empty: every table with checks), "mode": "" | "warn"}  (data quality checks, see
  save_quality_checks; a failing one fails the step unless mode is warn; outputs failing, warnings, tables)
- {"kind": "delete", "lakehouse": "<lh>", "source_url": "Files/<file>" | "Files/<folder>/" | "Files/<folder>/*.csv" | "<schema>.<table>" (emptied), "value": "30"}
  (value: only files older than this many days; files are gone for good, at most 10,000 a step; outputs deleted)
- {"kind": "eventhouse", "sql": "<RisingWave statement(s)>", "idempotent": true}  (on the workspace's eventhouse; outputs value, row, rows, count)
  Transient engine errors (RisingWave "table reader closed", "(temporary)", connection reset/closed, under recovery, 502/503; Trino
  "Communications link", QUERY_QUEUE_FULL, worker unreachable, INTERNAL_ERROR … retry, 502/503) are retried automatically, twice
  (3 s, then 10 s), in eventhouse, sql, lookup and refresh steps — for statements safe to run again: SELECT/WITH…SELECT/SHOW/
  EXPLAIN/FLUSH/REFRESH/DELETE; an INSERT, UPDATE, MERGE or other only with "idempotent": true ("Safe to run again": the
  statement gives the same end state when it runs twice, e.g. INSERT … WHERE NOT EXISTS). "retries" still applies on top.
- {"kind": "ai", "lakehouse": "<lh>", "source_url": "Files/<folder>/" | "Files/<file>", "target": "<schema>.<table>", "mode": "summarize"|"classify"|
   "sentiment"|"extract"|"translate"|"fix_grammar"|"generate", "parameters": {"labels"|"fields"|"to"|"prompt"|"instructions", "column", "keep"}}
  (an AI transform, see ai_transform_files: each new or changed file once, at most 1,000 texts a run; outputs files, rows, errors, left)
- {"kind": "email", "to": "a@b.c, …", "subject": "…", "body": "…"}  (members of the workspace only)
- {"kind": "approval", "to": "a@b.c, …" (empty: admins and members), "subject": "the question", "body": "details", "value": "<hours to wait, ≤168>"}  (the run waits for Approve/Reject on its page; rejected or no answer: the step fails; outputs approved, by, comment)
- {"kind": "copy", "connection": "<name>", "lakehouse": "<lh>", "sql": "<source query>", "target": "<schema>.<table>", "mode": ...,
   "watermark": "<column>"}  (watermark: incremental, mode append or upsert: only rows whose value in this number/date/timestamp column is above
   the highest in the target table; the first run copies everything; output since)
   "deleted": "delete"|"mark" (upsert only: rows of the table that the source query doesn't return any more are deleted, or get a time in
   deleted_at; so the query must return all current rows, not a selection; a source without any rows fails the step; output deleted)
- {"kind": "copy", "connection": "<a rest connection>", "lakehouse": "<lh>", "source_url": "/orders?status=open", "method": "GET"|"POST",
   "target": "<schema>.<table>", "mode": "overwrite"|"append"|"upsert" (+ "keys"), "parameters": {"records": "data.items", "paging":
   "none"|"page"|"offset"|"cursor"|"link", "page_param", "size_param", "offset_param", "cursor_param", "cursor_from": "meta.next",
   "size": 100, "max_pages": 1000, "start", "body": {...}}}  An API's records into a table (flattened: a.b -> a_b, lists as JSON text;
   at most 500,000 a run); the next page only ever on the connection's own host; 429/5xx tried again; output rows, pages
- {"kind": "copy", "connection": "<an sftp connection>", "lakehouse": "<lh>", "source_url": "/outgoing/*.csv", "target": "Files/<folder>"
   or "<schema>.<table>", "mode": ...}  New or changed files only each run (size and time); into a table through the file loader
   (CSV, Parquet, JSON); output files, rows
- {"kind": "mirror", "connection": "<name>", "source_url": "<source schema>", "lakehouse": "<lh>", "target": "<schema>",
   "tables": "a,b" (optional: only these tables of the source schema; empty: every table), "mode": "overwrite"|"cdc"}
   connection: the workspace's own, or one another workspace shares with it (Copy steps and copy jobs too; list_connections)
- {"kind": "alert", "lakehouse": "<lh>", "sql": "<condition: fires when it returns rows>", "source_url": "<webhook URL>",
   "mode": ""|"change", "actions": [...]}  (see create_alert)
- {"kind": "web", "method": "GET|POST|PUT|PATCH|DELETE", "source_url": "https://...", "headers": {"Authorization": "Bearer {{ secret('<connection>') }}"},
   "body": "<text or JSON>"}  (Fabric's Web activity: fails on an HTTP error status; the response's start is logged)
- {"kind": "lookup", "lakehouse": "<lh>", "sql": "<query>", "mode": "first"|"all"}  (outputs value, row, rows, count)
- {"kind": "set", "variable": "<name>", "value": "<template>"}  (later steps: {{ vars.<name> }})
- {"kind": "if", "condition": "<expression, e.g. steps.check.value > 0>"}  (later steps run after it "on": "true" or "false")
- {"kind": "foreach", "items": "<a list: steps.<lookup with mode all>.rows, or ['EU', 'US']>", "inner": [<steps, run in order
   for every item; {{ item }}, {{ item.<column> }}, {{ index }} (from 1); notebook, sql, script, copy, web, lookup, set, wait, fail, refresh, email, pipeline, function, quality, delete, eventhouse,
   dataflow, semantic>],
   "on_error": "stop"|"continue", "at_once": "1"}  (up to 1,000 items; at_once 2-4: items side by side, not with notebook,
   script, pipeline or set steps inside; outputs count, results; continue = do the rest, then fail; the error names the failed
   items, and rerun_failed_run then runs only those, with their values)
- {"kind": "fail", "value": "<message>"}  ·  {"kind": "wait", "value": "<seconds>"}
Order and branches: "after": [{"step": "<name of an earlier step>", "on": "success"|"failure"|"completion"|"true"|"false"}]
(default: after the previous step on success; [] = at the start). A step runs when all its conditions hold, else it's
skipped. A failure fails the run unless a later step runs after it on failure or completion (try / catch).
Any step: "name" (later steps read its outputs as {{ steps.<name>.<output> }}; default step<N>), "retries" (0-5),
"retry_wait" (seconds, default 30), "timeout" (minutes, 0 = none).
Templates (filled in by the run just before each step): {{ … }} in sql, source_url, body, headers, value and
notebook parameter values: the pipeline's parameters (settings.parameters), built-ins run_date (YYYY-MM-DD),
run_time, run_datetime, pipeline, trigger, workspace, run_id; outputs of earlier steps: Lookup value/row/rows/count,
Web status/json/body, SQL rows (on a connection: as a Lookup's, plus changed), Notebook exit_value; {{ vars.<name> }}; {{ library.<library>.<name> }} (save_variable_library); in Web steps {{ secret('<connection>') }}
(a secret connection, sent only to its API host). Filters: {{ x | sql }} (a quoted SQL string literal), {{ x | json }}."""

SETTINGS_HELP = """settings (optional): {"parameters": [{"name": "region", "default": "EU"}], "notify": {"url": "https://ntfy.sh/topic",
"on": "failure"|"always", "emails": ["member@…"]}, "schedules": [{"cron": "0 6 * * 1-5", "tz": "America/New_York",
"start": "2026-12-01", "end": "2026-12-31", "on": true}], "triggers": [{"kind": "pipeline", "pipeline": <id>, "on": "success"|"failure"|"completion"},
{"kind": "file", "lakehouse": "<lh>", "folder": "landing", "pattern": "*.csv", "subfolders": false, "runs": "batch"|"each", "quiet": 60},
{"kind": "stream", "stream": "<eventstream>", "quiet": 30, "wait": 300}]}.
"parallel": 1-4 (default 2) is how many steps that don't depend on one another may run at the same time
(give a step "after": [] to start with the run); notebooks and scripts run one at a time. Schedules (several; tz, start and end optional) replace the single `schedule`;
"on": false switches one off (it keeps its settings and runs nothing; "on": true or left out = on, and from then on: no catching up). A file trigger starts a run when new files
arrive (batch: once none came for `quiet` seconds); steps get them as trigger_files / trigger_file ("Files/<path>", e.g.
For each over trigger_files with a Copy from {{ item }}). A stream trigger starts one when events came (none for `quiet` seconds, or the first waited `wait`):
trigger_events (up to 1,000), trigger_event. parameters can be set per run (run_pipeline(parameters=...)); a notebook gets each
value in the type of its parameters cell's default (max_minutes = 45: "45" arrives as 45). notify posts to a
webhook (ntfy, Slack, Discord, Teams or any JSON endpoint; public addresses) and/or emails when a run fails (or ends); left out, a
new pipeline emails its creator when a run fails (a pipeline failing run after run: once a day); "notify": {} for none.
"overlap": what happens when a run is due while one is still going: "skip" (default: schedules, other pipelines, alerts and
other workspaces don't start one, it's noted; runs by hand, files and events wait their turn), "queue" (every one waits) or
"allow" (side by side). "memory_gb": a run's memory, the Spark driver's included (default 3.5; at most what the platform allows,
7 by default), e.g. for a heavy daily job; the runs going at once share the platform's budget, so a big one may wait."""

_STEP_KEYS = pl.STEP_KEYS


def _steps(steps: list[dict]) -> list[dict]:
    out = []
    for s in steps:
        s = dict(s)
        if isinstance(s.get("inner"), str) and s["inner"].strip():
            try:
                s["inner"] = json.loads(s["inner"])
            except ValueError:
                raise ApiError("inner: a list of steps")
        if isinstance(s.get("inner"), list):
            s["inner"] = json.dumps(_steps([x for x in s["inner"] if isinstance(x, dict)]))
        if isinstance(s.get("cases"), list):
            s["cases"] = json.dumps(s["cases"])
        if isinstance(s.get("actions"), list):
            s["actions"] = json.dumps(s["actions"])
        if isinstance(s.get("to"), list):
            s["to"] = ", ".join(map(str, s["to"]))
        if isinstance(s.get("keys"), list):
            s["keys"] = ", ".join(map(str, s["keys"]))
        if isinstance(s.get("tables"), list):
            s["tables"] = ",".join(map(str, s["tables"]))
        if isinstance(s.get("items"), (list, dict)):
            s["items"] = json.dumps(s["items"])
        s = {k: (pl.parameters_json(v) if k == "parameters" else json.dumps(v) if k in ("headers", "file_options", "after") and isinstance(v, (dict, list))
                 else str(v).strip() if v is not None else "")
             for k, v in s.items() if k in _STEP_KEYS}
        if s.get("kind") == "copy":
            s.setdefault("mode", "overwrite")
        if s.get("sql"):
            s["sql"] = s["sql"].rstrip(";")
        if s.get("kind") == "report":
            raise ApiError("Report subscriptions are made on the report's page in Studio.")
        out.append({k: v for k, v in s.items() if v != ""})
    return out


async def _other_refs(pid: str, steps: list[dict]) -> list[dict]:
    """Run pipeline steps and alerts' pipeline actions naming another workspace's pipeline by names: as "<workspace id>/<pipeline id>"."""
    from . import pipelinegrants as pg
    if not any(s.get("kind") in ("pipeline", "alert") for s in pl.all_steps(steps)):
        return steps
    names = {w["project-id"]: w["project-name"] for w in await svc.workspaces(me())}

    def one(s):
        if s.get("kind") == "pipeline" and "/" in str(s.get("target", "")):
            s["target"] = pg.resolve(pid, s["target"], names)
        if s.get("kind") == "alert" and s.get("actions"):
            s["actions"] = json.dumps(_other_actions(pid, alerts.actions_of(s), names))
        return s
    return pl.map_steps(steps, one)


def _other_actions(pid: str, actions: list[dict], names: dict) -> list[dict]:
    from . import pipelinegrants as pg
    out = []
    for a in actions:
        if isinstance(a, dict) and a.get("kind") == "pipeline" and (a.get("workspace") or "/" in str(a.get("pipeline", ""))):
            ref = f"{a['workspace']}/{a.get('pipeline')}" if a.get("workspace") else str(a["pipeline"])
            a = {**{k: v for k, v in a.items() if k != "workspace"}, "pipeline": pg.resolve(pid, ref, names)}
        out.append(a)
    return out


def _step_ops(steps: list[dict], ops: list[dict]) -> list[dict]:
    """Apply step operations by step name to a pipeline's steps (as stored). Unnamed steps keep
    the name they had (step1, step2, …) so "after" references to them still hold."""
    steps = [{**s, "name": s.get("name") or pl.step_name(s, i)} for i, s in enumerate(steps, start=1)]

    def at(name, what="step") -> int:
        hits = [i for i, s in enumerate(steps) if s["name"].lower() == str(name or "").strip().lower()]
        if len(hits) != 1:
            raise ToolError(f"{what}: no step called {name!r} (steps: {', '.join(s['name'] for s in steps)})")
        return hits[0]

    def place(op) -> int:
        if op.get("before") and op.get("after"):
            raise ToolError("Name either before or after, not both.")
        if op.get("before"):
            return at(op["before"], "before")
        if op.get("after"):
            return at(op["after"], "after") + 1
        return len(steps)

    def new_step(op) -> dict:
        if not isinstance(op.get("with"), dict):
            raise ToolError(f"{op.get('op')}: give the step as \"with\": {{...}}")
        return _steps([op["with"]])[0]
    for op in ops:
        kind = str(op.get("op") or "").lower()
        if kind == "replace":
            steps[at(op.get("step"))] = new_step(op)
        elif kind == "update":                    # merge fields; null or "" removes one
            i = at(op.get("step"))
            fields = op.get("fields") if isinstance(op.get("fields"), dict) else op.get("with")
            if not isinstance(fields, dict):
                raise ToolError('update: give the fields to change as "fields": {...}')
            merged = {**steps[i], **fields}
            steps[i] = _steps([{k: v for k, v in merged.items() if v is not None and v != ""}])[0]
        elif kind == "insert":
            s = new_step(op)
            steps.insert(place(op), s)
        elif kind == "move":
            s = steps.pop(at(op.get("step")))
            if s["name"].lower() in (str(op.get("before") or "").lower(), str(op.get("after") or "").lower()):
                raise ToolError("A step can't move next to itself.")
            steps.insert(place(op), s)
        elif kind == "delete":
            steps.pop(at(op.get("step")))
        else:
            raise ToolError(f"op {op.get('op')!r}: replace, update, insert, move or delete")
    names = [s.get("name", "").lower() for s in steps if s.get("name")]
    if len(names) != len(set(names)):
        raise ToolError("Two steps would have the same name.")
    return steps


STEP_OPS_HELP = """step_ops (instead of steps: change some steps by name, the others stay as they are):
- {"op": "replace", "step": "<name>", "with": {<a whole step>}}
- {"op": "update", "step": "<name>", "fields": {"sql": "...", "timeout": null}}  (null removes a field)
- {"op": "insert", "with": {<step>}, "before": "<name>"}  (or "after": "<name>"; neither = at the end)
- {"op": "move", "step": "<name>", "before": "<name>"}  (or "after")
- {"op": "delete", "step": "<name>"}
They apply in order; the result is checked like a full save. Unnamed steps are named step1, step2, … (their
place before the ops) and keep that name."""


def _steps_out(steps):
    """Steps as they were given: after, cases, parameters and inner (a For each's or Until's steps) are kept as JSON text inside
    (pipelines.py) and shown as the lists and objects they are, inner steps too (a client that sent a list and got text back
    took its dependencies for broken). Each is taken back as given, too."""
    out = []
    for st in steps if isinstance(steps, list) else []:
        if not isinstance(st, dict):
            out.append(st)
            continue
        st = dict(st)
        for k in ("after", "cases", "parameters", "inner"):
            v = st.get(k)
            if isinstance(v, str) and v.strip()[:1] in ("[", "{"):
                try:
                    st[k] = json.loads(v)
                except ValueError:
                    pass
        if isinstance(st.get("inner"), list):
            st["inner"] = _steps_out(st["inner"])
        if isinstance(st.get("cases"), dict):
            st["cases"] = {c: _steps_out(v) if isinstance(v, list) else v for c, v in st["cases"].items()}
        out.append(st)
    return out


HIDDEN = pl.HIDDEN
_hide_secrets = pl.hide_secrets


def _pipeline_out(p: dict, writer: bool = True) -> dict:
    """writer False (readers and viewers): no notify URL or emails, no Web step header values, no alert webhooks."""
    from . import schedules
    settings = p.get("settings")
    if not writer and isinstance(settings, dict) and settings.get("notify"):
        settings = {**settings, "notify": {k: (HIDDEN if k in ("url", "emails") else v) for k, v in (settings["notify"] or {}).items()}}
    steps = _steps_out(p["steps"])
    out = {"id": p["id"], "name": p["name"], "schedule": p["schedule"], "steps": steps if writer else _hide_secrets(steps), "settings": settings,
           "created_by": p["created_by"], "url": f"{config.PUBLIC_URL}/w/{p['project_id']}/pipelines/{p['id']}"}
    if es := pl.schedules_of(p):                     # (each schedule as people read it, in its time zone: the platform's when it has none)
        out["schedules"] = [{"cron": e.get("cron"), "time_zone": e.get("tz") or schedules.TZ, "reads": schedules.describe_entry(e)} for e in es]
    if note := pl.mail_note(p.get("settings") or {}):
        out["note"] = note
    return out


@tool("reads")
async def list_pipelines(workspace: str, include_notebook_runs: bool = False) -> dict:
    """Pipelines of a workspace (including alerts and mirrors, which are one-step pipelines). The "Run: <notebook>" pipelines
    run_notebook makes aren't listed (include_notebook_runs: they are): their runs show with the notebook and in monitor_runs;
    deleting the notebook removes them, so there's no need to delete them by hand."""
    w = await _ws(workspace)
    writer = (await nbstore.access(me(), w["project-id"]))[1]
    every = pl.list_for(w["project-id"])
    shown = every if include_notebook_runs else [p for p in every if not pl.is_notebook_run(p)]
    out = {"pipelines": [_pipeline_out(p, writer) for p in shown], "step_types": STEP_HELP}
    if hidden := len(every) - len(shown):
        out["notebook_runs_not_listed"] = hidden
    return out


def _pipeline_by(pid: str, pipeline: str | int) -> dict:
    if isinstance(pipeline, int) or str(pipeline).isdigit():
        return pl.get(pid, int(pipeline))
    hits = [p for p in pl.list_for(pid) if p["name"].lower() == str(pipeline).strip().lower()]
    if len(hits) != 1:
        raise ToolError(f"no single pipeline called {pipeline!r} (list_pipelines)")
    return hits[0]


@tool("reads")
async def get_pipeline(workspace: str, pipeline: str | int) -> dict:
    """A pipeline (by id or name) with its steps and recent runs."""
    w = await _ws(workspace)
    p = _pipeline_by(w["project-id"], pipeline)
    return {**_pipeline_out(p, (await nbstore.access(me(), w["project-id"]))[1]), "runs": await pl.runs(p["id"], limit=10)}


def _first_cron(settings: dict | None) -> str:
    lst = (settings or {}).get("schedules") or []
    return str((lst[0] or {}).get("cron") or "") if lst else ""


@tool("adds", doc_extra=STEP_HELP + "\n" + SETTINGS_HELP)
async def create_pipeline(workspace: str, name: str, steps: list[dict], schedule: str = "",
                          settings: dict | None = None) -> dict:
    """Create a pipeline. schedule: optional 5-field cron in the platform's time zone (PIPELINES_TIMEZONE; UTC unless the installation sets another), e.g. "0 6 * * *"."""
    w = await _writer(workspace)
    if pl.identity(w["project-id"]) is None:
        await pl.enable(me(), w["project-id"], w["project-name"])
    steps = await _other_refs(w["project-id"], _steps(steps))
    await mailer.check_pipeline(w["project-id"], steps, settings)
    await alerts.check(w["project-id"], steps)
    await pl.check_files(w["project-id"], steps)
    pid = pl.create(w["project-id"], name.strip(), steps, schedule.strip() or _first_cron(settings), me(), settings)
    await triggers.baseline(w["project-id"], pid)
    return _pipeline_out(pl.get(w["project-id"], pid))


@tool("destroys", doc_extra=STEP_OPS_HELP + "\n" + SETTINGS_HELP)
async def update_pipeline(workspace: str, pipeline: str | int, steps: list[dict] | None = None, name: str = "",
                          schedule: str | None = None, settings: dict | None = None,
                          step_ops: list[dict] | None = None) -> dict:
    """Change a pipeline's steps (all of them, or some by name with step_ops), name, schedule
    ("" = on demand only) and/or settings. Run history is kept."""
    w = await _writer(workspace)
    p = _pipeline_by(w["project-id"], pipeline)
    if any(s.get("kind") == "report" for s in p["steps"]):
        raise ApiError("Report subscriptions are changed on the report's page in Studio.")
    if steps is not None and step_ops:
        raise ToolError("Give steps (all of them) or step_ops, not both.")
    new = (await _other_refs(w["project-id"], _steps(steps)) if steps is not None
           else await _other_refs(w["project-id"], _step_ops(p["steps"], step_ops)) if step_ops else p["steps"])
    if settings is not None:                  # what isn't named stays as it is
        settings = {**p["settings"], **settings}
    await mailer.check_pipeline(w["project-id"], new, settings)
    await alerts.check(w["project-id"], new, p["id"])
    if schedule is None:
        schedule = _first_cron(settings) if settings and "schedules" in settings else (p["schedule"] or "")
    await pl.check_files(w["project-id"], new)
    pl.update(w["project-id"], p["id"], name.strip() or p["name"], new, schedule.strip(), settings, user=me())
    from . import pipelinegrants
    await pipelinegrants.renew(me(), w["project-id"], p["id"])    # (an admin's save: other workspaces may start it as it is now)
    await triggers.baseline(w["project-id"], p["id"])
    return _pipeline_out(pl.get(w["project-id"], p["id"]))


@tool("destroys")
async def delete_pipeline(workspace: str, pipeline: str | int) -> dict:
    """Delete a pipeline (or alert, mirror, report subscription). Recycle bin: 7 days."""
    w = await _writer(workspace)
    p = _pipeline_by(w["project-id"], pipeline)
    await recycle.pipeline(w["project-id"], p["id"], me())
    return {"deleted": p["name"]}


TERMINAL = ("SUCCESS", "FAILURE", "CANCELED")
# MCP clients give up on a tool call after about a minute (Claude Code: 60 s): stay below it
MAX_WAIT = 50


async def _run_info(pid: str, p: dict, run_id: str, wait_seconds: int = 0, log_lines: int = 15, full: bool = True) -> dict:
    """A run's status and, `full` (pl.sees_outputs), its log tail, outputs, failing cells, Spark advice and failed items;
    else (a viewer or reader) its status, times and an error summary only."""
    deadline = time.time() + max(0, min(wait_seconds, MAX_WAIT))
    status = await pl.run_status(run_id)
    while status not in TERMINAL and time.time() < deadline:
        await asyncio.sleep(5)
        status = await pl.run_status(run_id)
    from . import runs as rq
    waits = {"waits_because": rq.why_waiting().get(run_id, "")} if status == "QUEUED" else {}
    if not full:
        info = await pl.run_info(run_id)
        out = {"pipeline_id": p["id"], "pipeline": p["name"], "run_id": run_id, "status": status, "done": status in TERMINAL, **waits,
               "started": info.get("start"), "ended": info.get("end"), "trigger": info.get("trigger"), "by": info.get("by"),
               "url": f"{config.PUBLIC_URL}/w/{pid}/pipelines/{p['id']}/runs/{run_id}", "log_and_outputs": pl.OUTPUTS_HIDDEN}
        if status in ("FAILURE", "CANCELED"):
            out["error"] = pl.error_summary(run_id)
        if not out["done"]:
            out["hint"] = "still running: call get_run again (wait_seconds up to 50; repeat)"
        return out
    events = await pl.run_events(run_id)
    out = {"pipeline_id": p["id"], "pipeline": p["name"], "run_id": run_id, "status": status,
           "done": status in TERMINAL, **waits,
           "log": [f"{(e.get('level') or 'info').lower()}: {e.get('message', '')[:600]}" for e in events][-log_lines:],
           "url": f"{config.PUBLIC_URL}/w/{pid}/pipelines/{p['id']}/runs/{run_id}"}
    outputs = await pl.outputs(pid, p["id"], run_id)
    out["notebook_outputs"] = outputs
    if status == "FAILURE":
        errs = []
        for name in outputs:
            try:
                nb = json.loads(await pl.read_output(pid, p["id"], run_id, name))
            except Exception:
                continue
            for i, c in enumerate(nb.get("cells", [])):
                if c.get("cell_type") == "code":
                    _, err = _outputs_text(c.get("outputs", []))
                    if err:
                        errs.append({"notebook": name, "cell": i, "source": "".join(c.get("source", ""))[:800],
                                     "error": err})
        out["errors"] = errs or [l for l in out["log"] if l.startswith("error")]
    from . import sparkadvice
    if adv := sparkadvice.for_run(run_id):               # the Spark advisor: what its Spark work read and wrote, and hints
        out["spark"] = {"totals": adv["totals"], "hints": adv["hints"], "per_step": [{"step": x["step"], "cell": x["label"], **x["measure"]} for x in adv["lines"]][:50]}
    if status in ("FAILURE", "CANCELED") and (fi := pl.failed_items(run_id)):
        out["failed_items"] = fi                         # For each items that failed: rerun_failed_run does only those
    if not out["done"]:
        out["hint"] = "still running: call get_run again (wait_seconds up to 50; repeat)"
    return out


@tool("destroys")
async def rerun_failed_run(workspace: str, pipeline: str | int, run_id: str, wait_seconds: int = 0) -> dict:
    """Continue a failed (or canceled) run from where it broke, with the pipeline as it is now: the steps
    that finished are kept with their outputs. Refused when those steps were changed since. When the failed step is a
    For each, only its items that failed (and any a stop left undone) run again, with the values they had then (the
    inner steps as they are now; get_run's failed_items lists them); the results of its other items are kept."""
    w = await _writer(workspace)
    p = _pipeline_by(w["project-id"], pipeline)
    if not await pl.run_belongs(run_id, w["project-id"], p["id"]):
        raise ApiError("Run not found.")
    new = await pl.rerun_failed(p, run_id, me())
    return await _run_info(w["project-id"], p, new, wait_seconds)


@tool("destroys")
async def run_pipeline(workspace: str, pipeline: str | int, wait_seconds: int = 0,
                       parameters: dict | None = None) -> dict:
    """Start a pipeline run now (as the workspace identity), with values for some of its parameters
    (the rest use their defaults). Optionally wait up to wait_seconds (max 50) for it to finish;
    returns status, the log tail and, on failure, the failing cells."""
    w = await _writer(workspace)
    p = _pipeline_by(w["project-id"], pipeline)
    run_id = await pl.launch(p, me(), {str(k): str(v) for k, v in (parameters or {}).items()} or None)
    return await _run_info(w["project-id"], p, run_id, wait_seconds)


@tool("reads")
async def get_run(workspace: str, pipeline: str | int, run_id: str, wait_seconds: int = 0, log_lines: int = 15) -> dict:
    """Status of a pipeline run: log tail, executed-notebook outputs, failing cells, and Approval steps it asks (answer_approval). wait_seconds
    (max 50) blocks until it finishes or the time is up. The log and outputs are for the workspace's contributors, members and admins;
    viewers and readers get the status, times and an error summary."""
    w = await _ws(workspace)
    p = _pipeline_by(w["project-id"], pipeline)
    if not await pl.run_belongs(run_id, w["project-id"], p["id"]):
        raise ToolError("run not found in this pipeline")
    out = await _run_info(w["project-id"], p, run_id, wait_seconds, max(1, min(log_lines, 200)), full=await pl.sees_outputs(me(), w["project-id"]))
    from . import approvals
    if asks := approvals.for_run(run_id):                # an Approval step waiting (answer_approval)
        out["approvals"] = [{"id": a["id"], "status": a["status"], "message": a.get("message") or a.get("title") or "", "approvers": a["approvers"]} for a in asks]
    return out


@tool("reads")
async def get_run_notebook(workspace: str, pipeline: str | int, run_id: str, notebook: str) -> dict:
    """The executed copy of a notebook from a run: every cell with its outputs (text) and errors. For the workspace's
    contributors, members and admins (a run reads as the workspace identity, which row and column rules don't limit)."""
    w = await _ws(workspace)
    p = _pipeline_by(w["project-id"], pipeline)
    if not await pl.run_belongs(run_id, w["project-id"], p["id"]):
        raise ToolError("run not found in this pipeline")
    if not await pl.sees_outputs(me(), w["project-id"]):
        raise ToolError(pl.OUTPUTS_HIDDEN)
    names = await pl.outputs(w["project-id"], p["id"], run_id)
    name = next((n for n in names if notebook in n), None)
    if name is None:
        raise ToolError(f"no output for {notebook!r}; this run has {names}")
    nb = json.loads(await pl.read_output(w["project-id"], p["id"], run_id, name))
    cells = []
    for i, c in enumerate(nb.get("cells", [])):
        if c.get("cell_type") != "code":
            continue
        text, err = _outputs_text(c.get("outputs", []))
        cells.append({"index": i, "source": "".join(c.get("source", ""))[:1500], "output": text,
                      **({"error": err} if err else {})})
    return {"output": name, "cells": cells}


@tool("reads")
async def run_series(workspace: str, pipeline: str | int = "", notebook: str = "", limit: int = 30) -> dict:
    """Run series: a pipeline's (or every pipeline running a notebook's) last runs, oldest first, with how long each took, the rows and bytes
    its Spark work read and wrote (notebooks and Spark job definitions), the Spark advisor's hint count, and `outliers` (twice the
    median time or reading, or under half the usual rows written, once 3 runs succeeded). The hints themselves: get_run."""
    from . import sparkadvice
    w = await _ws(workspace)
    limit = max(1, min(int(limit or 30), 100))
    if notebook:
        runs = [{**r, "pipeline": r["pipeline"]} for r in await pl.notebook_runs(w["project-id"], _nb_name(notebook), limit=limit)]
        name = _nb_name(notebook)
    elif pipeline not in ("", None):
        p = _pipeline_by(w["project-id"], pipeline)
        runs, name = await pl.runs(p["id"], limit=limit), p["name"]
    else:
        raise ToolError("give a pipeline (name or id) or a notebook")
    s = sparkadvice.series(runs)
    return {"of": name, "median": s["median"], "finished": s["finished"], "runs": s["runs"]}


@tool("destroys")
async def cancel_run(workspace: str, pipeline: str | int, run_id: str) -> dict:
    """Cancel a running pipeline run."""
    w = await _writer(workspace)
    p = _pipeline_by(w["project-id"], pipeline)
    if not await pl.run_belongs(run_id, w["project-id"], p["id"]):
        raise ToolError("run not found in this pipeline")
    await pl.cancel(run_id)
    return {"canceled": run_id}


@tool("destroys")
async def run_notebook(workspace: str, notebook: str, wait_seconds: int = 45, parameters: dict | None = None) -> dict:
    """Run a workspace notebook now, headless, as the workspace identity (via a pipeline named
    "Run: <notebook>", created on first use). `parameters` ({"name": value}) replace the values in
    the notebook's parameters cell for this run (papermill). Waits up to wait_seconds (max 50); on
    failure returns the failing cell and traceback. Poll get_run with the returned ids if not done."""
    w = await _writer(workspace)
    pid = w["project-id"]
    name = _nb_name(notebook)
    if not any(f["name"] == name for f in await nbstore.list_files(pid)):
        raise ToolError(f"no notebook {name!r} in this workspace")
    p, run_id = await pl.run_notebook_now(me(), pid, w["project-name"], name, parameters)
    return await _run_info(pid, p, run_id, wait_seconds)


@tool("adds")
async def schedule_notebook(workspace: str, notebook: str, schedule: str) -> dict:
    """Run a notebook on a cron schedule (5 fields, in the platform's time zone: PIPELINES_TIMEZONE; UTC unless the installation sets another), e.g. "0 6 * * *"."""
    w = await _writer(workspace)
    name = _nb_name(notebook)
    pid = pl.create(w["project-id"], f"{name[:-6]} (scheduled)", [{"kind": "notebook", "notebook": name}],
                    schedule.strip(), me())
    return _pipeline_out(pl.get(w["project-id"], pid))


# ── saved queries ───────────────────────────────────────────────────────
@tool("destroys")
async def save_query(workspace: str, name: str, sql: str = "", lakehouse: str = "", eventhouse: bool = False,
                     query_id: int = 0, parameters: list[dict] | None = None, tabs: list[dict] | None = None, steps: dict | None = None) -> dict:
    """Save a SQL query as a workspace item (on a lakehouse's SQL endpoint, or the eventhouse).
    query_id updates an existing one. A stored procedure: write {{ name }} in the SQL for each parameter and give
    parameters=[{"name", "type": text|integer|number|date|boolean, "default"?}]. Control flow works too (lakehouse only):
    DECLARE @x = (SELECT …); SET @x = …; IF cond THEN … [ELSEIF … THEN …] [ELSE …] END IF; WHILE cond DO … END WHILE
    (or T-SQL's BEGIN … END), BREAK, CONTINUE, RETURN; variables go in as values. Run it with run_saved_query(values=…) or from
    SQL on its lakehouse as EXEC <name>(value, …) (also in a pipeline's SQL step, where values may be {{ … }}).
    A KQL queryset (several named queries on the eventhouse in one item): eventhouse=true, tabs=[{"name": "Errors per minute",
    "sql": "SELECT …"}, …] (1 to 20; instead of sql); run_saved_query runs one (tab=) or all of them.
    A visual query (Query Studio's blocks): steps={"source": {"kind": "table", "lakehouse": L, "table": "schema.table"} or
    {"kind": "sql", "lakehouse": L, "sql": "SELECT …"}, "steps": [...]} instead of sql (the step kinds: build_query); it
    opens as blocks in Studio, and its SQL (what run_saved_query and EXEC run) is made from the steps."""
    from . import querysets
    w = await _writer(workspace)
    if steps is not None:
        from . import visualquery as vq
        try:
            spec = vq.clean(steps)
            sql = (await vq.compiled(me(), w["project-id"], spec))[0]
            if query_id:
                itm.get_query(w["project-id"], query_id)
            qid = itm.save_query(w["project-id"], query_id or None, name, f"lakehouse:{spec['source']['lakehouse']}", sql, me(), mode="visual", spec=spec)
            from . import queryschedule
            await queryschedule.resync(w["project-id"], qid)
        except ApiError as e:
            raise ToolError(str(e)) from None
        return {"query_id": qid, "url": f"{config.PUBLIC_URL}/w/{w['project-id']}/queries/{qid}", "sql": sql}
    if tabs is not None:
        if not eventhouse:
            raise ToolError("tabs (a queryset) are for the eventhouse: eventhouse=true")
        try:
            sql = querysets.text(tabs)
        except ApiError as e:
            raise ToolError(str(e)) from None
    if not sql.strip():
        raise ToolError("give the sql (or tabs, for a queryset on the eventhouse)")
    target = "eventhouse" if eventhouse else f"lakehouse:{lakehouse}"
    if not eventhouse and not lakehouse:
        raise ToolError("give a lakehouse, or eventhouse=true")
    if query_id:
        itm.get_query(w["project-id"], query_id)
    try:
        qid = itm.save_query(w["project-id"], query_id or None, name, target, sql, me(), parameters, mode="sql")
    except ApiError as e:
        raise ToolError(str(e)) from None
    from . import queryschedule
    await queryschedule.resync(w["project-id"], qid)
    return {"query_id": qid, "url": f"{config.PUBLIC_URL}/w/{w['project-id']}/queries/{qid}",
            **({"tabs": [t["name"] for t in querysets.tabs(sql)]} if tabs is not None else {})}


@tool("destroys")
async def run_saved_query(workspace: str, query: str | int, max_rows: int = 200, values: dict | None = None, tab: str | int = "") -> dict:
    """Run a saved query (by id or name). A stored procedure takes values={parameter: value} (missing: its defaults);
    of several statements, the last one's result. A KQL queryset: tab (its name or number from 1) runs one of its queries;
    without it all of them, a result each ({"tabs": [{"tab", "columns", "rows", …} or {"tab", "error"}]})."""
    w = await _ws(workspace)
    pid = w["project-id"]
    if str(query).isdigit():
        q = itm.get_query(pid, int(query))
    else:
        hits = [x for x in db.q("select * from queries where project_id=?", pid) if x["name"].lower() == query.lower()]
        if len(hits) != 1:
            raise ToolError(f"no single query called {query!r}")
        q = hits[0]
    _, can_write = await nbstore.access(me(), pid)
    from . import querysets
    if querysets.is_set(q):
        try:
            picked = [querysets.pick(q["sql"], tab)] if str(tab).strip() else querysets.tabs(q["sql"])
        except ApiError as e:
            raise ToolError(str(e)) from None
        out = []
        for t in picked:
            try:
                cols, rows = await itm.run_query(me(), pid, "eventhouse", t["sql"].strip().rstrip(";"), can_write)
                out.append({"tab": t["name"], "sql": t["sql"], **_rows(cols, rows, _cap(max_rows))})
            except ApiError as e:
                out.append({"tab": t["name"], "sql": t["sql"], "error": str(e)})
        return {"query": q["name"], "queryset": True, **(out[0] if str(tab).strip() else {"tabs": out})}
    elif str(tab).strip():
        raise ToolError(f"{q['name']} isn't a queryset (it has no tabs)")
    try:
        sql = procedures.render(q, values or {}) if procedures.placeholders(q["sql"]) else q["sql"]
        parts = svc.split_sql(sql) if q["target"] != "eventhouse" else [sql]
        from . import dlp, procflow, results
        warned = ""
        if q["target"].startswith("lakehouse:"):           # (its result leaves the platform: the private data policy)
            for st in parts:
                if results.reads(st):
                    warned = await dlp.check_download_now(pid, st, q["target"].split(":", 1)[1], svc.DEFAULT_SCHEMA, sub=me().sub) or warned
        if q["target"] != "eventhouse" and procflow.has_flow(parts):     # (IF / WHILE / variables: statement by statement)
            cols, rows = await procflow.run(parts, lambda st: itm.run_query(me(), pid, q["target"], st, can_write))
            parts = []
        for st in parts:
            cols, rows = await itm.run_query(me(), pid, q["target"], st, can_write)
    except ApiError as e:
        raise ToolError(str(e)) from None
    if warned:
        audit.record(me().username, me().sub, "mcp", "Read unmasked private data", pid=pid, detail={"why": warned[:500], "query": q["name"]})
    return {"query": q["name"], "sql": q["sql"], **({"parameters": procedures.params_of(q)} if procedures.placeholders(q["sql"]) else {}),
            **_rows(cols, rows, _cap(max_rows)), **({"warning": warned} if warned else {})}


@tool("reads")
async def export_query_result(sql: str = "", lakehouse: str = "", workspace: str = "", query: str | int = "", values: dict | None = None,
                              format: str = "csv", max_rows: int = 100_000) -> dict:
    """A query's result as a file (CSV or Excel, base64), as Studio's SQL editor's Download gives it: one statement that reads, run again
    as you, up to 100,000 rows and 20 MB. Either sql on a lakehouse (or workspace + eventhouse: lakehouse="eventhouse"), or a saved query of a
    workspace (query: id or name; values for its parameters). Follows the platform's downloads switch (off: refused) and the private data
    policy (unmasked private columns refused or warned about); recorded in the audit log."""
    from . import dlp, results, tenant
    if format not in results.TYPES:
        raise ToolError("format: csv or xlsx")
    try:
        tenant.require("downloads")
    except ApiError as e:
        raise ToolError(str(e)) from None
    if query not in ("", None):
        w = await _ws(workspace)
        pid = w["project-id"]
        q = itm.get_query(pid, int(query)) if str(query).isdigit() else next(iter(
            [x for x in db.q("select * from queries where project_id=?", pid) if x["name"].lower() == str(query).lower()]), None)
        if not q:
            raise ToolError(f"no query called {query!r}")
        sql, target = (procedures.render(q, values or {}) if procedures.placeholders(q["sql"]) else q["sql"]), q["target"]
    elif lakehouse == "eventhouse":
        pid, target = (await _ws(workspace))["project-id"], "eventhouse"
    elif lakehouse:
        pid, target = await _lh(lakehouse), f"lakehouse:{lakehouse}"
    else:
        raise ToolError("give sql with a lakehouse (or workspace and lakehouse=\"eventhouse\"), or a workspace's saved query")
    if not results.reads(sql or ""):
        raise ToolError("only the result of a single query that reads (SELECT, WITH, SHOW, …) can be exported")
    try:
        warned = await dlp.check_download_now(pid, sql, target.split(":", 1)[1], svc.DEFAULT_SCHEMA, sub=me().sub) if target.startswith("lakehouse:") else ""
        cols, rows = await results.fetch(me(), pid, target, sql, (await nbstore.access(me(), pid))[1])
    except ApiError as e:
        raise ToolError(str(e)) from None
    rows = rows[:max(1, min(int(max_rows or results.MAX_ROWS), results.MAX_ROWS))]
    data = await asyncio.to_thread(results.as_csv if format == "csv" else results.as_xlsx, cols, rows)
    if len(data) > 20 * 1024 * 1024:
        raise ToolError(f"the file would be {len(data) // (1024 * 1024)} MB (20 MB at most here): ask for fewer rows or columns")
    audit.record(me().username, me().sub, "mcp", "Downloaded unmasked private data" if warned else "Downloaded a query result", pid=pid,
                 target=target, detail={"rows": len(rows), "format": format, "sql": sql[:300], **({"why": warned[:500]} if warned else {})})
    return {"filename": f"result-{time.strftime('%Y%m%d-%H%M%S')}.{format}", "content_type": results.TYPES[format], "rows": len(rows),
            "columns": list(cols), "base64": base64.b64encode(data).decode(), **({"warning": warned} if warned else {})}


@tool("reads")
async def excel_feed(lakehouse: str = "", schema: str = "", workspace: str = "", model: str | int = "", measures: list[str] | None = None,
                     by: list[str] | None = None) -> dict:
    """The address of an OData feed for Excel (Data › Get Data › From Other Sources › From OData Feed) and Power BI Desktop, refreshed
    from Poldrix as the person who signs in (Basic: any user name, a personal access token as the password; their row rules and masks
    hold). lakehouse + schema: that schema's tables and views. workspace + model: the semantic model's views; with measures (and by:
    fields): that question, its measures worked out by Poldrix. The feed is a download: the downloads switch, the private data policy
    and the audit log apply. Its workbook is an .xlsx (Excel for Windows) with these as Power Query queries, filled when it opens; it
    holds no rows; hand its address to the person (signed in to Studio it downloads; ?sets=a,b for some tables). docs/excel.md."""
    from . import odata, tenant
    if lakehouse:
        await _lh(lakehouse)
        if not schema:
            raise ToolError("name the schema: one feed is one schema (gold_core), its tables and views")
        tables = next((x["tables"] for x in await svc.explore(me(), lakehouse) if x["schema"] == schema), None)
        if tables is None:
            raise ToolError(f"{lakehouse} has no schema {schema!r} that you can read")
        url, what = f"{config.PUBLIC_URL}/odata/lakehouses/{lakehouse}/{schema}/", {"tables": [t["name"] for t in tables]}
    elif workspace and model not in ("", None):
        w = await _ws(workspace)
        x = _model(w["project-id"], model, shared=True)
        url = f"{config.PUBLIC_URL}/odata/models/{w['project-id']}/{urllib.parse.quote(x['name'])}/"
        if measures:
            try:
                for m in measures:
                    semantic.model(x).wanted(m)
            except ApiError as e:
                raise ToolError(str(e)) from None
            url += "measures/" + ",".join(urllib.parse.quote(m.strip().lower(), safe="@") for m in measures) + "/"
            if by:
                url += "by/" + ",".join(urllib.parse.quote(b.strip().lower(), safe=".") for b in by) + "/"
            what = {"entity_set": "result"}
        else:
            what = {"views": [v["name"] for v in x["definition"].get("views") or []]}
    else:
        raise ToolError("give lakehouse and schema, or workspace and model")
    return {"url": url, "workbook": url.replace(f"{config.PUBLIC_URL}/odata/", f"{config.PUBLIC_URL}/odata-workbook/", 1), **what, "sign_in": "Basic: any user name; the password is a personal access token (Studio > Access tokens)",
            "downloads_on": tenant.on("downloads"), "rows_per_feed": odata.MAX_ROWS,
            "excel": "Data › Get Data › From Other Sources › From OData Feed, paste the address, Basic, then pick the tables in the Navigator"}

@tool("adds")
async def copy_query(workspace: str, query: str | int, name: str = "", to_workspace: str = "", lakehouse: str = "") -> dict:
    """Copy a saved query with its context (its SQL, parameters and what it runs on) as a new saved query: in the same workspace, or
    to_workspace (one you can write in; name a lakehouse of it when the query's own lakehouse isn't there). lakehouse: run the copy on
    another lakehouse. Its url is the link to share (people who can open that workspace)."""
    w = await _ws(workspace)
    dst = await _writer(to_workspace) if to_workspace else await _writer(workspace)
    q = itm.get_query(w["project-id"], int(query)) if str(query).isdigit() else next(iter(
        [x for x in db.q("select * from queries where project_id=?", w["project-id"]) if x["name"].lower() == str(query).lower()]), None)
    if not q:
        raise ToolError(f"no query called {query!r}")
    try:
        qid = itm.copy_query(q, dst["project-id"], name, lakehouse, me())
    except ApiError as e:
        raise ToolError(str(e)) from None
    from . import visualquery
    await visualquery.recompile(me(), dst["project-id"], qid)
    return {"query_id": qid, "workspace": dst["project-name"], "url": f"{config.PUBLIC_URL}/w/{dst['project-id']}/queries/{qid}"}


@tool("reads")
async def build_query(workspace: str, steps: dict, upto: int = -1, max_rows: int = 50, counts: bool = True) -> dict:
    """Query Studio's Visual view without the screen: a query as steps, checked step by step, as you. steps = {"source":
    {"kind": "table", "lakehouse": L, "table": "schema.table"} (or {"kind": "sql", "lakehouse": L, "sql": "SELECT …"}),
    "steps": [...]}, the dataflow step kinds (save_dataflow) plus {"op": "sql", "sql": "SELECT … FROM input …"} (the step
    before is `input`), filter conditions {"expression": "…"}, group measures {"fn": "expression", "expression": "sum(a)/count(*)",
    "as": n} or {"fn": "measure", "model": <semantic model id or name>, "measure": name, "as": n}, joins with "dedupe": true
    (one row per key of the other table), and "off": true on any step (kept, skipped). Returns each step in words, the
    columns after each, the first failing step (error_at, error), the SQL, the rows after step `upto` (-1: the last), and
    counts: rows after each step and per join the rows that found no match (unmatched) and that come out more than once
    because a key repeats in the other table (doubled; fix it with "dedupe": true). save_query(steps=…) keeps it."""
    from . import dlp, visualquery as vq
    w = await _ws(workspace)
    pid = w["project-id"]
    try:
        info = await vq.check(me(), pid, steps)
        out = {k: info[k] for k in ("captions", "cols", "error", "error_at", "sql")}
        if info["error_at"] == 0 and info["error"]:
            return out
        spec = vq.clean(steps)
        ok = (info["error_at"] - 1) if info["error_at"] else len(spec["steps"])
        at = ok if upto < 0 else min(upto, ok)
        q = await vq.rows_query(me(), pid, spec, at)
        lh = spec["source"]["lakehouse"]
        warned = await dlp.check_download_now(pid, q, lh, svc.DEFAULT_SCHEMA, sub=me().sub)
        cols, rows = await svc.run_sql(me(), q, catalog=lh, limit=_cap(max_rows) + 1)
        out.update(rows_after=at, **_rows(cols, rows, _cap(max_rows)))
        if warned:
            audit.record(me().username, me().sub, "mcp", "Read unmasked private data", detail={"why": warned[:500]})
            out["warning"] = warned
        if counts:
            okspec = {**spec, "steps": spec["steps"][:ok]}
            out["counts"] = await vq.counts(me(), pid, okspec)
            for j in out["counts"]["joins"].values():          # (key values would leave without the private data policy's check)
                j.pop("examples", None)
    except ApiError as e:
        raise ToolError(str(e)) from None
    return out


@tool("destroys")
async def schedule_query(workspace: str, query: str | int, schedule: str = "", mode: str = "run", table: str = "", write: str = "overwrite") -> dict:
    """Run a saved query (on a lakehouse) on a schedule, as the workspace identity: schedule is a 5-field cron ("" takes
    the schedule away). mode "run" runs it as it is (queries and procedures that change data: INSERT, MERGE, EXEC; always
    its SQL of the moment); "table" writes its result (one SELECT without parameters) to table ("schema.table"), write
    "overwrite" (replace it) or "append". It's the pipeline "Query: <name>": get_run / Monitor for its runs."""
    from . import queryschedule
    w = await _writer(workspace)
    pid = w["project-id"]
    q = itm.get_query(pid, int(query)) if str(query).isdigit() else next(iter(
        [x for x in db.q("select * from queries where project_id=?", pid) if x["name"].lower() == str(query).lower()]), None)
    if not q:
        raise ToolError(f"no query called {query!r}")
    try:
        pipeline_id = await queryschedule.save(me(), pid, q["id"], schedule, {"mode": mode, "table": table, "write": write})
    except ApiError as e:
        raise ToolError(str(e)) from None
    return {"query_id": q["id"], "schedule": schedule.strip(), "pipeline_id": pipeline_id}


@tool("reads")
async def sql_to_steps(workspace: str, lakehouse: str, sql: str) -> dict:
    """A SELECT as Query Studio steps (build_query, save_query(steps=…)): what the steps can say becomes steps; the rest
    stays SQL word for word (a SQL step, or the whole query as the source), with notes saying which parts."""
    from . import visualquery as vq
    w = await _ws(workspace)
    try:
        return await vq.from_sql(me(), w["project-id"], f"lakehouse:{lakehouse}", sql, None)
    except ApiError as e:
        raise ToolError(str(e)) from None


@tool("reads")
async def profile_query(lakehouse: str, sql: str, exact: bool = False) -> dict:
    """What a query's result holds, per column: rows, how many values are empty and distinct, min and max, the most
    frequent values, and for numbers a 12-bucket histogram. Past a million rows it's worked out on a sample (sample: the
    percentage) unless exact. As you; a result with unmasked private columns follows the private data policy."""
    from . import dlp, sqltools
    pid = await _lh(lakehouse)
    q = (svc.split_sql(svc.short(sql)) or [""])[0]
    from . import results
    if not results.reads(q):
        raise ToolError("one query that reads (SELECT or WITH)")
    try:
        dlp_warn = await dlp.check_download_now(pid, q, lakehouse, svc.DEFAULT_SCHEMA, sub=me().sub)
        cols = await svc.query_columns(me(), q, lakehouse)
        _, n = await svc.run_sql(me(), sqltools.count_sql(q), catalog=lakehouse, limit=1)
        total = int(n[0][0] or 0) if n else 0
        sample = sqltools.sample_for(total, exact)
        _, row = await svc.run_sql(me(), sqltools.profile_sql(q, cols[:60], sample), catalog=lakehouse, limit=1)
        prof = sqltools.parse_profile(cols[:60], list(row[0]), sample)
        prof["rows"] = total
        ranges = sqltools.numbers_of(prof)
        if ranges:
            _, h = await svc.run_sql(me(), sqltools.histogram_sql(q, ranges, sample), catalog=lakehouse, limit=1)
            hist = sqltools.parse_histograms(ranges, list(h[0]) if h else [])
            for c in prof["columns"]:
                if c["name"] in hist:
                    c["histogram"] = hist[c["name"]]
    except ApiError as e:
        raise ToolError(str(e)) from None
    if dlp_warn:
        audit.record(me().username, me().sub, "mcp", "Read unmasked private data", detail={"why": dlp_warn[:500]})
        prof["warning"] = dlp_warn
    return prof


@tool("reads")
async def explain_query(lakehouse: str, sql: str) -> dict:
    """How the SQL engine runs a query: the plan as a tree (each step with estimated rows and bytes), and what it reads:
    each table with the filters given to it, estimates, and its data files and stored bytes. As you."""
    from . import sqltools
    await _lh(lakehouse)
    parts = svc.split_sql(svc.short(sql))
    if len(parts) != 1:
        raise ToolError("one statement")
    try:
        _, rows = await svc.run_sql(me(), sqltools.explain_sql(parts[0]), catalog=lakehouse, limit=5)
        out = {"plan": sqltools.plan_tree(rows[0][0] if rows else ""), "reads": {"tables": []}}
        try:
            _, r2 = await svc.run_sql(me(), sqltools.io_sql(parts[0]), catalog=lakehouse, limit=5)
            out["reads"] = sqltools.io_summary(r2[0][0] if r2 else "")
        except ApiError:
            pass
        for t in out["reads"]["tables"]:
            bits = t["table"].split(".")
            if len(bits) == 3:
                try:
                    _, f = await svc.run_sql(me(), f"SELECT count(*), sum(file_size_in_bytes) FROM {svc._q(bits[0], bits[1], bits[2] + '$files')}", catalog=lakehouse, limit=1)
                    t["files"], t["stored_bytes"] = f[0][0], f[0][1]
                except ApiError:
                    pass
    except ApiError as e:
        raise ToolError(str(e)) from None
    return out


@tool("destroys")
async def promote_query(workspace: str, kind: str, lakehouse: str = "", sql: str = "", steps: dict | None = None, query: str | int = "",
                        name: str = "", table: str = "", replace: bool = False, schedule: str = "", pipeline_id: int = 0) -> dict:
    """Make a query (sql on a lakehouse, steps as in build_query, or a saved query by id or name) into something lasting, as
    Query Studio's Promote does. kind: "view" (name: [schema.]name; reads the tables live, SECURITY INVOKER), "mlv" (a
    materialized lake view), "table" (its rows now, CREATE TABLE AS), "dataflow" (name: the dataflow's; table: what it
    writes; schedule: cron or none), "pipeline" (a step of pipeline_id that writes table each run), "notebook" (PySpark
    code to paste: the steps as DataFrame code, SQL through spark.sql). replace: replace a view or table that's there."""
    from . import querypromote as qp, visualquery as vq
    w = await (_ws(workspace) if kind == "notebook" else _writer(workspace))
    pid = w["project-id"]
    try:
        if query != "":
            q = itm.get_query(pid, int(query)) if str(query).isdigit() else next(iter(
                [x for x in db.q("select * from queries where project_id=?", pid) if x["name"].lower() == str(query).lower()]), None)
            if not q:
                raise ToolError(f"no query called {query!r}")
            mode, target, sql = q.get("mode") or "sql", q["target"], q["sql"]
            steps = json.loads(q["spec"]) if q.get("spec") else None
        else:
            mode, target = ("visual" if steps else "sql"), f"lakehouse:{lakehouse}"
        if mode == "visual" and not steps:
            mode = "sql"
        lh, sql_q, spec = await qp.query_of(me(), pid, target, mode, sql, steps)
        if kind == "notebook":
            if spec:
                _, _, stats = await vq.compiled(me(), pid, spec)
                return {"code": qp.pyspark(spec, stats["cols"])}
            return {"code": qp.pyspark_sql(sql_q, lh)}
        url, text = await qp.make(me(), pid, kind, lh, sql_q, spec, {"name": name or (table if kind == "dataflow" else ""), "table": table,
                                                                     "replace": "1" if replace else "", "schedule": schedule, "pipeline": str(pipeline_id)})
    except ApiError as e:
        raise ToolError(str(e)) from None
    return {"done": text, "url": f"{config.PUBLIC_URL}{url}"}


@tool("reads")
async def list_data_agents(workspace: str) -> dict:
    """Data agents: each answers questions about its own tables (instructions say how)."""
    from . import agents
    w = await _ws(workspace)
    names = {x["id"]: x["name"] for x in semantic.list_for(w["project-id"])}
    return {"agents": [{**{k: a[k] for k in ("id", "name", "tables", "instructions", "examples", "certified_only")}, "model": names.get(a.get("model_id"), "")} for a in agents.list_for(w["project-id"])]}


@tool("destroys")
async def save_data_agent(workspace: str, name: str, tables: list[str], instructions: str = "", examples: list[str] | None = None, model: str | None = None, id: int = 0, certified_only: bool | None = None) -> dict:
    """Create a data agent (or change one, with its id): tables as lakehouse.schema.table of this workspace or shared with it (list_shared_tables; no shortcut needed), instructions on
    what columns mean and how to count, example questions; model: a semantic model whose measures it uses (tables may then be []; not given: a change keeps it, "": none);
    certified_only: restrict answers to certified tables, data products, and a certified semantic model's measures (not given: a change keeps it, a new agent: off). People ask it in Studio."""
    from . import agents
    w = await _writer(workspace)
    mid = _model(w["project-id"], model, shared=True)["id"] if model else agents.get(w["project-id"], id).get("model_id") if id and model is None else None
    n = agents.save(w["project-id"], id or None, name, tables, instructions, examples or [], me(), mid, certified_only=certified_only)
    return {"id": n, "url": f"{config.PUBLIC_URL}/w/{w['project-id']}/agents/{n}"}


@tool("reads")
async def list_variable_libraries(workspace: str) -> dict:
    """Variable libraries: values for pipelines ({{ library.<library>.<name> }}) and notebooks (notebookutils.variableLibrary.getLibrary("<library>").<name>),
    with value sets per stage; `active` says which set this workspace uses ("" = the defaults), `values` what that gives."""
    w = await _ws(workspace)
    now = variables.resolved(w["project-id"])
    return {"libraries": [{"id": x["id"], "name": x["name"], "sets": x["sets"], "active": x["active"], "variables": x["variables"], "values": now[x["name"]]}
                          for x in variables.list_for(w["project-id"])]}


@tool("destroys")
async def save_variable_library(workspace: str, name: str, variables_: list[dict], sets: list[str] | None = None, active: str = "", id: int = 0) -> dict:
    """Create a variable library (or replace one, with its id). variables_: [{"name": "api_host", "type": "string"|"integer"|"number"|"boolean",
    "value": "<default>", "values": {"prod": "<value in set prod>"}, "note": ""}]; sets: ["test", "prod"]; active: the set this workspace uses.
    Not for secrets (a "secret" connection)."""
    w = await _writer(workspace)
    n = variables.save(w["project-id"], id or None, name, {"sets": sets or [], "variables": variables_}, active, me())
    return {"id": n, "url": f"{config.PUBLIC_URL}/w/{w['project-id']}/libraries/{n}", "values": variables.resolved(w["project-id"])[name.strip().lower()]}


@tool("reads")
async def list_deployments() -> dict:
    """Deployment pipelines: workspaces as stages (development, test, production), with the lakehouse mapping of every step."""
    return {"deployments": [{"id": d["id"], "name": d["name"], "stages": [{"workspace_id": s["pid"], "workspace": s["name"], "label": s["label"]} for s in d["stages"]],
                             "mappings": d["maps"], "last_runs": [{"at": _when(r["at"]), "by": r["by"], "from": r["source"], "to": r["target"], "items": len(r["log"])}
                                                                 for r in deployments.runs(d)[:3]]} for d in await deployments.list_for(me())]}


@tool("destroys")
async def save_deployment(name: str, stages: list[dict], id: int = 0) -> dict:
    """Create (or change, with its id) a deployment pipeline. stages, in order: [{"workspace": "<name or id>", "label": "Development"}, …], 2 to 5."""
    st = [{"pid": (await _ws(str(s.get("workspace"))))["project-id"], "label": s.get("label") or ""} for s in stages]
    return {"id": await deployments.save(me(), id or None, name, st)}


@tool("reads")
async def compare_stages(deployment_id: int, step: int = 0, diff_of: str = "") -> dict:
    """What deploying stage `step` (0 = the first) to the next would change: items added / changed / removed (only in the next stage), and
    `unmapped` lakehouses to map first (map_stage_lakehouses). diff_of: an item's path, for its lines."""
    if diff_of:
        return {"path": diff_of, "diff": "\n".join(f"{k}{t}" for k, t in await deployments.diff(me(), deployment_id, step, diff_of))}
    c = await deployments.compare(me(), deployment_id, step)
    return {"from": c["source"]["name"], "to": c["target"]["name"], "mapping": c["mapping"], "lakehouses": c["lakehouses"], "target_lakehouses": c["target_lakehouses"],
            "notes": c["notes"], "differences": [r for r in c["rows"] if r["change"] != "same"], "same": sum(r["change"] == "same" for r in c["rows"])}


@tool("adds")
async def map_stage_lakehouses(deployment_id: int, mapping: dict, step: int = 0, create_missing: bool = False) -> dict:
    """Which lakehouse of the next stage stands for which of this one, {"sales_dev": "sales_prod"}; names in the items are rewritten.
    create_missing: make the target lakehouses that aren't there (empty)."""
    return {"created": await deployments.set_mapping(me(), deployment_id, step, {str(k): str(v) for k, v in mapping.items()}, create_missing)}


@tool("destroys")
async def deploy_items(deployment_id: int, paths: list[str], step: int = 0, remove: list[str] | None = None) -> dict:
    """Copy items (paths from compare_stages) from stage `step` to the next, and delete `remove` there (recycle bin). Items keep their ids; schedules,
    triggers, data and active value sets of the target stay. Lakehouses (tables/…sql, lakehouses/<name>.json: schemas, shortcuts, quality checks,
    descriptions) get what's missing; tables and lake views that differ are reported, never changed or dropped; views come over SECURITY INVOKER;
    row and column security is copied only by an admin of both stages (else a new table is closed to viewers until an admin sets it)."""
    return {"log": await deployments.deploy(me(), deployment_id, step, paths, remove or [])}


@tool("reads")
async def workspace_history(workspace: str, item: str = "", kind: str = "", n: int = 30) -> dict:
    """A workspace's own history (git, kept by itself: every change to its items, a minute or so after it was made) and its named versions. Of one item: kind
    (notebook, pipeline, query, semantic, agent, report, function, scorecard, library, file) and its name."""
    w = await _ws(workspace)
    path = localgit.path_of(kind, item) if item else ""
    if item and not path:
        raise ToolError("kind: notebook, pipeline, query, semantic, agent, report, function, scorecard, library or file")
    out = {"commits": await localgit.commits(w["project-id"], path, max(1, min(n, 200)))}
    if not item:
        out["versions"] = (await localgit.versions(w["project-id"]))[:30]
    if (await nbstore.access(me(), w["project-id"]))[1]:
        out["not_kept"] = [{k: h[k] for k in ("path", "what", "line")} for h in localgit.held(w["project-id"]) if not h["kept"]]
    return out


@tool("reads")
async def history_commit(workspace: str, commit: str, path: str = "") -> dict:
    """What a commit of the workspace's history changed; with `path` (of the list) the difference, line by line, and the text as it was."""
    w = await _ws(workspace)
    if not path:
        return {"changed": await localgit.changed(w["project-id"], commit)}
    if path.startswith("reports/"):
        await _no_reader(w["project-id"])
    hide = not (await nbstore.access(me(), w["project-id"]))[1]          # (viewers and readers: no step headers or webhooks)
    d = await localgit.read(w["project-id"], commit, path, hide=hide)
    return {"path": path, "diff": "\n".join(f"{k}{t}" for k, t in await localgit.diff(w["project-id"], commit, path, hide=hide)),
            "text": None if d is None else d.decode("utf-8", "replace")[:100_000]}


@tool("adds")
async def save_version(workspace: str, name: str) -> dict:
    """Give what the workspace's items are now a name in its history."""
    w = await _writer(workspace)
    return await localgit.save_version(me(), w["project-id"], name)


@tool("destroys")
async def restore_from_history(workspace: str, commit: str, paths: list[str]) -> dict:
    """Make items (paths, e.g. "notebooks/Load.ipynb") what they were in a commit: changed back, brought back, or deleted (recycle bin) when they weren't there yet.
    What's there now stays in the history."""
    w = await _writer(workspace)
    return {"log": await localgit.restore(me(), w["project-id"], w["project-name"], commit, paths)}


KEPT_BACK = "its message may hold private values, which the private data policy keeps on the platform: try it in Studio"


async def _why_not(pid: str, check: dict, table_ref: str, live: bool) -> str:
    """Why a chart's query failed. An engine's message can quote values of the data (a cast that failed, fail(…)): the policy is asked as for rows."""
    probe = {"sample": [1], "query": check.get("query")}
    await _sample_leaves(pid, probe, table_ref, live)
    return rpt.chart_error(str(check["error"])) if probe["sample"] else KEPT_BACK


async def _sample_leaves(pid: str, check: dict, table_ref: str, live: bool):
    """A chart's first rows, in the answer only when the private data policy lets them leave the platform (the chart is kept either way)."""
    query = check.pop("query", None)
    if live or not check.get("sample"):
        return
    catalog = table_ref.split(".")[0].strip('"')
    try:
        if warned := await _leaves(pid, query or "SELECT * FROM " + ".".join(f'"{x}"' for x in table_ref.replace('"', "").split(".")), catalog):
            check["warning"] = warned
    except ApiError as e:
        check["sample"], check["sample_withheld"] = [], str(e)


async def _leaves(pid: str, sql: str, catalog: str) -> str:
    """Values leaving the platform: the private data policy's warning, in the audit log too; ApiError when it refuses."""
    from . import dlp
    warned = await dlp.check_download_now(pid, sql, catalog, svc.DEFAULT_SCHEMA, sub=me().sub)
    if warned:
        audit.record(me().username, me().sub, "mcp", "Read unmasked private data", pid=pid, detail={"why": warned[:500]})
    return warned


@tool("reads")
async def find_anomalies(lakehouse: str, table: str, time: str = "", grain: str = "day", agg: str = "count", measure: str = "", group: str = "", sense: str = "normal", season: str = "") -> dict:
    """Moments of a table (schema.table) far from how it was before: agg (count, sum, avg, min, max) of measure per grain (hour, day, week, month) of a time column, for each
    value of group when given. sense: low, normal, high. season: week (same day of the week, grain day) or day (same hour, grain hour). Also the SQL; create_alert takes alert_sql."""
    from . import anomalies
    schema, _, t = table.partition(".")
    pid = await _lh(lakehouse)
    try:
        d = anomalies.clean({"time": time, "grain": grain, "agg": agg, "measure": measure, "group": group, "sense": sense, "season": season}, await svc.describe(me(), lakehouse, schema, t))
        warned = await _leaves(pid, anomalies.sql(lakehouse, schema, t, d, "bad"), lakehouse)
        r = await anomalies.look(me(), lakehouse, schema, t, d)
    except ApiError as e:
        raise ToolError(str(e)) from None
    return {**({"warning": warned} if warned else {}), "unusual": r["bad"][:100], "moments": r["moments"], "sql": anomalies.sql(lakehouse, schema, t, d, "bad"), "alert_sql": anomalies.sql(lakehouse, schema, t, d, "last")}


@tool("adds")
async def branch_out(workspace: str, commit: str, name: str, lakehouse_suffix: str, data: str = "shortcuts") -> dict:
    """Make a new workspace of what one was at a commit (workspace_history), to try something apart from it: its items with lakehouses of its own
    (<name>_<lakehouse_suffix>; data: shortcuts = read-only shortcuts to today's tables, empty = none). Schedules off; no connections, secrets or members.
    Contributors and up of the workspace."""
    w = await _writer(workspace)
    from . import branch
    try:
        r = await branch.make(me(), w["project-id"], w["project-name"], commit, name, lakehouse_suffix, data)
    except ApiError as e:
        raise ToolError(str(e)) from None
    return {"workspace": r["pid"], "failed": [x for x in r["log"] if not x["ok"]], "done": sum(x["ok"] for x in r["log"]), "still_names_the_first_ones_lakehouses": r["warnings"]}


@tool("reads")
async def report_usage(workspace: str) -> dict:
    """How often a workspace's reports are opened: in the last 30 days, the 30 before, by how many people, and when last (contributors; not who)."""
    w = await _writer(workspace)
    from . import reportusage
    return {"reports": [{k: r[k] for k in ("dash", "title", "d30", "before", "people30", "last")} for r in await reportusage.report(w["project-id"], False)]}


@tool("reads", open_world=True)
async def git_status(workspace: str, diff_of: str = "") -> dict:
    """Git sync of a workspace (linked to a repository on any git server in Studio, by a workspace admin): what changed here (state commit), in the
    repository (update) or on both sides (conflict) since they last agreed. diff_of: an item's path, for its lines (- there, + here)."""
    w = await _writer(workspace)
    if diff_of:
        return {"path": diff_of, "diff": "\n".join(f"{k}{t}" for k, t in await gitsync.diff(me(), w["project-id"], diff_of))}
    if gitsync.link(w["project-id"]) is None:
        return {"linked": False, "link_at": f"{config.PUBLIC_URL}/w/{w['project-id']}/git"}
    s = await gitsync.status(me(), w["project-id"])
    x = s["link"]
    return {"linked": True, "repo": x["repo"], "branch": x["branch"], "folder": x["folder"], "changes": s["rows"], "items": s["items"], "notes": s["notes"]}


@tool("adds", open_world=True)
async def git_commit(workspace: str, paths: list[str], message: str) -> dict:
    """Commit items as they are in the workspace (paths from git_status; a conflict: the workspace's counts)."""
    w = await _writer(workspace)
    return await gitsync.commit(me(), w["project-id"], paths, message)


@tool("destroys", open_world=True)
async def git_update(workspace: str, paths: list[str]) -> dict:
    """Bring items in from the repository (paths from git_status; a conflict: the repository's counts). Removed ones go to the recycle bin.
    A lakehouse's files make what's missing (schemas, empty tables, views as SECURITY INVOKER, lake views, shortcuts) and set quality checks and
    descriptions; a table that differs is reported (ok false), never changed. Row and column security rules aren't in the repository."""
    w = await _writer(workspace)
    return {"log": await gitsync.update(me(), w["project-id"], w["project-name"], paths)}


def _model(pid: str, model: str | int, shared: bool = False) -> dict:
    """(shared: also the models other workspaces share with this one, for reading; changes only ever to its own)"""
    hits = [x for x in semantic.list_for(pid, shared=shared) if str(x["id"]) == str(model) or x["name"] == str(model).strip().lower()]
    if len(hits) > 1 and len([x for x in hits if not x.get("shared_from")]) == 1:
        hits = [x for x in hits if not x.get("shared_from")]          # (a name both its own and shared: its own)
    if len(hits) != 1:
        raise ToolError(f"no single semantic model {model!r} (list_semantic_models)")
    return hits[0]


@tool("reads")
async def list_semantic_models(workspace: str) -> dict:
    """Semantic models: tables with relationships, dimensions and measures defined once; where each is published as views."""
    w = await _ws(workspace)
    names = await datagov.workspace_names()
    return {"models": [{"id": x["id"], "name": x["name"], "definition": x["definition"], "yaml": modeling.to_yaml(x["definition"], x["name"]), "published": x["published"],
                        **({"shared_from": names.get(x["shared_from"], x["shared_from"]), "read_only": True} if x.get("shared_from") else {})}
                       for x in semantic.list_for(w["project-id"], shared=True)]}


@tool("destroys")
async def save_semantic_model(workspace: str, name: str, definition: dict | str, id: int = 0) -> dict:
    """Create a semantic model (or replace one, with its id); every expression is checked against the tables. definition:
    {"tables": [{"name": "sales", "table": "<lh>.gold.fact_sales", "description": "", "columns": {"region": "what it is"}}],
     "relationships": [{"from": "sales.customer_id", "to": "customers.id"}, {"from": "sales.ship_key", "to": "dates.key", "inactive": true}]   (many rows
        to one; an inactive one is only for measures with "use": ["sales.ship_key"], in place of the active one between the same tables),
     "dimensions": [{"name": "month", "table": "sales", "expression": "date_trunc('month', order_date)"}],
     "measures": [{"name": "revenue", "table": "sales", "expression": "sum(amount)", "format": ",.2f", "description": ""},
                  {"name": "avg_order", "expression": "[revenue] / nullif([orders], 0)"}],
     "views": [{"name": "revenue_by_month", "measures": ["revenue", "revenue@ytd"], "by": ["month"]}],
     "time": {"date": "dates.day", "offer": ["ytd", "yoy"]},   (a date or timestamp field: measures can then be asked over time)
     "hidden": ["sales.customer_id"],   (columns kept out of the field lists)
     "hierarchies": [{"name": "calendar", "levels": ["dates.year", "dates.quarter", "month"]}]}   (drill paths, top first, 2-6 fields:
        to drill, ask by the next level with a filter on the value)
    A measure or dimension may have "folder": "Revenue/Margins" (where it's listed). Trino SQL. Or the same as YAML text
    (list_semantic_models gives it). Tables: this workspace's, or tables another workspace shares with it, named directly (no shortcut needed).
    suggest_semantic_model proposes relationships, the date table and measures for tables."""
    w = await _writer(workspace)
    if isinstance(definition, str):
        _, definition = modeling.from_yaml(definition)
    n = await semantic.save(me(), w["project-id"], id or None, name, definition)
    return {"id": n, "url": f"{config.PUBLIC_URL}/w/{w['project-id']}/models/{n}"}


@tool("reads")
async def suggest_semantic_model(workspace: str, tables: list[str]) -> dict:
    """A start for a semantic model on tables (lakehouse.schema.table): how they relate (proved on the data), the date table, measures, columns to hide, each
    with why; and the definition with all of them, to review and pass to save_semantic_model. Nothing is saved."""
    w = await _writer(workspace)
    names = modeling.aliases(modeling.mine(w["project-id"], tables))
    d = {"tables": [{"name": n, "table": r} for n, r in names.items()]}
    r = await modeling.suggest(me(), w["project-id"], d)
    return {"suggestions": [{k: s[k] for k in ("kind", "title", "why", "sure")} for s in r["suggestions"]], "problems": r["problems"], "definition": modeling.accepted(d, r["suggestions"])}


@tool("reads")
async def query_semantic_model(workspace: str, model: str | int, measures: list[str], by: list[str] | None = None, filters: list[dict] | None = None,
                               order_by: str = "", descending: bool = True, limit: int = 200, having: list[dict] | None = None) -> dict:
    """Measures of a semantic model, grouped by fields (a dimension's name or table.column), as you. With the model's time set, also <measure>@ytd, @qtd, @mtd (to
    date), @py (same period last year), @year_before (that whole year), @yoy (growth on last year, 0.1 = 10%). filters: [{"field": "customers.region",
    "op": "="|"!="|"<"|"<="|">"|">="|"in"|"not in"|"like"|"between"|"is null"|"is not null", "value": … (a list for in and between)}].
    having: conditions on measures asked for, after adding up: [{"measure": "units", "op": "<"|"<="|">"|">="|"="|"!=", "value": 100 or another measure asked,
    e.g. "units@py"}] (which products sold less than a year earlier). formats: each measure column's number format (d3: "$,.0f" dollars, ".1%" a share)."""
    from . import dlp
    w = await _ws(workspace)
    x = _model(w["project-id"], model, shared=True)
    catalog = x["definition"]["tables"][0]["table"].split(".")[0]

    async def leaving(sql):                               # (its answer leaves the platform: the private data policy, before it runs)
        return await dlp.check_download_now(None, sql, catalog, svc.DEFAULT_SCHEMA, sub=me().sub)
    r = await semantic.ask(me(), x, measures, by or [], filters or [], order_by, descending, _cap(limit), having or [], leaving=leaving)
    f = semantic.formats(x)
    if r.get("warning"):
        audit.record(me().username, me().sub, "mcp", "Read unmasked private data", pid=w["project-id"], detail={"why": r["warning"][:500], "model": x["name"]})
    return {"sql": r["sql"], **_rows(r["columns"], r["rows"], _cap(limit)), "formats": {c: f[c] for c in r["columns"] if c in f},
            **({"warning": r["warning"]} if r.get("warning") else {})}


@tool("adds")
async def publish_semantic_model(workspace: str, model: str | int, lakehouse: str, schema: str) -> dict:
    """Make a semantic model's views in a schema: one per table with measures (joined to its related tables; reports get the measures on it: add_chart with
    "metric": "<measure>"), and the model's own views."""
    w = await _writer(workspace)
    return await semantic.publish(me(), w["project-id"], _model(w["project-id"], model)["id"], lakehouse, schema)


@tool("reads")
async def export_semantic_model(workspace: str, model: str | int) -> dict:
    """A semantic model as Apache Ossie YAML (0.1.1; formerly Open Semantic Interchange, OSI), as you: datasets (its tables) with their fields (columns
    and dimensions), relationships and metrics (ANSI_SQL; DAX too for ones imported from Power BI), and ai_context for an AI agent: descriptions,
    certification, glossary terms as synonyms, how to ask over time. What's only poldrix's (exact Trino, time, hierarchies, folders, formats,
    inactive relationships, draft measures) is under custom_extensions: import_semantic_model gives the same model back."""
    w = await _ws(workspace)
    x = _model(w["project-id"], model, shared=True)
    return {"model": x["name"], "file": f"{x['name']}.ossie.yaml", "yaml": await ossie.export(me(), x)}


@tool("destroys")
async def import_semantic_model(workspace: str, name: str, yaml: str, lakehouse: str = "", sources: dict[str, str] | None = None, replace: bool = False,
                                preview: bool = False) -> dict:
    """Make a semantic model of Apache Ossie YAML (0.1.x, 0.2.0.dev0, 0.3.0.dev0; e.g. from Microsoft's Power BI / Fabric converter, dbt, or
    export_semantic_model). Datasets become tables: a source that isn't <lakehouse>.<schema>.<table> is looked up in `lakehouse` (this workspace's)
    or mapped by sources {"<dataset or its source>": "<lakehouse>.<schema>.<table>"}; ones that don't resolve are listed. Metrics in SQL are
    rewritten to the model's names; DAX ones translated by rules (SUM, AVERAGE, MIN, MAX, COUNT, COUNTROWS, DISTINCTCOUNT, SUMX…, DIVIDE, CALCULATE
    with column filters, measure references, TOTALYTD / SAMEPERIODLASTYEAR / DATEADD a year → @ytd / @py), else proposed by the AI. Each is run
    once as you; AI-made ones and ones that don't run become draft measures (not used until confirm_semantic_measure), keeping their DAX.
    preview: what it would make, nothing saved or run. replace: in place of the model of that name."""
    w = await _writer(workspace)
    pid = w["project-id"]
    if preview:
        return ossie.summary(await ossie.plan(me(), pid, yaml, lakehouse, sources, name))
    have = next((x for x in semantic.list_for(pid) if x["name"] == str(name).strip().lower()), None)
    if have and not replace:
        raise ToolError(f"there's a semantic model called {have['name']} already: replace=true to replace it")
    r = await ossie.import_model(me(), pid, name, yaml, lakehouse, sources, have and have["id"])
    return {**r, "url": f"{config.PUBLIC_URL}/w/{pid}/models/{r['id']}"}


@tool("destroys")
async def confirm_semantic_measure(workspace: str, model: str | int, measure: str, expression: str | None = None, table: str | None = None,
                                   discard: bool = False) -> dict:
    """Confirm a draft measure of a semantic model (one import_semantic_model couldn't be sure of; list_semantic_models shows them under
    definition.draft_measures with their DAX and why): it becomes a measure queries, reports and agents use, checked like any other.
    expression / table: another Trino expression for it (and the table it's of). discard: drop the draft instead."""
    w = await _writer(workspace)
    return await semantic.confirm(me(), w["project-id"], _model(w["project-id"], model)["id"], measure, expression, table, discard)


@tool("destroys")
async def delete_semantic_model(workspace: str, model: str | int) -> dict:
    """Delete a semantic model (recycle bin: 7 days; its views stay)."""
    w = await _writer(workspace)
    return {"deleted": recycle.semantic(w["project-id"], _model(w["project-id"], model)["id"], me())}


@tool("reads")
async def get_streaming_alerts(workspace: str, name: str = "") -> dict:
    """Streaming alerts: rules on eventstreams; with `name`, its definition, state per key and what fired lately."""
    w = await _ws(workspace)
    rows = [x for x in streamrules.list_for(w["project-id"]) if not name or x["name"].lower() == name.strip().lower()]
    if name and not rows:
        raise ToolError(f"no streaming alert {name!r}")
    writer = (await nbstore.access(me(), w["project-id"]))[1]
    return {"streaming_alerts": [{"id": x["id"], "name": x["name"], "stream": x["stream"], "on": bool(x["enabled"]), "rule": streamrules.describe(x["definition"]), "error": x["error"],
                                  **({"definition": x["definition"] if writer else {k: v for k, v in x["definition"].items() if k != "webhook"}, "keys": streamrules.keys(x["id"], 20) if writer else [],
                                      "fired": [{k: e[k] for k in ("at", "key", "what", "status", "results", *(("event",) if writer else ()))} for e in streamrules.events(x["id"], 20)]} if name else {})} for x in rows]}


@tool("destroys")
async def save_streaming_alert(workspace: str, name: str, stream: str, rule: dict, on: bool = True, try_only: bool = False) -> dict:
    """A streaming alert (Fabric Activator rule on an eventstream): reacts within seconds, with a state per key. Replaces the one of that name. rule:
    {"kind": "change" (when an event meets the conditions and the key's event before didn't) | "event" (every event that does) | "stays" (met for `seconds` on end) |
     "window" (fn count|sum|avg|min|max of `field` over the last `seconds`, `op` `value`) | "absent" (no event for `seconds`),
     "conditions": [{"field": "temperature", "op": ">", "value": 80}] (op > >= < <= = != contains exists; all must hold; fields may be a.b),
     "key": "machine" (per machine; "" = all together), "seconds": 60, "fn": "avg", "field": "temperature", "op": ">", "value": 80,
     "cooldown": 0 (seconds per key before it fires again), "per_hour": 60, "webhook": "https://…",
     "actions": [{"kind": "email", "to": "member@…"}, {"kind": "pipeline", "pipeline": <id>, "parameters": {"machine": "{{ row.machine }}"}}, {"kind": "notebook", …}]}
    ("pipeline": "<workspace>/<pipeline>": another workspace's that lets this one start it, list_pipeline_triggers.)
    try_only: only says what it would have done with the last 1,000 events."""
    w = await _writer(workspace)
    pid = w["project-id"]
    if isinstance(rule, dict) and isinstance(rule.get("actions"), list):
        rule = {**rule, "actions": _other_actions(pid, rule["actions"], {x["project-id"]: x["project-name"] for x in await svc.workspaces(me())})}
    if try_only:
        r = await streamrules.test(pid, stream, {**rule, "webhook": rule.get("webhook") or "https://example.invalid"})
        return {**r, "fired": len(r["fired"]), "last": r["fired"][-10:]}
    have = next((x["id"] for x in streamrules.list_for(pid) if x["name"].lower() == name.strip().lower()), None)
    n = await streamrules.save(me(), pid, have, name, stream, rule, on)
    return {"id": n, "rule": streamrules.describe(streamrules.get(pid, n)["definition"]), "url": f"{config.PUBLIC_URL}/w/{pid}/rules/{n}"}


@tool("destroys")
async def delete_streaming_alert(workspace: str, name: str) -> dict:
    """Delete a streaming alert (recycle bin: 7 days)."""
    w = await _writer(workspace)
    return {"deleted": recycle.streamrule(w["project-id"], streamrules.find(w["project-id"], name)["id"], me())}


@tool("reads")
async def get_scorecard(workspace: str, name: str = "") -> dict:
    """Scorecards: goals with targets, owners, due dates, and their values per day. Without `name`: the list of them.
    `changed`: how a value moved, or since which day it's the same (`stands_still`: for days, though it's measured); `newer_data`: data
    came in after the goals were measured."""
    w = await _ws(workspace)
    if not name:
        return {"scorecards": [{"name": x["name"], "description": x["description"], "goals": [g["name"] for g in x["goals"]]} for x in scorecards.list_for(w["project-id"])]}
    x = scorecards.find(w["project-id"], name)
    goals, _, own = await scorecards.for_person(me(), w["project-id"], x)
    return {"name": x["name"], "description": x["description"], "url": f"{config.PUBLIC_URL}/w/{w['project-id']}/scorecards/{x['id']}",
            "measured_as": "you (a viewer: your row and column rules apply)" if own else "the workspace",
            **({"newer_data": late} if (late := await scorecards.newer(me(), w["project-id"], goals)) else {}), "goals": [
        {k: g[k] for k in ("name", "model", "measure", "filters", "target", "direction", "margin", "unit", "owner", "due", "value", "state", "overdue", "changed", "note", "error")} | ({"stands_still": True} if g["stands"] else {}) |
        {"history": [[h["day"], h["value"]] for h in g["history"][-60:]]} for g in goals]}


@tool("destroys")
async def save_scorecard(workspace: str, name: str, goals: list[dict], description: str = "") -> dict:
    """Create a scorecard, or replace the goals of the one of that name (a goal of the same name keeps its history). A goal:
    {"name": "Revenue", "model": "<semantic model>", "measure": "revenue", "filters": [{"field": "region", "op": "=", "value": "north"}], "target": 100000,
     "direction": "higher" | "lower", "margin": 10 (% of the target that's still "at risk"), "unit": "$" ("%": the value in percent points, 95; "ratio": a fraction such as a measure's rate, 0.95, shown as 95.0%), "owner": "…", "due": "2026-12-31"};
    without model: filled in with scorecard_check_in. Measured every day at 06:00, and now."""
    w = await _writer(workspace)
    pid = w["project-id"]
    have = next((x["id"] for x in scorecards.list_for(pid) if x["name"].lower() == name.strip().lower()), None)
    n = scorecards.save(pid, have, name, description, goals, me())
    r = await scorecards.refresh(pid, n, me(), me().username)
    return {"id": n, "url": f"{config.PUBLIC_URL}/w/{pid}/scorecards/{n}", **r}


@tool("adds")
async def scorecard_check_in(workspace: str, name: str, goal: str, value: float | None = None, note: str = "") -> dict:
    """Today's value of a goal that isn't measured by a model, and/or a note on any goal."""
    w = await _writer(workspace)
    x = scorecards.find(w["project-id"], name)
    await scorecards.check_in(me(), w["project-id"], x["id"], goal, "" if value is None else value, note)
    return {"checked_in": goal}


@tool("destroys")
async def delete_scorecard(workspace: str, name: str) -> dict:
    """Delete a scorecard (recycle bin: 7 days)."""
    w = await _writer(workspace)
    return {"deleted": recycle.scorecard(w["project-id"], scorecards.find(w["project-id"], name)["id"], me())}


@tool("reads")
async def list_apps(workspace: str, name: str = "") -> dict:
    """Apps (Streamlit) in a workspace, with the address to open each in Studio; with `name`, that app's code too. Viewers and
    readers get each app's name, description and address (what Studio shows them: the running app); its code, usage and
    what it may start, call and write back are for contributors and up."""
    from . import apps, appactions, writeback
    w = await _ws(workspace)
    pid = w["project-id"]
    writer = (await nbstore.access(me(), pid))[1]
    out = []
    for x in apps.list_for(pid):
        if name and x["name"].lower() != name.strip().lower():
            continue
        full = apps.get(pid, x["id"])
        shown = {"name": x["name"], "url": f"{config.PUBLIC_URL}/w/{pid}/apps/{x['id']}",
                 **({"description": full["description"]} if full.get("description") else {})}
        if not writer:
            out.append(shown)
            continue
        u = apps.usage(pid, x["id"]).get(x["id"]) or {"people": 0, "opens": 0}
        out.append({**shown, "updated_by": x["updated_by"],
                    "opened_last_30_days": {"people": u["people"], "times": u["opens"]},
                    **({"may_start": [{"pipeline": g["pipeline"], "who": g["who"], "parameters": g["parameters"]} for g in appactions.allowed(x["id"])]}
                       if appactions.allowed(x["id"]) else {}),
                    **({"may_call": [{"functions": g["functions"], "function": g["function"], "who": g["who"]} for g in appactions.allowed_functions(x["id"])]}
                       if appactions.allowed_functions(x["id"]) else {}),
                    **({"writebacks": back} if (back := writeback.actions(x["id"])) else {}),
                    **({"code": full["code"]} if name else {})})
    return {"apps": out}


@tool("adds")
async def allow_app_pipeline(workspace: str, app: str, pipeline: str | int, who: str = "contributor") -> dict:
    """Let an app start a pipeline of its workspace (workspace admins): its button calls poldrix_app.start_pipeline("<pipeline>",
    {values}). who: "contributor" (contributors and up press it, the default) or "viewer" (everyone who may open the app). The
    run is the workspace's (its identity), with the viewer's name on it; values may only be the pipeline's parameters."""
    from . import appactions
    w = await _ws(workspace)
    a = await _app_named(w["project-id"], app)
    return await appactions.allow(me(), w["project-id"], a["id"], pipeline, who)


@tool("adds")
async def allow_app_function(workspace: str, app: str, functions: str, function: str, who: str = "contributor") -> dict:
    """Let an app call a user data function of its workspace (workspace admins): its button calls
    poldrix_app.call_function("<functions item>", "<function>", {args}) and gets the result. who: "contributor" (contributors
    and up, the default) or "viewer" (everyone who may open the app). It runs as the viewer, like run_function; a function
    can write back to a database connection the workspace lets functions use (let_functions_use_connection). Audited."""
    from . import appactions
    w = await _ws(workspace)
    a = await _app_named(w["project-id"], app)
    return await appactions.allow_function(me(), w["project-id"], a["id"], functions, function, who)


@tool("destroys")
async def disallow_app_function(workspace: str, app: str, functions: str, function: str) -> dict:
    """Stop an app calling a user data function (workspace admins)."""
    from . import appactions
    w = await _ws(workspace)
    a = await _app_named(w["project-id"], app)
    return await appactions.disallow_function(me(), w["project-id"], a["id"], functions, function)


@tool("destroys")
async def disallow_app_pipeline(workspace: str, app: str, pipeline: str | int) -> dict:
    """Stop an app starting a pipeline (workspace admins)."""
    from . import appactions
    w = await _ws(workspace)
    a = await _app_named(w["project-id"], app)
    return await appactions.disallow(me(), w["project-id"], a["id"], pipeline)


@tool("destroys")
async def define_app_writeback(workspace: str, app: str, name: str, kind: str, target: str, who: str = "contributor", approval: bool = False,
                               approvers: list[str] | None = None, max_rows: int = 100, fields: list[str] | None = None, note: str = "") -> dict:
    """As a workspace admin: let an app write rows back to a source system, through kind "function" (target
    "<functions item>.<function>") or "pipeline" (target its name). The target has a parameter `rows` (a list; JSON text for a
    pipeline) and may have idempotency_key, requested_by and approved_by. To write to a database, use a function of the team
    that owns it. who: contributor (and up) or viewer (everyone who opens the app); fields: what every row must have;
    max_rows: at once (1,000 at most). approval: somebody else says yes in Studio first: `approvers` (members' email addresses or
    group names; ask the person who), else the workspace's admins. The app calls poldrix_app.writeback(name, rows, key).
    The same name again changes it."""
    from . import writeback
    w = await _ws(workspace)
    a = await _app_named(w["project-id"], app)
    return await writeback.define(me(), w["project-id"], a["id"], name, kind, target, who, approval, approvers, max_rows, fields, note)


@tool("destroys")
async def remove_app_writeback(workspace: str, app: str, name: str) -> dict:
    """As a workspace admin: remove a write-back from an app; what waits for an answer is closed."""
    from . import writeback
    w = await _ws(workspace)
    a = await _app_named(w["project-id"], app)
    return await writeback.remove(me(), w["project-id"], a["id"], name)


@tool("adds")
async def submit_app_writeback(workspace: str, app: str, name: str, rows: list[dict], idempotency_key: str, note: str = "") -> dict:
    """Ask for a write-back of an app (list_apps with its name shows which it has) for these rows. It always waits: a person
    looks at the rows and approves in Studio, at the `url` you get; there's no tool for that. note: why, for who approves.
    idempotency_key names this change: the same key and rows again give the same request, never a second write."""
    from . import apps, writeback
    w = await _ws(workspace)
    pid = w["project-id"]
    a = await _app_named(pid, app)
    return await writeback.submit(me(), await apps._role(me(), pid), pid, a["id"], name, rows, idempotency_key, note, via="assistant")


@tool("reads")
async def list_app_writeback_requests(workspace: str, app: str = "", status: str = "") -> dict:
    """Write-backs asked for in a workspace, newest first: your own, those you may answer (in Studio), all for an admin.
    status: waiting, running (a pipeline: until its run ends), done, failed, rejected or unclear (Studio stopped halfway, or the pipeline went on after a failed step: look at the source system)."""
    from . import apps, writeback
    w = await _ws(workspace)
    pid = w["project-id"]
    aid = (await _app_named(pid, app))["id"] if app else None
    return {"requests": writeback.requests(me(), await apps._role(me(), pid), pid, aid, status)}


@tool("reads")
async def app_gallery(query: str = "") -> dict:
    """Every app you may open, across all your workspaces (Studio's Apps page), most used first: name, workspace, what it's
    for, how many people opened it in 30 days, its address. query: words that must be in its name, workspace or description."""
    from . import apps
    words = query.lower().split()
    got = [a for a in await apps.gallery(me()) if all(w in f"{a['name']} {a['workspace']} {a['description'] or ''}".lower() for w in words)]
    return {"apps": [{"name": a["name"], "workspace": a["workspace"], **({"description": a["description"]} if a["description"] else {}),
                      "people_last_30_days": a["people"], "url": f"{config.PUBLIC_URL}/w/{a['pid']}/apps/{a['id']}"} for a in got[:200]]}


@tool("destroys")
async def describe_app(workspace: str, name: str, description: str) -> dict:
    """What an app is for, in a sentence (the Apps gallery shows it). Contributors and up."""
    from . import apps
    w = await _writer(workspace)
    pid = w["project-id"]
    x = next((x for x in apps.list_for(pid) if x["name"].lower() == " ".join(name.split()).lower()), None)
    if x is None:
        raise ToolError(f"no app {name!r} in {w['project-name']}")
    apps.describe(pid, x["id"], description, me().username)
    return {"name": x["name"], "description": apps.get(pid, x["id"])["description"]}


@tool("reads")
async def app_packages() -> dict:
    """What apps may import: the apps image's packages, and the ones platform admins approved (ready, installing or failed,
    with why)."""
    from . import apppackages
    me()
    b = apppackages.base()
    return {"image": {k: v for k, v in sorted((b.get("packages") or {}).items()) if k.lower() in ("streamlit", "pandas", "numpy", "altair", "plotly", "pyarrow")},
            "approved": [{"name": p["name"], "version": p["version"], "import": p["modules"], "state": {"ok": "ready"}.get(p["status"], p["status"]),
                          **({"error": p["error"]} if p["error"] else {})} for p in apppackages.approved()]}


@tool("adds")
async def approve_app_package(name: str, version: str = "") -> dict:
    """Approve a PyPI package for apps (platform admins): Studio installs it (wheels only), tries it in the apps sandbox,
    then apps and the AI builder may import it. It runs in the background: app_packages shows when it's ready."""
    from . import apppackages
    if me().kind != "admin":
        raise ToolError("platform admins approve packages for apps")
    try:
        p = apppackages.approve(name, version, me().name or me().username)
    except ApiError as e:
        raise ToolError(str(e)) from None
    return {"name": p["name"], "state": "installing"}


@tool("destroys")
async def remove_app_package(name: str) -> dict:
    """Take an approved package away from apps (platform admins); apps that import it stop working."""
    from . import apppackages
    if me().kind != "admin":
        raise ToolError("platform admins approve packages for apps")
    try:
        apppackages.remove(name)
    except ApiError as e:
        raise ToolError(str(e)) from None
    return {"removed": name}


@tool("reads")
async def function_packages() -> dict:
    """What user data functions may import: the functions image's packages, and the ones platform admins approved for
    functions (ready, installing or failed, with why). A list of its own: apps' packages (app_packages) aren't in it."""
    from . import apppackages
    me()
    b = apppackages.base("functions")
    return {"image": {k: v for k, v in sorted((b.get("packages") or {}).items()) if k.lower() in ("pandas", "numpy", "python-dateutil", "pydantic")},
            "approved": [{"name": p["name"], "version": p["version"], "import": p["modules"], "state": {"ok": "ready"}.get(p["status"], p["status"]),
                          **({"error": p["error"]} if p["error"] else {})} for p in apppackages.approved("functions")],
            "network": "none: functions still can't reach the internet, whatever they import"}


@tool("adds")
async def approve_function_package(name: str, version: str = "") -> dict:
    """Approve a PyPI package for user data functions (platform admins): Studio installs it (wheels only, pinned to the
    functions image's versions), tries a function that imports it in the functions sandbox, then functions may import it.
    It runs in the background: function_packages shows when it's ready."""
    from . import apppackages
    if me().kind != "admin":
        raise ToolError("platform admins approve packages for functions")
    try:
        p = apppackages.approve(name, version, me().name or me().username, "functions")
    except ApiError as e:
        raise ToolError(str(e)) from None
    return {"name": p["name"], "state": "installing"}


@tool("destroys")
async def remove_function_package(name: str) -> dict:
    """Take an approved package away from user data functions (platform admins); functions that import it fail."""
    from . import apppackages
    if me().kind != "admin":
        raise ToolError("platform admins approve packages for functions")
    try:
        apppackages.remove(name, "functions")
    except ApiError as e:
        raise ToolError(str(e)) from None
    return {"removed": name}


@tool("destroys")
async def save_app(workspace: str, name: str, code: str) -> dict:
    """Create an app, or replace the code of the one of that name, and publish it (everyone who opens it gets this; read
    app_guidelines and follow them, and test_app first: an app that breaks the safety checks is refused):
    a Streamlit app.py, e.g.
      import streamlit as st, poldrix_app
      df = poldrix_app.sql("SELECT region, count(*) AS n FROM <lakehouse>.dbo.orders GROUP BY 1")
      st.bar_chart(df, x="region", y="n")
    poldrix_app.sql runs one SELECT/WITH/VALUES on the workspace's lakehouses as the person viewing the app, 50,000 rows
    at most; poldrix_app.viewer() says who that is. Streamlit, pandas, Altair, Plotly, and what app_packages lists as
    approved; no network.
    Everyone with a role in the workspace (viewers too) opens it from its page in Studio."""
    from . import apps
    w = await _writer(workspace)
    pid = w["project-id"]
    have = next((x["id"] for x in apps.list_for(pid) if x["name"].lower() == " ".join(name.split()).lower()), None)
    n = await apps.save(me(), pid, have, name, code)
    return {"id": n, "url": f"{config.PUBLIC_URL}/w/{pid}/apps/{n}"}


@tool("reads")
async def app_guidelines(workspace: str = "") -> dict:
    """The company's rules for apps, set by platform admins: read them before writing an app and follow them. "safety" comes
    first: every app follows it whatever was asked (when a request conflicts, build the closest app that follows it and say
    what was left out). "guidelines" is the look and feel all apps share. "checked" is what try-outs report and publishing
    refuses, whoever wrote the code. workspace: also its brand (its domain's: name, colours, chart palette, the brand's rules
    for reports and numbers; null without one), which its apps carry: `b = poldrix_app.brand()` gives it in the app (None without
    one), `st.logo(b["logo"], icon_image=b["icon"])` when b["logo"], `alt.Scale(range=b["palette"])` for several series."""
    from . import appguides, brands
    me()
    b = None
    if workspace.strip():
        b = brands.public(brands.of_workspace((await _ws(workspace))["project-id"]))
    return {"safety": appguides.get("safety"), "guidelines": appguides.get("guidelines"), "theme": appguides.theme(),
            "brand": b, **({"brand_theme": brands.streamlit_theme(b)} if b else {}),
            "checked": {"no_imports": sorted(appguides.BANNED_MODULES), "no_calls": sorted(appguides.BANNED_CALLS),
                        "also": ["os.system, os.popen, os.environ, os.getenv", "Streamlit components", "unsafe_allow_html with text that isn't fixed",
                                 "addresses outside the platform"]}}


@tool("reads")
async def test_app(workspace: str, code: str = "", name: str = "", detail: bool = False) -> dict:
    """Run an app once, headless (Streamlit's AppTest), in the apps sandbox, as you, on your data: what it showed (titles; counts of
    charts, metrics, tables, filters) and what failed (exceptions with app.py's line, errors it showed). Give `code` (an app.py
    you're writing) or `name` (that app's draft, else what's published). Use it before save_app.
    detail=true also returns what each element showed, in order: metric labels and values, texts, each table's column labels and
    formats with its first rows as displayed (a Styler's formatting applied), each chart's title, marks and axis formats; for reviewing
    labels and number formats without a browser."""
    from . import apps
    w = await _ws(workspace)
    pid = w["project-id"]
    if not code and name:
        x = next((x for x in apps.list_for(pid) if x["name"].lower() == name.strip().lower()), None)
        if not x:
            raise ApiError(f"No app called {name}.")
        full = apps.get(pid, x["id"])
        code = full["draft"] or full["code"]
    t = await apps.test(me(), pid, code, 60, detail=detail)
    return {**t, "summary": apps.summary(t)}


@tool("destroys")
async def delete_app(workspace: str, name: str) -> dict:
    """Delete an app (recycle bin: 7 days); its open sessions end."""
    from . import apps
    w = await _writer(workspace)
    pid = w["project-id"]
    x = next((x for x in apps.list_for(pid) if x["name"].lower() == name.strip().lower()), None)
    if not x:
        raise ApiError(f"No app called {name}.")
    return {"deleted": await recycle.app(pid, x["id"], me())}


@tool("reads")
async def list_functions(workspace: str, name: str = "") -> dict:
    """User data functions: Python functions to call from pipelines, notebooks and here; with `name`, that item's source too."""
    w = await _ws(workspace)
    return {"functions": [{"name": x["name"], "functions": x["functions"], **({"source": x["source"]} if x["name"] == name else {})}
                          for x in udf.list_for(w["project-id"]) if not name or x["name"] == name]}


@tool("destroys")
async def save_functions(workspace: str, name: str, source: str) -> dict:
    """Create an item of user data functions, or replace the one of that name: a Python file, e.g.
      import fabric.functions as fn
      udf = fn.UserDataFunctions()
      @udf.function()
      def add_order(customer: str, amount: float) -> str:
          udf.sql("INSERT INTO gold.orders VALUES (?, ?)", [customer, amount], lakehouse="<lh>")
          return "added"
    udf.sql (list of dicts) and udf.df (DataFrame) run one SELECT/INSERT/UPDATE/DELETE/MERGE as the caller, on this workspace's lakehouses
    only (reading through them what's shared with it, e.g. its product subscriptions' views). A database connection of the workspace (Postgres, MySQL/MariaDB, SQL Server) that a workspace admin let functions use
    (let_functions_use_connection): @udf.connection(argName="db", alias="<connection>") above the function gives it as an argument:
    db.sql("SELECT … WHERE id = ?", [id]) (list of dicts), db.execute("UPDATE …", [..]) (rows changed), or Fabric's
    db.connect().cursor().execute(…); Studio runs each statement with the connection's login, for whoever calls (write-back).
    pandas, numpy, pydantic, and what function_packages lists as approved; no network; 1 GB, 120 s, 1 MB result.
    raise fn.UserThrownError("…") to fail with a message. "problems": imports of what isn't installed (a call would fail)."""
    w = await _writer(workspace)
    have = next((x["id"] for x in udf.list_for(w["project-id"]) if x["name"] == name.strip().lower()), None)
    n = udf.save(w["project-id"], have, name, source, me())
    bad = udf.problems(source)
    return {"id": n, "url": f"{config.PUBLIC_URL}/w/{w['project-id']}/functions/{n}", "functions": udf.get(w["project-id"], n)["functions"],
            **({"problems": bad} if bad else {})}


@tool("destroys")
async def run_function(workspace: str, name: str, function: str, parameters: dict | None = None) -> dict:
    """Call a user data function as you: {"result" or "error", "log", "ms"}."""
    w = await _ws(workspace)
    from . import writeback
    await writeback.not_directly(me(), w["project-id"], x := udf.find(w["project-id"], name), function)
    return await udf.run(me(), w["project-id"], x, function, parameters, "mcp")


@tool("destroys")
async def delete_functions(workspace: str, name: str) -> dict:
    """Delete an item of user data functions (recycle bin: 7 days)."""
    w = await _writer(workspace)
    return {"deleted": recycle.function(w["project-id"], udf.find(w["project-id"], name)["id"], me())}


def _agent(pid: str, agent: str | int) -> dict:
    from . import agents
    hits = [a for a in agents.list_for(pid) if str(a["id"]) == str(agent) or a["name"].lower() == str(agent).strip().lower()]
    if len(hits) != 1:
        raise ToolError(f"no single data agent {agent!r} (list_data_agents)")
    return hits[0]


@tool("reads")
async def ask_data_agent(workspace: str, agent: str | int, question: str, messages: list[dict] | None = None, certified_only: bool | None = None) -> dict:
    """Ask a data agent (its id or name) in plain language: its answer, the queries it ran as you with their rows, and provenance
    (certification status, disclosed assumptions, and 1-click drill-through URLs to inspect underlying rows). certified_only=True: answer this
    question from certified sources only (it can't turn the agent's own setting off). messages: the conversation so far, [{"role": "user"|"assistant", "content": "…"}]."""
    from . import agents, aiconfig
    w = await _ws(workspace)
    a = _agent(w["project-id"], agent)
    if not aiconfig.allowed(me()):
        raise ToolError("AI isn't available to you (a platform admin sets that up in Configuration › AI)")
    if not question.strip():
        raise ToolError("ask something")
    answer, queries, provenance = "", [], {}

    async def go():
        nonlocal answer, provenance
        import inspect
        msgs = [m for m in messages or [] if isinstance(m, dict)]
        stream = (agents.ask(me(), w["project-id"], a, question, msgs, certified_only=certified_only, via="mcp")
                  if "via" in inspect.signature(agents.ask).parameters
                  else agents.ask(me(), w["project-id"], a, question, msgs))
        async for line in stream:
            e = json.loads(line)
            if e["t"] == "text":
                answer += e["v"]
            elif e["t"] == "tool":
                answer = ""
            elif e["t"] == "replace":                   # (the answer, written again: it had corrected itself)
                answer = e["v"]
            elif e["t"] == "query":
                q = {**{k: e[k] for k in ("sql", "columns", "error", "warning", "certified", "uncertified_tables", "assumptions") if k in e},
                     "rows": (e.get("rows") or [])[:50]}
                if e.get("drill_through"):
                    q["drill_through"] = {**e["drill_through"], "url": f"{config.PUBLIC_URL}{e['drill_through']['url']}"}
                queries.append(q)
            elif e["t"] == "done" and e.get("provenance"):
                p = dict(e["provenance"])
                p["drill_through"] = [{**d, "url": f"{config.PUBLIC_URL}{d['url']}"} for d in p.get("drill_through") or []]
                provenance = p
            elif e["t"] == "error":
                raise ToolError(e["v"])
    try:
        await asyncio.wait_for(go(), 55)                  # (MCP clients give up after about a minute)
    except asyncio.TimeoutError:
        raise ToolError("the model took longer than 55 s: ask again, or something narrower") from None
    return {"answer": answer, "queries": queries, **({"provenance": provenance} if provenance else {})}


@tool("destroys")
async def delete_data_agent(workspace: str, agent: str | int) -> dict:
    """Delete a data agent, by id or name (recycle bin: 7 days)."""
    w = await _writer(workspace)
    return {"deleted": recycle.agent(w["project-id"], _agent(w["project-id"], agent)["id"], me())}


@tool("destroys")
async def delete_query(workspace: str, query_id: int) -> dict:
    """Delete a saved query (recycle bin: 7 days)."""
    w = await _writer(workspace)
    recycle.query(w["project-id"], query_id, me())
    return {"deleted": query_id}


# ── reports (Superset) ──────────────────────────────────────────────────
VIZ_HELP = """Common viz_type + params (metric = {"expressionType": "SIMPLE", "column": {"column_name": "<col>"},
"aggregate": "SUM"|"AVG"|"COUNT"|"MAX"|"MIN"|"COUNT_DISTINCT", "label": "<label>"}; column names lowercase):
- "big_number_total" / "big_number" (sparkline when x_axis set): {"metric": M, "subheader": "...", "compare_lag": 1, "compare_suffix": "vs prior", "invert_delta_color": false, "kpi_target": 100000, "conditional_formatting": [{"operator": "<", "targetValue": 0, "colorScheme": "#dc2626"}]}
- "pie": {"groupby": ["<col>"], "metric": M, "donut": true, "label_type": "key_percent"|"key_value"|"percent"|"value"|"key", "other_bucket": true}
- "funnel": {"groupby": ["<stage_col>"], "metric": M, "show_values": true, "x_axis_sort_asc": false}
- "gauge": {"metric": M, "gauge_min": 0, "gauge_max": 100, "gauge_target": 90, "y_axis_format": ".1%"}
- "treemap": {"groupby": ["<parent_col>", "<child_col>"], "metric": M, "y_axis_format": "$,.0f"}
- "echarts_timeseries_line" / "echarts_timeseries_bar" / "echarts_area" / "combo" (Bar + Line dual-axis):
   {"x_axis": "<col>", "metrics": [M, ...], "time_grain_sqla": "P1D"|"P1W"|"P1M"|"P3M"|"P1Y",
    "groupby": ["<series col>"], "series_limit": 10, "orientation": "horizontal", "stack": "Stack"|"percent", "logAxis": true, "drill_down": true,
    "x_order": [...], "x_axis_title": "...", "y_axis_title": "...", "y_axis_2_title": "...", "y_axis_2_format": ".1%",
    "legendOrientation": "bottom"|"top"|"right", "show_legend": true,
    "series_config": {"<series>": {"type": "bar"|"line", "yAxisIndex": 0|1, "color": "#2563eb", "d3NumberFormat": ".1%"}},
    "reference_lines": [{"value": 500000|"avg"|"median", "label": "Target", "color": "#dc2626", "style": "dashed"|"solid"|"dotted"},
      {"axis": "x", "value": "2020-03-15"|"<category>", "label": "Lockdown"}],   (an event on the X axis; horizontal bars: "axis": "y")
    "annotations": [{"x": "2021-06-01"|"<category>", "y": 60, "label": "Peak", "label_x": "2022-01-01", "label_y": 80}]}   (label_x/label_y: the label away from its point)
  Range (from the first metric to the second per x, with the change): a bar with "dumbbell_mode": true, "dumbbell_labels": ["2015", "2025"], "y_axis_suffix": "%", "x_min", "x_max"
  Every drawn chart: "source_note": "Source: ...", "canvas_theme": "obsidian" (dark), "subtitle"
- "scatter" / "echarts_timeseries_scatter": {"x_axis": "<col>", "metrics": [M], "groupby": ["<col>"]}
  or numeric X-vs-Y / Bubble / High-Density (up to 50k rows): {"scatter_mode": "xy", "scatter_raw": true, "entity": "<point_col>", "groupby": ["<color_col>"], "x_metric": M1|"<col>" (scatter_raw: column names, one point per row), "y_metric": M2|"<col>", "size_metric": M3, "point_size": 2.8, "point_opacity": 0.55, "annotations": [{"x": 2007, "y": 985, "label": "..."}]}
- "table": {"query_mode": "aggregate", "groupby": [...], "metrics": [M], "order_desc": true, "row_limit": 20, "show_totals": true, "show_header": true (false: no column headings; one value alone becomes a plain text),
   "show_cell_bars": false, "column_config": {"<col>": {"label": "Display Name", "d3NumberFormat": "$,.0f", "horizontalAlign": "right", "visible": true, "totalAgg": "sum"|"avg"|"min"|"max"|"none"}},
   "conditional_formatting": [{"column": "<col>", "operator": "<", "targetValue": 0.15, "colorScheme": "#dc2626", "target": "bg"|"text"}]}
  or {"query_mode": "raw", "all_columns": [...], "order_by_cols": ["[\\"<col>\\", false]"], "row_limit": 100}
- "pivot_table_v2": {"groupbyRows": ["<row_col>"], "groupbyColumns": ["<col_col>"], "metrics": [M], "show_totals": true, "pivot_heatmap": true}
- "heatmap_v2": {"all_columns_x": "<x>", "all_columns_y": "<y>", "metric": M, "show_values": true, "heatmap_ramp": "teal"|"magma"|"amber_crimson"|"diverging"|"viridis", "heatmap_min": 0, "heatmap_max": 100, "heatmap_center": 0, "heatmap_suffix": "%", "heatmap_decimals": 1, "x_order": [...], "y_order": [...], "y_axis_format": ".1%"}
- "markdown": {"markdown": "## Heading\\n- Bullet", "section_header": false}
Metrics can be SQL: {"expressionType": "SQL", "sqlExpression": "SUM(profit)/NULLIF(SUM(revenue), 0)", "label": "Margin"}.
Filters: "adhoc_filters": [{"expressionType": "SIMPLE", "subject": "<col>", "operator": "=="|"IN"|">", "comparator": ..., "clause": "WHERE"}] or SQL WHERE.
Cross-filter opt-out: "ignore_cross_filters": true, "ignore_slicers": true. No subqueries in filters or metrics."""


async def _no_reader(pid: str):
    """Readers don't open the workspace's reports, here as in Studio (web/report_page.py)."""
    from . import dataroles
    if await dataroles.role_of(me(), pid) == "reader":
        raise ToolError("readers don't open the workspace's reports: ask an admin for the viewer role")


async def _report(pid: str, report: str | int) -> dict:
    await _no_reader(pid)
    linked = rpt.linked(pid)
    for r in linked:
        if str(r["dashboard_id"]) == str(report) or r["title"].lower() == str(report).strip().lower():
            return r
    raise ToolError(f"no report {report!r} in this workspace")


@tool("reads")
async def list_reports(workspace: str) -> dict:
    """Reports of a workspace, with their charts."""
    from . import nativereports as nr
    w = await _ws(workspace)
    await _no_reader(w["project-id"])
    linked = rpt.linked(w["project-id"])
    has_superset = any(not nr.is_native(r["dashboard_id"]) for r in linked)
    out = []
    if has_superset:
        async with rpt.Superset(me()) as sc:
            for r in linked:
                did = r["dashboard_id"]
                if nr.is_native(did):
                    charts = [{"id": c["id"], "name": c["name"], "viz_type": c["viz_type"], "table": c["table_ref"]}
                              for c in nr.list_charts(did)]
                else:
                    try:
                        charts = await sc.charts(did)
                    except ApiError:
                        charts = []
                out.append({"report_id": did, "title": r["title"], "charts": charts,
                            "url": f"{config.PUBLIC_URL}/w/{w['project-id']}/report/{did}"})
    else:
        for r in linked:
            did = r["dashboard_id"]
            charts = [{"id": c["id"], "name": c["name"], "viz_type": c["viz_type"], "table": c["table_ref"]}
                      for c in nr.list_charts(did)]
            out.append({"report_id": did, "title": r["title"], "charts": charts,
                        "url": f"{config.PUBLIC_URL}/w/{w['project-id']}/report/{did}"})
    return {"reports": out, "viz_help": VIZ_HELP}


@tool("reads")
async def get_report(workspace: str, report: str | int) -> dict:
    """Full native report definition: every chart's id, name, viz_type, table_ref, params, grid layout rows, and settings (slicers, pages, label_colors)."""
    from . import nativereports as nr
    w = await _ws(workspace)
    r = await _report(w["project-id"], report)
    did = r["dashboard_id"]
    if not nr.is_native(did):
        raise ToolError("get_report returns full chart specs for native reports; use list_reports for legacy Superset reports")
    return nr.report_spec_for_ui(did, w["project-id"])


@tool("adds")
async def set_report_filters(workspace: str, report: str | int, filters: list[dict]) -> dict:
    """Configure interactive slicers above a native report: each item is {"table": "lh.schema.tbl", "column": "col", "label": "Region", "type": "multi_select"|"date_range"}."""
    from . import nativereports as nr
    w = await _writer(workspace)
    r = await _report(w["project-id"], report)
    did = r["dashboard_id"]
    if not nr.is_native(did):
        raise ToolError("set_report_filters works on native reports")
    cleaned = []
    for f in filters or []:
        if not isinstance(f, dict) or not f.get("table") or not f.get("column"):
            continue
        cleaned.append({
            "table": str(f["table"]).strip(),
            "column": str(f["column"]).strip(),
            "label": str(f.get("label") or f["column"]).strip(),
            "type": str(f.get("type") or "multi_select").strip(),
        })
    nr.set_settings(did, {"filters": cleaned})
    return {"report_id": did, "filters": cleaned}


@tool("adds")
async def create_report(workspace: str, title: str) -> dict:
    """Create a report in the workspace; add charts with add_chart."""
    from . import nativereports as nr
    w = await _writer(workspace)
    title = title.strip()
    if any(r["title"].lower() == title.lower() for r in rpt.linked(w["project-id"])):
        raise ToolError(f"this workspace already has a report called {title!r}")
    if nr.use_native():
        from . import brands
        dash_id = nr.create_report(w["project-id"], title, me())
        b = brands.of_workspace(w["project-id"])
        extra = {"brand": {"name": b["name"], "palette": b["palette"], "rules": b["rules"]}} if b else {}
        return {"report_id": dash_id, "title": title,
                "url": f"{config.PUBLIC_URL}/w/{w['project-id']}/report/{dash_id}", "viz_help": VIZ_HELP, **extra}
    async with rpt.Superset(me()) as sc:
        dash_id = await sc.create_dashboard(title)
    rpt.link(w["project-id"], dash_id, title, me())
    from . import brands
    await brands.brand_new_report(w["project-id"], dash_id)
    return {"report_id": dash_id, "title": title,
            "url": f"{config.PUBLIC_URL}/w/{w['project-id']}/report/{dash_id}", "viz_help": VIZ_HELP}


@tool("adds", doc_extra=VIZ_HELP)
async def add_chart(workspace: str, report: str | int, lakehouse: str, schema: str, table: str, name: str,
                    viz_type: str, params: dict) -> dict:
    """Add a chart on a lakehouse table/view to a report. Its query runs once first: a chart that can't run isn't kept
    (the error says why and what to do, e.g. a wrong column, or a subquery in a filter: chart a view instead); one that
    runs returns check = rows and a sample (0 rows is fine). Live, straight on the workspace's eventhouse
    (seconds behind): lakehouse "eventhouse:live", schema "public", table = a table or materialized view there."""
    from . import nativereports as nr
    if (sub := rpt.subquery_in(params)) is not None:
        raise ToolError(f"not added: {sub[:200]!r} has a subquery, and {rpt.SUBQUERY_HINT}")
    w = await _writer(workspace)
    r = await _report(w["project-id"], report)
    live = lakehouse == "eventhouse:live"
    is_md = viz_type in ("markdown", "note")
    if not is_md:
        if not live:
            await _lh(lakehouse)
        elif schema != "public" or table not in await rt.relations(w["project-id"]):
            raise ToolError(f"no {schema}.{table} in this workspace's eventhouse")
    if nr.is_native(r["dashboard_id"]):
        table_ref = "" if is_md else (f"{rpt.LIVE}.public.{table}" if live else f"{lakehouse}.{schema}.{table}")
        if wrong := nr.look_problem(params):
            raise ToolError(f"not added: {wrong}")
        params, note = _whole_time_axis(viz_type, params)
        if not is_md:
            check = await nr.validate_chart_query(me(), w["project-id"], table_ref, viz_type, params)
            if check.get("error"):
                raise ToolError(f"not added: the chart's query failed: {await _why_not(w['project-id'], check, table_ref, live)}")
            await _sample_leaves(w["project-id"], check, table_ref, live)
        else:
            check = {"rows": 0, "sample": [], "error": None}
        chart_id = nr.create_chart(r["dashboard_id"], name, viz_type, table_ref, params)
        return {"chart_id": chart_id, "report_id": r["dashboard_id"], "check": check,
                **({"note": note} if note else {})}
    async with rpt.Superset(me()) as sc:
        ds = await sc.ensure_dataset(f"{rpt.LIVE}:{w['project-id']}" if live else lakehouse, schema, table)
        rpt.remember_dataset(w["project-id"], ds, lakehouse, schema, table)
        if not live and semantic.measures_of(lakehouse, schema, table):
            await semantic.give(me(), ds, lakehouse, schema, table)
        params, note = _whole_time_axis(viz_type, params)
        chart_id = await sc.create_chart(name, viz_type, ds, r["dashboard_id"], params)
        try:
            check = await sc.chart_data(chart_id)
        except ApiError as e:          # (Superset answers a failing query with a 400, a refused one with a 403)
            check = {"error": str(e)}
        except httpx.TimeoutException:  # (slow, not broken: kept)
            check = {"status": "saved, validation incomplete",
                     "note": "the check query took over a minute: the chart is kept, unchecked; open the report to see whether it loads"}
        except rpt.OAuth2Needed:       # (this person's first: asked, without leaving the chart behind)
            await sc.delete("chart", chart_id)
            raise
        if check.get("error"):         # (a chart that can't run isn't left on the report: not added, and why)
            await sc.delete("chart", chart_id)
            raise ToolError(f"not added: the chart's query failed: {await _why_not(w['project-id'], check, f'{lakehouse}.{schema}.{table}', live)}")
        await _sample_leaves(w["project-id"], check, f"{lakehouse}.{schema}.{table}", live)
        try:                           # next to the other charts, not a row of its own
            await sc.place_charts(r["dashboard_id"])
        except ApiError:
            pass
    return {"chart_id": chart_id, "report_id": r["dashboard_id"], "dataset_id": ds, "check": check,
            **({"note": note} if note else {})}


@tool("adds")
async def update_chart(workspace: str, report: str | int, chart_id: int, name: str = "",
                       viz_type: str = "", params: dict | None = None) -> dict:
    """Update an existing chart on a native report in place (title, chart type, or params) without deleting and recreating it."""
    from . import nativereports as nr
    w = await _writer(workspace)
    r = await _report(w["project-id"], report)
    if not nr.is_native(r["dashboard_id"]):
        raise ToolError("update_chart works on native reports; for legacy Superset reports delete and re-add the chart")
    cur = nr.get_chart(r["dashboard_id"], chart_id)
    if cur is None:
        raise ToolError("that chart isn't on this report")
    if wrong := nr.look_problem(params or {}):
        raise ToolError(f"not updated: {wrong}")
    new_viz = viz_type.strip() or cur["viz_type"]
    new_params = {**cur["params"], **params} if isinstance(params, dict) else cur["params"]
    if (sub := rpt.subquery_in(new_params)) is not None:
        raise ToolError(f"not updated: {sub[:200]!r} has a subquery, and {rpt.SUBQUERY_HINT}")
    if new_viz not in ("markdown", "note") and cur["table_ref"]:
        check = await nr.validate_chart_query(me(), w["project-id"], cur["table_ref"], new_viz, new_params)
        if check.get("error"):
            raise ToolError("not updated: the chart's query failed: "
                            + await _why_not(w["project-id"], check, cur["table_ref"], cur["table_ref"].startswith(f"{rpt.LIVE}.")))
        await _sample_leaves(w["project-id"], check, cur["table_ref"], cur["table_ref"].startswith(f"{rpt.LIVE}."))
    else:
        check = {"rows": 0, "sample": [], "error": None}
    updated = nr.update_chart(r["dashboard_id"], chart_id, name=name.strip() or None, viz_type=new_viz, params=new_params)
    return {"chart_id": updated["id"], "report_id": r["dashboard_id"], "name": updated["name"],
            "viz_type": updated["viz_type"], "check": check}


TIME_LIMIT = 10000


def _whole_time_axis(viz_type: str, params: dict) -> tuple[dict, str]:
    """A chart over time shows every period: Superset orders a time series by its metric before the row limit, so a
    small row_limit keeps the busiest periods and drops the quiet ones (a monthly chart missing whole years)."""
    lim = params.get("row_limit")
    timed = viz_type.startswith("echarts_timeseries") or viz_type in ("echarts_area", "combo")
    if not (timed and params.get("x_axis") and params.get("time_grain_sqla") and lim and int(lim) < TIME_LIMIT):
        return params, ""
    return ({**params, "row_limit": TIME_LIMIT},
            f"row_limit {lim} raised to {TIME_LIMIT}: on a time axis it would keep only the {lim} periods with the largest "
            "values and leave the others out. To show a recent stretch, filter on time; for the top series, series_limit.")


@tool("destroys")
async def delete_chart(workspace: str, report: str | int, chart_id: int) -> dict:
    """Delete a chart from a report."""
    from . import nativereports as nr
    w = await _writer(workspace)
    r = await _report(w["project-id"], report)
    if nr.is_native(r["dashboard_id"]):
        if not nr.delete_chart(r["dashboard_id"], chart_id):
            raise ToolError("that chart isn't on this report")
        return {"deleted": chart_id}
    async with rpt.Superset(me()) as sc:
        if chart_id not in {c["id"] for c in await sc.charts(r["dashboard_id"])}:
            raise ToolError("that chart isn't on this report")
        await sc.delete("chart", chart_id)
    return {"deleted": chart_id}


@tool("adds")
async def move_chart(workspace: str, report: str | int, chart_id: int, row: int, position: int = 0) -> dict:
    """Move a chart to another row of a report: row 1 = the top row of charts (one more than there are: a new row at the bottom),
    position = before the chart at that place in the row (1-based; 0 = at the end). Charts that no longer fit in the row's 12
    columns move to a new row just below it; a row left empty goes. With resize_chart: any layout."""
    from . import nativereports as nr
    w = await _writer(workspace)
    r = await _report(w["project-id"], report)
    if nr.is_native(r["dashboard_id"]):
        if nr.get_chart(r["dashboard_id"], chart_id) is None:
            raise ToolError("that chart isn't on this report")
        try:
            pos = nr.move_chart(r["dashboard_id"], chart_id, row, position)
        except ValueError as e:
            raise ToolError(str(e))
    else:
        async with rpt.Superset(me()) as sc:
            if chart_id not in {c["id"] for c in await sc.charts(r["dashboard_id"])}:
                raise ToolError("that chart isn't on this report")
            try:
                pos = await sc.move_chart(r["dashboard_id"], chart_id, row, position)
            except ValueError as e:
                raise ToolError(str(e))
    rows = [[pos[c]["meta"]["chartId"] for c in pos[k]["children"]] for k in pos["GRID_ID"]["children"] if pos.get(k, {}).get("type") == "ROW"]
    return {"report_id": r["dashboard_id"], "chart_id": chart_id, "rows": rows}


@tool("adds")
async def resize_chart(workspace: str, report: str | int, chart_id: int, width: int, height: int = 0) -> dict:
    """A chart's size on a report: width in columns of 12 (charts start at 4, three to a row), height in grid
    units (charts start at 50; 0 = unchanged). Charts after it that no longer fit move to a row just below."""
    from . import nativereports as nr
    w = await _writer(workspace)
    r = await _report(w["project-id"], report)
    if nr.is_native(r["dashboard_id"]):
        if nr.get_chart(r["dashboard_id"], chart_id) is None:
            raise ToolError("that chart isn't on this report")
        try:
            pos = nr.resize_chart(r["dashboard_id"], chart_id, width, height)
        except ValueError as e:
            raise ToolError(str(e))
    else:
        async with rpt.Superset(me()) as sc:
            if chart_id not in {c["id"] for c in await sc.charts(r["dashboard_id"])}:
                raise ToolError("that chart isn't on this report")
            try:
                pos = await sc.resize_chart(r["dashboard_id"], chart_id, width, height)
            except ValueError as e:
                raise ToolError(str(e))
    rows = [[pos[c]["meta"]["chartId"] for c in pos[k]["children"]] for k in pos["GRID_ID"]["children"] if pos.get(k, {}).get("type") == "ROW"]
    return {"report_id": r["dashboard_id"], "chart_id": chart_id, "width": max(1, min(width, rpt.GRID_COLUMNS)), "rows": rows}


@tool("adds")
async def set_report_refresh(workspace: str, report: str | int, seconds: int) -> dict:
    """Auto-refresh a report every N seconds (0 = off), for real-time dashboards: 2-5 s suits live charts (add_chart on "eventhouse:live")."""
    from . import nativereports as nr
    w = await _writer(workspace)
    r = await _report(w["project-id"], report)
    if nr.is_native(r["dashboard_id"]):
        nr.set_refresh(r["dashboard_id"], seconds)
        return {"report_id": r["dashboard_id"], "refresh_seconds": max(0, min(seconds, 86400))}
    async with rpt.Superset(me()) as sc:
        await sc.set_refresh(r["dashboard_id"], max(0, min(seconds, 86400)))
    return {"report_id": r["dashboard_id"], "refresh_seconds": seconds}


@tool("reads")
async def list_report_subscriptions(workspace: str, report: str | int) -> dict:
    """Who gets a report by email, as a picture or PDF, and when (each recipient gets it opened as them)."""
    w = await _ws(workspace)
    r = await _report(w["project-id"], report)
    return {"subscriptions": [{"id": s["pipeline_id"], "to": json.loads(s["recipients"]), "format": s["format"], "note": s["note"], "owner": s["owner"],
                               "when": pl.trigger_lines(s["pipeline"])} for s in subs.list_for(w["project-id"], r["dashboard_id"])],
            "you_allowed_it": subs.granted(me().sub),
            "allow_at": f"{config.PUBLIC_URL}/w/{w['project-id']}/report/{r['dashboard_id']}/subscriptions"}


async def _not_sent_to(pid: str, to: str, app: bool = False) -> list[str]:
    """Who won't get a subscription as things are, and why (each recipient gets it opened as them: subs.plan)."""
    try:
        return (await subs.plan(pid, to, me().sub, app))[1]
    except Exception:                                     # noqa: BLE001 — the run says so then
        return []


@tool("destroys")
async def save_report_subscription(workspace: str, report: str | int, to: str, schedule: str, format: str = "png", note: str = "", id: int = 0) -> dict:
    """Email a report on a schedule (5-field cron, in the platform's time zone: PIPELINES_TIMEZONE; UTC unless the installation sets another) to members of the workspace (comma-separated): format "png" or "pdf".
    It's opened as each recipient (what they may see, not what you see), which each allows once in a browser (allow_at of
    list_report_subscriptions; you too); not_sent_to: who gets nothing as things are, and why. id: change one of yours.
    Viewers subscribe themselves only (to = their own address), at most hourly, 5 at most. Send now: run_pipeline with
    the returned id; remove: delete_pipeline (contributors) or the subscriptions page."""
    w = await _ws(workspace)
    from . import dataroles
    if await dataroles.is_reader(me(), w["project-id"]):
        raise ToolError("readers (data access roles) don't get reports or apps by email: ask a contributor")
    writer = (await nbstore.access(me(), w["project-id"]))[1]
    r = await _report(w["project-id"], report)
    try:
        n = await subs.save(me(), w["project-id"], r["dashboard_id"], r["title"], to, format, schedule, note, id or None, writer=writer)
    except rpt.OAuth2Needed as e:
        raise ToolError(f"Superset needs your permission once to open reports as you: authorize at {e.url} in a browser, then try again") from None
    left = await _not_sent_to(w["project-id"], to)
    return {"id": n, "report": r["title"], "to": to, "schedule": schedule, **({"not_sent_to": left} if left else {})}


async def _app_named(pid: str, name: str) -> dict:
    from . import apps
    x = next((x for x in apps.list_for(pid) if x["name"].lower() == " ".join(str(name).split()).lower()), None)
    if x is None:
        raise ToolError(f"no app {name!r} in this workspace (list_apps)")
    return x


@tool("reads")
async def list_app_subscriptions(workspace: str, app: str) -> dict:
    """Who gets a snapshot of an app by email (a picture or PDF of it as each recipient sees it), and when."""
    w = await _ws(workspace)
    x = await _app_named(w["project-id"], app)
    return {"subscriptions": [{"id": s["pipeline_id"], "to": json.loads(s["recipients"]), "format": s["format"], "note": s["note"], "owner": s["owner"],
                               "when": pl.trigger_lines(s["pipeline"])} for s in subs.list_for(w["project-id"], 0, x["id"])],
            "you_allowed_it": subs.granted(me().sub),
            "allow_at": f"{config.PUBLIC_URL}/w/{w['project-id']}/apps/{x['id']}/subscriptions"}


@tool("destroys")
async def save_app_subscription(workspace: str, app: str, to: str, schedule: str, format: str = "png", note: str = "", id: int = 0) -> dict:
    """Email a snapshot of a published app on a schedule (5-field cron, in the platform's time zone: PIPELINES_TIMEZONE; UTC unless the installation sets another) to members of the workspace
    (comma-separated): format "png" or "pdf". The app runs as each recipient (its queries too: what they may see), which each
    allows once in a browser (allow_at of list_app_subscriptions; you too); not_sent_to: who gets nothing as things are, and
    why. id: change one of yours. Viewers subscribe themselves only, at most hourly, 5 at
    most. Send now: run_pipeline with the id; remove: delete_pipeline (contributors) or the subscriptions page."""
    w = await _ws(workspace)
    from . import dataroles
    if await dataroles.is_reader(me(), w["project-id"]):
        raise ToolError("readers (data access roles) don't get reports or apps by email: ask a contributor")
    writer = (await nbstore.access(me(), w["project-id"]))[1]
    x = await _app_named(w["project-id"], app)
    try:
        n = await subs.save_app(me(), w["project-id"], x["id"], to, format, schedule, note, id or None, writer=writer)
    except ApiError as e:
        raise ToolError(str(e)) from None
    left = await _not_sent_to(w["project-id"], to, app=True)
    return {"id": n, "app": x["name"], "to": to, "schedule": schedule, **({"not_sent_to": left} if left else {})}


@tool("destroys")
async def delete_report(workspace: str, report: str | int) -> dict:
    """Delete a report with its charts (recycle bin: 7 days)."""
    w = await _writer(workspace)
    r = await _report(w["project-id"], report)
    await recycle.report(me(), w["project-id"], r["dashboard_id"])
    return {"deleted": r["title"]}


# ── real-time: eventstreams + eventhouse ────────────────────────────────
async def _rt(workspace: str, write=False):
    w = await (_writer(workspace) if write else _ws(workspace))
    info = rt.info(w["project-id"])
    if info is None:
        raise ToolError("real-time isn't enabled for this workspace: call enable_realtime")
    _, can_write = await nbstore.access(me(), w["project-id"])
    return w, info, can_write


@tool("adds")
async def enable_realtime(workspace: str) -> dict:
    """Enable eventstreams (Kafka topics) and the eventhouse (RisingWave database) for a workspace."""
    w = await _writer(workspace)
    return await _enable_all(w["project-id"], w["project-name"])


@tool("reads")
async def list_eventstreams(workspace: str) -> dict:
    """Eventstreams (topics) with running sample sources, and eventhouse objects."""
    w, info, can_write = await _rt(workspace)
    topics = await rt.topics(w["project-id"])
    for t in topics:
        t["sample"] = samples.status(t["name"])
    return {"eventstreams": topics, "eventhouse": info["database"], "topic_prefix": info["prefix"],
            "kafka": {"bootstrap": info["bootstrap"], "security_protocol": "SASL_SSL", "sasl_mechanism": "SCRAM-SHA-256",
                      "consumer_group_prefix": info["prefix"], "login": "a Kafka key (create_kafka_key)"},
            "eventhouse_objects": await rt.objects(w["project-id"], can_write),
            "sample_kinds": samples.KINDS}


@tool("adds")
async def create_eventstream(workspace: str, name: str, partitions: int = 1) -> dict:
    """Create an eventstream (Kafka topic <prefix><name>). Names: lowercase letters, digits, . _ -"""
    w, info, _ = await _rt(workspace, write=True)
    topic = await rt.create_topic(w["project-id"], name.strip(), max(1, min(partitions, 12)))
    return {"eventstream": name.strip(), "topic": topic}


@tool("adds")
async def create_event_key(workspace: str, eventstream: str, label: str) -> dict:
    """A key for sending events to this one eventstream over HTTP (devices, webhooks): POST
    https://<studio>/api/v1/events with `Authorization: Bearer <key>` and a JSON object, array or JSON lines.
    The key is returned once; keep it secret. Revoke it with revoke_event_key."""
    w, info, _ = await _rt(workspace, write=True)
    if not any(t["name"] == info["prefix"] + eventstream for t in await rt.topics(w["project-id"])):
        raise ApiError("Eventstream not found.")
    kid, key = eventkeys.create(w["project-id"], eventstream, label, me())
    db.x("update event_keys set shown=null where id=?", kid)
    return {"id": kid, "key": key, "url": f"{config.PUBLIC_URL}/api/v1/events"}


@tool("adds")
async def create_kafka_key(workspace: str, eventstream: str, label: str, all_eventstreams: bool = False) -> dict:
    """A Kafka login (SCRAM-SHA-256 over SASL_SSL) for one app or connector: reads and writes this eventstream's topic
    (or, with all_eventstreams, every eventstream of the workspace), consumer groups under the workspace's prefix;
    it can't create, delete or change topics. The password is returned once; keep it secret. Revoke with revoke_kafka_key."""
    w, info, _ = await _rt(workspace, write=True)
    if not any(t["name"] == info["prefix"] + eventstream for t in await rt.topics(w["project-id"])):
        raise ApiError("Eventstream not found.")
    user_, pw = await kafkakeys.create(w["project-id"], "" if all_eventstreams else eventstream, label, me())
    db.x("update kafka_keys set shown=null where username=?", user_)
    return {"username": user_, "password": pw, "bootstrap": info["bootstrap"], "topic": info["prefix"] + eventstream,
            "consumer_group_prefix": info["prefix"], "security_protocol": "SASL_SSL", "sasl_mechanism": "SCRAM-SHA-256"}


@tool("destroys")
async def revoke_kafka_key(workspace: str, eventstream: str, key_id: str = "") -> dict:
    """Revoke a Kafka key; without key_id: list the keys that reach this eventstream."""
    w, _, _ = await _rt(workspace, write=True)
    if key_id:
        await kafkakeys.revoke(w["project-id"], key_id)
    return {"keys": [{k: x[k] for k in ("id", "label", "username", "stream", "created_by")} for x in kafkakeys.list_for(w["project-id"], eventstream)]}


@tool("destroys")
async def revoke_event_key(workspace: str, eventstream: str, key_id: str = "") -> dict:
    """Revoke a key of an eventstream; without key_id: list its keys."""
    w, _, _ = await _rt(workspace, write=True)
    if key_id:
        eventkeys.revoke(w["project-id"], eventstream, key_id)
    return {"keys": eventkeys.list_for(w["project-id"], eventstream)}


@tool("adds")
async def send_events(workspace: str, eventstream: str, events: list, key_field: str = "") -> dict:
    """Send events (JSON objects, or strings) to an eventstream; optional key_field for the Kafka key."""
    w, info, _ = await _rt(workspace, write=True)
    values = [e if isinstance(e, str) else json.dumps(e, default=str) for e in events]
    n = await rt.produce_many(w["project-id"], info["prefix"] + eventstream, values, key_field)
    return {"sent": n}


@tool("reads")
async def peek_events(workspace: str, eventstream: str, count: int = 10) -> dict:
    """The latest events on an eventstream (contributors and up)."""
    w, info, can_write = await _rt(workspace)
    if not can_write:
        raise ToolError("viewers can't read raw topics; query the eventhouse instead")
    msgs = await rt.peek(w["project-id"], info["prefix"] + eventstream, max(1, min(count, 100)))
    return {"events": msgs}


async def _schema_now(w, info, eventstream: str, events: int, discriminator: str) -> dict:
    from . import eventschema
    msgs = await rt.peek(w["project-id"], info["prefix"] + eventstream, max(1, min(events, eventschema.MAX_EVENTS)))
    try:
        return eventschema.infer(msgs, discriminator.strip(), eventstream)
    except ApiError as e:
        raise ToolError(str(e)) from None


@tool("adds")
async def infer_event_schema(workspace: str, eventstream: str, events: int = 200, discriminator: str = "", save: bool = True) -> dict:
    """The event schema(s) of an eventstream, inferred from its latest events (up to 500; Fabric: schema registry, multiple-schema
    inference): fields with RisingWave types (boolean, bigint, double precision, timestamptz/timestamp/date from ISO texts,
    varchar, jsonb for objects, lists and mixed kinds), whether every event has them, an example. Several shapes in one
    stream are told apart by `discriminator` (a field such as "type"; empty: found by itself when one fits) or else by their
    sets of fields. Gives `columns` for ingest_eventstream (all shapes together) and `suggest` (that call, and a materialized
    view per shape). save (default): kept as a new version when it differs from the last, with what changed (event_schema_versions)."""
    from . import eventschema
    w, info, can_write = await _rt(workspace)
    if not can_write:
        raise ToolError("viewers can't read raw topics; query the eventhouse instead")
    schema = await _schema_now(w, info, eventstream, events, discriminator)
    if not schema["events"]:
        return {**schema, "note": "no JSON events to look at: send some first (send_events, start_sample)"}
    return {**schema, **({"kept": eventschema.keep(w["project-id"], eventstream, schema, me().username or "")} if save else {})}


@tool("reads")
async def event_schema_versions(workspace: str, eventstream: str, with_schemas: bool = False) -> dict:
    """The kept versions of an eventstream's event schema (infer_event_schema, or Infer on its page), newest first, each with
    what changed; with_schemas: the whole schema of each (else only the newest's). Viewers and readers get them without the
    example values (those are real events' fields)."""
    from . import eventschema
    w, _, can_write = await _rt(workspace)
    vs = eventschema.versions(w["project-id"], eventstream)
    if not can_write:
        vs = eventschema.without_examples(vs)
    return {"versions": [v if with_schemas or i == 0 else {k: v[k] for k in ("version", "at", "by", "changes")}
                         for i, v in enumerate(vs)]}


@tool("reads")
async def eventstream_stats(workspace: str, eventstream: str) -> dict:
    """An eventstream in numbers: events kept, in the last minute / hour / day, the newest, and how far behind its Kafka readers are."""
    w, info, _ = await _rt(workspace)
    return await rt.numbers(w["project-id"], info["prefix"] + eventstream)


@tool("adds")
async def start_sample(workspace: str, eventstream: str, kind: str = "bicycles", minutes: int = 30) -> dict:
    """Start a sample source on an eventstream (Fabric sample data): "bicycles" (London bike points,
    the RTI tutorial's sample) or "stocks". Runs for `minutes` (max 1440, a day)."""
    w, info, _ = await _rt(workspace, write=True)
    await samples.start(w["project-id"], info["prefix"] + eventstream, kind, minutes)
    return {"started": kind, "eventstream": eventstream, "status": samples.status(info["prefix"] + eventstream)}


@tool("adds", open_world=True)
async def add_stream_source(workspace: str, eventstream: str, connection: str, source: str) -> dict:
    """An outside stream source for an eventstream (Fabric: eventstream sources): every minute a pipeline takes what arrived and
    acknowledges it once it's in the eventstream (at least once). `connection`: a workspace connection of kind kafka, mqtt,
    amqp (RabbitMQ), kinesis or pubsub (create_connection); `source`: the Kafka topic, MQTT topic filter (sensors/+/temp),
    RabbitMQ queue, Kinesis stream or Pub/Sub subscription. Returns the pipeline (pause or delete it like any other)."""
    from . import streamsources
    w, _, _ = await _rt(workspace, write=True)
    try:
        return await streamsources.add(me(), w["project-id"], eventstream, connection, source)
    except ApiError as e:
        raise ToolError(str(e)) from None


@tool("reads")
async def list_stream_sources(workspace: str, eventstream: str) -> dict:
    """The outside sources of an eventstream (add_stream_source) and their pipelines."""
    from . import streamsources
    w, _, _ = await _rt(workspace)
    return {"sources": streamsources.list_for(w["project-id"], eventstream)}


@tool("adds")
async def stop_sample(workspace: str, eventstream: str) -> dict:
    """Stop the sample source on an eventstream."""
    w, info, _ = await _rt(workspace, write=True)
    samples.stop(info["prefix"] + eventstream)
    return {"stopped": eventstream}


@tool("adds")
async def ingest_eventstream(workspace: str, eventstream: str, table: str, columns: str = "") -> dict:
    """Eventstream -> eventhouse table, continuously (JSON events). columns: "id int, name varchar,
    ts timestamptz, price double" (RisingWave types; names = JSON fields, lowercase). Empty: the columns of its event
    schema (infer_event_schema), inferred from the latest events now when none was kept."""
    from . import eventschema
    w, info, _ = await _rt(workspace, write=True)
    used = columns.strip()
    if not used:
        kept = eventschema.latest(w["project-id"], eventstream)
        schema = kept["schema"] if kept else await _schema_now(w, info, eventstream, 200, "")
        used = schema.get("columns") or ""
        if not used:
            raise ToolError("no columns given and no JSON events to infer them from: give columns, or send events first")
    try:
        await rt.ingest_topic(w["project-id"], info["prefix"] + eventstream, table.strip(), used)
    except ApiError as e:
        raise ToolError(str(e)) from None
    return {"table": table.strip(), "from": eventstream, "columns": used}


@tool("destroys", open_world=True)
async def eventhouse_sql(workspace: str, sql: str, max_rows: int = 200) -> dict:
    """Streaming SQL on the workspace eventhouse (RisingWave, PostgreSQL dialect; Fabric KQL's
    counterpart): SELECT, CREATE MATERIALIZED VIEW (kept up to date incrementally), windows
    (TUMBLE/HOP), DROP. Contributors can write; viewers read."""
    w, info, can_write = await _rt(workspace)
    from . import dataroles
    try:
        await dataroles.no_eventhouse(me(), w["project-id"])
    except ApiError as e:
        raise ToolError(str(e)) from None
    cols, rows = await rt.sql(w["project-id"], can_write, sql.strip().rstrip(";"))
    return _rows(cols, rows, _cap(max_rows))


@tool("adds")
async def derive_eventstream(workspace: str, source: str, eventstream: str, mode: str = "append-only", key: str = "") -> dict:
    """Send an eventhouse table or materialized view on as a new eventstream (JSON events, continuously): for streaming alerts and pipelines on computed values.
    mode "append-only": every new or changed row; "upsert" with `key` columns: per key, removals as empty events."""
    w, info, _ = await _rt(workspace, write=True)
    await rt.derive_stream(w["project-id"], source.strip(), eventstream.strip().lower(), mode, key)
    return {"eventstream": eventstream.strip().lower(), "from": source}


@tool("destroys")
async def set_eventhouse_retention(workspace: str, table: str, hours: float, column: str = "") -> dict:
    """Keep an eventhouse table's rows for so many hours (0: keep all): older ones are deleted now and every hour, by a date/time column or ("") by when they came in.
    Materialized views on it change along."""
    w, info, _ = await _rt(workspace, write=True)
    await retention.save(w["project-id"], table.strip(), column.strip(), hours, me())
    return {"retention": retention.list_for(w["project-id"])}


@tool("adds")
async def score_table(workspace: str, model: str, lakehouse: str, source: str, target: str, version: str = "latest", mode: str = "overwrite", columns: str = "", output: str = "prediction") -> dict:
    """Write a notebook that scores a table (<schema>.<table>) with a registered model into another table (PREDICT); run it with run_notebook."""
    w = await _writer(workspace)
    if await _lh(lakehouse, write=True) != w["project-id"]:
        raise ToolError("a lakehouse of the model's workspace")
    m = await scoring.model(w["project-id"], model)
    d = scoring.clean(lakehouse, source, target, mode, columns, output, version, m["versions"])
    nb = await scoring.free_name(w["project-id"], d["source"].split(".")[1], model)
    return await write_notebook(w["project-id"], nb, scoring.cells(w["project-name"], model, d["version"], lakehouse, d["source"], d["target"], d["mode"], d["columns"], d["output"]), lakehouse=lakehouse, attach_lakehouse=False)


@tool("adds")
async def private_data(lakehouse: str, schema: str = "", table: str = "") -> dict:
    """Columns that look like private data (emails, phones, IBANs, BSNs, names, …): a whole lakehouse's as last looked for; with schema and table, look now."""
    pid = await _lh(lakehouse, write=bool(table))
    if table:
        return {"table": f"{schema}.{table}", "columns": await privatedata.now(me(), pid, lakehouse, schema, table)}
    return {"tables": {k.split(".", 1)[1]: v for k, v in privatedata.tables_with(pid).items() if k.startswith(lakehouse + ".")}}





@tool("reads")
async def list_dataflows(workspace: str) -> dict:
    """Fabric Dataflows (Gen2): a workspace's dataflows (source, steps, destination; their pipeline runs them)."""
    from . import dataflows
    w = await _ws(workspace)
    return {"dataflows": [{"id": d["id"], "name": d["name"], "spec": d["spec"], "pipeline_id": d["pipeline_id"]} for d in dataflows.list_for(w["project-id"])]}


@tool("destroys")
async def save_dataflow(workspace: str, name: str, spec: dict, schedule: str = "", id: int = 0) -> dict:
    """Make or change a dataflow: data shaped without code, from a lakehouse table, a file in Files or a database/REST
    connection into a table. Every step is checked against the columns it gets. It runs as the workspace's pipeline
    (schedule: 5-field cron; run_dataflow; or a pipeline step {"kind": "pipeline", "target": <pipeline_id>}).
    spec: {"source": {"kind": "table", "lakehouse": L, "table": "schema.table"} | {"kind": "file", "lakehouse": L,
    "path": "Files/x.csv|.parquet|.json|.xlsx"} | {"kind": "connection", "connection": NAME, "sql": "SELECT …"},
    "steps": [ {"op": "filter", "conditions": [{"column", "compare": = != > >= < <= contains "starts with" "ends with" "is empty"
    "is not empty" in, "value"}], "match": "all"|"any"} | {"op": "select"|"remove"|"distinct", "columns": [..]} | {"op": "rename",
    "columns": {"old": "new"}} | {"op": "type", "column", "to": text|integer|decimal|double|date|timestamp|boolean} | {"op": "add",
    "name", "expression": "<Trino expression on the columns>"} | {"op": "fill", "column", "value"} | {"op": "replace", "column",
    "find", "with"} | {"op": "sort", "columns": [{"column", "desc"}]} | {"op": "top", "n"} | {"op": "group", "by": [..],
    "measures": [{"fn": count|"count distinct"|sum|avg|min|max, "column", "as"}]} | {"op": "join", "lakehouse", "table", "kind":
    inner|left|right|full, "on": [{"left", "right"}], "columns": [right columns to take]} | {"op": "append", "lakehouse", "table"} |
    {"op": "pivot", "column": C (its values become columns), "values": [V, ..] (up to 100), "fn", "value": C (aggregated; count
    needs none), "names": {V: "col_name"}} (the other columns group the rows) | {"op": "unpivot", "columns": [..] (they become
    rows) or "keep": [..] (all the others do), "name": "attribute", "value_name": "value"} (empty values are no rows) | {"op":
    "split", "column", "delimiter", "into": "columns" (n: 2-50, names) | "rows", "trim": true} ],
    "destination": {"lakehouse", "table": "schema.table", "mode": "overwrite"|"append"}}
    A join or append takes a lakehouse table, or a file ({"source": "file", "lakehouse", "path": "Files/…"}) or a connection's
    query ({"source": "connection", "connection", "sql"}) instead of "table": staged by each run (preview_dataflow shows it
    after the first run)."""
    from . import dataflows
    w = await _writer(workspace)
    try:
        i = await dataflows.save(me(), w["project-id"], name, spec, schedule, id or None)
    except ApiError as e:
        raise ToolError(str(e)) from None
    d = dataflows.get(w["project-id"], i)
    return {"id": i, "pipeline_id": d["pipeline_id"], "url": f"{config.PUBLIC_URL}/w/{w['project-id']}/dataflows/{i}"}


@tool("reads")
async def preview_dataflow(workspace: str, spec: dict, upto: int = -1, id: int = 0) -> dict:
    """The first rows after step `upto` (0: the source; -1: all steps), their columns and the SQL, without saving anything.
    id: a saved dataflow's (a file or connection source it has run once is read from its staging table)."""
    from . import dataflows
    w = await _writer(workspace)
    if not (spec.get("destination") or {}).get("table"):
        spec = {**spec, "destination": {**(spec.get("destination") or {}), "table": "dataflow_preview.x"}}
    try:
        lh, warned = (spec.get("source") or {}).get("lakehouse") or "", []

        async def leaving(sql):                           # (rows leaving the platform: the private data policy)
            warned.append(await _leaves(w["project-id"], sql, lh))
        out = await dataflows.preview(me(), w["project-id"], spec, None if upto < 0 else upto, id or None, leaving=leaving)
    except ApiError as e:
        raise ToolError(str(e)) from None
    return {**out, "rows": out["rows"][:50], **({"warning": warned[0]} if any(warned) else {})}


@tool("destroys")
async def run_dataflow(workspace: str, id: int) -> dict:
    """Run a saved dataflow now (its pipeline); follow it with get_run."""
    from . import dataflows
    w = await _writer(workspace)
    d = dataflows.get(w["project-id"], id)
    run = await pl.launch(pl.get(w["project-id"], d["pipeline_id"]), me(), trigger="manual", by=me().username)
    return {"pipeline_id": d["pipeline_id"], "run": run}


@tool("reads")
async def suggest_dataflow_steps(workspace: str, spec: dict, ask: str) -> dict:
    """AI: steps for what's asked in words, after the dataflow's steps, checked against its columns. Show them to the
    person before adding them (save_dataflow)."""
    from . import dataflows
    w = await _writer(workspace)
    if not (spec.get("destination") or {}).get("table"):
        spec = {**spec, "destination": {**(spec.get("destination") or {}), "table": "dataflow_preview.x"}}
    try:
        return {"steps": await dataflows.suggest(me(), w["project-id"], spec, ask)}
    except ApiError as e:
        raise ToolError(str(e)) from None


@tool("adds")
async def coedit_notebook(workspace: str, notebook: str) -> dict:
    """Fabric notebook co-authoring: start the workspace's shared notebook server (if it isn't running), let the caller in,
    and return the address of `notebook` there. Everyone who opens it sees the others' edits, cursors and outputs live;
    contributors edit and run (as the workspace identity), viewers watch. Give the URL to the person (it opens in a
    browser); it takes up to a minute the first time ("ready": false: open it a little later)."""
    from . import collab
    w = await _ws(workspace)
    if not any(f["name"] == notebook for f in await nbstore.list_files(w["project-id"])):
        raise ToolError(f"no notebook {notebook!r} in this workspace")
    try:
        st = await collab.start(me(), w["project-id"])
    except ApiError as e:
        raise ToolError(str(e)) from None
    folder = nbstore.folder_names(await svc.workspaces(me())).get(w["project-id"], "")
    return {"url": collab.lab_url(w["project-id"], f"shared/{folder}/{notebook}"), "ready": st["ready"], "you_can": "edit and run" if st["role"] in collab.WRITERS else "watch"}


@tool("adds")
async def read_lakehouse_table_in_eventhouse(workspace: str, lakehouse: str, table: str, name: str = "") -> dict:
    """Fabric eventhouse shortcut: a lakehouse table ("<schema>.<table>") of the workspace read by its eventhouse as `name`
    (default lake_<table>), so eventhouse queries (eventhouse_sql) join live events with lakehouse history. Read as the
    workspace identity at query time; refused for tables with row or column security. Use it in queries and views, not in
    a materialized view (which wouldn't see the rows it already had)."""
    from . import rtlake
    w, _, _ = await _rt(workspace, write=True)
    out = await rtlake.create(me(), w["project-id"], lakehouse, table, name)
    audit.record(me().username, me().sub, audit.VIA.get(), "Read a lakehouse table in the eventhouse", w["project-id"], f"{lakehouse}.{out['table']}", detail={"name": out["name"]})
    return out


@tool("reads")
async def list_eventhouse_lakehouse_tables(workspace: str) -> dict:
    """The lakehouse tables a workspace's eventhouse reads (read_lakehouse_table_in_eventhouse): name, lakehouse, schema, table."""
    from . import rtlake
    w, _, _ = await _rt(workspace)
    return {"lakehouse_tables": await rtlake.list_for(w["project-id"])}


@tool("destroys")
async def remove_eventhouse_lakehouse_table(workspace: str, name: str) -> dict:
    """Stop the eventhouse reading a lakehouse table (the lakehouse table itself stays as it is)."""
    from . import rtlake
    w, _, _ = await _rt(workspace, write=True)
    await rtlake.remove(w["project-id"], name)
    audit.record(me().username, me().sub, audit.VIA.get(), "Stopped reading a lakehouse table in the eventhouse", w["project-id"], name)
    return {"removed": name}


@tool("adds")
async def sink_to_lakehouse(workspace: str, source: str, lakehouse: str, target: str,
                            mode: str = "append-only", primary_key: str = "") -> dict:
    """Stream an eventhouse table / materialized view into a lakehouse Iceberg table, continuously
    (Fabric: OneLake availability). target "<schema>.<table>"; mode "append-only" or "upsert"
    (with primary_key "col" or "a,b"). Commits about once a minute (Studio compacts the table every 30 min; the eventhouse itself is live). Don't change the target table's columns (ALTER TABLE): the sink then stops committing until it's made again (column descriptions are kept in Studio for such tables)."""
    w, info, _ = await _rt(workspace, write=True)
    await _lh(lakehouse, write=True)
    if target.count(".") != 1:
        raise ToolError('target as "<schema>.<table>"')
    ns, tbl = target.strip().split(".")
    if lakefiles.project_of(lakehouse) != w["project-id"]:
        raise ToolError(f"lakehouse {lakehouse!r} isn't part of this workspace")
    await svc.run_sql(me(), f"CREATE SCHEMA IF NOT EXISTS {svc._q(lakehouse, ns)}")
    await rt.sink_to_lakehouse(w["project-id"], source, lakehouse, ns, tbl, mode, primary_key)
    return {"sink": f"{source}_to_{ns}_{tbl}", "table": f"{lakehouse}.{ns}.{tbl}"}


# ── table maintenance ───────────────────────────────────────────────────
async def _lake_writer(lakehouse: str) -> str:
    pid = lakefiles.project_of(lakehouse)
    if pid is None or not (await nbstore.access(me(), pid))[1]:
        raise ApiError("No such lakehouse, or you can't write to it.")
    return pid


@tool("destroys")
async def maintain_tables(lakehouse: str, schema: str = "", table: str = "") -> dict:
    """Maintain a lakehouse's tables now (or one: schema + table), in the background: compact small files, expire old
    snapshots (the lakehouse's retention, 3 days by default), delete leftover files, refresh statistics. Every lakehouse
    gets this nightly. Returns a job id; lakehouse_maintenance shows the results."""
    pid = await _lake_writer(lakehouse)
    return {"job": maintenance.start(pid, lakehouse, me().username, (schema, table) if schema and table else None)}


@tool("destroys")
async def lakehouse_maintenance(lakehouse: str, keep_days: int | None = None) -> dict:
    """A lakehouse's maintenance (every night, for every lakehouse): how many days of history are kept, and the last result per
    table. With keep_days (1-30): change it (needs write access; history older than keep_days is removed for good at the next
    maintenance)."""
    if keep_days is not None:
        await _lake_writer(lakehouse)
        maintenance.set_settings(lakehouse, keep_days, me().username)
    else:
        pid = lakefiles.project_of(lakehouse)
        if pid is None or not (await nbstore.access(me(), pid))[0]:
            raise ApiError("No such lakehouse.")
    return {**maintenance.settings(lakehouse), "tables": maintenance.tables_for(lakehouse)}


@tool("reads")
async def table_history(lakehouse: str, schema: str, table: str) -> dict:
    """A table's earlier states (snapshots), newest first: when, what changed, rows then; which is current. Read one with
    SELECT … FOR VERSION AS OF <id>; put one back with restore_table. Kept for the lakehouse's retention (3 days by default)."""
    pid = lakefiles.project_of(lakehouse)
    if pid is None or not (await nbstore.access(me(), pid))[0]:
        raise ApiError("No such lakehouse.")
    return await history.listing(me(), lakehouse, schema, table)


@tool("destroys")
async def restore_table(lakehouse: str, schema: str, table: str, snapshot_id: str, current_id: str = "", copy_to: str = "") -> dict:
    """Put a table back to an earlier state (a snapshot_id of table_history), for everyone; give current_id (its current
    state as you saw it) and it's refused if someone wrote since. Undo by restoring the state before. With copy_to
    ("name" or "schema.name"): copy that state into a new table instead, leaving this one alone."""
    await _lake_writer(lakehouse)
    if copy_to:
        return {"copied_to": await history.copy(me(), lakehouse, schema, table, snapshot_id, copy_to)}
    current_id = current_id or (await history.listing(me(), lakehouse, schema, table))["current"]
    return await history.restore(me(), lakehouse, schema, table, snapshot_id, current_id)


# ── alerts (Activator) ──────────────────────────────────────────────────
@tool("adds")
async def create_alert(workspace: str, name: str, lakehouse: str, sql: str, webhook: str = "",
                       schedule: str = "*/15 * * * *", mode: str = "", actions: list[dict] | None = None) -> dict:
    """Alert (Fabric Activator): every `schedule` (cron in the platform's time zone: PIPELINES_TIMEZONE; UTC unless the installation sets another; "" = on demand) run `sql` on the
    lakehouse; when it returns rows, act: POST them to `webhook` (ntfy.sh topics, Slack/Discord webhooks get a
    formatted message; anything else JSON) and/or `actions`, at most one of each:
    {"kind": "email", "to": "member@…"} (the rows, read as the workspace, go only to its contributors and admins; others get
    the count and the link), {"kind": "pipeline", "pipeline": <id>, "parameters": {"product": "{{ row.item }}"}},
    {"kind": "notebook", "notebook": "x.ipynb", "parameters": {…}} (parameters may use alert, count, row, rows).
    "pipeline": "<workspace>/<pipeline>" (names or ids) starts another workspace's pipeline that lets this one start it (list_pipeline_triggers).
    mode "change" acts once when the condition starts to hold; "" at every check. Test it with run_pipeline."""
    w = await _writer(workspace)
    if pl.identity(w["project-id"]) is None:
        await pl.enable(me(), w["project-id"], w["project-name"])
    step = {"kind": "alert", "lakehouse": lakehouse, "sql": sql.strip().rstrip(";"), "source_url": webhook.strip(), "mode": mode,
            "actions": json.dumps(actions) if actions else ""}
    steps = await _other_refs(w["project-id"], [{k: v for k, v in step.items() if v}])
    await alerts.check(w["project-id"], steps)
    pid = pl.create(w["project-id"], name.strip(), steps, schedule.strip(), me())
    return _pipeline_out(pl.get(w["project-id"], pid))


@tool("reads")
async def chart_alert_sql(workspace: str, report: str | int, chart_id: int, column: str = "", op: str = ">", value: str = "") -> dict:
    """The condition for an alert on a report's chart ("set alert" on a visual): the rows of the chart where `column` `op` `value` (op: > >= < <= = <>).
    Without `column`: the chart's columns to choose from. Then: create_alert(lakehouse, sql, …) with what this returns."""
    w = await _ws(workspace)
    r = await _report(w["project-id"], report)
    if not column:
        q = await chartalerts.query(me(), w["project-id"], r["dashboard_id"], chart_id)
        return {"chart": q["name"], "columns": await chartalerts.columns(me(), q)}
    a = await chartalerts.prefill(me(), w["project-id"], r["dashboard_id"], chart_id, column, op, value)
    return {"name": a["name_hint"], "lakehouse": a["lakehouse"], "sql": a["sql"], **({"note": a["note"]} if a["note"] else {})}


# ── connections + mirroring ─────────────────────────────────────────────
@tool("reads")
async def list_connections(workspace: str) -> dict:
    """External connections of a workspace (passwords are never returned). Its own: each with "used_by", the workspaces it's
    shared with (share_connection). "shared_with_this_workspace": connections other workspaces share with this one, with
    "shared_by" (the owner workspace): usable by name in Copy steps, copy jobs and mirrors, never seen or changed here."""
    from . import datagov
    w = await _ws(workspace)
    pid_ = w["project-id"]
    names = {**await datagov.workspace_names(), **{x["project-id"]: x["project-name"] for x in await svc.workspaces(me())}}   # (a new one: not in the cached names yet)
    used: dict = {}
    for g in cn.shares_of(pid_):
        used.setdefault(g["name"], []).append({"workspace": names.get(g["to_pid"], g["to_pid"]), "since": g["shared_at"], "by": g["shared_by"]})
    from . import sourceguard
    own = [{**c, "used_by": used.get(c["name"], []), **({"limits": sourceguard.of(c)} if c["kind"] in cn.QUERY_KINDS else {})} for c in cn.list_for(pid_)]
    shared = [{"name": c["name"], "kind": c["kind"], "host": c["host"], "port": c["port"], "database": c["database"],
               "shared_by": names.get(c["shared_by"], c["shared_by"])} for c in cn.shared_in(pid_)]
    return {"connections": own, "shared_with_this_workspace": shared, "kinds": list(cn.KINDS)}


@tool("destroys")
async def create_connection(workspace: str, name: str, kind: str, host: str, database: str = "", username: str = "",
                            password: str = "", port: int = 0, http: bool = False, tls_unverified: bool = False) -> dict:
    """Save credentials for an external Postgres ("postgres"), MySQL/MariaDB ("mysql") or SQL Server / Azure SQL ("mssql") database, an API key for Web steps
    ("secret": host = the API's host, the only one it's ever sent to, over HTTPS and to `port` (default 443) only, password = the key;
    {{ secret('<name>') }} in a Web step; http = an API on your own network without TLS, port default 80),
    or S3 / S3-compatible storage ("s3": host = endpoint host, database = region, username = access
    key, password = secret key, http = plain HTTP e.g. a LAN MinIO); or an outside stream source for add_stream_source: "kafka"
    (host = bootstrap host, database = SASL mechanism PLAIN / SCRAM-SHA-256 / SCRAM-SHA-512 or empty, username/password = SASL),
    "mqtt" (username/password optional), "amqp" (RabbitMQ; database = virtual host), "kinesis" (host = kinesis.<region>.amazonaws.com,
    username = access key id, password = secret) or "pubsub" (password = the service account's JSON key; database = project id);
    http = plain, no TLS (kafka, mqtt, amqp, rest, secret). For Copy steps also "rest" (host = API host, database = base path like /v1,
    username = auth: none, bearer, basic:<user>, header:<Header-Name> or query:<param>; password = the token/password/key) and
    "sftp" (username, password = a password or a private key, database = the host key SHA256:… to pin, optional).
    Tested before saving (streams, REST, SFTP: that the host answers). A host on your own network (a private
    address) works only once a platform admin allowed its host:port (Configuration → Gateway, save_gateway_entry); internet hosts need nothing;
    encrypted at rest. Databases: only released to this workspace's pipeline runs (copy-from-query
    and mirror steps), and to its user data functions once a workspace admin allows it (let_functions_use_connection).
    S3: used by Files shortcuts (create_files_shortcut), the keys stay on the server. Other workspaces can be let use it in their
    Copy steps, copy jobs and mirrors (share_connection), without seeing it.
    Postgres and MySQL use TLS and check the server's certificate (a public certificate authority's, for `host`);
    tls_unverified=true skips that check for a test server: the login and data can then be read on the way. Say so to the
    person and use it only when they ask for it; the audit log records it.
    A new database connection starts with limits (4 queries at once, 15 minutes and 10 million rows each): set_connection_limits."""
    w = await _writer(workspace)
    await cn.save(w["project-id"], kind, name.strip(), host.strip(), port, database.strip(), username.strip(),
                  password, me(), http=http, tls_unverified=tls_unverified)
    out = {"connection": name.strip(), "kind": kind, "host": host, "database": database}
    if tls_unverified and kind in ("postgres", "mysql"):
        out["warning"] = cn.UNVERIFIED_WARNING
    return out


@tool("adds")
async def set_connection_limits(workspace: str, connection: str, at_once: int = 0, seconds: int = 0, rows: int = 0,
                                closed_from: str = "", closed_to: str = "", closed_days: str = "weekdays") -> dict:
    """As a workspace admin: how much Poldrix may ask of a database connection, over people, functions and runs together, so
    analytics never slows the system behind it. at_once: queries at the same time (the next waits); seconds and rows: per
    query (a copy that would read more rows fails); closed_from / closed_to ("08:00", "18:00", the platform's time zone;
    closed_days weekdays or every): hours nothing is asked of it. All are replaced: 0 or "" means no limit, so read the ones
    it has first (list_connections). Every query carries a comment naming the person, item, workspace and run, limits or not."""
    from . import sourceguard
    w = await _ws(workspace)
    return await sourceguard.save(me(), w["project-id"], connection.strip(), {
        "at_once": at_once, "seconds": seconds, "rows": rows, "closed": {"from": closed_from, "to": closed_to, "days": closed_days}})


@tool("destroys")
async def let_functions_use_connection(workspace: str, connection: str, on: bool = True) -> dict:
    """Let this workspace's user data functions use a database connection (Postgres, MySQL/MariaDB, SQL Server), or stop them
    (on=false); workspace admins. A function then runs statements on it with the connection's own login, for whoever calls the
    function (an app's viewers too), like a stored procedure: what that login may do, the function may do. Audited."""
    w = await _ws(workspace)
    return await cn.set_functions(me(), w["project-id"], connection, on)


@tool("adds")
async def share_connection(workspace: str, connection: str, with_workspace: str) -> dict:
    """Make a connection of this workspace usable by another workspace (workspace admins of this one; a workspace you're in).
    Database (Postgres, MySQL/MariaDB, SQL Server), REST API, SFTP and S3 connections. The other workspace names it in Copy steps,
    copy jobs (save_copy_job, list_source_tables) and mirrors (create_mirror) as if it were its own (a connection of its own with
    the same name wins); its pipeline runs that use it get the secret, as for their own. It can't read or change the
    connection, nor share it further, nor use it from notebooks, functions, SQL steps or query_connection. One landing
    connection for a source system, each team landing its own slice. Stop with unshare_connection. Audited."""
    w, other = await _ws(workspace), await _ws(with_workspace)
    try:
        return await cn.share(me(), w["project-id"], connection.strip(), other["project-id"])
    except ApiError as e:
        raise ToolError(str(e)) from None


@tool("destroys")
async def unshare_connection(workspace: str, connection: str, with_workspace: str) -> dict:
    """Stop another workspace using a connection of this workspace (workspace admins): from now on its runs are refused the
    connection (a run already copying finishes); its pipelines stay, and fail on that step until it has a connection of that
    name. Who uses which: list_connections (used_by). Audited."""
    from . import datagov
    w = await _ws(workspace)
    names = await datagov.workspace_names()
    to = with_workspace.strip()
    to_pid = to if to in names else next((p for p, n in names.items() if n.lower() == to.lower()), "")
    if not to_pid:                                   # (one of yours made a moment ago: the platform's list is read every minute)
        try:
            to_pid = (await _ws(to))["project-id"]
        except ToolError:
            raise ToolError(f"no workspace {with_workspace!r}") from None
    try:
        return await cn.unshare(me(), w["project-id"], connection.strip(), to_pid)
    except ApiError as e:
        raise ToolError(str(e)) from None


@tool("destroys")
async def delete_connection(workspace: str, name: str) -> dict:
    """Delete a connection (refused while a pipeline or mirror uses it, or while it's shared with other workspaces; recycle bin: 7 days)."""
    w = await _writer(workspace)
    recycle.connection(w["project-id"], name, me())
    return {"deleted": name}


# ── model endpoints (endpoints.py) ──
@tool("reads")
async def list_model_endpoints(workspace: str) -> dict:
    """The workspace's ML model endpoints: model, version, calls, last used, and whether it's loaded now."""
    from . import endpoints
    w = await _ws(workspace)
    loaded = await endpoints.status()
    return {"endpoints": [{"model": e["model"], "version": e["version"], "calls": e["calls"], "used": e["used"],
                           "loaded": f"{w['project-id']}:{e['model']}:{e['version']}" in loaded} for e in endpoints.of_workspace(w["project-id"])]}


@tool("adds", idempotent=True)
async def enable_model_endpoint(workspace: str, model: str, version: int = 0) -> dict:
    """Turn on a real-time endpoint for a registered model (its newest version if none given; another version replaces it).
    Loaded on first use, unloaded after 30 minutes unused. Then predict_with_model, or POST /api/v1/models/<workspace id>/<model>/predict."""
    from . import endpoints
    w = await _writer(workspace)
    try:
        e = await endpoints.enable(me(), w["project-id"], model, version or "")
    except ApiError as ex:
        raise ToolError(str(ex)) from None
    return {"model": model, "version": e["version"], "url": f"{config.PUBLIC_URL}/api/v1/models/{w['project-id']}/{model}/predict"}


@tool("destroys")
async def disable_model_endpoint(workspace: str, model: str) -> dict:
    """Turn off a model's endpoint (it's unloaded)."""
    from . import endpoints
    w = await _writer(workspace)
    try:
        return await endpoints.disable(me(), w["project-id"], model)
    except ApiError as ex:
        raise ToolError(str(ex)) from None


@tool("reads", open_world=True)
async def predict_with_model(workspace: str, model: str, rows: list[dict]) -> dict:
    """Predictions from a model's endpoint for up to 1000 rows ([{column: value}, …], the columns the model was trained on).
    The first call after a while loads the model (seconds)."""
    from . import endpoints
    w = await _ws(workspace)
    try:
        return await endpoints.predict(me(), w["project-id"], model, rows)
    except ApiError as ex:
        raise ToolError(str(ex)) from None


# ── SQL databases (sqldb.py) ──
@tool("adds")
async def create_sql_database(workspace: str, name: str) -> dict:
    """A SQL database (Postgres) in the workspace (Fabric: SQL database): contributors and up change it, viewers read it, each with
    a login of their own (sql_database_login). Notebooks and pipeline runs reach it at sqldb:5432; mirror_sql_database copies it
    into a lakehouse."""
    w = await _writer(workspace)
    try:
        d = await sqldb.create(me(), w["project-id"], name)
    except ApiError as e:
        raise ToolError(str(e)) from None
    return {"id": d["id"], "name": d["name"], "database": d["dbname"], "url": f"{config.PUBLIC_URL}/w/{w['project-id']}/sqldb/{d['id']}"}


@tool("reads")
async def list_sql_databases(workspace: str) -> dict:
    """The workspace's SQL databases, their size and their tables."""
    w = await _ws(workspace)
    out = []
    for d in sqldb.list_for(w["project-id"]):
        try:
            tables = await sqldb.tables(w["project-id"], d["id"])
        except Exception:                            # noqa: BLE001
            tables = None
        out.append({"id": d["id"], "name": d["name"], "database": d["dbname"], "bytes": d["bytes"], "read_only": bool(d["read_only"]),
                    "tables": [f"{t['schema']}.{t['name']}" for t in tables] if tables is not None else "unreachable"})
    return {"databases": out}


@tool("destroys")
async def sql_database_login(workspace: str, database: str | int) -> dict:
    """Your own login to a SQL database (host, database, user, a new password, a postgresql:// URL): owner rights for
    contributors and up, read-only for viewers. Asking again gives a new password. Reachable from notebooks and pipeline runs."""
    w = await _ws(workspace)
    try:
        return await sqldb.credentials(me(), w["project-id"], database)
    except ApiError as e:
        raise ToolError(str(e)) from None


@tool("destroys", open_world=True)
async def query_sql_database(workspace: str, database: str | int, sql: str, max_rows: int = 200) -> dict:
    """One statement on a SQL database, as you (Postgres SQL): SELECT, CREATE TABLE, INSERT, UPDATE…; viewers read only. 30 s at most."""
    w = await _ws(workspace)
    try:
        cols, rows = await sqldb.run(me(), w["project-id"], database, sql, limit=_cap(max_rows, 1000) + 1)
    except ApiError as e:
        raise ToolError(str(e)) from None
    return _rows(cols, rows, _cap(max_rows, 1000))


@tool("adds")
async def mirror_sql_database(workspace: str, database: str | int, lakehouse: str, target_schema: str = "") -> dict:
    """Mirror a SQL database into a lakehouse of the workspace (Fabric: SQL database mirroring): a mirror pipeline that copies its
    tables every 15 minutes into <lakehouse>.<target_schema> (default: the database's name)."""
    w = await _writer(workspace)
    try:
        r = await sqldb.mirror(me(), w["project-id"], database, lakehouse, target_schema)
    except ApiError as e:
        raise ToolError(str(e)) from None
    return {**r, "url": f"{config.PUBLIC_URL}/w/{w['project-id']}/pipelines/{r['pipeline']}"}


@tool("destroys")
async def delete_sql_database(workspace: str, database: str | int) -> dict:
    """Delete a SQL database: into the recycle bin (logins off, restorable for the usual days), then gone for good."""
    w = await _writer(workspace)
    try:
        return await sqldb.delete(me(), w["project-id"], database)
    except ApiError as e:
        raise ToolError(str(e)) from None


@tool("adds")
async def create_mirror(workspace: str, name: str, connection: str, lakehouse: str = "", target_schema: str = "",
                        source_schema: str = "", schedule: str = "*/30 * * * *", mode: str = "overwrite", eventstream: str = "",
                        tables: list[str] | None = None) -> dict:
    """Mirrored database: copy every table of a source schema (or only `tables`, names in that schema, e.g. ["suppliers",
    "purchase_orders"]: a team mirrors only its slice) into <lakehouse>.<target_schema>, on a schedule. connection: one of
    the workspace's, or one another workspace shares with it (list_connections). mode "overwrite": every table whole each time; "cdc": Postgres, MySQL/MariaDB and SQL Server, only the rows that
    changed after a first full copy, deletions too (needs wal_level=logical + REPLICATION; a row-format binary log + REPLICATION SLAVE,
    CLIENT; SQL Server: sys.sp_cdc_enable_db and sp_cdc_enable_table per table, Agent running, db_owner or the CDC role).
    mode "stream" (Postgres, MySQL/MariaDB or SQL Server, set up as for "cdc"): the changes as events into `eventstream` (made if
    missing; real-time on), no lakehouse: {"op": "upsert", "table", "key", "row"} / {"op": "delete", "table", "key"} / {"op":
    "truncate", "table"} / {"op": "gap", "table", "note"} (changes missed), from when it's made; schedule "* * * * *" for
    changes within a minute. source_schema "": public (Postgres), dbo (SQL Server), the database (MySQL). Run it now with run_pipeline."""
    w = await _writer(workspace)
    if mode == "stream":
        info = rt.info(w["project-id"])
        if info is None:
            raise ToolError("turn on real-time first (enable_realtime)")
        stream = eventstream.strip().lower()
        if stream and stream not in {t["short"] for t in await rt.topics(w["project-id"])}:
            await rt.create_topic(w["project-id"], stream)
        lakehouse, target_schema = "", stream
    if pl.identity(w["project-id"]) is None:
        await pl.enable(me(), w["project-id"], w["project-name"])
    step = {"kind": "mirror", "connection": connection, "source_url": source_schema.strip(), "lakehouse": lakehouse,
            "target": target_schema.strip(), "mode": mode}
    if tables:
        step["tables"] = pl.mirror_tables(tables)
    pid = pl.create(w["project-id"], name.strip(), [step], schedule.strip(), me())
    return _pipeline_out(pl.get(w["project-id"], pid))


@tool("adds")
async def create_open_mirror(workspace: str, name: str, lakehouse: str, landing_zone: str = "LandingZone", target_schema: str = "mirror",
                             schedule: str = "*/5 * * * *") -> dict:
    """Open mirroring (Fabric): another tool keeps tables of <lakehouse>.<target_schema> current by dropping change files in
    a landing zone of the lakehouse's Files: Files/<landing_zone>/<table>/ with _metadata.json {"keyColumns": ["id"]} and
    Parquet files numbered in order (00000000000000000001.parquet, ...); each row may carry __rowMarker__: 0 insert,
    1 update, 2 delete, 4 upsert (none: upsert). Each run (the schedule, or run_pipeline) applies the files not applied yet,
    in order; new columns are added. Write the files with write_file or an S3 key of the lakehouse's Files."""
    w = await _writer(workspace)
    zone = "Files/" + (landing_zone.strip().removeprefix("Files/").strip("/") or "LandingZone")
    if pl.identity(w["project-id"]) is None:
        await pl.enable(me(), w["project-id"], w["project-name"])
    pid = pl.create(w["project-id"], name.strip(), [{"kind": "mirror", "connection": "", "source_url": zone, "lakehouse": lakehouse,
                                                     "target": target_schema.strip(), "mode": "open"}], schedule.strip(), me())
    try:
        await lakefiles.mkdir(w["project-id"], lakehouse, zone.removeprefix("Files/"))
    except Exception:                                      # noqa: BLE001 — made by the first files otherwise
        pass
    return {**_pipeline_out(pl.get(w["project-id"], pid)), "landing_zone": f"{lakehouse}/{zone}"}


@tool("destroys", open_world=True)
async def query_connection(workspace: str, connection: str, sql: str, max_rows: int = 200) -> dict:
    """One statement on a database connection of the workspace (Postgres, MySQL/MariaDB, SQL Server), with its stored login: the
    password never leaves Studio. It can change data if the login may (SQL Server even runs a batch). Contributors and up;
    audited. Notebooks: poldrix.connection(name).query(sql)."""
    w = await _writer(workspace)
    try:
        out = await cn.query(me(), w["project-id"], connection, sql, None, _cap(max_rows), via=audit.VIA.get())
    except ApiError as e:
        raise ToolError(str(e)) from None
    return out


@tool("destroys", open_world=True)
async def call_connection_api(workspace: str, connection: str, method: str = "GET", path: str = "/", params: dict | None = None,
                              json_body: dict | list | None = None, headers: dict | None = None, auth: str = "") -> dict:
    """One HTTP request to a REST API or secret connection of the workspace, with its stored credentials (Studio adds them and
    sends the request only to the connection's own address, following no redirect; they never come back: masked in the
    answer). path is under the connection's base path ("/v1/items"); json_body is sent as JSON (e.g. a JSON-RPC call:
    {"jsonrpc": "2.0", "id": 1, "method": "status", "params": []}); auth only for a secret connection (bearer,
    basic:<user>, header:<Name>, query:<param>). Returns the API's status, headers and text (the first 100,000 characters),
    whatever the status. Contributors and up; audited. Notebooks: poldrix.connection(name).request(method, path, ...)."""
    w = await _writer(workspace)
    try:
        out = await cn.request(me(), w["project-id"], connection, method, path, params, headers,
                               cn._NO_BODY if json_body is None else json_body, None, cn.HTTP_SECONDS, auth or None, via=audit.VIA.get())
    except ApiError as e:
        raise ToolError(str(e)) from None
    text = out.get("text")
    if text is not None and len(text) > 100_000:
        out = {**out, "text": text[:100_000], "truncated": True}
    if "base64" in out:
        out = {k: v for k, v in out.items() if k != "base64"} | {"binary_bytes": len(out["base64"]) * 3 // 4}
    return out


@tool("reads", open_world=True)
async def list_source_tables(workspace: str, connection: str) -> dict:
    """The tables of a database connection (Postgres, MySQL/MariaDB, SQL Server) with their columns and primary keys, and a
    suggestion per table for a copy job (save_copy_job): "upsert" with a key and a changed-at column, "append" with a growing
    column, else "overwrite"."""
    from . import copyjobs
    w = await _writer(workspace)
    found = await copyjobs.tables(w["project-id"], connection)
    tabs = found["tables"]
    return {"more_than_listed": found["more"], "total": found["total"], "tables": [{"source": t["source"], "view": t["view"], "usable": t["usable"], "primary_key": t["keys"],
                        "columns": [{"name": n, "type": ty} for n, ty in t["columns"][:200]], "suggestion": t["guess"]} for t in tabs]}


@tool("destroys")
async def save_copy_job(workspace: str, name: str, connection: str, lakehouse: str, schema: str, tables: list[dict],
                        schedule: str = "0 * * * *", parallel: int = 2, checks: bool | None = None) -> dict:
    """Create a copy job, or replace the one with this name (Fabric: Copy job): chosen tables of one database into
    <lakehouse>.<schema>, each its own way, side by side (parallel: 1-4 at a time). tables: [{"source": "schema.table",
    "target": "table in the lakehouse (default: the source's name)", "mode": "overwrite" | "append" | "upsert",
    "watermark": "column (append: needed; upsert: optional) - only rows from the highest already copied are read",
    "keys": "id,other (upsert)", "deleted": "" | "delete" | "mark" (upsert: rows gone from the source),
    optional: "columns": "id,name,..." (only these; must include the watermark and keys), "where": "a filter on the rows",
    or "sql": "one SELECT of its own" (not with columns/where; no WITH)}]. SQL Server geography/geometry points arrive as
    <col>_latitude/<col>_longitude (<col>_x/_y), other shapes left out (use sql with .STAsText()); varbinary as binary.
    checks: true checks each table after its copy, as warnings that stop nothing (rows arrive as usual, keys are filled and
    unique; made for tables that weren't there before the job); left out, a job keeps what it has and a new one has none.
    list_source_tables suggests modes and lists the columns. schedule: cron, or "" for on demand. Run it with run_pipeline."""
    from . import copyjobs
    w = await _writer(workspace)
    pid_ = w["project-id"]
    job = copyjobs.clean(pid_, {"connection": connection, "lakehouse": lakehouse, "schema": schema, "tables": tables})
    if lakehouse not in [lh["sql_endpoint"] for lh in await svc.lakehouses(me(), pid_) if lh.get("sql_endpoint")]:
        raise ToolError(f"no lakehouse {lakehouse!r} in this workspace")
    old = pl.same_name(pid_, name.strip(), None)
    was = (old["settings"].get("copy_job") if old else None) or None
    if checks or (checks is None and was and was.get("checks")):
        there = await copyjobs.there(me(), lakehouse, job["schema"])
        job = copyjobs.clean(pid_, {**job, "checks": copyjobs.to_check(job, was, there, {})})
    steps = copyjobs.steps_of(job, cn.get_usable(pid_, connection)["kind"])
    if pl.identity(pid_) is None:
        await pl.enable(me(), pid_, w["project-name"])
    if old and not copyjobs.is_copy_job(old):
        raise ToolError(f"{name!r} is a pipeline, not a copy job: choose another name")
    settings = {**(old["settings"] if old else {}), "copy_job": job, "parallel": parallel}
    if old:
        pl.update(pid_, old["id"], name.strip(), steps, schedule.strip(), settings)
        pipeline_id = old["id"]
    else:
        pipeline_id = pl.create(pid_, name.strip(), steps, schedule.strip(), me(), settings)
    return {**_pipeline_out(pl.get(pid_, pipeline_id)), "copy_job": job}


@tool("destroys")
async def save_spark_job(workspace: str, name: str, script: str, lakehouse: str, args: list[str] | None = None,
                         conf: dict | None = None, schedule: str = "", retries: int = 1, timeout_minutes: int = 0,
                         mode: str = "batch", eventstreams: list[str] | None = None, max_failures: int = 5, failure_window_minutes: int = 30) -> dict:
    """Create a Spark job definition, or replace the one with this name: a .py file of the workspace (write_workspace_file)
    run with Spark. In the file `spark` is a SparkSession on `lakehouse` (every lakehouse you can see is a catalog;
    Files/ and Tables/ paths work, as in a notebook), `lh` the lakehouse, `poldrix` the helpers, sys.argv[1:] the args. conf: Spark settings
    {"spark.sql.shuffle.partitions": "8"}. schedule: cron or "" (on demand). Run it with run_pipeline; other pipelines
    run it with a Run pipeline step.
    mode="streaming": a streaming job, always on once started (start_streaming_job; no schedule, retries or time limit). The file
    starts Spark structured streaming queries and ends; the job keeps them running. `poldrix.read_eventstream(spark, "<name>")` reads
    one of `eventstreams` (Kafka: key, value as text, eventstream, partition, offset, timestamp; the job gets a Kafka key of its own).
    Name each query (.queryName("x")): its checkpoint is Files/_checkpoints/job-<id>/x, and restarts resume there. A failure restarts
    it (10 s, doubling, at most 5 min); after max_failures within failure_window_minutes it gives up and its run fails (the pipeline's
    notifications). At most spark.driver.memory 2g, spark.master local[2]."""
    w = await _writer(workspace)
    pid_ = w["project-id"]
    if lakehouse not in [lh["sql_endpoint"] for lh in await svc.lakehouses(me(), pid_) if lh.get("sql_endpoint")]:
        raise ToolError(f"no lakehouse {lakehouse!r} in this workspace")
    if not script.endswith(".py") or script not in {f["name"] for f in await nbstore.list_files(pid_)}:
        raise ToolError(f"no .py file {script!r} in this workspace (write_workspace_file)")
    job = {"args": args or [], "conf": conf or {}}
    if mode == "streaming":
        job.update(mode="streaming", eventstreams=eventstreams or [], max_failures=max_failures, failure_window=failure_window_minutes)
        retries, timeout_minutes = 0, 0
    elif mode != "batch":
        raise ToolError('mode: "batch" or "streaming"')
    step = {"kind": "script", "name": "job", "script": script, "lakehouse": lakehouse,
            "parameters": pl.spark_job_json(job), "retries": str(retries), "timeout": str(timeout_minutes)}
    old = pl.same_name(pid_, name.strip(), None)
    if old and not pl.is_spark_job(old):
        raise ToolError(f"{name!r} is a pipeline, not a Spark job definition: choose another name")
    settings = {**(old["settings"] if old else {}), "spark_job": True}
    if old:
        pl.update(pid_, old["id"], name.strip(), [step], schedule.strip(), settings)
        pipeline_id = old["id"]
    else:
        pipeline_id = pl.create(pid_, name.strip(), [step], schedule.strip(), me(), settings)
    if pl.identity(pid_) is None:
        await pl.enable(me(), pid_, w["project-name"])
    out = _pipeline_out(pl.get(pid_, pipeline_id))
    if mode == "streaming":
        from . import streamjobs
        out["streaming"] = streamjobs.status(pipeline_id)
        out["hint"] = ("running: saved; it goes on with the new file and settings after stop_streaming_job + start_streaming_job"
                       if out["streaming"]["running"] else "start it with start_streaming_job")
    return out


def _streaming_job(pid: str, job: str | int) -> dict:
    p = _pipeline_by(pid, job)
    if pl.streaming_of(p) is None:
        raise ToolError(f"{p['name']!r} isn't a streaming Spark job definition (save_spark_job with mode=\"streaming\")")
    return p


@tool("destroys")
async def start_streaming_job(workspace: str, job: str | int) -> dict:
    """Start a streaming Spark job definition (by name or id) and keep it running: it restarts itself after failures and gives up
    after its max_failures within its window. Poll get_streaming_job for its state, queries and last error."""
    from . import streamjobs
    w = await _writer(workspace)
    p = _streaming_job(w["project-id"], job)
    return {"job": p["name"], **await streamjobs.start(me(), w["project-id"], p),
            "url": f"{config.PUBLIC_URL}/w/{w['project-id']}/pipelines/{p['id']}"}


@tool("adds")
async def stop_streaming_job(workspace: str, job: str | int) -> dict:
    """Stop a streaming Spark job definition: its run is canceled; its checkpoints stay, so the next start resumes."""
    from . import streamjobs
    w = await _writer(workspace)
    p = _streaming_job(w["project-id"], job)
    return {"job": p["name"], **await streamjobs.stop(w["project-id"], p)}


@tool("reads")
async def get_streaming_job(workspace: str, job: str | int) -> dict:
    """How a streaming Spark job definition goes: state (starting, running, restarting, gave up, stopped, ended), running since,
    restarts, the last error, and each query's last batch (number, rows, rows a second). Its run's log: get_run with run_id."""
    from . import streamjobs
    w = await _ws(workspace)
    p = _streaming_job(w["project-id"], job)
    return {"job": p["name"], "pipeline_id": p["id"], **streamjobs.status(p["id"]), "settings": pl.streaming_of(p)}


@tool("destroys")
async def answer_approval(workspace: str, approval_id: int, approve: bool, comment: str = "") -> dict:
    """Answer what a run's Approval step asks (get_run lists them): the run goes on (approve) or stops there. Who: the people the
    step names, or else the workspace's admins and members; never whoever started the run (for a scheduled or triggered run,
    the pipeline's last editor), nor the last editor when the step names only them. A run unanswered for a couple of minutes pauses (status WAITING:
    it holds no place in the queue); answering it continues it as a new run, returned as continued_run."""
    from . import approvals
    w = await _ws(workspace)
    a = approvals.get(approval_id)
    if not a or a["project_id"] != w["project-id"]:
        raise ToolError("no such approval in this workspace")
    done = await approvals.answer(me(), w["project-id"], approval_id, approve, comment)
    went_on = approvals.continued_run(approval_id) if done.get("paused") else None
    return {"approval": done, **({"continued_run": went_on} if went_on else {})}


@tool("adds")
async def mark_private_column(lakehouse: str, schema: str, table: str, column: str, private: bool) -> dict:
    """Say that a column flagged as private data isn't (private=false: the flag and its to-do go), or is after all (true).
    To look for private data in a table: private_data."""
    pid = await _lh(lakehouse, write=True)
    await privatedata.dismiss(me(), pid, lakehouse, schema, table, column, not private)
    return {"table": f"{lakehouse}.{schema}.{table}", "column": column, "private": private}


@tool("adds")
async def share_item(workspace: str, kind: str, item: str | int, with_workspace: str) -> dict:
    """Share a semantic model (kind "model": its name or id) or a report (kind "report": its id) read-only with another workspace
    you're in (workspace admins). There it's listed, opened and (a model) asked with each person's own table access: share its
    tables too (share_table). unshare_item ends it."""
    from . import itemshares
    w, other = await _ws(workspace), await _ws(with_workspace)
    if kind == "model":
        ref = _model(w["project-id"], item)["id"]
    elif kind == "report":
        ref = int(item)
    else:
        raise ToolError('kind is "model" or "report"')
    r = await itemshares.share(me(), w["project-id"], kind, ref, other["project-id"])
    return {"shared": kind, "id": ref, "with": r["with"]}


@tool("destroys")
async def unshare_item(workspace: str, kind: str, item: str | int, with_workspace: str) -> dict:
    """Stop sharing a semantic model or report with a workspace (share_item)."""
    from . import itemshares
    w, other = await _ws(workspace), await _ws(with_workspace)
    ref = _model(w["project-id"], item)["id"] if kind == "model" else int(item)
    s = next((x for x in itemshares.of_item(kind, ref) if x["to_pid"] == other["project-id"] and x["project_id"] == w["project-id"]), None)
    if not s:
        raise ToolError("it isn't shared with that workspace")
    await itemshares.unshare(me(), w["project-id"], s["id"])
    return {"unshared": kind, "id": ref, "with": other["project-name"]}


@tool("adds")
async def set_workspace_events(workspace: str, on: bool) -> dict:
    """Send what happens in the workspace (changes, files, runs and their ends, who) to its eventstream workspace_events, or stop
    (workspace admins; real-time must be on). Streaming alerts, the eventhouse and event triggers can use it."""
    from . import wsevents
    w = await _ws(workspace)
    await wsevents.switch(me(), w["project-id"], on)
    return {"workspace": w["project-name"], "events": on, "eventstream": wsevents.TOPIC}


@tool("adds")
async def set_workspace_monitoring(workspace: str, lakehouse: str | None = None, export_now: bool = False) -> dict:
    """Workspace monitoring: the workspace's activity, queries and pipeline runs appended every 15 minutes as tables
    <lakehouse>.monitoring.activity / .queries / .runs (kept 30 days; who did what by name, no SQL text, error texts or e-mails:
    lakehouse readers see them). lakehouse: switch it on into that lakehouse of the workspace (workspace admins), "" = off (the
    tables stay), left out = unchanged. export_now: append what's new right away. Returns its state. Query them with run_sql."""
    from . import monitoring
    w = await _ws(workspace)
    pid = w["project-id"]
    if lakehouse is not None:
        await monitoring.switch(me(), pid, lakehouse or None, w["project-name"])
    out: dict = {}
    if export_now:
        await svc.require(me(), pid, "read_grants", "export the workspace's monitoring")
        out["exported"] = await monitoring.export(pid)
    m = monitoring.get(pid)
    return {**out, "monitoring": f"{m['lakehouse']}.{monitoring.NAMESPACE}" if m else None,
            **({"last_export": m["exported_at"] or None, "error": m["error"] or None} if m else {})}


@tool("adds")
async def create_automl(lakehouse: str, table: str, target: str, task: str = "auto", budget_seconds: int = 300, features: str = "",
                        model: str = "", run_now: bool = False) -> dict:
    """AutoML (FLAML): write a notebook that learns to predict `target` from the other columns of `table` (schema.table; or features,
    comma-separated), tries models for budget_seconds (60, 300, 900, 1800, 3600), logs the best to MLflow and registers it as `model`
    (default <table>-<target>). task: "auto", "classification" or "regression". run_now: run it as the workspace identity and return the
    run (get_run follows it); else it's there to read and run. Then score other tables with score_table."""
    from . import automl
    pid = await _lh(lakehouse, write=True)
    w = await _ws(pid)
    schema, _, tb = table.partition(".")
    cols = [c["name"] for c in await svc.describe(me(), lakehouse, schema, tb)]
    d = automl.clean(lakehouse, table, target, task, budget_seconds, features, model, cols)
    nb = await automl.free_name(pid, tb, d["target"])
    await write_notebook(pid, nb, automl.cells(w["project-name"], d), lakehouse=lakehouse, attach_lakehouse=False)
    out = {"notebook": nb, "model": d["model"], "task": d["task"]}
    if run_now:
        if pl.identity(pid) is None:
            await pl.enable(me(), pid, w["project-name"])
        p, run_id = await pl.run_notebook_now(me(), pid, w["project-name"], nb, None)
        out.update(pipeline_id=p["id"], run_id=run_id)
    return out


@tool("adds")
async def link_git(workspace: str, repo: str, branch: str = "main", folder: str = "", token: str = "", username: str = "") -> dict:
    """Link the workspace to a git repository (workspace admins): https URL, branch, a folder in it, and an access token that may
    push (kept encrypted). Then git_status, git_commit and git_update. A server on your own network needs a gateway entry."""
    w = await _writer(workspace)
    await svc.require(me(), w["project-id"], "read_grants", "link a repository")
    await gitsync.set_link(me(), w["project-id"], repo, branch, folder, token, None, username)
    n = await gitsync.agree_where_same(me(), w["project-id"])
    return {"linked": repo, "branch": branch, "same_already": n}


@tool("destroys")
async def unlink_git(workspace: str) -> dict:
    """Unlink the workspace's git repository (the repository itself is untouched)."""
    w = await _writer(workspace)
    await svc.require(me(), w["project-id"], "read_grants", "unlink the repository")
    gitsync.unlink(w["project-id"])
    return {"unlinked": w["project-name"]}


@tool("destroys")
async def delete_eventstream(workspace: str, eventstream: str) -> dict:
    """Delete an eventstream (recycle bin, 7 days); refused while eventhouse tables read from it."""
    w, info, can_write = await _rt(workspace)
    if not can_write:
        raise ToolError("viewers can't delete eventstreams")
    await recycle.eventstream(me(), w["project-id"], eventstream, can_write)
    return {"deleted": eventstream}


@tool("destroys")
async def delete_variable_library(workspace: str, library: str | int) -> dict:
    """Delete a variable library (recycle bin, 7 days); refused while pipelines use it."""
    w = await _writer(workspace)
    hit = next((x for x in variables.list_for(w["project-id"]) if str(x["id"]) == str(library) or x["name"] == str(library)), None)
    if not hit:
        raise ToolError(f"no variable library {library!r}")
    return {"deleted": recycle.library(w["project-id"], hit["id"], me())}


@tool("adds")
async def rename_folder(workspace: str, path: str, name: str) -> dict:
    """Rename a folder of the workspace's item list (path "A / B")."""
    w = await _writer(workspace)
    fid = _folder_id(w["project-id"], path)
    if fid is None:
        raise ToolError("name a folder")
    folders.rename(w["project-id"], fid, name)
    return {"renamed": path, "to": name}


@tool("destroys")
async def delete_folder(workspace: str, path: str) -> dict:
    """Delete a folder of the item list: its items move up a level, nothing is deleted."""
    w = await _writer(workspace)
    fid = _folder_id(w["project-id"], path)
    if fid is None:
        raise ToolError("name a folder")
    return {"deleted": folders.delete(w["project-id"], fid)}


@tool("destroys")
async def delete_deployment(deployment: str | int) -> dict:
    """Delete a deployment pipeline (its stages' workspaces stay)."""
    hit = next((d for d in await deployments.list_for(me()) if str(d["id"]) == str(deployment) or d["name"] == str(deployment)), None)
    if not hit:
        raise ToolError(f"no deployment pipeline {deployment!r} (list_deployments)")
    return {"deleted": await deployments.delete(me(), hit["id"])}


@tool("reads")
async def list_gateway() -> dict:
    """Servers on the platform's own network that it may reach (platform admins): connections, webhooks, git, S3 shortcuts,
    notebooks and pipeline runs. Each: host, port, addresses, whether the host firewall opened them."""
    from . import gateway
    if me().kind != "admin":
        raise ToolError("the gateway is for platform admins")
    return {"entries": gateway.entries(), "private_s3": gateway.private_s3()}


@tool("adds")
async def save_gateway_entry(host: str, port: int, note: str = "") -> dict:
    """Allow a server on your own network, by name or address and TCP port (platform admins). Internet addresses need no entry."""
    from . import gateway
    if me().kind != "admin":
        raise ToolError("the gateway is for platform admins")
    return {"allowed": await gateway.add(host, port, note, me().username)}


@tool("destroys")
async def remove_gateway_entry(host: str, port: int) -> dict:
    """Close a server of the gateway again (platform admins)."""
    from . import gateway
    if me().kind != "admin":
        raise ToolError("the gateway is for platform admins")
    return {"removed": gateway.remove(host, port), "host": host, "port": port}


@tool("reads")
async def platform_alerts() -> dict:
    """Platform alerts (platform admins): what Status calls a problem and lasts (5 minutes when bad, 15 when a warning)
    is emailed to the platform admins, reminded and resolved. Open and lately resolved alerts, the last emails (failed
    ones too), who gets them (admins seen in the last 30 days)."""
    from . import platformalerts as pa
    if me().kind != "admin":
        raise ToolError("platform alerts are for platform admins")
    r = pa.recent(10)
    when = lambda t: _when(t) if t else None                # noqa: E731
    one = lambda a: {"level": a["level"], "problem": a["text"], "since": when(a["first_seen"]), "mailed": when(a["notified_at"]),  # noqa: E731
                     **({"resolved": when(a["resolved_at"])} if a["resolved_at"] else {})}
    return {"open": [one(a) for a in r["open"]], "resolved": [one(a) for a in r["resolved"]],
            "emails": [{"at": when(m["at"]), "to": m["to_n"], "subject": m["subject"], "kind": m["kind"] or "alert", **({"failed": m["failed"]} if m["failed"] else {})} for m in r["mails"]],
            "recipients": [{"name": a["name"], "email": a["email"], "seen": when(a["seen"])} for a in r["admins"]]}


@tool("adds")
async def test_platform_alerts() -> dict:
    """Send a test email to the platform admins (platform admins; at most one a minute; it doesn't hold back real alerts)."""
    from . import platformalerts as pa
    if me().kind != "admin":
        raise ToolError("platform alerts are for platform admins")
    return {"sent_to": await pa.test(me().name or me().username)}


@tool("adds")
async def transform_events(workspace: str, name: str, source: str, filters: list[dict] | None = None, fields: list[dict] | None = None,
                           aggregate: dict | None = None, preview_only: bool = False, union: list[str] | None = None,
                           expand: dict | None = None, join: dict | None = None) -> dict:
    """No-code stream transformation (Fabric eventstream transforms): a materialized view of the eventhouse made from
    choices, up to date as events arrive. source: an eventhouse table or view. First, optionally: union: [more tables or
    views] (their common fields, same types); expand: {"column": a JSON array (jsonb or text) or array field, "as": the
    element's name, "fields": [{"key", "as", "type": text|integer|decimal|double|boolean|timestamp}]} (a row per element,
    keys of each as fields); join: {"with": table or view, "kind": "inner"|"left", "on": [{"left", "right"}], "columns":
    [its fields; none: all], "within": a window below and "time", "other_time" (another stream: its events that close in
    time; without: a lookup, kept up to date)}. Then on what those make: filters: [{"column", "op", "value"}]
    (op: =, !=, >, >=, <, <=, contains, starts with, is empty, is not empty; all must hold). fields: [{"column", "as"}]
    (none: all). aggregate: {"time": a timestamp column, "window": "10 seconds" | "1 minute" | "5 minutes" | "15 minutes" |
    "1 hour" | "1 day" (or "" for all time), "group_by": [columns], "measures": [{"fn": count | sum | avg | min | max |
    count distinct, "column", "as"}]}. preview_only: the SQL and the first rows, nothing made."""
    from . import rttransform
    w = await _writer(workspace)
    spec = {"source": source, "name": name, "filters": filters or [], "fields": fields or [], **({"aggregate": aggregate} if aggregate else {}),
            **({"union": union} if union else {}), **({"expand": expand} if expand else {}), **({"join": join} if join else {})}
    try:
        return await (rttransform.preview(w["project-id"], spec) if preview_only else rttransform.create(w["project-id"], spec))
    except ApiError as e:
        raise ToolError(str(e)) from None


@tool("reads")
async def tenant_settings() -> dict:
    """Features platform admins switch off for everyone (Fabric: tenant settings): downloads, sharing with other
    workspaces, apps, email subscriptions, Git sync with outside hosts, AI models outside the platform. Off is enforced
    whoever asks; a tool for a feature that's off says so."""
    from . import tenant
    me()
    return {"settings": [{"key": s["key"], "feature": s["label"], "on": s["on"], "what": s["what"]} for s in tenant.all_()]}


@tool("adds")
async def set_tenant_setting(key: str, on: bool) -> dict:
    """Switch a feature on or off for everyone (platform admins; keys from tenant_settings). Audited."""
    from . import tenant
    if me().kind != "admin":
        raise ToolError("platform admins change tenant settings")
    try:
        tenant.set_(key, on, me().name or me().username)
    except ApiError as e:
        raise ToolError(str(e)) from None
    audit.record(me().username, me().sub, "mcp", "Changed a tenant setting", detail={"setting": key, "on": on})
    return {"key": key, "on": on}


@tool("reads")
async def list_showcases() -> dict:
    """Finished examples on public data that import_showcase puts in a new workspace: size, source and license, and a warning
    when this server is small for one."""
    from . import showcases
    me()
    memory = await showcases.server_memory()
    return {"showcases": [{k: s[k] for k in ("slug", "title", "summary", "rows", "scale", "download", "source")} | ({"warning": w} if (w := showcases.tight(s, memory)) else {})
                          for s in showcases.gallery()]}


@tool("adds")
async def import_showcase(slug: str) -> dict:
    """Import a showcase (slugs: list_showcases) into a new workspace: its tables, pipeline and report; the pipeline then loads all its
    data from the public source. Ask first when list_showcases gives a warning. Follow with get_job, then monitor_runs."""
    from . import showcases
    try:
        got = await showcases.start(me(), slug)
    except ApiError as e:
        raise ToolError(str(e)) from None
    audit.record(me().username, me().sub, "mcp", "Imported a showcase", got["pid"], detail={"showcase": slug})
    return {"workspace": got["name"], "workspace_id": got["pid"], "job": got["job"]}


@tool("adds")
async def set_help_links(who: str = "admins", support_url: str = "") -> dict:
    """Who sees the Help & feedback menu's links to Poldrix's GitHub: "admins" (default), "everyone" or "nobody" (platform admins
    set it). support_url: the organisation's own support page, shown instead. Audited."""
    from . import helplinks
    if me().kind != "admin":
        raise ToolError("platform admins change the help links")
    try:
        got = helplinks.set_(who, support_url, me().name or me().username)
    except ApiError as e:
        raise ToolError(str(e)) from None
    audit.record(me().username, me().sub, "mcp", "Changed the help links", detail={"who": got["who"], "support_url": got["support_url"]})
    return got


@tool("reads")
async def embed_sites() -> dict:
    """Reports in other sites: the sites that may show the platform's reports in their pages (platform admins set them)."""
    from . import embed
    return {"sites": embed.sites()}


@tool("destroys")
async def set_embed_sites(sites: list[str]) -> dict:
    """Platform admins: the sites that may show reports in their pages, all of them (https://intranet.example.com or
    https://*.example.com; [] for none). Viewers there sign in with their own account. Audited."""
    from . import embed
    if me().kind != "admin":
        raise ToolError("platform admins set the sites that may show reports")
    try:
        got = embed.set_(sites, me().name or me().username)
    except ApiError as e:
        raise ToolError(str(e)) from None
    audit.record(me().username, me().sub, "mcp", "Changed the sites that may show reports", detail={"sites": ", ".join(got)[:200]})
    return {"sites": got}


@tool("reads")
async def report_embed_code(workspace: str, report: str | int) -> dict:
    """The iframe to put a report in a page of an allowed site (embed_sites). People sign in with their own account and
    see what they may see there; nothing is public."""
    from . import embed
    w = await _ws(workspace)
    r = await _report(w["project-id"], report)
    url = f"{config.PUBLIC_URL}/embed/w/{w['project-id']}/report/{r['dashboard_id']}"
    return {"url": url, "html": f'<iframe src="{url}" width="100%" height="640" style="border:0" title="{html.escape(r["title"], quote=True)}"></iframe>',
            "allowed_sites": embed.sites()}


@tool("reads")
async def run_limits() -> dict:
    """Surge protection (platform admins): how many pipeline runs a workspace may have at once. "*": every workspace's
    setting; per workspace: its own (0 = no limit). The platform runs 3 at once; the others wait in the queue."""
    from . import wslimits
    if me().kind != "admin":
        raise ToolError("platform admins see the run limits")
    rows = wslimits.all_()
    return {"slots": wslimits.SLOTS, "every_workspace": (rows.get("*") or {}).get("runs"),
            "workspaces": {k: v["runs"] for k, v in rows.items() if k != "*"}}


@tool("adds")
async def set_run_limit(workspace: str, runs: int = -1) -> dict:
    """Surge protection (platform admins): at most `runs` (1 or 2) pipeline runs at once for a workspace, or for every
    workspace with workspace "*"; 0 (one workspace): no limit; -1: remove the setting. Holds for runs started after it. Audited."""
    from . import wslimits
    if me().kind != "admin":
        raise ToolError("platform admins set run limits")
    pid = "*" if workspace == "*" else (await _ws(workspace))["project-id"]
    try:
        wslimits.set_(pid, None if runs < 0 else runs, me().name or me().username)
    except ApiError as e:
        raise ToolError(str(e)) from None
    audit.record(me().username, me().sub, "mcp", "Set the runs a workspace may have at once" if pid != "*" else "Set the runs every workspace may have at once",
                 "" if pid == "*" else pid, detail={"runs": runs})
    return {"workspace": workspace, "runs_at_once": wslimits.runs_for(pid) if pid != "*" else (None if runs < 0 else runs)}


@tool("reads")
async def ai_evals(suite: str = "") -> dict:
    """The AI evals scoreboard (platform admins): per AI use, the latest score with its model, the one before (another
    model or prompt), whether it's out of date. With suite (sql, functions, complete, search, docs): that run's cases."""
    from . import aievals
    if me().kind != "admin":
        raise ToolError("the AI evals are for platform admins")
    if suite:
        r = aievals.latest(suite)
        if r is None:
            raise ToolError(f"no run of {suite!r} yet")
        return {"suite": suite, "model": r["model"], "passed": r["passed"], "total": r["total"], "seconds": r["seconds"], "at": _when(r["at"]),
                **({"error": r["error"]} if r["error"] else {}), "cases": r["details"]}
    out = []
    for e in aievals.board():
        l, b = e["last"], e["before"]
        out.append({"suite": e["suite"], "use": e["label"], "model_now": e["model_now"] or None, "running": e["running"], "out_of_date": e["stale"],
                    "last": {"model": l["model"], "passed": l["passed"], "total": l["total"], "at": _when(l["at"]), **({"error": l["error"]} if l["error"] else {})} if l else None,
                    "before": {"model": b["model"], "passed": b["passed"], "total": b["total"]} if b else None})
    return {"suites": out}


@tool("adds")
async def run_ai_evals(suite: str = "all") -> dict:
    """Run the AI evals in the background (platform admins): one suite, or "all"; ai_evals shows the scores when done."""
    from . import aievals
    if me().kind != "admin":
        raise ToolError("the AI evals are for platform admins")
    if suite != "all" and suite not in aievals.RUNNERS:
        raise ToolError(f"no suite {suite!r}: {', '.join(aievals.RUNNERS)} or all")
    return {"started": aievals.schedule(list(aievals.RUNNERS) if suite == "all" else [suite], by=me().name or me().username)}


# ── data science (MLflow) ───────────────────────────────────────────────
@tool("reads")
async def list_experiments(workspace: str) -> dict:
    """ML experiments and registered models of a workspace (its own MLflow workspace)."""
    w = await _ws(workspace)
    exps = await ml.experiments(w["project-id"])
    models = await ml.models(w["project-id"])
    return {"experiments": [{"id": e["experiment_id"], "name": e["name"]} for e in exps],
            "mlflow_workspace": ml.workspace_name(w["project-id"]),
            "models": [{"name": m["name"], "latest_versions": [
                {"version": v["version"], "run_id": v.get("run_id"), "status": v.get("status")}
                for v in m.get("latest_versions", [])],
                "aliases": {a["alias"]: a["version"] for a in m.get("aliases") or [] if a.get("alias")}} for m in models],
            "tracking_uri": f"{config.PUBLIC_URL}/mlflow",
            "notebook_usage": f'mlflow = poldrix.mlflow("<experiment>", workspace="{w["project-name"]}")'}


@tool("adds")
async def create_experiment(workspace: str, name: str) -> dict:
    """Create an ML experiment in the workspace."""
    w = await _writer(workspace)
    eid = await ml.create_experiment(w["project-id"], name.strip())
    return {"experiment_id": eid, "name": name.strip(), "mlflow_workspace": ml.workspace_name(w["project-id"])}


@tool("destroys")
async def ml_model_version(workspace: str, model: str, action: str, version: int | str = "", alias: str = "") -> dict:
    """A registered model's versions: action "delete" deletes one (refused while an endpoint serves it),
    "alias" points an alias such as champion or challenger at it (models:/<model>@<alias> loads it; the
    alias moves from another version), "remove_alias" takes an alias off the model (no version needed)."""
    w = await _writer(workspace)
    pid = w["project-id"]
    try:
        if action == "delete":
            return {"model": model, "deleted_version": await ml.delete_version(pid, model, version)}
        if action == "alias":
            return {"model": model, "alias": alias.strip(), "version": await ml.set_alias(pid, model, alias, version)}
        if action == "remove_alias":
            await ml.remove_alias(pid, model, alias.strip())
            return {"model": model, "removed_alias": alias.strip()}
    except ApiError as ex:
        raise ToolError(str(ex)) from None
    raise ToolError('action: "delete", "alias" or "remove_alias"')


def _maybe_json(v: str):
    try:
        return json.loads(v) if v[:1] in "[{" else v
    except ValueError:
        return v


@tool("reads")
async def list_ml_runs(workspace: str, experiment: str, max_results: int = 20) -> dict:
    """Runs of an experiment with their metrics and params, newest first. "record": what each run noted by itself about where it
    came from: tables with their snapshots, the notebook's version, Git commit, environment, packages (the full list is the
    run's file poldrix/packages.txt), prompts and AI model. "not known" means it couldn't be found out."""
    w = await _ws(workspace)
    exp = next((e for e in await ml.experiments(w["project-id"])
                if e["experiment_id"] == experiment or e["name"] == experiment), None)
    if exp is None:
        raise ToolError(f"no experiment {experiment!r} in this workspace")
    d = await ml._api(w["project-id"], "POST", "runs/search", json={"experiment_ids": [exp["experiment_id"]],
                                                   "max_results": max(1, min(max_results, 200)),
                                                   "order_by": ["attributes.start_time DESC"]})
    runs = []
    for r in d.get("runs", []):
        data = r.get("data", {})
        runs.append({"run_id": r["info"]["run_id"], "name": r["info"].get("run_name"),
                     "status": r["info"].get("status"),
                     "metrics": {m["key"]: m["value"] for m in data.get("metrics", [])},
                     "params": {p["key"]: p["value"] for p in data.get("params", [])[:30]},
                     "record": {t["key"].removeprefix("poldrix."): _maybe_json(t["value"]) for t in data.get("tags", [])
                                if t["key"].startswith("poldrix.")}})
    return {"experiment": exp["name"], "runs": runs}


# ── HTTP plumbing ───────────────────────────────────────────────────────
http_app = None


@contextlib.asynccontextmanager
async def running():
    """Studio's lifespan: a fresh transport + session manager each time (they run once)."""
    global http_app
    http_app = mcp.streamable_http_app(
        streamable_http_path="/mcp", stateless_http=True, json_response=True,
        # bearer-token auth on every request: DNS-rebinding protection (for local, unauthenticated
        # servers) adds nothing here and would reject the public host name
        transport_security=TransportSecuritySettings(enable_dns_rebinding_protection=False))
    async with mcp.session_manager.run():
        yield


async def _authenticate(headers: dict) -> User:
    auth = headers.get(b"authorization", b"").decode()
    if not auth.lower().startswith("bearer "):
        raise tokens.Invalid("send Authorization: Bearer <personal access token> (Studio > Access tokens)")
    tok = auth[7:].strip()
    if tok.startswith(tokens.PREFIX):
        return await tokens.user_for(tok)
    from .api import _verify
    from starlette.requests import Request
    scope = {"type": "http", "headers": [(b"authorization", auth.encode())]}
    try:
        _, claims = _verify(Request(scope))
    except HTTPException as e:
        raise tokens.Invalid(str(e.detail))
    return User(sid="", sub=claims["sub"], username=claims.get("preferred_username", claims["sub"]),
                name=claims.get("name", ""), token=tok)


class Dispatch:
    """ASGI middleware: /mcp goes to the MCP server, as the bearer token's person."""

    def __init__(self, app):
        self.app = app

    async def __call__(self, scope, receive, send):
        if scope["type"] != "http" or scope["path"].rstrip("/") != "/mcp":
            return await self.app(scope, receive, send)
        try:
            user = await _authenticate(dict(scope["headers"]))
            from . import platformalerts
            platformalerts.seen(user)                      # (an admin working only through MCP is one too)
        except tokens.Invalid as e:
            body = json.dumps({"error": "unauthorized", "detail": str(e)}).encode()
            await send({"type": "http.response.start", "status": 401, "headers": [
                (b"content-type", b"application/json"),
                (b"www-authenticate", b'Bearer realm="poldrix", error="invalid_token"')]})
            await send({"type": "http.response.body", "body": body})
            return
        reset = _user.set(user)
        try:
            await http_app(dict(scope, path="/mcp", raw_path=b"/mcp"), receive, send)
        finally:
            _user.reset(reset)
