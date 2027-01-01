"""Workspace items (Fabric's item list) and the cross-workspace Catalog / Monitor views.

Every item type lives where it naturally belongs (warehouses in Lakekeeper, notebooks in
the workspace store, pipelines/queries/report links in Studio's DB, topics in Kafka);
this module only gathers them into one list, always as the signed-in user.
"""
import json
import re
import asyncio
import urllib.parse
from datetime import datetime, timezone

from . import config, db, folders, listcache, nbstore, pipelines as pl, realtime as rt, reports as rpt, services as svc
from .auth import User
from .services import ApiError


def _n(n, word: str) -> str:
    """3 steps, 1 step."""
    return f"{n} {word}{'' if n == 1 else 's'}"


def _when(p: dict) -> str:
    """A pipeline's schedule in words, as its row in the item list says it: "every day at 04:15", "on demand"."""
    from . import schedules
    es = pl.schedules_of(p)
    if not es:
        return "on demand"
    on = [e for e in es if schedules.is_on(e)]
    if not on:                                       # (switched off: said first, the list's line is short)
        text = schedules.describe_entry({**es[0], "on": True})
        return "schedule off: " + text[:1].lower() + text[1:] + (f" and {len(es) - 1} more" if len(es) > 1 else "")
    text = schedules.describe_entry(on[0])
    return text[:1].lower() + text[1:] + (f" and {len(es) - 1} more" if len(es) > 1 else "")


TYPES = {  # type -> (label, description) in "+ New item" order
    "lakehouse": ("Lakehouse", "Tables and files, with a SQL endpoint"),
    "notebook": ("Notebook", "Python, Spark and SQL against your lakehouses"),
    "pipeline": ("Pipeline", "Notebook, SQL, script and copy steps, on a schedule"),
    "query": ("SQL query", "A saved query on a lakehouse or the eventhouse"),
    "semantic": ("Semantic model", "Measures and relationships defined once, for agents, reports and SQL"),
    "agent": ("Data agent", "Answers questions about your tables in plain language"),
    "streamrule": ("Streaming alert", "Reacts within seconds to an eventstream's events, per machine, order, …"),
    "scorecard": ("Scorecard", "Goals with targets and owners on a model's measures, followed every day"),
    "function": ("User data functions", "Python functions to call from pipelines, notebooks and Studio"),
    "library": ("Variable library", "Values for pipelines and notebooks, with a set per stage"),
    "report": ("Report", "Charts on your lakehouse tables, refreshed live"),
    "app": ("App", "A Streamlit app on your data, for the workspace's people, as each of them"),
    "eventstream": ("Eventstream", "A stream of events your apps send in"),
    "eventhouse": ("Eventhouse", "Streaming SQL over your events"),
    "shortcut": ("Shortcut", "A table from another lakehouse, without copying"),
    "alert": ("Alert", "Watch a SQL condition, notify a webhook (Activator)"),
    "connection": ("Connection", "Credentials for an external database or S3 storage"),
    "mirror": ("Mirrored database", "Keep a copy of a Postgres/MySQL schema in a lakehouse, or tables another tool keeps current (open mirroring)"),
    "sqldb": ("SQL database", "A Postgres database for apps, mirrored into a lakehouse if you like"),
    "copyjob": ("Copy job", "Pick tables of a database and how each is copied, on a schedule"),
    "dataflow": ("Dataflow", "Shape data without code (filter, join, group…) from a table, file or database into a table"),
    "sparkjob": ("Spark job definition", "A Python file run with Spark on a lakehouse, with arguments and Spark settings"),
    "experiment": ("ML experiment", "Track model training runs, metrics and models"),
    "model": ("ML model", "Versioned models registered from your experiments"),
    "environment": ("Environment", "Python libraries for this workspace's notebooks and pipelines"),
}

GROUPS = {  # how types are shown together ("+ New item", the list's filters)
    "Data": ("lakehouse", "sqldb", "shortcut", "connection", "mirror", "copyjob", "dataflow"),
    "Code": ("notebook", "pipeline", "sparkjob", "query", "function", "library", "environment"),
    "Real-time": ("eventstream", "eventhouse", "streamrule", "alert"),
    "Reports & models": ("report", "semantic", "app", "scorecard"),
    "AI": ("agent", "experiment", "model"),
}
GROUP_OF = {t: g for g, ts in GROUPS.items() for t in ts}
# items only lists have (not made with "+ New item"): the workspace's shortcuts, all on one page
LIST_TYPES = {"shortcuts": ("Shortcuts", "This workspace's shortcuts: where each points and whether it still works")}
LIST_GROUPS = {g: ts + tuple(t for t in LIST_TYPES if t.rstrip("s") in ts) for g, ts in GROUPS.items()}   # (the list's filters)


# for who only reads: what they open first; the rest, for who builds, is one line that opens (workspace.html)
READER_GROUPS = {"Reports & apps": ("report", "app", "scorecard"), "Data agents": ("agent",), "Data": ("lakehouse",)}
READER_FILTERS = {"Reports & apps": READER_GROUPS["Reports & apps"], "AI": GROUPS["AI"], "Data": (*LIST_GROUPS["Data"], "semantic"),
                  "Code": GROUPS["Code"], "Real-time": GROUPS["Real-time"]}

SCREEN = 15                         # as many items as fit a screen: a list of more shows them in their groups


def grouped(its: list[dict]) -> list[tuple[str, list[dict]]]:
    """A list's items under their groups, in the groups' order, each by the order of its types (lakehouses first), then name. One
    group without a name when they fit a screen."""
    by_name = sorted(its, key=lambda i: i["name"].lower())
    if len(its) <= SCREEN:
        return [("", by_name)] if its else []
    out = [(g, sorted((i for i in by_name if i["type"] in ts), key=lambda i: ts.index(i["type"]))) for g, ts in LIST_GROUPS.items()]
    out.append(("Other", [i for i in by_name if not any(i["type"] in ts for ts in LIST_GROUPS.values())]))
    return [(g, xs) for g, xs in out if xs]


def for_readers(its: list[dict]) -> tuple[list[tuple[str, list[dict]]], list[dict]]:
    """A list for somebody who only reads: (its groups, reports and apps first; what's for builders, by type). Nothing for a reader
    in it: as everybody has it."""
    by_name = sorted(its, key=lambda i: i["name"].lower())
    out = [(g, sorted((i for i in by_name if i["type"] in ts), key=lambda i: ts.index(i["type"]))) for g, ts in READER_GROUPS.items()]
    out = [(g, xs) for g, xs in out if xs]
    if not out:
        return grouped(its), []
    theirs = {t for ts in READER_GROUPS.values() for t in ts}
    order = {t: n for n, t in enumerate(("semantic", *CONTENT_ORDER))}
    return out, sorted((i for i in by_name if i["type"] not in theirs), key=lambda i: order.get(i["type"], len(order)))


def listed(its: list[dict]) -> list[dict]:
    """The items a list shows (not the ones shown together as one, e.g. each shortcut: the Shortcuts item)."""
    return [i for i in its if not i.get("hidden")]

SCHEMA = """
create table if not exists queries (
  id integer primary key autoincrement, project_id text, name text, target text, sql text,
  created_by text, updated_at real);
"""


def init():
    import sqlite3
    with db.conn() as c:
        c.executescript(SCHEMA)
        try:
            c.execute("alter table queries add column params text")        # a stored procedure's parameters (procedures.py)
        except sqlite3.OperationalError:
            pass
        for col in ("mode text", "spec text"):                          # a visual query (Query Studio): its steps; sql is them compiled
            try:
                c.execute(f"alter table queries add column {col}")
            except sqlite3.OperationalError:
                pass


def _dt(ts):
    if ts is None:
        return None
    if isinstance(ts, (int, float)):
        return datetime.fromtimestamp(ts, timezone.utc)
    if isinstance(ts, str):
        return datetime.fromisoformat(ts.replace("Z", "+00:00"))
    return ts


async def workspace_items(user: User, pid: str, ws_name: str = "") -> list[dict]:
    """All items of a workspace as {type, name, url, detail, modified}."""
    out = []
    from . import ml
    info = rt.info(pid)

    async def none():
        return []

    async def topics_or_none():
        try:
            return await rt.topics(pid) if info else []
        except Exception:
            return []
    # every source at once (MLflow, the catalog, workspace files, Kafka), not one after another
    exps, models, lhs, files, topics = await asyncio.gather(
        ml.experiments(pid) if ws_name else none(), ml.models(pid) if ws_name else none(),
        svc.lakehouses(user, pid), nbstore.list_files(pid), topics_or_none())
    if ws_name:
        for e in exps:
            out.append({"type": "experiment", "name": e["name"], "ref": f"experiment:{e['experiment_id']}",
                        "url": f"/w/{pid}/ml/experiments/{e['experiment_id']}", "detail": "ML experiment",
                        "modified": _dt((e.get("last_update_time") or 0) / 1000)})
        for m in models:
            v = max((int(x["version"]) for x in m.get("latest_versions", [])), default=0)
            out.append({"type": "model", "name": m["name"], "ref": f"model:{m['name']}",
                        "url": f"/w/{pid}/ml/models/{m['name']}", "detail": f"latest version {v}",
                        "modified": _dt((m.get("last_updated_timestamp") or 0) / 1000)})
    from . import shortcuts
    scs = []
    for lh in lhs:
        for s in shortcuts.list_for(lh["name"]):
            # every shortcut is an item (search finds it by its table's name, folders, MCP move_item) but the list shows them as one
            # "Shortcuts" item, the workspace's Shortcuts page: department workspaces have dozens
            d = shortcuts.describe(pid, s)
            scs.append(d)
            out.append({"type": "shortcut", "name": d["name"], "url": d["url"], "ref": d["ref"], "hidden": True,
                        "detail": d["detail"], "modified": _dt(s["created_at"])})
        ep = lh.get("sql_endpoint")
        out.append({"type": "lakehouse", "name": lh["name"], "ref": f"lakehouse:{lh['name']}",
                    "url": f"/w/{pid}/lh/{ep}" if ep else None,
                    "detail": "SQL endpoint " + ep if ep else "no SQL endpoint (created outside Studio)",
                    "modified": None})
    if scs:
        into = sorted({d["lakehouse"] for d in scs})
        out.append({"type": "shortcuts", "name": "Shortcuts", "url": f"/w/{pid}/shortcuts", "ref": "shortcuts:",
                    "detail": f"{len(scs)} into {', '.join(into)}", "count": len(scs), "lakehouses": into,
                    "modified": max((_dt(d["created_at"]) for d in scs if d["created_at"]), default=None)})
    seen = {lh["name"] for lh in lhs}                             # the catalog lists only what this person may read: the others are said, not hidden
    for r in db.q("select warehouse_name from lakehouses where project_id=? order by warehouse_name", pid):
        if r["warehouse_name"] and r["warehouse_name"] not in seen:
            out.append({"type": "lakehouse", "name": r["warehouse_name"], "ref": None, "url": None,
                        "detail": "you can't read it: a workspace member can, or an admin can add you", "modified": None})
    envs = [f for f in files if f["name"] == "requirements.txt" or re.fullmatch(r"env-[a-z][a-z0-9-]*\.txt", f["name"])]
    if envs:                                                      # (one item: the page has the workspace's own and the named ones)
        n = sum(f["name"] != "requirements.txt" for f in envs)
        out.append({"type": "environment", "name": "Environment", "url": f"/w/{pid}/environment", "ref": "environment:",
                    "detail": " · ".join([*(["requirements.txt"] if n < len(envs) else []), *([f"{n} named"] if n else [])]),
                    "modified": max(_dt(f["last_modified"]) for f in envs)})
    for f in files:
        if f["name"].endswith(".ipynb"):
            out.append({"type": "notebook", "name": f["name"][:-6], "ref": f"notebook:{f['name']}",
                        "url": f"/w/{pid}/nb/{f['name']}", "detail": "",
                        "modified": _dt(f["last_modified"])})
    for p in pl.list_for(pid):
        if pl.is_notebook_run(p):
            continue        # ad-hoc notebook runs (MCP run_notebook): their runs show in Monitor
        if (p.get("settings") or {}).get("spark_job"):
            st = p["steps"][0]
            out.append({"type": "sparkjob", "name": p["name"], "url": f"/w/{pid}/pipelines/{p['id']}", "ref": f"pipeline:{p['id']}",
                        "detail": f"{st.get('script')} on {st.get('lakehouse')} · {_when(p)}", "modified": _dt(p["created_at"])})
            continue
        if (p.get("settings") or {}).get("dataflow"):
            out.append({"type": "dataflow", "name": p["name"].removeprefix("Dataflow: "), "url": f"/w/{pid}/dataflows/{p['settings']['dataflow']}",
                        "ref": f"pipeline:{p['id']}", "detail": f"dataflow · {_when(p)}", "modified": _dt(p["created_at"])})
            continue
        if (p.get("settings") or {}).get("copy_job"):
            j = p["settings"]["copy_job"]
            out.append({"type": "copyjob", "name": p["name"], "url": f"/w/{pid}/pipelines/{p['id']}", "ref": f"pipeline:{p['id']}",
                        "detail": f"{j.get('connection')} → {j.get('lakehouse')}.{j.get('schema')} · {_n(len(j.get('tables') or []), 'table')} · "
                                  f"{_when(p)}", "modified": _dt(p["created_at"])})
            continue
        if len(p["steps"]) == 1 and p["steps"][0]["kind"] == "mirror":
            s0 = p["steps"][0]
            out.append({"type": "mirror", "name": p["name"], "url": f"/w/{pid}/pipelines/{p['id']}", "ref": f"pipeline:{p['id']}",
                        "detail": (f"open mirroring: {s0.get('lakehouse')}/{s0.get('source_url')} → " if s0.get("mode") == "open" else f"{s0.get('connection')} → ")
                                  + (f"eventstream {s0.get('target')}" if s0.get("mode") == "stream" else f"{s0.get('lakehouse')}.{s0.get('target')}") + " · "
                                  f"{_when(p)}", "modified": _dt(p["created_at"])})
            continue
        if pl.is_alert(p):
            out.append({"type": "alert", "name": p["name"], "url": f"/w/{pid}/pipelines/{p['id']}", "ref": f"pipeline:{p['id']}",
                        "detail": f"on {p['steps'][0].get('lakehouse')} · {_when(p)}",
                        "modified": _dt(p["created_at"])})
            continue
        out.append({"type": "pipeline", "name": p["name"], "url": f"/w/{pid}/pipelines/{p['id']}", "ref": f"pipeline:{p['id']}",
                    "detail": f"{_n(len(p['steps']), 'step')} · {_when(p)}",
                    "modified": _dt(p["created_at"])})
    from . import connections as cn
    for c in cn.list_for(pid):
        out.append({"type": "connection", "name": c["name"], "url": f"/w/{pid}/connections", "ref": f"connection:{c['name']}",
                    "detail": f"{cn.KINDS[c['kind']][0].split(' (')[0]} · {c['host']}/{c['database']}",
                    "modified": _dt(c["created_at"])})
    from . import querysets
    for q in db.q("select * from queries where project_id=? order by name", pid):
        out.append({"type": "query", "name": q["name"], "url": f"/w/{pid}/queries/{q['id']}", "ref": f"query:{q['id']}",
                    "detail": (f"KQL queryset · {len(querysets.tabs(q['sql']))} queries on the eventhouse" if querysets.is_set(q) else "on " + q["target"].replace("lakehouse:", "")),
                    "modified": _dt(q["updated_at"])})
    from . import agents
    for a in agents.list_for(pid):
        out.append({"type": "agent", "name": a["name"], "url": f"/w/{pid}/agents/{a['id']}", "ref": f"agent:{a['id']}",
                    "detail": f"on {_n(len(a['tables']), 'table')}", "modified": _dt(a["updated_at"])})
    from . import semantic
    for x in semantic.list_for(pid):
        out.append({"type": "semantic", "name": x["name"], "url": f"/w/{pid}/models/{x['id']}", "ref": f"semantic:{x['id']}",
                    "detail": f"{_n(len(x['definition']['measures']), 'measure')} on {_n(len(x['definition']['tables']), 'table')}", "modified": _dt(x["updated_at"])})
    from . import scorecards, streamrules, udf
    for x in streamrules.list_for(pid):
        out.append({"type": "streamrule", "name": x["name"], "url": f"/w/{pid}/rules/{x['id']}", "ref": f"streamrule:{x['id']}",
                    "detail": f"on {x['stream']}" + ("" if x["enabled"] else ", off"), "modified": _dt(x["updated_at"])})
    for x in scorecards.list_for(pid):
        out.append({"type": "scorecard", "name": x["name"], "url": f"/w/{pid}/scorecards/{x['id']}", "ref": f"scorecard:{x['id']}",
                    "detail": f"{_n(len(x['goals']), 'goal')}", "modified": _dt(x["updated_at"])})
    from . import apps
    for x in apps.list_for(pid):
        out.append({"type": "app", "name": x["name"], "url": f"/w/{pid}/apps/{x['id']}", "ref": f"app:{x['id']}",
                    "detail": x["description"] or "", "modified": _dt(x["updated_at"])})
    for x in udf.list_for(pid):
        out.append({"type": "function", "name": x["name"], "url": f"/w/{pid}/functions/{x['id']}", "ref": f"function:{x['id']}",
                    "detail": f"{_n(len(x['functions']), 'function')}", "modified": _dt(x["updated_at"])})
    from . import sqldb
    for x in sqldb.list_for(pid):
        out.append({"type": "sqldb", "name": x["name"], "url": f"/w/{pid}/sqldb/{x['id']}", "ref": f"sqldb:{x['id']}",
                    "detail": "SQL database" + (" · read-only (full)" if x["read_only"] else ""), "modified": _dt(x["created_at"])})
    from . import variables
    for x in variables.list_for(pid):
        out.append({"type": "library", "name": x["name"], "url": f"/w/{pid}/libraries/{x['id']}", "ref": f"library:{x['id']}",
                    "detail": f"{_n(len(x['variables']), 'variable')} · {x['active'] or 'default'}", "modified": _dt(x["updated_at"])})
    for r in rpt.linked(pid):
        out.append({"type": "report", "name": r["title"], "url": f"/w/{pid}/report/{r['dashboard_id']}", "ref": f"report:{r['dashboard_id']}",
                    "detail": "", "modified": _dt(r["created_at"])})
    from . import datagov, itemshares                 # shared with this workspace by others: read-only here (no ref: not renamed, moved or deleted here)
    names = await datagov.workspace_names()
    for x in semantic.list_for(pid, shared=True):
        if x.get("shared_from"):
            out.append({"type": "semantic", "name": x["name"], "url": f"/w/{pid}/models/{x['id']}", "ref": None, "shared": True,
                        "detail": f"shared from {names.get(x['shared_from'], 'another workspace')}", "modified": _dt(x["updated_at"])})
    for sh in itemshares.shared_with(pid, "report"):
        r = db.q("select * from reports where dashboard_id=?", int(sh["ref"]))
        if r:
            out.append({"type": "report", "name": r[0]["title"], "url": f"/w/{pid}/report/{sh['ref']}", "ref": None, "shared": True,
                        "detail": f"shared from {names.get(r[0]['project_id'], 'another workspace')}", "modified": _dt(sh["at"])})
    for t in topics:
        out.append({"type": "eventstream", "name": t["short"], "url": f"/w/{pid}/eventstreams/{t['short']}", "ref": f"eventstream:{t['short']}",
                    "detail": f"{_n(t['partitions'], 'partition')}", "modified": None})
    if info and await rt.in_use(pid, bool(topics)):
        out.append({"type": "eventhouse", "name": info["database"], "url": f"/w/{pid}/eventhouse", "ref": "eventhouse:",
                    "detail": "streaming SQL", "modified": None})
    return out


# ── deleting a workspace (Studio page, MCP) ─────────────────────────────
# item page -> is it there (what it isn't sure of stays: a page that doesn't open says so itself)
_THERE = {"pipelines": "select 1 from pipelines where project_id=? and id=?", "queries": "select 1 from queries where project_id=? and id=?", "models": "select 1 from semantic_models where project_id=? and id=?",
          "agents": "select 1 from agents where project_id=? and id=?", "libraries": "select 1 from variable_libraries where project_id=? and id=?", "functions": "select 1 from udfs where project_id=? and id=?",
          "scorecards": "select 1 from scorecards where project_id=? and id=?", "rules": "select 1 from stream_rules where project_id=? and id=?", "report": "select 1 from reports where project_id=? and dashboard_id=?",
          "lh": "select 1 from lakehouses where project_id=? and catalog=?"}


async def gone(user: User, urls: list) -> list[str]:
    """Which of these item pages lead nowhere any more: deleted, renamed, or in a workspace that's gone for the person (Recent tabs)."""
    from . import recycle
    out, mine, books = [], {w["project-id"] for w in await svc.workspaces(user)}, {}
    for url in [u for u in urls if isinstance(u, str)][:30]:
        m = re.match(r"^/w/([0-9a-f-]{36})(?:/([a-z-]+)/([^/?#]+))?", url)
        if not m:
            continue
        pid, kind, key = m[1], m[2], urllib.parse.unquote(m[3] or "")
        if pid not in mine:
            out.append(url)
        elif kind in _THERE and (kind == "lh" or key.isdigit()):
            if not db.q(_THERE[kind], pid, key if kind == "lh" else int(key)) or (kind == "lh" and key in recycle.names(pid, "lakehouse")):
                from . import itemshares
                if not (kind in ("models", "report") and itemshares.is_shared("model" if kind == "models" else "report", key, pid)):
                    out.append(url)                       # (shared with this workspace: still there)
        elif kind == "eventstreams":
            if key in recycle.names(pid, "eventstream"):
                out.append(url)
        elif kind == "nb":
            if pid not in books:
                try:
                    books[pid] = {f["name"] for f in await nbstore.list_files(pid)}
                except Exception:                           # noqa: BLE001 — not known
                    books[pid] = None
            if books[pid] is not None and key not in books[pid]:
                out.append(url)
    return out


async def delete_workspace(user: User, pid: str, ws_name: str):
    """For good (recycle.workspace is what people's Delete does). Everything goes: reports (dashboards, charts, datasets), real-time (topics, eventhouse),
    pipelines + identity, ML experiments/models, lakehouses + the project, workspace files,
    saved queries and connections."""
    from . import connections as cn, ml
    # the steps below use Studio's own credentials (RisingWave root, Kafka admin, Keycloak,
    # MLflow): only after Lakekeeper says this person may delete the workspace
    await svc.require(user, pid, "delete", "delete a workspace")
    from . import collab
    try:
        await collab.forget(pid)                       # (its co-editing server: shared with nobody, stopped)
    except Exception as e:                             # noqa: BLE001 — (the reconcile, every 10 minutes, tries again)
        print(f"studio: co-editing of deleted workspace {pid}: {e!r}", flush=True)
    await rpt.delete_workspace_reports(pid)
    await rpt.forget_live(pid)
    from . import samples
    samples.stop_workspace(pid)
    await rt.disable(pid)
    await pl.delete_workspace(pid)
    try:
        await ml.delete_workspace(pid)
    except Exception as e:           # MLflow down: don't keep the rest of the workspace alive
        print(f"studio: deleting ML items of {ws_name!r} failed: {e!r}", flush=True)
    await svc.delete_workspace(user, pid)
    await nbstore.delete_workspace(pid)
    db.x("delete from queries where project_id=?", pid)
    db.x("delete from agents where project_id=?", pid)
    db.x("delete from semantic_models where project_id=?", pid)
    from . import approvals, sharing
    try:
        await sharing.forget_workspace(pid)                   # (its people lose what was shared with it)
    except Exception as e:                                    # noqa: BLE001 — the workspace goes anyway; say so
        print(f"studio: shares of workspace {pid}: {e!r}", flush=True)
    approvals.forget_workspace(pid)
    from . import itemshares
    itemshares.forget_workspace(pid)                         # (models and reports it shared, or that were shared with it)
    from . import monitoring, wsevents
    wsevents.forget_workspace(pid)
    monitoring.forget_workspace(pid)
    db.x("delete from semantic_drafts where project_id=?", pid)
    db.x("delete from variable_libraries where project_id=?", pid)
    for c in cn.list_for(pid):
        cn.delete(pid, c["name"])
    cn.forget_workspace(pid)                                  # (what it shared, and what was shared with it)
    from . import gitsync, quality, scorecards, streamrules, tours, udf
    streamrules.forget_workspace(pid)
    from . import localgit, retention
    localgit.forget_workspace(pid)
    from . import finder
    finder.forget_workspace(pid)
    retention.forget_workspace(pid)
    quality.forget_workspace(pid)
    from . import tablebranch
    tablebranch.forget_workspace(pid)
    scorecards.forget_workspace(pid)
    udf.forget_workspace(pid)
    from . import apps
    await apps.forget_workspace(pid)
    gitsync.forget_workspace(pid)
    tours.forget_workspace(pid)
    from . import eventschema
    eventschema.forget(pid)
    svc.forget_aliases(pid)
    folders.forget_workspace(pid)


# ── saved queries ───────────────────────────────────────────────────────
def get_query(pid, qid):
    rows = db.q("select * from queries where project_id=? and id=?", pid, qid)
    if not rows:
        raise ApiError("Query not found.")
    return rows[0]


def save_query(pid, qid, name, target, sql, user: User, params=None, mode: str | None = None, spec: dict | None = None) -> int:
    """mode "visual": spec holds its steps and sql is them compiled (the caller compiles); "sql": just the SQL; None: as it
    was (a new one: SQL)."""
    from . import procedures
    if not name.strip():
        raise ApiError("Give the query a name.")
    procedures.check_text(sql)
    if params is None and qid:
        params = json.loads((db.q("select params from queries where project_id=? and id=?", pid, qid) or [{}])[0].get("params") or "[]")
    kept = procedures.clean(sql, params or [])
    if not (target == "eventhouse" or target.startswith("lakehouse:")):
        raise ApiError("unknown query target")
    if mode not in (None, "sql", "visual"):
        raise ApiError("A query is SQL or visual.")
    if mode == "visual" and target == "eventhouse":
        raise ApiError("A visual query runs on a lakehouse.")
    spec_text = json.dumps(spec, ensure_ascii=False) if mode == "visual" and spec else None
    if qid:
        for r in db.q("select name from queries where project_id=? and id=?", pid, qid):
            from . import audit
            audit.renamed(r["name"], name.strip())
        db.x("update queries set name=?, target=?, sql=?, params=?, updated_at=? where project_id=? and id=?",
             name.strip(), target, sql, kept, db.now(), pid, qid)
        if mode is not None:
            db.x("update queries set mode=?, spec=? where project_id=? and id=?", mode, spec_text, pid, qid)
        return qid
    return db.x("insert into queries (project_id,name,target,sql,params,created_by,updated_at,mode,spec) values (?,?,?,?,?,?,?,?,?)",
                pid, name.strip(), target, sql, kept, user.username, db.now(), mode or "sql", spec_text)


def copy_query(q: dict, to_pid: str, name: str, lakehouse: str, user: User) -> int:
    """A saved query copied with its context (SQL, parameters, what it runs on) as a new one of to_pid (the same workspace or
    another; the caller checks the person may read q's workspace and write in to_pid). lakehouse: another to run on, of to_pid."""
    from . import lakefiles
    target = f"lakehouse:{lakehouse.strip()}" if (lakehouse or "").strip() else q["target"]
    if target.startswith("lakehouse:") and lakefiles.project_of(target.split(":", 1)[1]) != to_pid:
        raise ApiError(f"{target.split(':', 1)[1]} isn't a lakehouse of that workspace: name one of its lakehouses.")
    if target == "eventhouse" and to_pid != q["project_id"]:
        if not rt.info(to_pid):
            raise ApiError("That workspace has no eventhouse.")
    spec = json.loads(q["spec"]) if q.get("mode") == "visual" and q.get("spec") else None
    if spec and target != q["target"]:                       # (its steps read the lakehouse it runs on)
        lh = target.split(":", 1)[1]
        spec = {**spec, "source": {**spec["source"], "lakehouse": lh},
                "steps": [{**st, "lakehouse": lh} if st.get("lakehouse") == spec["source"].get("lakehouse") else st for st in spec["steps"]]}
    return save_query(to_pid, None, (name or "").strip() or f"{q['name']} (copy)", target, q["sql"], user, json.loads(q.get("params") or "[]"),
                      "visual" if spec else "sql", spec)


async def run_query(user, pid, target, sql, can_write, limit: int = 500):
    if target == "eventhouse":
        from . import dataroles
        await dataroles.no_eventhouse(user, pid)
        return await rt.sql(pid, can_write, sql)
    return await svc.run_sql(user, sql, catalog=target.split(":", 1)[1], limit=limit)


# ── catalog (everything you can see, across workspaces) ─────────────────
async def catalog_shown(user: User) -> list[dict]:
    """catalog() for a page: at most listcache.LISTS seconds old, where nothing changed in Studio."""
    async def ask():
        away: list = []
        got = await catalog(user, away=away)
        return listcache.Partial(got) if away else got
    return await listcache.kept(("catalog", user.sub), listcache.LISTS, ask)


REFUSED = re.compile(r": 40[134] ")                        # (a service's answer that will be the same a moment later)


async def catalog(user: User, pid: str = "", away: list | None = None) -> list[dict]:
    """Every table and view the person can see, across workspaces (or in one), lakehouses and schemas. Lakekeeper's listings are
    asked side by side (at most 16 at once), not one after the other: the same rows, in the same order. away: gets what didn't answer."""
    def missed(e):
        if away is not None and not REFUSED.search(str(e)):
            away.append(str(e))
    wss = [w for w in await svc.workspaces(user) if not pid or w["project-id"] == pid]
    gate = asyncio.Semaphore(16)

    async def rest(path):
        async with gate:
            return await svc._rest(user, "GET", path) or {}

    async def schema(w, lh, ns):
        enc = urllib.parse.quote("\x1f".join(ns), safe="")
        listing, views = await asyncio.gather(rest(f"/{lh['id']}/namespaces/{enc}/tables"), rest(f"/{lh['id']}/namespaces/{enc}/views"))
        return [{"workspace": w["project-name"], "pid": w["project-id"], "lakehouse": lh["name"], "endpoint": lh.get("sql_endpoint"),
                 "schema": ".".join(ns), "name": ident["name"], "kind": kind}
                for kind, src in (("table", listing), ("view", views)) for ident in src.get("identifiers", [])]

    async def lakehouse(w, lh):
        try:
            top = await rest(f"/{lh['id']}/namespaces")
        except ApiError as e:
            missed(e)
            return []
        parts = await asyncio.gather(*(schema(w, lh, ns) for ns in top.get("namespaces", [])))
        return [r for p in parts for r in p]

    async def one(w):
        try:
            lhs = await svc.lakehouses(user, w["project-id"])
        except ApiError as e:
            missed(e)
            return []
        parts = await asyncio.gather(*(lakehouse(w, lh) for lh in lhs))
        return [r for p in parts for r in p]
    results = await asyncio.gather(*(one(w) for w in wss))
    return [r for rows in results for r in rows]


# ── monitor (recent runs across your workspaces) ────────────────────────
async def monitor(user: User, limit=50) -> list[dict]:
    wss = {w["project-id"]: w["project-name"] for w in await svc.my_workspaces(user)}    # (not those seen only through a share)
    names = {p["id"]: p for pid in wss for p in pl.list_for(pid)}
    gate = asyncio.Semaphore(8)
    from . import monitor as mon

    async def of(pid):                     # one question per workspace (its newest runs), not one per pipeline
        async with gate:
            try:
                got = await mon.pipeline_runs(pid, 0, limit=limit * 2)
            except Exception:
                return []
        out = []
        for r in got:
            tags = r["tags"]
            p = names.get(int(tags["poldrix/pipeline"])) if tags.get("poldrix/pipeline", "").isdigit() else None
            if p and p["project_id"] == pid:
                out.append({"id": r["runId"], "status": r["status"], "start": r["startTime"], "end": r["endTime"],
                            "trigger": tags.get("poldrix/trigger"), "by": tags.get("poldrix/by"), "pipeline": p["name"],
                            "pipeline_id": p["id"], "pid": pid, "workspace": wss[pid]})
        return out
    runs = [r for rs in await asyncio.gather(*(of(pid) for pid in wss if any(p["project_id"] == pid for p in names.values()))) for r in rs]
    for r in runs:
        r["kind"], r["url"] = "pipeline", f"/w/{r['pid']}/pipelines/{r['pipeline_id']}/runs/{r['id']}"
    # lake view refreshes started by people (SQL, notebooks, Refresh all); scheduled ones are
    # pipeline runs already (they run as the workspace identity)
    lhs = {r["catalog"]: r["project_id"] for r in db.q("select catalog, project_id from lakehouses")
           if r["project_id"] in wss}
    if lhs:
        marks = ",".join("?" * len(lhs))
        for r in db.q(f"select * from lake_view_runs where catalog in ({marks}) and who not like 'service-account-%' "
                      f"and trigger != 'job' order by id desc limit ?", *lhs, limit):
            p = lhs[r["catalog"]]
            runs.append({"kind": "lakeview", "id": r["id"], "pipeline": f"Refresh lake views ({r['catalog']})",
                         "url": f"/w/{p}/lh/{r['catalog']}?pane=lakeviews", "pid": p, "workspace": wss[p],
                         "status": "SUCCESS" if r["status"] == "success" else "FAILURE",
                         "start": r["started"], "end": r["finished"], "trigger": r["trigger"], "by": r["who"]})
    from . import jobs                      # background work started from pages (Load to table, …)
    for j in jobs.recent(wss, limit):
        runs.append({"kind": "job", "id": j["id"], "pipeline": j["title"], "url": j["url"], "pid": j["project_id"],
                     "workspace": wss.get(j["project_id"], ""), "start": j["started"], "end": j["finished"],
                     "status": {"running": "STARTED", "success": "SUCCESS"}.get(j["status"], "FAILURE"),
                     "trigger": "manual", "by": j["who"]})
    runs.sort(key=lambda r: r["start"] or 0, reverse=True)
    return runs[:limit]


_ = config


# ── renaming items (Studio's item list, MCP rename_item) ─────────────────
RENAMABLE = ("notebook", "query", "pipeline", "alert", "mirror", "copyjob", "sparkjob", "report", "connection", "agent", "app", "scorecard")


async def find_ref(user: User, pid: str, kind: str, name: str) -> str:
    """The rename ref ("query:12", "notebook:x.ipynb"…) of the item of this type and name."""
    if kind not in RENAMABLE:
        raise ApiError(f"Renaming isn't available for {kind}s. Renamable: {', '.join(RENAMABLE)}.")
    hits = [i for i in await workspace_items(user, pid) if i["type"] == kind and i.get("ref")
            and (i["name"] == name or i["ref"].split(":", 1)[1] == str(name))]
    if len(hits) != 1:
        raise ApiError(f"no single {kind} called {name!r} in this workspace" if not hits
                       else f"several {kind}s are called {name!r}")
    return hits[0]["ref"]


async def rename(user: User, pid: str, ref: str, new: str) -> dict:
    """Rename an item. Things that point at it by name move along: pipeline steps running a
    notebook or using a connection, the "Run: …" / "(scheduled)" pipelines named after a notebook."""
    kind, _, key = ref.partition(":")
    new = " ".join((new or "").split())
    if not new:
        raise ApiError("Give it a name.")
    if kind == "query":
        q = db.q("select name from queries where project_id=? and id=?", pid, int(key))
        if not q:
            raise ApiError("Query not found.")
        db.x("update queries set name=? where project_id=? and id=?", new, pid, int(key))
        from . import audit, queryschedule
        audit.renamed(q[0]["name"], new)
        await queryschedule.resync(pid, int(key))
        return {"type": "query", "old": q[0]["name"], "new": new}
    if kind == "pipeline":
        p = pl.get(pid, int(key))
        pl.update(pid, p["id"], new, p["steps"], p["schedule"] or "")
        return {"type": "pipeline", "old": p["name"], "new": new}
    if kind == "report":
        from . import nativereports as nr
        r = [x for x in rpt.linked(pid) if x["dashboard_id"] == int(key)]
        if not r:
            raise ApiError("Report not found in this workspace.")
        if nr.is_native(int(key)):
            nr.rename_report(int(key), new)
        else:
            async with rpt.Superset(user) as sc:
                await sc.call("PUT", f"/api/v1/dashboard/{int(key)}", json={"dashboard_title": new})
        db.x("update reports set title=? where project_id=? and dashboard_id=?", new, pid, int(key))
        from . import audit
        audit.renamed(r[0]["title"], new)
        return {"type": "report", "old": r[0]["title"], "new": new}
    if kind in ("agent", "app"):                                    # (both are found by id: nothing else follows)
        table = "agents" if kind == "agent" else "apps"
        r = db.q(f"select name from {table} where project_id=? and id=?", pid, int(key))
        if not r:
            raise ApiError(f"{kind.capitalize()} not found.")
        if len(new) > 100:
            raise ApiError("100 characters at most.")
        if kind == "app" and db.q("select 1 from apps where project_id=? and name=? and id<>?", pid, new, int(key)):
            raise ApiError(f"There's already an app called {new!r}.")
        db.x(f"update {table} set name=? where project_id=? and id=?", new, pid, int(key))
        from . import audit
        audit.renamed(r[0]["name"], new)
        return {"type": kind, "old": r[0]["name"], "new": new}
    if kind == "scorecard":                                         # (found by id; its goals and their history stay)
        r = db.q("select name from scorecards where project_id=? and id=?", pid, int(key))
        if not r:
            raise ApiError("Scorecard not found.")
        if len(new) > 100 or "/" in new:
            raise ApiError("100 characters at most, no /.")
        if db.q("select 1 from scorecards where project_id=? and lower(name)=? and id<>?", pid, new.lower(), int(key)):
            raise ApiError(f"There's a scorecard called {new} already.")
        db.x("update scorecards set name=? where project_id=? and id=?", new, pid, int(key))
        from . import audit
        audit.renamed(r[0]["name"], new)
        return {"type": "scorecard", "old": r[0]["name"], "new": new}
    if kind == "connection":
        from . import connections as cn
        cn.get(pid, key)
        if not cn.NAME_RE.match(new):
            raise ApiError("Connection names: lowercase letters, digits, - and _.")
        if any(c["name"] == new for c in cn.list_for(pid)):
            raise ApiError(f"There's already a connection called {new!r}.")
        if cn.shares_of(pid, key):
            raise ApiError(f"Other workspaces use {key} by its name: stop sharing it with them first (Connections page).")
        db.x("update connections set name=? where project_id=? and name=?", new, pid, key)
        folders.renamed(pid, ref, f"connection:{new}")
        from . import audit
        audit.renamed(key, new)
        moved = _repoint(pid, "connection", key, new)
        return {"type": "connection", "old": key, "new": new, "pipelines_updated": moved}
    if kind == "notebook":
        new_file = new if new.endswith(".ipynb") else new + ".ipynb"
        if new_file == key:
            return {"type": "notebook", "old": key[:-6], "new": key[:-6]}
        if any(f["name"] == new_file for f in await nbstore.list_files(pid)):
            raise ApiError(f"There's already a notebook called {new_file[:-6]!r}.")
        await nbstore.rename(pid, key, new_file)          # (refuses a name taken meanwhile too)
        folders.renamed(pid, ref, f"notebook:{new_file}")
        moved = await file_renamed(pid, key, new_file)
        return {"type": "notebook", "old": key[:-6], "new": new_file[:-6], "pipelines_updated": moved}
    raise ApiError("This item can't be renamed.")


def _repoint(pid: str, field: str, old: str, new: str) -> list[str]:
    """Pipeline steps whose `field` is `old` now say `new` (stored directly: the pipelines are
    otherwise unchanged and valid). Returns the names of the pipelines touched."""
    import json
    moved = []
    for p in pl.list_for(pid):
        def moved_step(s):
            if s.get(field) == old:
                s = {**s, field: new}
            if field == "notebook" and s.get("actions"):           # an alert that runs the notebook
                from . import alerts
                s = {**s, "actions": json.dumps([{**a, "notebook": new} if a.get("notebook") == old else a for a in alerts.actions_of(s)])}
            return s
        steps = pl.map_steps(p["steps"], moved_step)
        job = (p.get("settings") or {}).get("copy_job")
        if field == "connection" and job and job.get("connection") == old:   # a copy job names its connection too
            settings = {**p["settings"], "copy_job": {**job, "connection": new}}
            db.x("update pipelines set settings=? where project_id=? and id=?", json.dumps(settings), pid, p["id"])
        if steps != p["steps"]:
            db.x("update pipelines set steps=? where project_id=? and id=?", json.dumps(steps), pid, p["id"])
            moved.append(p["name"])
    return moved


async def file_renamed(pid: str, old: str, new: str) -> list[str]:
    """A workspace file moved (Studio, MCP or JupyterLab): pipelines running it follow, and the
    pipelines named after a notebook ("Run: x", "x (scheduled)") take the new name."""
    moved = _repoint(pid, "notebook", old, new) + _repoint(pid, "script", old, new)
    folders.renamed(pid, f"notebook:{old}", f"notebook:{new}")
    from . import nbcomments
    nbcomments.renamed(pid, old, new)
    if old.endswith(".ipynb") and new.endswith(".ipynb"):
        o, n = old[:-6], new[:-6]
        for p in pl.list_for(pid):
            for a, b in ((f"Run: {o}", f"Run: {n}"), (f"{o} (scheduled)", f"{n} (scheduled)")):
                if p["name"] == a:
                    db.x("update pipelines set name=? where project_id=? and id=?", b, pid, p["id"])
    return sorted(set(moved))


# ── deleting items (item pages' ⋯ menu, the workspace list) ──────────────
# what a workspace holds, most important first (the Workspaces lists' Contents column)
CONTENT_ORDER = ("lakehouse", "sqldb", "pipeline", "dataflow", "copyjob", "mirror", "notebook", "sparkjob", "report", "semantic", "app", "agent",
                 "query", "scorecard", "function", "alert", "streamrule", "eventstream", "eventhouse", "library", "connection", "experiment", "model", "environment", "shortcuts")


def _plural(label: str, n: int) -> str:
    word = label if label[1:2].isupper() else label[:1].lower() + label[1:]           # ("SQL database" stays as it is)
    if n == 1 or word.endswith("functions"):
        return word
    return word[:-1] + "ies" if word.endswith("y") else word + "s"


def counts(pid: str, notebooks: int | None = None) -> list[str]:
    """["3 lakehouses", "1 SQL database", "12 pipelines", …] of a workspace, most important first: from Studio's own
    records only (cheap: the Workspaces lists show it for every workspace). notebooks: counted by the caller (the store)."""
    from . import agents, apps, connections as cn, scorecards, semantic, sqldb, streamrules, udf, variables
    n: dict[str, int] = {"lakehouse": db.q("select count(*) n from lakehouses where project_id=?", pid)[0]["n"], "notebook": notebooks or 0}
    for p in pl.list_for(pid):
        st, s = p["steps"], p.get("settings") or {}
        if pl.is_notebook_run(p):
            continue
        kind = ("sparkjob" if s.get("spark_job") else "dataflow" if s.get("dataflow") else "copyjob" if s.get("copy_job")
                else "mirror" if len(st) == 1 and st[0]["kind"] == "mirror" else "alert" if pl.is_alert(p) else "pipeline")
        n[kind] = n.get(kind, 0) + 1
    for kind, rows in (("sqldb", sqldb.list_for(pid)), ("report", rpt.linked(pid)), ("semantic", semantic.list_for(pid)), ("app", apps.list_for(pid)),
                       ("agent", agents.list_for(pid)), ("scorecard", scorecards.list_for(pid)), ("function", udf.list_for(pid)),
                       ("streamrule", streamrules.list_for(pid)), ("library", variables.list_for(pid)), ("connection", cn.list_for(pid))):
        n[kind] = len(rows)
    n["query"] = db.q("select count(*) n from queries where project_id=?", pid)[0]["n"]
    return _in_words(n)


def _in_words(n: dict[str, int]) -> list[str]:
    return [f"{n[k]} {'shortcuts page' if k == 'shortcuts' else _plural(TYPES[k][0], n[k])}" for k in CONTENT_ORDER if n.get(k)]


def contents(its: list[dict]) -> list[str]:
    """counts() of a workspace's items as its own page lists them (listed), so that both say the same number."""
    n: dict[str, int] = {}
    for i in its:
        n[i["type"]] = n.get(i["type"], 0) + 1
    return _in_words(n)


DELETABLE = ("notebook", "query", "pipeline", "alert", "mirror", "copyjob", "sparkjob", "report", "eventstream", "shortcut", "agent", "library", "semantic",
             "function", "scorecard", "streamrule", "sqldb", "app", "connection", "dataflow", "experiment", "model")
# (not deleted from the list, on purpose: a lakehouse has its own form, asking for its name; the eventhouse and the environment
#  are one per workspace, its settings, not items one makes; items shared from another workspace belong to that one)


async def delete(user: User, pid: str, ref: str, can_write: bool = True) -> str:
    """Delete an item by its ref (into the recycle bin; a shortcut just goes); refuses when something
    still depends on it. Returns its name."""
    name = await _delete(user, pid, ref, can_write)
    folders.forget(pid, ref)
    return name


async def _delete(user: User, pid: str, ref: str, can_write: bool = True) -> str:
    from . import recycle
    kind, _, key = ref.partition(":")
    if kind == "notebook":
        from . import alerts
        users = [p["name"] for p in pl.list_for(pid)
                 if any(st.get("notebook") == key or any(a.get("notebook") == key for a in alerts.actions_of(st))
                        for st in pl.all_steps(p["steps"])) and not pl.is_notebook_run(p)]
        if users:
            raise ApiError(f"Pipeline(s) {', '.join(users)} run this notebook: remove it from them first.")
        for p in pl.list_for(pid):          # its ad-hoc "Run: <notebook>" pipeline goes with it
            if pl.is_notebook_run(p) and p["steps"][0].get("notebook") == key:
                pl.delete(pid, p["id"])
                await pl.delete_outputs(pid, p["id"])
        await recycle.file(pid, key, user)
        return key[:-6]
    if kind == "query":
        return recycle.query(pid, int(key), user)
    if kind == "semantic":
        return recycle.semantic(pid, int(key), user)
    if kind == "streamrule":
        return recycle.streamrule(pid, int(key), user)
    if kind == "scorecard":
        return recycle.scorecard(pid, int(key), user)
    if kind == "function":
        return recycle.function(pid, int(key), user)
    if kind == "app":
        return await recycle.app(pid, int(key), user)
    if kind == "library":
        return recycle.library(pid, int(key), user)
    if kind == "sqldb":
        from . import sqldb
        return (await sqldb.delete(user, pid, int(key)))["deleted"]
    if kind == "agent":
        return recycle.agent(pid, int(key), user)
    if kind == "pipeline":
        p = pl.get(pid, int(key))
        if (p.get("settings") or {}).get("dataflow"):      # (a dataflow's pipeline: the dataflow goes with it)
            from . import dataflows
            await dataflows.delete(pid, int(p["settings"]["dataflow"]), user)
            return p["name"].removeprefix("Dataflow: ")
        return await recycle.pipeline(pid, int(key), user)
    if kind == "connection":
        recycle.connection(pid, key, user)
        return key
    if kind in ("experiment", "model"):
        from . import ml
        return await (ml.delete_experiment(pid, key) if kind == "experiment" else ml.delete_model(pid, key))
    if kind == "report":
        return await recycle.report(user, pid, int(key))
    if kind == "eventstream":
        await recycle.eventstream(user, pid, key, can_write)
        return key
    if kind == "shortcut":                       # "<lakehouse>:<table|files>:<path>": the shortcut only
        from . import shortcuts
        lh, sk, path = (key.split(":", 2) + ["", ""])[:3]
        if not db.q("select 1 from lakehouses where catalog=? and project_id=?", lh, pid) or not shortcuts.get(lh, sk, path):
            raise ApiError("Shortcut not found in this workspace.")
        if sk == "files":
            await shortcuts.remove_files(pid, lh, path)
        else:
            schema, _, name = path.partition(".")
            try:
                await svc.drop_table(user, lh, schema, name, view=True)
            except ApiError as e:
                if "does not exist" not in str(e).lower():
                    raise
                shortcuts.forget(lh, "table", path)   # (its view was dropped outside Studio: only the record was left)
            # a schema the shortcut leaves empty goes too, as a retired name's does: the views waiting in the recycle bin
            # there (shortcuts removed before, holding no data) would keep it, so they're deleted for good first
            from . import forwarding
            if schema.lower() != "dbo" and await forwarding._objects(lh, schema.lower(), user) == set():
                await forwarding.purge_dropped_views(lh, schema.lower())
                await forwarding._drop_empty(user, lh, {schema.lower()}, [])
        return path.rsplit("/", 1)[-1].rsplit(".", 1)[-1]
    raise ApiError("This item can't be deleted here.")

