"""The Observatory (Status → Observatory, docs/observatory.md): the platform as an AI perceives it.

Two things the screen asks for:

- the graph: workspaces, their items and what's outside (sources, people, agents), with the edges data takes between them
  (lineage, pipeline steps, reports' datasets, semantic models' tables, data agents' models), and how busy each is;
- the events, as they happen: every change and call (the audit log, MCP and REST tool calls, also those that only read),
  queries, pipeline runs starting and ending, events sent into eventstreams. Each event names the nodes it touches, who
  acted (an agent: MCP or REST; a person: Studio; the platform itself) and its kind: ingest, query, transform, train,
  serve, export, govern, act.

Events go into a ring (the last 30 minutes, at most RING of them) and to every connected screen (server-sent events). Hooks
are put() calls in audit.record, the MCP tool wrapper, insights.add, notify.run_finished, pipelines.launch and
realtime.produce/produce_many: they never raise, and cost a dict and a deque append.

Showcase mode (a screen in front of people): every name goes through pseudonym() on the server, stable per name ("Workspace
Kestrel", "table t-4f1a", "an analyst"), and no SQL, targets or details leave it.
"""
import asyncio
import collections
import contextvars
import hashlib
import json
import logging
import re
import time

from . import background, db

RING = 20_000
KEEP_SECONDS = 1800
_ring: collections.deque = collections.deque(maxlen=RING)
_subs: set[asyncio.Queue] = set()
_seq = {"n": 0}
BOOT = f"{int(time.time()):x}"         # (event ids are "<boot>.<n>": after a restart a screen doesn't take new events for seen ones)
_minutes: collections.deque = collections.deque(maxlen=61)   # (minute, Counter): the last hour's numbers, beyond what the ring holds


def _safe(fn):
    """A hook never raises into what it's hooked into (an audit record, a tool call, a Kafka send, a run's end)."""
    import functools

    @functools.wraps(fn)
    def wrapped(*a, **kw):
        try:
            return fn(*a, **kw)
        except Exception:                            # noqa: BLE001
            logging.getLogger("studio.observatory").debug("hook %s failed", fn.__name__, exc_info=True)
    return wrapped


def _count(e: dict):
    m = int(e["t"] // 60)
    if not _minutes or _minutes[-1][0] != m:
        if _minutes and _minutes[-1][0] > m:          # (an older event, from the seed: into its own minute if it's there)
            for mm, c in _minutes:
                if mm == m:
                    break
            else:
                return
        else:
            _minutes.append((m, collections.Counter()))
    c = next(c for mm, c in reversed(_minutes) if mm == m)
    c["events"] += 1
    c[e["actor"]] += 1
    c["rows"] += int(e.get("rows") or 0)
    if e.get("phase") == "start":
        c["runs"] += 1

KINDS = ("ingest", "query", "transform", "train", "serve", "export", "govern", "act")
AGENT_VIAS = {"mcp", "api", "observatory"}

# what an audited action is, from its words (audit.NAMES): the first match wins
_KIND_WORDS = [
    ("export", ("Downloaded", "Exported", "Cloned", "Got credentials")),
    ("ingest", ("Uploaded", "Loaded", "Got a file", "Sent events", "Copied", "Mirrored", "Imported")),
    ("train", ("model", "experiment", "AutoML", "trains", "Scored", "scoring")),
    ("govern", ("domain", "Certified", "certif", "Endorsed", "glossary", "term", "Described", "steward", "owner", "private", "Shared",
                "security", "rule", "gateway")),
    ("transform", ("Ran ", "pipeline", "notebook", "Rerun", "Ran a", "Spark", "copy job", "maintenance", "lake view")),
    ("serve", ("report", "chart", "dashboard", "subscription", "agent", "Asked")),
    ("query", ("query", "SQL", "Queried")),
]
_TOOL_KIND = [
    ("query", ("run_sql", "query_", "describe_table", "list_tables", "read_file", "peek_events", "eventhouse_sql", "ask_data_agent")),
    ("ingest", ("upload_", "write_file", "load_file", "send_events", "copy", "mirror", "ingest", "start_sample", "sink_")),
    ("train", ("automl", "experiment", "ml_", "score_", "model")),
    ("transform", ("pipeline", "notebook", "run_", "spark", "maintain", "lake_view", "function")),
    ("govern", ("governance", "domain", "glossary", "certif", "document_table", "mark_", "share", "security", "quality", "private")),
    ("serve", ("report", "chart", "scorecard", "agent", "semantic")),
    ("export", ("download", "credentials", "copy_workspace", "branch_out")),
]


AREAS = [   # the MCP membrane's ports: tool name words -> area (first match wins)
    ("Governance", ("governance", "domain", "glossary", "certif", "document_table", "mark_", "private", "todo")),
    ("Sharing", ("share", "unshare", "copy_workspace", "branch_out", "member")),
    ("Real-time", ("event", "kafka", "realtime", "eventhouse", "sample", "sink", "streaming", "ingest_eventstream")),
    ("ML", ("experiment", "ml_", "automl", "score", "model_")),
    ("Semantic models", ("semantic", "scorecard")),
    ("Reports", ("report", "chart", "subscription", "dashboard")),
    ("Data agents", ("data_agent",)),
    ("SQL", ("sql", "query", "table_security", "lake_view", "anomal")),
    ("Pipelines", ("pipeline", "run", "copy_job", "spark_job", "mirror", "source_tables", "approval", "schedule", "trigger")),
    ("Notebooks", ("notebook", "environment", "function")),
    ("Files", ("file", "folder", "shortcut", "upload")),
    ("Lakehouses", ("lakehouse", "table", "quality", "maintain", "catalog")),
    ("History & git", ("history", "git", "version", "restore", "deploy", "stage", "recycle", "variable")),
    ("Admin", ("gateway", "audit", "insights", "storage", "connection", "workspace", "monitoring", "whoami", "item")),
]


def area_of(tool: str) -> str:
    for area, words in AREAS:
        if any(w in tool for w in words):
            return area
    return "Admin"


async def tool_areas() -> dict:
    """The membrane: each area's tools (names), and how many tools there are."""
    from . import mcp_server
    tools = sorted(t.name for t in await mcp_server.mcp.list_tools())
    areas: dict[str, list[str]] = {a: [] for a, _ in AREAS}
    for t in tools:
        areas[area_of(t)].append(t)
    return {"count": len(tools), "areas": [{"name": a, "tools": ts} for a, ts in areas.items() if ts]}


def _args_shown(a: dict) -> str:
    """A tool call's arguments as an agent's call reads (names of things only, short; never SQL, text or secrets)."""
    keep = [f"{k}={str(v)[:40]}" for k, v in a.items() if k in ("lakehouse", "table", "pipeline", "workspace", "name", "notebook", "model", "eventstream", "path", "domain")
            and not re.fullmatch(r"[0-9a-f-]{36}", str(v))]
    return ", ".join(keep)[:160]


def kind_of_action(action: str) -> str:
    for k, words in _KIND_WORDS:
        if any(w.lower() in action.lower() for w in words):
            return k
    return "act"


def kind_of_tool(name: str) -> str:
    for k, words in _TOOL_KIND:
        if any(w in name for w in words):
            return k
    return "act"


def who_of(sub: str, username: str) -> str:
    """How a name shows: the demo agent by its name, a workspace identity (a pipeline's or the demo's account) as one, a person
    by their display name (their username when they have none)."""
    if sub in display_names:
        return display_names[sub]
    if (username or "").startswith("service-account-"):
        return "a workspace identity"
    return full_name(sub) or username or ""


class _Recent(dict):
    """A dict of what was seen of accounts, keeping the MOST most recently set: service accounts come and go, and a
    long-running Studio shouldn't keep every one it ever saw."""
    MOST = 10_000

    def __setitem__(self, key, value):
        self.pop(key, None)                            # (set again: the newest)
        super().__setitem__(key, value)
        while len(self) > self.MOST:
            del self[next(iter(self))]


_full: dict[str, str] = _Recent()       # sub -> display name ("" when they have none)
_full_at = 0.0


def full_name(sub: str) -> str:
    """A person's display name: from Keycloak (all of them, every five minutes, in the background), else their last sign-in."""
    global _full_at
    if not sub:
        return ""
    if time.time() - _full_at > 300:
        _full_at = time.time()
        try:
            background.start(_load_names())
        except RuntimeError:                           # (no loop: tests, scripts)
            pass
    if sub not in _full:
        try:
            r = db.q("select name from sessions where sub=? and coalesce(name, '') <> '' order by created_at desc limit 1", sub)
        except Exception:                              # noqa: BLE001 — (a table that isn't there in tests)
            r = []
        _full[sub] = (r[0]["name"] if r else "").strip()
    return _full[sub]


async def _load_names():
    try:
        from . import people
        for p in await people.people():
            if p.get("sub") and p.get("name"):
                _full[p["sub"]] = str(p["name"]).strip()
    except Exception:                                  # noqa: BLE001 — Keycloak away: sign-ins still name people
        logging.getLogger("studio.observatory").debug("display names: Keycloak unavailable", exc_info=True)


def saw_name(sub: str, name: str):
    """What a signed-in person is called, as their request says."""
    if sub and (name or "").strip():
        _full[sub] = name.strip()


def actor_of(via: str) -> str:
    return "agent" if via in AGENT_VIAS else "system" if via in ("pipelines", "platform", "") else "person"


# ── nodes ─────────────────────────────────────────────────────────────────

def node_of_target(pid: str, target: str) -> str | None:
    """A node id from an audit target (a route's path parameters) or a tool's argument, when it names an item."""
    t = (target or "").strip()
    if not t:
        return None
    if re.fullmatch(r"[a-z][a-z0-9_]*\.[\w$]+\.[\w$]+", t):
        return f"tbl:{t.lower()}"
    if re.fullmatch(r"pipeline:\d+|\d+", t):
        return f"pl:{t.split(':')[-1]}"
    if t.endswith(".ipynb"):
        return f"nb:{pid}/{t}"
    return None


def put(event: dict):
    """One event (never raises: what happens doesn't depend on the screen)."""
    try:
        _seq["n"] += 1
        e = {"id": f"{BOOT}.{_seq['n']}", "t": time.time(), "kind": "act", "actor": "person", "nodes": [], **event}
        e["nodes"] = [n for n in dict.fromkeys(e["nodes"]) if n]
        if e.get("ws") and f"ws:{e['ws']}" not in e["nodes"]:
            e["nodes"].append(f"ws:{e['ws']}")
        _ring.append(e)
        if e["kind"] != "load":                       # (load samples: heat, not events)
            _count(e)
        for q in list(_subs):
            if q.qsize() < 2000:
                q.put_nowait(e)
    except Exception:                                # noqa: BLE001
        pass


@_safe
def audited(who: str, sub: str, via: str, action: str, pid: str, target: str, ok: bool, detail: dict | None, rec: int = 0):
    """From audit.record (MCP and REST tool calls come through tool_called instead: not twice)."""
    if sub and who:
        _names[sub] = who
    if action.startswith("Signed in"):
        return
    d = detail or {}
    if via == "app" and re.fullmatch(r"\d+", (target or "").strip()):        # (an app's id, not a pipeline's: apps.py audits as via "app")
        nodes = [f"app:{target.strip()}"] + [node_of_target(pid, str(d.get(k, ""))) for k in ("table",)]
    else:
        nodes = [node_of_target(pid, target)] + [node_of_target(pid, str(d.get(k, ""))) for k in ("table", "pipeline", "notebook", "name")]
    if d.get("lakehouse") or d.get("catalog"):
        nodes.append(f"lh:{d.get('lakehouse') or d.get('catalog')}")
    ident = (who or "").startswith("service-account-") and sub not in display_names
    put({"kind": kind_of_action(action), "actor": "system" if ident else actor_of(via), "via": via, "who": who_of(sub, who), "ws": pid, "label": action,
         "area": area_of(action.lower().replace(" ", "_")),            # (the doorway people's actions come through: as an agent's tool of that kind)
         "target": target[:200], "ok": ok, "nodes": nodes, "source": {"audit": rec}})


@_safe
def tool_called(user, name: str, args: dict, ok: bool, seconds: float):
    """From the MCP tool wrapper: every call, the ones that only read too (an agent looking is part of the picture)."""
    try:
        from . import audit, lakefiles
        via = audit.VIA.get()
        sub = getattr(user, "sub", "")
        if sub:
            _agent_at[sub] = time.time()
            _names[sub] = getattr(user, "username", "") or _names.get(sub, "")
            saw_name(sub, getattr(user, "name", "") or "")
        a = {k: v for k, v in (args or {}).items() if isinstance(v, (str, int, float))}
        lh = str(a.get("lakehouse") or "")
        pid = str(a.get("workspace") or "") if re.fullmatch(r"[0-9a-f-]{36}", str(a.get("workspace") or "")) else (lakefiles.project_of(lh) if lh else "") or ""
        nodes = [f"lh:{lh}" if lh else None, node_of_target(pid, str(a.get("table") or ""))]
        if lh and a.get("table") and "." in str(a["table"]):
            nodes.append(f"tbl:{lh}.{str(a['table']).lower()}")
        if a.get("pipeline") and str(a["pipeline"]).isdigit():
            nodes.append(f"pl:{a['pipeline']}")
        if "app" in name and pid and a.get("name"):                  # (MCP's app tools name the app: its item on the stage)
            try:
                r = db.q("select id from apps where project_id=? and name=?", pid, str(a["name"]))
                nodes.insert(0, f"app:{r[0]['id']}" if r else None)
            except Exception:                              # noqa: BLE001
                pass
        asking = ASKING.get()
        who = "Observatory AI" if asking else who_of(sub, getattr(user, "username", ""))
        put({"kind": kind_of_tool(name), "actor": "agent", "via": via, "who": who, "ws": pid, "label": name,
             "tool": name, "area": area_of(name), "args": _args_shown(a), "ok": ok, "ms": int(seconds * 1000), "nodes": nodes,
             "agent": "agent:observatory" if asking else f"agent:{getattr(user, 'sub', '')}", "source": {"tool": name}})
    except Exception:                                # noqa: BLE001
        pass


display_names: dict[str, str] = {}   # sub -> how the Observatory names an agent that isn't a person (observatory_demo: "Showcase agent")
_names: dict[str, str] = _Recent()   # sub -> username, from what the audit log and tool calls say (queries only know the sub)
_agent_at: dict[str, float] = _Recent()   # sub -> when it last called a tool (its queries are part of that call)


_unknown: dict[str, float] = _Recent()     # sub -> when it was last looked up in vain (not again for 10 minutes)


def _name_of(sub: str) -> str:
    """A username for an account id that Trino reports: what this process saw, else what the audit log or a sign-in recorded
    (the cache is empty after a restart, and someone who only queried, from a notebook or a report, isn't in it yet)."""
    if not sub or sub in _names:
        return _names.get(sub, "")
    if not re.fullmatch(r"[0-9a-f-]{36}", sub):         # (a principal that's a name already)
        return sub
    if time.time() - _unknown.get(sub, 0) < 600:
        return ""
    for sql in ("select who from audit where sub=? and who <> '' order by at desc limit 1",
                "select username as who from sessions where sub=? order by created_at desc limit 1"):
        try:
            r = db.q(sql, sub)
        except Exception:                              # noqa: BLE001 — (a table that isn't there in tests)
            r = []
        if r and r[0]["who"]:
            _names[sub] = r[0]["who"]
            return _names[sub]
    _unknown[sub] = time.time()
    return ""


def _query_event(sub: str, source: str, qtype: str, tables: list[str], at: float) -> dict:
    write = (qtype or "").upper() in ("INSERT", "UPDATE", "DELETE", "MERGE", "CREATE_TABLE_AS_SELECT", "DATA_DEFINITION")
    short = ", ".join(t.split(".", 1)[-1] for t in tables[:2]) + (f" and {len(tables) - 2} more" if len(tables) > 2 else "")
    name = _name_of(sub)
    if source.startswith(("pipeline:", "poldrix-alerts")) or (name.startswith("service-account-") and sub not in display_names):
        actor, inner = "system", False
    elif at - _agent_at.get(sub, 0) < 15:
        actor, inner = "agent", True             # (the agent's tool call is on the screen already: this is its data moving)
    elif not name:
        actor, inner = "system", False           # (an account Studio can't name, e.g. a report's or a driver's: not a figure among the people)
    else:
        actor, inner = "person", False
    from . import insights
    return {"kind": "transform" if write else "query", "actor": actor, "inner": inner, "via": insights.source_label(source), "who": who_of(sub, name),
            "label": (("Wrote to " if write else "Queried ") + short) if short else "Ran a query", "nodes": [f"tbl:{t}" for t in tables[:12]]}


@_safe
def queried(e: dict):
    """From insights.add: a query that ran on the SQL endpoints (tables it read)."""
    tables = [t.strip().lower() for t in str(e.get("tables") or "").split(",") if t.strip()]
    pids = [p for p in str(e.get("projects") or "").strip(",").split(",") if p]
    put({**_query_event(str(e.get("who") or ""), str(e.get("source") or ""), str(e.get("type") or ""), tables, time.time()), "ws": pids[0] if pids else "",
         "ok": not e.get("error"), "ms": int(float(e.get("wall") or 0) * 1000), "cpu": round(float(e.get("cpu") or 0), 3), "rows": int(e.get("rows") or 0), "bytes": int(e.get("bytes") or 0),
         "nodes": [f"tbl:{t}" for t in tables[:12]], "source": {"query": e.get("query_id")}})


@_safe
def run_started(pid: str, pipeline: dict, run_id: str, trigger: str, by: str, person: bool = False, sub: str = ""):
    """person: someone signed in launched it. Otherwise the platform did (a schedule, a file or events arriving, another pipeline,
    an alert): `by` says what, and it's never shown as somebody."""
    _runs[run_id] = (pid, pipeline.get("id"), str(pipeline.get("name") or ""), time.time())
    put({"kind": "transform", "actor": "person" if person else "system", "via": "studio" if person else "pipelines",
         "who": who_of(sub, by) if person else "", "why": "" if person else by,       # (a person by their display name, as everywhere)
         "ws": pid, "label": f"Run started: {pipeline.get('name')}", "run": run_id, "phase": "start", "source": {"run": run_id},
         "nodes": [f"pl:{pipeline.get('id')}"] + _pipeline_targets(pipeline)})


@_safe
def run_ended(pid: str, pipeline: dict, run_id: str, status: str, seconds: int):
    _runs.pop(run_id, None)
    put({"kind": "transform", "actor": "system", "via": "pipelines", "ws": pid, "label": f"Run {status.lower()}: {pipeline.get('name')}",
         "run": run_id, "phase": "end", "ok": status == "SUCCESS", "seconds": seconds, "nodes": [f"pl:{pipeline.get('id')}"], "source": {"run": run_id}})


_prefix: dict[str, tuple[str, float]] = {}


@_safe
def streamed(pid: str, topic: str, n: int):
    """From realtime.produce/produce_many: events into an eventstream."""
    pre = _prefix.get(pid)
    if pre is None or pre[1] < time.time():
        from . import realtime as rt
        r = rt.info(pid)
        pre = _prefix[pid] = ((r or {}).get("prefix") or "", time.time() + 300)
    short = topic[len(pre[0]):] if pre[0] and topic.startswith(pre[0]) else topic
    put({"kind": "ingest", "actor": "system", "via": "kafka", "ws": pid, "label": f"{n} event{'s' if n != 1 else ''} into {short}", "count": n,
         "nodes": [f"es:{pid}/{short}"]})


def _pipeline_targets(p: dict) -> list[str]:
    out = []
    for s in p.get("steps") or []:
        if s.get("lakehouse") and s.get("target") and "." in str(s.get("target")):
            out.append(f"tbl:{s['lakehouse']}.{str(s['target']).lower()}")
        elif s.get("lakehouse"):
            out.append(f"lh:{s['lakehouse']}")
    return out


# ── the graph ─────────────────────────────────────────────────────────────

def _activity(since: float) -> collections.Counter:
    c: collections.Counter = collections.Counter()
    for e in list(_ring):
        if e["t"] >= since and e["kind"] != "load":
            for n in e["nodes"]:
                c[n] += 1
    return c


async def graph(hint: str = "", keep: tuple = (), tests_on: bool = False, open_: tuple = ()) -> dict:
    """Every workspace (the end-to-end tests' only with tests=True, marked: the screen's "Show tests"), its items and the edges between them, with how busy each was in the last 30
    minutes. hint: a workspace the screen just heard of (made a moment ago): the list is read again for it. A lakehouse's
    tables are drawn as the lakehouse (group_tables), except in the lakehouses named in open_ (their node ids)."""
    from . import datagov, pipelines as pl, recycle
    names = await datagov.workspace_names()
    unknown = (hint if hint and hint not in names else "") or \
        next((r["project_id"] for r in db.q("select distinct project_id from lakehouses") if r["project_id"] not in names), None)
    if unknown:                                       # (a workspace made a moment ago: the list read again, at most every few seconds)
        names = await datagov.workspace_names(unknown)
    try:
        tests = {r["pid"] for r in db.q("select pid from test_workspaces")}
    except Exception:                                 # noqa: BLE001
        tests = set()
    binned = recycle.workspaces() | (set() if tests_on else tests)
    nodes: dict[str, dict] = {}
    edges: dict[tuple, dict] = {}

    def node(nid, kind, label, ws="", **kw):
        if nid not in nodes:
            nodes[nid] = {"id": nid, "kind": kind, "label": label, "ws": ws, **kw}
        return nid

    def edge(a, b, kind, w=1, observed=False):
        """observed: seen in lineage (data really went this way); else wired by configuration (drawn dashed)."""
        if a and b and a != b:
            k = (a, b, kind)
            had = edges.get(k, {})
            edges[k] = {"from": a, "to": b, "kind": kind, "w": had.get("w", 0) + w, "observed": observed or had.get("observed", False)}

    for pid, name in names.items():
        if pid not in binned:
            node(f"ws:{pid}", "workspace", name, pid)
    lhs = {r["catalog"]: r["project_id"] for r in db.q("select catalog, project_id from lakehouses")}
    for cat, pid in lhs.items():
        if f"ws:{pid}" in nodes:
            edge(f"ws:{pid}", node(f"lh:{cat}", "lakehouse", cat, pid), "holds")
    for r in db.q("select catalog, schema_name, table_name, rows, bytes from table_maintenance"):
        pid = lhs.get(r["catalog"])
        if pid and f"ws:{pid}" in nodes:
            t = node(f"tbl:{r['catalog']}.{r['schema_name']}.{r['table_name']}".lower(), "table", f"{r['schema_name']}.{r['table_name']}", pid,
                     rows=r["rows"] or 0, bytes=r["bytes"] or 0)
            edge(f"lh:{r['catalog']}", t, "holds")
    for r in db.q("select * from lineage_writes"):
        pid = lhs.get(r["out_catalog"])
        if not pid or f"ws:{pid}" not in nodes:
            continue
        out = node(f"tbl:{r['out_catalog']}.{r['out_schema']}.{r['out_table']}".lower(), "table", f"{r['out_schema']}.{r['out_table']}", pid)
        if r["src_kind"] == "table":
            src = r["src"].lower()
            sp = lhs.get(src.split(".")[0], pid)
            node(f"tbl:{src}", "table", ".".join(src.split(".")[1:]), sp)
            edge(f"tbl:{src}", out, "flows", r["runs"] or 1, observed=True)
        elif r["src_kind"] in ("external", "files"):
            ext = node(f"src:{pid}/{r['src'][:80]}", "source", re.sub(r"^\w+://", "", r["src"])[:60], pid)
            edge(ext, out, "flows", r["runs"] or 1, observed=True)
    for p in db.q("select * from pipelines"):
        pid = p["project_id"]
        if f"ws:{pid}" not in nodes:
            continue
        steps = json.loads(p["steps"] or "[]")
        settings = json.loads(p.get("settings") or "{}") if p.get("settings") else {}
        kind = "copyjob" if settings.get("copy_job") else "sparkjob" if settings.get("spark_job") else \
            "mirror" if len(steps) == 1 and steps[0].get("kind") == "mirror" else "alert" if len(steps) == 1 and steps[0].get("kind") == "alert" else "pipeline"
        pn = node(f"pl:{p['id']}", kind, p["name"], pid)
        edge(f"ws:{pid}", pn, "holds")
        for s in pl.all_steps(steps):
            if s.get("connection"):
                c = node(f"conn:{pid}/{s['connection']}", "source", s["connection"], pid)
                edge(c, pn, "flows")
            elif s.get("source_url"):
                host = re.sub(r"^\w+://", "", str(s["source_url"])).split("/")[0][:60]
                edge(node(f"src:{pid}/{host}", "source", host, pid), pn, "flows")
            for t in _pipeline_targets({"steps": [s]}):
                if t in nodes or t.startswith("lh:"):
                    edge(pn, t, "flows")
            if s.get("kind") == "mirror" and s.get("mode") == "stream":
                edge(pn, node(f"es:{pid}/{s.get('target')}", "eventstream", s.get("target"), pid), "flows")
            if s.get("notebook"):
                edge(node(f"nb:{pid}/{s['notebook']}", "notebook", s["notebook"].removesuffix(".ipynb"), pid), pn, "runs")
    for r in db.q("select project_id, dashboard_id, title from reports"):
        if f"ws:{r['project_id']}" in nodes:
            rn = node(f"rep:{r['dashboard_id']}", "report", r["title"], r["project_id"])
            edge(f"ws:{r['project_id']}", rn, "holds")
    try:
        app_rows = db.q("select id, project_id, name from apps")
    except Exception:                                      # noqa: BLE001 — (no apps table yet)
        app_rows = []
    for a in app_rows:
        if f"ws:{a['project_id']}" in nodes:
            edge(f"ws:{a['project_id']}", node(f"app:{a['id']}", "app", a["name"], a["project_id"]), "holds")
    first_report = {}
    for r in db.q("select project_id, min(dashboard_id) d from reports group by project_id"):
        first_report[r["project_id"]] = r["d"]
    for d in db.q("select project_id, dataset_id, catalog, schema_name, table_name from datasets"):
        t = f"tbl:{d['catalog']}.{d['schema_name']}.{d['table_name']}".lower()
        if t in nodes and d["project_id"] in first_report:
            edge(t, f"rep:{first_report[d['project_id']]}", "serves")
    try:
        for nc in db.q("select distinct dashboard_id, table_ref from native_charts where table_ref != ''"):
            if f"rep:{nc['dashboard_id']}" in nodes and nc["table_ref"].count(".") == 2:
                t = f"tbl:{nc['table_ref']}".lower()
                if t in nodes:
                    edge(t, f"rep:{nc['dashboard_id']}", "serves")
    except Exception:                                      # noqa: BLE001 — (no native_charts table yet)
        pass
    for m in db.q("select id, project_id, name, definition from semantic_models"):
        if f"ws:{m['project_id']}" not in nodes:
            continue
        mn = node(f"sm:{m['id']}", "model", m["name"], m["project_id"])
        try:
            for t in json.loads(m["definition"] or "{}").get("tables", []):
                tid = f"tbl:{str(t.get('table', '')).lower()}"
                if tid in nodes:
                    edge(tid, mn, "serves")
        except ValueError:
            pass
    for a in db.q("select id, project_id, name, model_id from agents"):
        if f"ws:{a['project_id']}" not in nodes:
            continue
        an = node(f"da:{a['id']}", "dataagent", a["name"], a["project_id"])
        if a["model_id"] and f"sm:{a['model_id']}" in nodes:
            edge(f"sm:{a['model_id']}", an, "serves")
    busy = _activity(time.time() - KEEP_SECONDS)
    for n in nodes.values():
        n["busy"] = busy.get(n["id"], 0)
    # Real estate follows activity: the busiest workspaces (and the ones the screen already shows, keep=) come with their items;
    # every other one only as itself (a dot in the field at the back), so a thousand workspaces stay a small answer.
    ranked = sorted((n for n in nodes.values() if n["kind"] == "workspace"), key=lambda n: (-n["busy"], n["label"].lower()))
    full = {n["ws"] for n in ranked[:FULL]} | (set(keep) & {n["ws"] for n in ranked})
    for nid in [k for k, n in nodes.items() if n["kind"] != "workspace" and n["ws"] not in full]:
        del nodes[nid]
    group_tables(nodes, edges, set(open_))
    edge_list = [e for e in edges.values() if e["from"] in nodes and e["to"] in nodes]
    for n in nodes.values():
        if n["kind"] == "workspace":
            n["items"] = sum(1 for x in nodes.values() if x["ws"] == n["ws"] and x["kind"] != "workspace") if n["ws"] in full else None
            if n["ws"] in tests:
                n["test"] = True
    _place(nodes)
    return {"at": time.time(), "nodes": list(nodes.values()), "edges": edge_list, "stages": STAGES, "demo": demo_workspace(), "full": sorted(full),
            "tests": sorted(tests)}                   # (which workspaces are the tests': the screen leaves their events out unless shown)


MAX_LISTED = 500                                      # a lakehouse's tables listed with it (the busiest first)


def group_tables(nodes: dict, edges: dict, open_ids: set):
    """The store column one node per lakehouse, not one per table (a medallion build touches dozens a
    minute): a lakehouse's tables leave the graph, their traffic (busy) and size add to the lakehouse's, edges to or from
    them become the lakehouse's (summed; those within it dropped), and the lakehouse lists them (tables: the busiest first)
    for the screen's detail panel and to fold events on them into it. A lakehouse in open_ids (its id, or the showcase's
    opaque one) keeps its tables on the stage, and lists them too (open: True). A table whose lakehouse isn't shown stays."""
    into, members = {}, collections.defaultdict(list)
    for nid, n in nodes.items():
        if n["kind"] == "table":
            lh = "lh:" + nid[4:].split(".")[0]
            if lh in nodes and nodes[lh]["kind"] == "lakehouse":
                members[lh].append(n)
    for lh, tables in members.items():
        L = nodes[lh]
        is_open = lh in open_ids or (bool(open_ids) and opaque(lh) in open_ids)
        tables.sort(key=lambda t: (-(t.get("busy") or 0), t["label"]))
        L["tables"] = [{"id": t["id"], "label": t["label"], "rows": t.get("rows") or 0, "bytes": t.get("bytes") or 0, "busy": t.get("busy") or 0}
                       for t in tables[:MAX_LISTED]]
        L["table_count"] = len(tables)
        L["open"] = is_open
        if is_open:
            continue
        L["rows"] = sum(t.get("rows") or 0 for t in tables)
        L["bytes"] = sum(t.get("bytes") or 0 for t in tables)
        L["busy"] = (L.get("busy") or 0) + sum(t.get("busy") or 0 for t in tables)
        for t in tables:
            into[t["id"]] = lh
            del nodes[t["id"]]
    if not into:
        return
    merged: dict[tuple, dict] = {}
    for e in edges.values():
        a, b = into.get(e["from"], e["from"]), into.get(e["to"], e["to"])
        if a == b:
            continue                                  # (within the lakehouse: its holds, a silver table made from a bronze one)
        k = (a, b, e["kind"])
        had = merged.get(k)
        merged[k] = {**e, "from": a, "to": b, "w": e["w"] + (had["w"] if had else 0), "observed": e["observed"] or bool(had and had["observed"])}
    edges.clear()
    edges.update(merged)


FULL = 20                                             # workspaces sent with their items (the screen shows ~10 of them as lanes)


STAGES = ["sources", "ingest", "store", "transform", "serve", "out"]
STAGE_OF = {"source": 0, "eventstream": 1, "mirror": 1, "copyjob": 1, "lakehouse": 2, "table": 2, "pipeline": 3, "notebook": 3,
            "sparkjob": 3, "alert": 3, "model": 4, "report": 4, "dataagent": 4, "app": 4, "out": 5, "workspace": -1}


def _place(nodes: dict):
    """The fixed layout: stage (x, the data's life), lane (z, a workspace, the busiest first) and a slot in its cell, from a hash
    of its id, so a new item takes its own place and nothing else moves."""
    ws_busy = collections.Counter()
    for n in nodes.values():
        ws_busy[n["ws"]] += n["busy"] + (1 if n["kind"] != "workspace" else 0)
    lanes = {pid: i for i, (pid, _) in enumerate(sorted(ws_busy.items(), key=lambda x: (-x[1], x[0])))}
    cells: dict[tuple, list] = collections.defaultdict(list)
    for n in nodes.values():
        n["stage"] = STAGE_OF.get(n["kind"], 3)
        n["lane"] = lanes.get(n["ws"], len(lanes))
        cells[(n["lane"], n["stage"])].append(n)
    for group in cells.values():
        group.sort(key=lambda n: hashlib.sha256(n["id"].encode()).hexdigest())
        for i, n in enumerate(group):
            n["slot"], n["of"] = i, len(group)


# ── showcase: no names leave ──────────────────────────────────────────────

WORDS = ("Kestrel", "Aurora", "Basalt", "Cobalt", "Delta", "Ember", "Fjord", "Garnet", "Halcyon", "Iris", "Juniper", "Krypton", "Lumen",
         "Meridian", "Nimbus", "Onyx", "Polaris", "Quartz", "Rigel", "Sable", "Tundra", "Umbra", "Vega", "Willow", "Xenon", "Yarrow", "Zephyr")
ROLES = ("an analyst", "an engineer", "a steward", "a scientist", "an admin")


def _key() -> bytes:
    from . import config
    return hashlib.sha256(b"observatory-showcase:" + config.CLIENT_SECRET.encode()).digest()


def _mac(s: str) -> str:
    import hmac
    return hmac.new(_key(), s.encode(), hashlib.sha256).hexdigest()


def opaque(nid: str) -> str:
    """A node id a showcase screen may see: its kind, then a keyed hash (the real id names tables, files, sources)."""
    kind, _, rest = (nid or "").partition(":")
    return f"{kind}:{_mac(nid)[:12]}" if rest else nid


def pseudonym(kind: str, name: str) -> str:
    h = int(_mac(f"{kind}:{name}"), 16)
    if kind == "workspace":
        return f"Workspace {WORDS[h % len(WORDS)]}"
    if kind == "person":
        return ROLES[h % len(ROLES)]
    return f"{kind} {h % 0xffff:04x}"


def demo_workspace() -> str | None:
    try:
        from . import observatory_demo
        return observatory_demo._get("owned")
    except Exception:                                # noqa: BLE001
        return None


def showcase_graph(g: dict) -> dict:
    """The graph a showcase screen gets: labels are pseudonyms (numbered when two meet), ids and workspace ids opaque."""
    out, used = [], collections.Counter()
    for n in g["nodes"]:
        label = pseudonym(n["kind"], n["label"] if n["kind"] == "workspace" else n["id"])
        if n["kind"] == "workspace" and n.get("ws") and n["ws"] == demo_workspace():
            label = "Showcase"                        # (the demo's own workspace: sample data, named by the banner too)
        used[label] += 1
        if used[label] > 1:
            label = f"{label} {used[label]}"
        if n.get("tables"):                           # (a lakehouse's tables: as its nodes would be)
            n = {**n, "tables": [{**t, "id": opaque(t["id"]), "label": pseudonym("table", t["id"])} for t in n["tables"]]}
        out.append({**n, "id": opaque(n["id"]), "ws": _mac("ws:" + (n.get("ws") or ""))[:12], "label": label})
    edges = [{**e, "from": opaque(e["from"]), "to": opaque(e["to"])} for e in g["edges"]]
    return {**g, "nodes": out, "edges": edges, "demo": _mac("ws:" + g["demo"])[:12] if g.get("demo") else None,
            "full": [_mac("ws:" + x)[:12] for x in g.get("full") or []], "tests": [_mac("ws:" + x)[:12] for x in g.get("tests") or []]}


def showcase_event(e: dict) -> dict:
    """What a showcase screen may know of an event: kinds, nodes, timing, never names, targets, SQL or details."""
    keep = {k: e[k] for k in ("id", "t", "kind", "actor", "ok", "ms", "cpu", "rows", "count", "phase", "seconds", "tool", "inner", "area", "thought") if k in e}
    keep["nodes"] = [opaque(n) for n in e.get("nodes") or []]
    keep["ws"] = _mac("ws:" + (e.get("ws") or ""))[:12]
    keep["label"] = e.get("tool") or {"ingest": "data in", "query": "a query", "transform": "a pipeline step", "train": "training",
                                      "serve": "served", "export": "data out", "govern": "governance", "act": "an action"}.get(e["kind"], "")
    keep["who"] = "an agent" if e["actor"] == "agent" else pseudonym("person", e.get("who") or "") if e["actor"] == "person" else "the platform"
    if e.get("agent"):
        keep["agent"] = "agent:" + _mac(e["agent"])[:8]
    if e.get("thought"):                              # (the demo agent's own line, about its sample data)
        keep["label"] = e.get("label") or ""
    return keep


# ── the stream ────────────────────────────────────────────────────────────

def recent(seconds: float = 300, load: bool = False) -> list[dict]:
    """The last events; load samples (heat, not events) only when asked."""
    since = time.time() - seconds
    return [e for e in list(_ring) if e["t"] >= since and (load or e["kind"] != "load")]


def subscribe() -> asyncio.Queue:
    q: asyncio.Queue = asyncio.Queue()
    _subs.add(q)
    return q


def unsubscribe(q: asyncio.Queue):
    _subs.discard(q)


def hour() -> dict:
    """The last hour from the minute buckets (the ring may hold less when it's busy)."""
    since = int((time.time() - 3600) // 60)
    c = collections.Counter()
    for m, cc in _minutes:
        if m > since:
            c.update(cc)
    return {"events": c["events"], "agents": c["agent"], "people": c["person"], "system": c["system"], "rows": c["rows"], "runs": c["runs"], "seconds": 3600}


def stats(seconds: float = 60) -> dict:
    ev = recent(seconds)
    by = collections.Counter(e["kind"] for e in ev)
    actors = collections.Counter(e["actor"] for e in ev)
    return {"events": len(ev), "by_kind": dict(by), "agents": actors.get("agent", 0), "people": actors.get("person", 0),
            "system": actors.get("system", 0), "rows": sum(int(e.get("rows") or 0) for e in ev), "seconds": seconds,
            "agent_share": round(actors.get("agent", 0) / len(ev), 3) if ev else 0}


def seed_from_history(minutes: int = KEEP_SECONDS // 60):
    """At start: the last half hour from the audit log and the query history, so a screen opened right after a restart isn't empty."""
    since = time.time() - minutes * 60
    rows = [("a", r) for r in db.q("select * from audit where at > ? order by at", since)] + \
           [("q", r) for r in db.q("select * from trino_queries where at > ? order by at", since)]
    rows.sort(key=lambda x: x[1]["at"])
    for src, r in rows[-RING:]:
        if src == "a":
            if r["sub"] and r["who"]:
                _names[r["sub"]] = r["who"]
            if r["via"] in AGENT_VIAS and r["sub"]:
                _agent_at[r["sub"]] = r["at"]
            if r["via"] == "keycloak":
                continue
            ident = (r["who"] or "").startswith("service-account-") and r["sub"] not in display_names
            e = {"kind": kind_of_action(r["action"] or ""), "actor": "system" if ident else actor_of(r["via"] or ""), "via": r["via"],
                 "who": who_of(r["sub"] or "", r["who"] or ""), "ws": r["project_id"],
                 "label": r["action"], "target": (r["target"] or "")[:200], "ok": bool(r["ok"]), "nodes": [node_of_target(r["project_id"], r["target"] or "")]}
        else:
            tables = [t.strip().lower() for t in (r["tables"] or "").split(",") if t.strip()]
            pids = [p for p in (r["projects"] or "").strip(",").split(",") if p]
            e = {**_query_event(r["sub"] or "", r["source"] or "", r["type"] or "", tables, r["at"]), "ws": pids[0] if pids else "",
                 "ok": not r["error"], "ms": int(float(r["wall"] or 0) * 1000), "cpu": round(float(r["cpu"] or 0), 3), "rows": int(r["rows"] or 0),
                 "source": {"query": r["query_id"]}}
        put({**e, "t": r["at"]})


# ── load: what's busy, as CPU (docs/observatory.md, "Heat") ───────────
# An item's heat is the compute it uses, not how many events it has: a query brings its CPU time (Trino's), and while a screen
# is open the containers that work for someone are sampled every LOAD_EVERY seconds: a pipeline run's (its pipeline), a
# workspace's co-editing server (its workspace), a person's notebook server (them). Each sample is a "load" event with the
# CPU seconds since the last one: heat and rankings take it, the ticker and the counts don't. Shared services (Trino, Spark
# inside notebook servers aside, the apps and model servers) aren't split by workspace here: queries carry Trino's share.
LOAD_EVERY = 15
_runs: dict[str, tuple] = {}            # run id -> (workspace, pipeline id, name, started)


def _owner_of(c: dict) -> dict | None:
    """Whom a container works for, as an event's fields; None: the platform's own."""
    labels = c.get("labels") or {}
    run = labels.get("poldrix.run_id")
    if run:
        pid, pl_id, name, _ = _runs.get(run) or ("", None, "", 0)
        return {"actor": "system", "via": "pipelines", "ws": pid, "nodes": [f"pl:{pl_id}"] if pl_id else [], "label": f"Running: {name or 'a pipeline run'}",
                "run": run} if pid else None
    name = str(c.get("name") or "")
    if not name.startswith("poldrix-nb-"):
        return None
    from .status import nb_user                       # (DockerSpawner escapes all but [a-z0-9]: ann-5fx-40example-2ecom)
    user = nb_user(name)
    if user.startswith("poldrix-ws-"):
        from . import collab
        pid = collab.project_of(user)
        return {"actor": "system", "via": "notebooks", "ws": pid, "label": "Co-editing server"} if pid else None
    try:
        r = db.q("select sub from sessions where username=? order by created_at desc limit 1", user)
    except Exception:                                  # noqa: BLE001
        r = []
    return {"actor": "person", "via": "notebooks", "who": who_of(r[0]["sub"] if r else "", user), "label": "Notebook server"}


def load_from(containers: list[dict], seconds: float) -> list[dict]:
    """Load events from one sysmon reading: CPU seconds each owned container used in the last `seconds` (its CPU % is of one core)."""
    out = []
    for c in containers:
        cpu = c.get("cpu")
        if c.get("state") != "running" or not cpu or cpu < 0.5:
            continue
        owner = _owner_of(c)
        if owner:
            out.append({"kind": "load", **owner, "cpu": round(cpu / 100 * seconds, 2), "cores": round(cpu / 100, 2)})
    return out


async def load_loop():
    """While a screen is open: a sysmon reading every LOAD_EVERY seconds, its owned containers' CPU as load events."""
    from . import status
    last = 0.0
    while True:
        await asyncio.sleep(LOAD_EVERY)
        if not _subs:
            last = 0.0
            continue
        try:
            got = await status.collector("/v1/containers")
            now = time.time()
            if last:                                   # (sysmon's CPU %: the average since its previous reading, by anyone)
                for e in load_from(got.get("containers") or [], min(now - last, 4 * LOAD_EVERY)):
                    put(e)
            last = now
        except Exception:                              # noqa: BLE001 — (sysmon away: no heat from containers this time)
            logging.getLogger("studio.observatory").debug("load sample", exc_info=True)
        for run, v in list(_runs.items()):             # (a run whose end we never heard of: forgotten after a day)
            if time.time() - v[3] > 86400:
                _runs.pop(run, None)


# ── what the AI sees: the picture, its narration, questions ──────────────
# One model is shared by questions, the demo agent and the narration (on a local model the GPU is shared too): a question
# waits for it, the narration skips its turn when it's busy.
_model_lock = asyncio.Lock()
ASKING = contextvars.ContextVar("observatory_asking", default=False)
_watchers = {"full": 0, "show": 0}
_narration = {"seq": 0, "full": None, "show": None, "at": 0.0, "last_event": 0}
NARRATE_EVERY = 50
ASK_SECONDS = 120
ASK_TOOLS = ("list_workspaces", "get_workspace", "search_catalog", "monitor_runs", "get_run", "list_pipelines", "get_pipeline", "list_tables",
             "describe_table", "audit_log", "query_insights", "eventstream_stats", "list_semantic_models", "list_data_agents", "list_reports",
             "get_table_governance", "list_experiments")


def _clock(t: float | None = None, fmt: str = "%H:%M") -> str:
    """A time as the platform's people read it (the platform's time zone, PIPELINES_TIMEZONE): the model says it as it gets it."""
    import datetime as dt
    from zoneinfo import ZoneInfo
    from .schedules import TZ
    return dt.datetime.fromtimestamp(time.time() if t is None else t, ZoneInfo(TZ)).strftime(fmt)


def picture(seconds: float = 600, showcase: bool = False) -> dict:
    """The last minutes, summed up: what the model narrates and answers from (names, counts, no SQL or row data)."""
    ev = recent(seconds)
    shown = [showcase_event(e) for e in ev] if showcase else ev
    names = {}
    if not showcase:
        for e in ev:
            for n in e["nodes"]:
                names.setdefault(n, None)
    by_ws: dict[str, collections.Counter] = collections.defaultdict(collections.Counter)
    for e, s in zip(ev, shown):
        ws = e.get("ws") or ""
        by_ws[ws][s["actor"]] += 1
    out = {"minutes": round(seconds / 60), "events": len(ev), "by_actor": dict(collections.Counter(s["actor"] for s in shown)),
           "by_kind": dict(collections.Counter(s["kind"] for s in shown)), "agents": len({s.get("agent") for s in shown if s.get("agent")}),
           "people": len({e.get("who") for e in ev if e["actor"] == "person" and e.get("who")}),
           "top_tools": collections.Counter(s["tool"] for s in shown if s.get("tool")).most_common(6),
           "failures": [s.get("label") for s in shown if s.get("ok") is False][-5:],
           "runs": {"started": sum(1 for s in shown if s.get("phase") == "start"), "ended": sum(1 for s in shown if s.get("phase") == "end"),
                    "failed": sum(1 for s in shown if s.get("phase") == "end" and s.get("ok") is False)},
           "rows_read": sum(int(s.get("rows") or 0) for s in shown),
           "last": [{"at": _clock(s["t"], "%H:%M:%S"), "who": str(s.get("who") or "")[:60], "what": str(s.get("tool") or s.get("label") or "")[:120],
                     "actor": s["actor"]} for s in shown[-12:]]}
    wsn = _ws_names_cache()
    out["workspaces"] = [{"name": pseudonym("workspace", wsn.get(w, w)) if showcase else wsn.get(w, "(no workspace)"), **dict(c)}
                         for w, c in sorted(by_ws.items(), key=lambda x: -sum(x[1].values()))[:8]]
    if not showcase:
        touched = collections.Counter(n for e in ev for n in e["nodes"] if not n.startswith("ws:"))
        out["busiest_items"] = [n.split(":", 1)[1] for n, _ in touched.most_common(6)]
    return out


_wsn = {"at": 0.0, "names": {}}


def _ws_names_cache() -> dict:
    return _wsn["names"]


async def _refresh_ws_names():
    if time.time() - _wsn["at"] > 120:
        from . import datagov
        try:
            _wsn["names"] = await datagov.workspace_names()
            _wsn["at"] = time.time()
        except Exception:                            # noqa: BLE001
            pass


NARRATE = """You are the voice of the Observatory, a live view of poldrix (a self-hosted data platform that AI agents operate
through its MCP tools, with people steering). From the JSON summary of the last minutes, write ONE or TWO short sentences
(at most 45 words) saying what happened. Rules: past tense; plain and factual; use the exact numbers and names in the summary;
say who did the work (AI agents, people, or the platform's own runs); no "I", no poetry, no superlatives, no guesses about why,
no row data, no SQL. If almost nothing happened, say it was quiet since when, and name the last thing that happened ("earlier":
who, what, which workspace, at what time). Answer with the sentences only."""

ASK = """You are the Observatory's AI: you see poldrix, a self-hosted data platform, live, the way its agents do: through its
MCP tools. The viewer is a platform admin: you see every workspace. Answer their question in at most five short sentences,
plain and factual, with names and numbers. First use the summaries below (the last minutes, and the last 24 hours from the
audit log); when they don't answer it, call the read-only tools (monitor_runs for pipeline runs, audit_log for who changed
what, query_insights for queries, list_workspaces and get_workspace for what's in a workspace). Never show row data or SQL.
If you still don't know, say what you checked. Write plain text (no Markdown), and don't say what you're about to check:
just answer.

The last minutes:
{picture}

The last 24 hours:
{day}"""


def day(showcase: bool = False) -> dict:
    """The last 24 hours from the audit log: actions per workspace, by agents and by people, and the latest few."""
    since = time.time() - 86400
    wsn = _ws_names_cache()

    def name(p):
        if not p:
            return "the platform itself (no workspace)"
        if p not in wsn:
            return "a workspace deleted since"
        return pseudonym("workspace", wsn[p]) if showcase else wsn[p]
    real = "via != 'keycloak'"
    try:
        from . import testtraces                     # (the end-to-end tests' accounts and workspaces: not the platform's story)
        db.q(f"select 1 from audit where {testtraces.NOT_PEOPLE} limit 1")
        real += f" and {testtraces.NOT_PEOPLE} and project_id not in (select pid from test_workspaces)"
    except Exception:                                # noqa: BLE001
        pass
    per: dict[str, collections.Counter] = collections.defaultdict(collections.Counter)
    for r in db.q(f"select project_id, via, sum(n) n from audit where at > ? and {real} group by project_id, via", since):
        per[r["project_id"] or ""]["actions_by_agents" if r["via"] in AGENT_VIAS else "actions_by_people"] += r["n"] or 0
    busiest = sorted(per.items(), key=lambda x: -sum(x[1].values()))[:8]
    last = db.q(f"select at, who, via, action, project_id from audit where at > ? and {real} order by at desc limit 10", since)
    return {"actions_per_workspace": [{"workspace": name(p), **dict(c)} for p, c in busiest],
            "latest": [{"at": _clock(r["at"]), "by": ("an agent" if r["via"] in AGENT_VIAS else "a person") if showcase
                        else f"{r['who']} ({'agent, ' + r['via'] if r['via'] in AGENT_VIAS else 'Studio'})", "did": r["action"] if not showcase else kind_of_action(r["action"] or ""),
                        "workspace": name(r["project_id"] or "")} for r in last]}


async def narrate_once(showcase: bool) -> str | None:
    from . import aiconfig, aiproviders
    conn = aiconfig.model_for("observatory_narrate", with_key=True)
    if not conn or _model_lock.locked():
        return None
    async with _model_lock:
        await _refresh_ws_names()
        pic = {"now": _clock(), "last_10_minutes": picture(600, showcase)}
        if pic["last_10_minutes"]["events"] < 3:
            pic["earlier"] = day(showcase)["latest"][:4]          # (quiet: what happened last)
        text = ""
        async for ev in aiproviders.chat(aiconfig.quick(conn), NARRATE, [{"role": "user", "content": json.dumps(pic, default=str)[:6000]}], [], None):
            if ev["t"] == "text":
                text += ev["v"]
            elif ev["t"] == "error":
                return None
    text = re.sub(r"\s+", " ", re.sub(r"<think>.*?</think>", "", text, flags=re.S)).strip()[:400]
    return text or None


async def narrate_loop():
    """Every NARRATE_EVERY seconds while someone watches and something new happened (or 5 minutes passed): a new line."""
    while True:
        await asyncio.sleep(NARRATE_EVERY)
        try:
            newest = _ring[-1]["id"] if _ring else 0
            stale = time.time() - _narration["at"] > 300
            if newest == _narration["last_event"] and not stale:
                continue
            changed = False
            for mode in ("full", "show"):
                if _watchers[mode] > 0:
                    try:
                        t = await asyncio.wait_for(narrate_once(mode == "show"), 90)
                    except asyncio.TimeoutError:
                        continue
                    if t:
                        _narration[mode] = {"text": t, "at": time.time()}
                        changed = True
            if changed:
                _narration["seq"] += 1
                _narration["at"] = time.time()
                _narration["last_event"] = newest
        except Exception:                            # noqa: BLE001 — the narration is a nicety: never take Studio down
            logging.getLogger("studio.observatory").exception("narration failed")


async def _tool_specs() -> list[dict]:
    from . import mcp_server
    out = []
    for t in await mcp_server.mcp.list_tools():
        if t.name in ASK_TOOLS:
            out.append({"name": t.name, "description": (t.description or "")[:600], "parameters": t.input_schema or {"type": "object", "properties": {}}})
    return out


async def ask(user, question: str, showcase: bool):
    """A question about what's happening: streamed {"t": "tool"|"text"|"error"|"done"} (NDJSON). The tools run as the viewer
    through the MCP layer, so they show on the Observatory as an agent's calls; a showcase screen gets no tools (names)."""
    from . import aiconfig, aiproviders, audit, mcp_server as M
    conn = aiconfig.model_for("observatory_ask", with_key=True)
    if not conn:
        yield {"t": "error", "v": "No AI model is set up (Configuration → AI & Runtime)."}
        return
    q = (question or "").strip()[:500]
    if not q:
        yield {"t": "error", "v": "Ask something."}
        return
    await _refresh_ws_names()
    tools = [] if showcase else await _tool_specs()

    async def call(name, args):
        if showcase or name not in ASK_TOOLS:         # (a showcase question gets no tools, even if a model calls one)
            return "That tool isn't available here."
        via, asking = audit.VIA.set("observatory"), ASKING.set(True)
        try:
            with M.acting_as(user):
                r = await M.mcp.call_tool(name, args or {})
            text = "".join(getattr(c, "text", "") for c in (r.content or []))
            return text[:6000]
        except Exception as e:                       # noqa: BLE001
            return f"The tool failed: {str(e)[:300]}"
        finally:
            audit.VIA.reset(via); ASKING.reset(asking)
    try:
        await asyncio.wait_for(_model_lock.acquire(), 60)
    except asyncio.TimeoutError:
        yield {"t": "error", "v": "The AI model is busy; ask again in a minute."}
        return
    try:
        d = day(showcase)
        if not showcase and user is not None:
            try:
                from . import items
                def when(v):
                    try:
                        v = float(v)
                        return _clock(v / 1000 if v > 1e11 else v, "%Y-%m-%d %H:%M")
                    except (TypeError, ValueError):
                        return v
                d["recent_runs"] = [{**{k: r.get(k) for k in ("workspace", "pipeline", "status", "trigger", "by")}, "started": when(r.get("start")),
                                     "ended": when(r.get("end"))} for r in await asyncio.wait_for(items.monitor(user, limit=10), 20)]
                d["now"] = _clock(None, "%Y-%m-%d %H:%M")
            except Exception:                        # noqa: BLE001
                pass
        deadline, chat = time.time() + ASK_SECONDS, None
        system = ASK.format(picture=json.dumps(picture(900, showcase), default=str)[:5000], day=json.dumps(d, default=str)[:5000])
        chat = aiproviders.chat(aiconfig.quick(conn), system, [{"role": "user", "content": q}], tools, call)
        while True:
            try:
                ev = await asyncio.wait_for(chat.__anext__(), max(1, deadline - time.time()))
            except StopAsyncIteration:
                break
            except asyncio.TimeoutError:
                yield {"t": "error", "v": f"No answer within {ASK_SECONDS} seconds."}
                break
            if ev["t"] == "text":
                yield {"t": "text", "v": re.sub(r"</?think>", "", ev["v"])}
            elif ev["t"] == "tool":
                yield {"t": "tool", "name": ev.get("name"), "area": area_of(ev.get("name") or "")}
            elif ev["t"] in ("error", "done"):
                yield ev
    finally:
        try:
            if chat is not None:
                await chat.aclose()                       # (closed early too: the model stops, not only the lock)
        except Exception:                             # noqa: BLE001
            pass
        _model_lock.release()


# ── the machine: CPU, network and disk over the last 15 minutes (the screen's bottom strip) ──
MACHINE_WINDOW = 900


def machine_view(host: dict, now: float | None = None) -> dict:
    """From sysmon's /v1/host (a sample every 5 s, an hour kept): the last 15 minutes, column-wise. Memory in use in %. CPU in % (iowait: of that,
    waiting on disk), network in/out on the host's own interfaces and disk read/write in bytes a second."""
    h = host.get("history") or {}
    t = h.get("t") or []
    now = now or time.time()
    keep = [i for i, x in enumerate(t) if x is not None and now - x <= MACHINE_WINDOW]
    col = lambda k: [h.get(k, [None] * len(t))[i] if i < len(h.get(k) or []) else None for i in keep]   # noqa: E731
    return {"t": [t[i] for i in keep], "cpu": col("cpu"), "iowait": col("iowait"), "mem": col("mem"), "rx": col("rx"), "tx": col("tx"),
            "read": col("read"), "write": col("write"), "cores": ((host.get("cpu") or {}).get("n")), "window": MACHINE_WINDOW}
