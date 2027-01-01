"""What depends on a pipeline: what starts it (and which parameters it passes), the tables it writes and who reads those; and,
when a change is saved, which of that breaks (a used parameter, table or column that goes away).

Names are only given for workspaces the person is in; the rest is a count. Published data products are everybody's to see. What
calls Studio from outside (an API token, a script) isn't known here."""
import asyncio
import json
import re

from . import columnlineage, db, lakefiles, pipelines as pl
from .services import DEFAULT_SCHEMA, ApiError, split_sql

_NAME = r'((?:"[^"]+"|\w+)(?:\s*\.\s*(?:"[^"]+"|\w+)){0,2})'
_WRITES = re.compile(r"^\s*(?:create\s+(?:or\s+replace\s+)?table\s+(?:if\s+not\s+exists\s+)?|insert\s+into\s+|merge\s+into\s+)" + _NAME + r"(?![\w{.])", re.I)
KINDS = {"product": "data product", "report": "report", "semantic": "semantic model", "agent": "data agent", "lakeview": "lake view", "table": "table", "app": "app"}


def _json(text, empty):
    try:
        return json.loads(text or "null") or empty
    except (ValueError, TypeError):
        return empty


# ── what starts it ──────────────────────────────────────────────────────────────────────────────────────────────────
def _names(values) -> set[str]:
    values = _json(values, {}) if isinstance(values, str) else values
    return set(values) if isinstance(values, dict) else set()


def starters(pid: str, p: dict) -> list[dict]:
    """[{kind, name, url, pid, passes: the parameters it gives, may: True when that's only read from its text, at, off}] of everything that starts
    this pipeline from elsewhere: other pipelines' steps and alerts, streaming alerts, apps. Its own schedule and triggers aren't among them."""
    from . import pipelinegrants as pg, streamrules
    me, out = p["id"], []
    params = {x["name"] for x in (p.get("settings") or {}).get("parameters") or [] if x.get("name")}

    def ours(action: dict, home: str) -> bool:
        return action.get("kind") == "pipeline" and str(action.get("pipeline")) == str(me) and (action.get("workspace") or home) == pid
    for x in db.q("select id, project_id, name, steps from pipelines where id<>? and steps like ?", me, f"%{me}%"):
        passes, found = set(), False
        for s in pl.all_steps(_json(x["steps"], [])):
            if s.get("kind") == "pipeline" and (str(s.get("target")) == str(me) and x["project_id"] == pid or pg.parse(s.get("target")) == (pid, me)):
                found, passes = True, passes | _names(s.get("parameters"))
            for a in _json(s.get("actions"), []) if s.get("kind") == "alert" else []:
                if isinstance(a, dict) and ours(a, x["project_id"]):
                    found, passes = True, passes | _names(a.get("parameters"))
        if found:
            alert = any(s.get("kind") == "alert" for s in _json(x["steps"], []))
            out.append({"kind": "alert" if alert else "pipeline", "name": x["name"], "url": f"/w/{x['project_id']}/pipelines/{x['id']}", "pid": x["project_id"], "passes": passes})
    rules = db.q("select r.*, (select max(e.at) from stream_rule_events e where e.rule_id=r.id) as fired from stream_rules r where r.definition like ? order by r.name", f"%{me}%")
    for r in rules:
        for a in streamrules._row(r)["definition"].get("actions") or []:
            if ours(a, r["project_id"]):
                out.append({"kind": "streaming alert", "name": r["name"], "url": f"/w/{r['project_id']}/rules/{r['id']}", "pid": r["project_id"], "passes": _names(a.get("parameters")),
                            "at": r["fired"], "off": not r["enabled"]})
    writes = {r["app_id"] for r in db.q("select app_id from app_writebacks where kind='pipeline' and target_id=?", me)}
    for a in db.q("select a.id, a.project_id, a.name, a.code, max(s.at) as at from apps a left join app_action_starts s on s.app_id=a.id and s.pipeline_id=? "
                  "where a.id in (select app_id from app_actions where pipeline_id=?) or a.id in (select app_id from app_writebacks where kind='pipeline' and target_id=?) "
                  "group by a.id order by a.name", me, me, me):
        words = set(re.findall(r"\w+", a["code"] or ""))
        out.append({"kind": "app", "name": a["name"], "url": f"/w/{a['project_id']}/apps/{a['id']}", "pid": a["project_id"], "at": a["at"], "may": True,
                    "passes": (params & words) | ({"rows", "idempotency_key", "requested_by", "approved_by"} & params if a["id"] in writes else set())})
    return out


# ── what it writes ──────────────────────────────────────────────────────────────────────────────────────────────────
def _sql_tables(s: dict) -> list[tuple[tuple[str, str, str], str]]:
    """[((catalog, schema, table), statement)] a SQL step on a lakehouse writes, as far as its text says so."""
    out = []
    for stmt in split_sql(s.get("sql") or ""):
        m = _WRITES.match(re.sub(r"^(?>\s*(?:--[^\n]*\n|/\*.*?\*/))++", "", stmt, flags=re.S))
        if not m:
            continue
        parts = [x.strip().strip('"').lower() for x in re.findall(r'"[^"]+"|\w+', m[1])]
        full = tuple(([s["lakehouse"]] if len(parts) < 3 else []) + ([DEFAULT_SCHEMA] if len(parts) < 2 else []) + parts)
        out.append((full, stmt))
    return out


def writes(steps: list[dict]) -> dict[tuple[str, str, str], set[str] | None]:
    """{(catalog, schema, table): the columns it gets, or None when the text doesn't say} of the tables these steps' own definitions
    name: Copy and Mirror steps, and SQL steps."""
    out: dict[tuple, set | None] = {}
    for s in pl.all_steps(steps):
        for t in pl.loaded_tables(s):
            if t[2] != "*":
                out[t] = _columns(s.get("sql")) if s.get("kind") == "copy" and s.get("connection") else None
        if s.get("kind") == "sql" and s.get("lakehouse"):
            for t, stmt in _sql_tables(s):
                made = re.match(r"\s*create\s+(or\s+replace\s+)?table\b.*?\bas\b(.*)$", stmt, re.I | re.S)
                cols = _columns(made[2]) if made else None
                if t not in out or cols:
                    out[t] = cols
    return out


def _columns(sql) -> set[str] | None:
    """The columns a SELECT returns, None when it doesn't name them all (a star) or can't be read."""
    import sqlglot
    from sqlglot import exp
    if not sql or "{%" in sql:
        return None
    try:
        tree = sqlglot.parse_one(re.sub(r"\{\{(?:(?!\{\{).)*?\}\}", "x", str(sql)).replace("[", '"').replace("]", '"'))
        while isinstance(tree, exp.Subquery):
            tree = tree.this
        names = [x.alias_or_name.lower() for x in tree.selects]
    except Exception:                                     # noqa: BLE001 (another dialect: not known)
        return None
    return set(names) if names and all(names) and "*" not in names else None


def _by_notebooks(pid: str, p: dict) -> dict[tuple[str, str, str], str]:
    """{table: notebook or ""} this pipeline's runs wrote (lineage), of tables in this workspace's lakehouses."""
    out = {}
    for r in db.q("select out_catalog, out_schema, out_table, via from lineage_writes where via_kind='pipeline' and (via=? or via like ?) and out_schema<>'' order by last_seen", str(p["id"]), f"{p['id']}:%"):
        if lakefiles.project_of(r["out_catalog"]) == pid:
            out[(r["out_catalog"], r["out_schema"], r["out_table"])] = r["via"].partition(":")[2].rsplit("/", 1)[-1]
    return out


def _refreshed(steps: list[dict]) -> set[tuple[str, str, str]]:
    """The lake views its Refresh steps rebuild: the one named, or all of the lakehouse's."""
    out = set()
    for s in pl.all_steps(steps):
        if s.get("kind") == "refresh" and s.get("lakehouse"):
            one = tuple((s.get("target") or "").split(".", 1))
            views = [one] if len(one) == 2 else [(r["schema_name"], r["name"]) for r in db.q("select schema_name, name from lake_views where catalog=?", s["lakehouse"])]
            out |= {(s["lakehouse"], *v) for v in views}
    return out


def _elsewhere(pid: str, steps: list[dict]) -> set[tuple[str, str, str]]:
    """What its notebooks wrote when they ran by hand or in another pipeline (lineage), in this workspace's lakehouses: here they write it too."""
    books = _books(steps)
    return {(r["out_catalog"], r["out_schema"], r["out_table"])
            for r in db.q("select distinct out_catalog, out_schema, out_table, via from lineage_writes where via_kind in ('notebook', 'pipeline') and out_schema<>''")
            if (r["via"] or "").partition(":")[2 if ":" in (r["via"] or "") else 0].rsplit("/", 1)[-1] in books and lakefiles.project_of(r["out_catalog"]) == pid} if books else set()


def _books(steps: list[dict]) -> set[str]:
    return {s["notebook"].rsplit("/", 1)[-1] for s in pl.all_steps(steps) if s.get("kind") == "notebook" and s.get("notebook")}


# ── who reads those ─────────────────────────────────────────────────────────────────────────────────────────────────
async def readers(user, tables: set[tuple[str, str, str]], visible: set[str], but: int = 0) -> tuple[list[dict], bool]:
    """([{kind, name, how, url, pid, tables: {full name}}], whether the reports could be looked up) of what reads any of these tables directly.
    but: the pipeline itself, whose own steps don't count."""
    from . import apps, products, productviews, qualityaffected
    full = {".".join(t).lower() for t in tables}
    found: dict[tuple, dict] = {}

    def add(kind, key, name, pid, url, table, how=""):
        found.setdefault((kind, key), {"kind": kind, "name": name, "pid": pid, "url": url, "how": how, "tables": set()})["tables"].add(table)
    if not full:
        return [], True
    for m in db.q("select id, project_id, name, definition from semantic_models order by name"):
        for t in _json(m["definition"], {}).get("tables") or []:
            if isinstance(t, dict) and str(t.get("table")).lower() in full:
                add("semantic", m["id"], m["name"], m["project_id"], f"/w/{m['project_id']}/models/{m['id']}", str(t["table"]).lower())
    for a in db.q("select id, project_id, name, tables from agents order by name"):
        for t in _json(a["tables"], []):
            if str(t).lower() in full:
                add("agent", a["id"], a["name"], a["project_id"], f"/w/{a['project_id']}/agents/{a['id']}", str(t).lower())
    views = set()
    for v in db.q("select catalog, schema_name, name, deps from lake_views order by name"):
        for d in _json(v["deps"], []):
            t = ".".join(map(str, d)).lower()
            if t in full:
                to = (v["catalog"], v["schema_name"], v["name"])
                views.add(to)
                add("lakeview", to, ".".join(to), lakefiles.project_of(to[0]) or "", _table_url(to), t)
    for w in db.q("select * from lineage_writes where src_kind='table' and out_schema<>'' and lower(src) in (select value from json_each(?)) order by last_seen desc", json.dumps(sorted(full))):
        to = (w["out_catalog"], w["out_schema"], w["out_table"])
        if to in views or ".".join(to).lower() in full or (w["via_kind"] == "pipeline" and w["via"].partition(":")[0] == str(but)):
            continue
        add("table", to, ".".join(to), lakefiles.project_of(to[0]) or "", _table_url(to), w["src"].lower(), f"written by {qualityaffected._writer(w, visible)}")
    catalogs = {t[0].lower() for t in tables}
    for p in products.all_products():
        v = products.latest(p["id"]) if p["catalog"].lower() in catalogs else None
        if v is None:
            continue
        reach = {(s.lower(), t.lower()) for s, t in productviews.reach(p, v["tables"])["tables"]} | {(t["schema"].lower(), t["table"].lower()) for t in v["tables"]}
        for t in tables:
            if t[0].lower() == p["catalog"].lower() and (t[1].lower(), t[2].lower()) in reach:
                add("product", p["id"], p["name"], p["project_id"], f"/products/{p['slug']}", ".".join(t).lower())
    named = {f: re.compile(r"(?<![\w.])(?:" + re.escape(f.split(".")[0]) + r"\"?\.\"?)?" + r'"?\.\"?'.join(map(re.escape, f.split(".")[1:])) + r"(?!\w)", re.I) for f in full}
    homes = {f: lakefiles.project_of(f.split(".")[0]) for f in full}
    opened: dict[str, dict] = {}
    for a in db.q("select id, project_id, name, code from apps where coalesce(code,'')<>'' order by name"):
        for f, rx in named.items():
            if (m := rx.search(a["code"])) and (homes[f] == a["project_id"] or m[0].lower().replace('"', "").startswith(f.split(".")[0] + ".")):
                if a["project_id"] not in opened:
                    opened[a["project_id"]] = apps.usage(a["project_id"])
                n = opened[a["project_id"]].get(a["id"], {}).get("people", 0)
                add("app", a["id"], a["name"], a["project_id"], f"/w/{a['project_id']}/apps/{a['id']}", f, f"{n} {'person' if n == 1 else 'people'} in 30 days")
    gate = asyncio.Semaphore(4)

    async def reports(t):
        async with gate:
            return t, await qualityaffected._reports(user, t)
    known = True
    for t, got in await asyncio.gather(*(reports(t) for t in sorted(tables))):
        known = known and got is not None
        for r in got or []:
            add("report", r["url"], r["name"], r["pid"], r["url"], ".".join(t).lower())
    return list(found.values()), known


def _table_url(t: tuple[str, str, str]) -> str:
    from urllib.parse import quote
    return f"/w/{lakefiles.project_of(t[0]) or ''}/lh/{t[0]}/table?schema={quote(t[1])}&table={quote(t[2])}"


def _seen(items: list[dict], visible: set[str]) -> tuple[list[dict], int]:
    mine = [x for x in items if x["kind"] == "product" or x["pid"] in visible]
    return mine, len(items) - len(mine)


async def of(user, pid: str, p: dict, visible: set[str]) -> dict:
    """For the page: {"own": [its schedules and triggers, as sentences], "starts", "starts_hidden", "writes": [{name, lakehouse, url}], "whole": [mirrored
    schemas], "reads", "reads_hidden", "reports": False when those couldn't be looked up}."""
    from . import schedules, triggers
    names = {x["id"]: x["name"] for x in pl.list_for(pid)}
    own = [schedules.describe_entry(e) for e in pl.schedules_of(p)] + [triggers.describe(t, names) for t in (p.get("settings") or {}).get("triggers") or []]
    tables = set(writes(p["steps"])) | set(_by_notebooks(pid, p)) | _refreshed(p["steps"]) | _elsewhere(pid, p["steps"])
    whole = sorted({f"{t[0]}.{t[1]}" for s in pl.all_steps(p["steps"]) for t in pl.loaded_tables(s) if t[2] == "*"})
    starts, off = _seen(starters(pid, p), visible | {pid})
    found, known = await readers(user, tables, visible | {pid}, p["id"])
    reads, hidden = _seen(found, visible | {pid})
    return {"own": own, "starts": starts, "starts_hidden": off, "reads": reads, "reads_hidden": hidden, "reports": known, "whole": whole,
            "writes": [{"name": f"{t[1]}.{t[2]}", "lakehouse": t[0], "url": _table_url(t)} for t in sorted(tables)]}


# ── what a change breaks ────────────────────────────────────────────────────────────────────────────────────────────
def _list(names: list[str], hidden: int, what: str) -> str:
    names = list(dict.fromkeys(names))
    more = len(names) - 4
    parts = names[:4] + ([f"{more} more"] if more > 0 else []) + ([f"{hidden} {what} you can't open"] if hidden else [])
    return parts[0] if len(parts) == 1 else ", ".join(parts[:-1]) + " and " + parts[-1]


async def breaks(user, pid: str, old: dict, steps: list[dict], settings: dict | None, member_of) -> list[str]:
    """A sentence per parameter, table or column that is used and goes away with this save (old: the pipeline as it is). member_of: async (user) -> the
    workspaces they're in, asked only when something goes away."""
    gone = []
    if settings is not None:
        have = {str(x.get("name")).strip() for x in settings.get("parameters") or [] if isinstance(x, dict)}
        gone = [x["name"] for x in (old.get("settings") or {}).get("parameters") or [] if x.get("name") and x["name"] not in have]
    before, after = writes(old["steps"]), writes(steps)
    lost_books = _books(old["steps"]) - _books(steps)
    gone_t = {t for t in before if t not in after} | {t for t, book in _by_notebooks(pid, old).items() if book in lost_books and t not in after}
    if gone_t:                                            # (a table another pipeline writes too keeps coming)
        for x in pl.list_for(pid):
            if x["id"] != old["id"]:
                gone_t -= set(writes(x["steps"]))
    gone_c = [(t, c) for t, cols in sorted(before.items(), key=lambda x: x[0]) if cols and after.get(t) for c in sorted(cols - after[t])]
    if not (gone or gone_t or gone_c):
        return []
    visible, out = await member_of(user) | {pid}, []
    using = starters(pid, old) if gone else []
    for g in gone:
        mine, hidden = _seen([s for s in using if g in s["passes"]], visible)
        if mine or hidden:
            out.append(f"Parameter {g} goes away, but it's passed by {_list([f'{s['name']} ({s['kind']})' for s in mine], hidden, 'in workspaces')}: what passes it can't start this pipeline then.")
    if gone_t:
        found, _ = await readers(user, gone_t, visible, old["id"])
        for t in sorted(gone_t):
            mine, hidden = _seen([r for r in found if ".".join(t).lower() in r["tables"]], visible)
            if mine or hidden:
                out.append(f"{'.'.join(t)} isn't written here any more, but it's read by {_list([f'{r['name']} ({KINDS[r['kind']]})' for r in mine], hidden, 'in workspaces')}.")
    for t, c in gone_c:
        try:
            r = await asyncio.to_thread(columnlineage.impact, f"{'.'.join(t)}.{c}", allowed_projects=visible)
        except ApiError:                                  # (a name lineage doesn't take: nothing known)
            continue
        used = [f"{x['name']} (semantic model)" for x in r["semantic_models"]] + [f"{x['name']} (data product)" for x in r["data_products"]] + \
            [f"{x['table']} (lake view)" for x in r["downstream_columns"]] + ["a quality check"] * bool(r["quality_checks"])
        if used or r["hidden"]:
            out.append(f"Column {c} of {t[1]}.{t[2]} goes away, but it's used by {_list(used, r['hidden'], 'in workspaces')}.")
    return out
