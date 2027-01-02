"""A workspace's items as text files (for deployment between workspaces and Git): the same items give
the same bytes, so comparing files is comparing items.

    notebooks/<name>.ipynb      cells and metadata, without outputs
    files/<name>                scripts, requirements.txt and other text files
    pipelines/<name>.json       steps, parameters, schedules (alerts and mirrors too)
    queries/<name>.sql          with what it runs on in the first line
    libraries/<name>.json       variable libraries: definition, not the active set
    semantic_models/<name>.ossie.yaml   semantic models as Apache Ossie (ossie.py; models/<name>.json, the format before, is still read)
    agents/<name>.json          data agents
    scorecards/<name>.json      scorecards (their goals, not the values)
    functions/<name>.py         user data functions
    reports/<title>.json        dashboards with their charts (reportdefs.py)
    tables/<lakehouse>.<schema>.<name>.sql   tables (columns, partitioning), views and materialized lake views: DDL, no data
    lakehouses/<lakehouse>.json the rest of a lakehouse's definition: schemas, table and Files shortcuts, quality
                                checks, table and column descriptions, which tables have row and column security
    workspace.json              its lakehouses and eventstreams, by name

What names other items does so by name. Not in here: data, connections'
secrets, triggers (they name this workspace's items), ad-hoc notebook runs, report subscriptions, row and column
security rules (only a workspace's admins see them; a deployment copies them, admins only) and people (owners,
stewards, who hears of quality checks).

Applying changes items in place (a pipeline keeps its id, runs and triggers); what's removed goes to the
recycle bin. A lakehouse's part is applied by making what's missing: schemas, tables (empty), views, lake views,
shortcuts; quality checks and descriptions are set as the files say; nothing with data is dropped or changed, and what
differs (a column's type, a lake view's query) is reported, not applied."""
import asyncio
import json
import difflib
import re
import urllib.parse

import httpx

from . import agents, bundle, connections as cn, db, nbstore, ossie, pipelines as pl, realtime as rt, reportdefs, reports as rpt, scorecards, semantic, services as svc, udf, variables
from .services import ApiError, Forbidden

MAX_DIFF, MAX_DIFF_LINES = 300_000, 5_000
MAX_FILE, MAX_TOTAL = 2 * 1024 * 1024, 40 * 1024 * 1024
KINDS = {"notebooks": ("notebook", "Notebook"), "files": ("file", "File"), "pipelines": ("pipeline", "Pipeline"), "queries": ("query", "SQL query"),
         "libraries": ("library", "Variable library"), "models": ("semantic", "Semantic model"), "agents": ("agent", "Data agent"), "reports": ("report", "Report"),
         "functions": ("function", "User data functions"), "scorecards": ("scorecard", "Scorecard"), "tables": ("table", "Table"),
         "lakehouses": ("lakehouse", "Lakehouse"), "semantic_models": ("semantic", "Semantic model")}
EXT = {"notebooks": ".ipynb", "pipelines": ".json", "queries": ".sql", "libraries": ".json", "models": ".json", "agents": ".json", "reports": ".json", "functions": ".py", "scorecards": ".json", "tables": ".sql",
       "lakehouses": ".json", "semantic_models": ".ossie.yaml"}
ORDER = ("libraries", "lakehouses", "tables", "files", "notebooks", "queries", "models", "semantic_models", "agents", "reports", "functions", "scorecards", "pipelines")
JSON_FIELDS = ("inner", "cases", "actions", "parameters", "after", "headers")


RESERVED = re.compile(r"(?i)(?:\.git|git~\d+)[ .]*$")          # names git refuses, as it'd be its own folder


def safe(name: str) -> str:
    """A name as a file name (reversible)."""
    return urllib.parse.quote(name, safe=" ()[]+,;=@!$&'_-.").replace("%2E%2E", "%2E.")


def unsafe(name: str) -> str:
    return urllib.parse.unquote(name)


def dump(x) -> bytes:
    return (json.dumps(x, indent=2, sort_keys=True, ensure_ascii=False) + "\n").encode()


def for_viewer(path: str, data: bytes | None, hide: bool = True) -> bytes | None:
    """An item's file as a viewer or reader may read it (its history, a comparison): a pipeline's Web step header values,
    alert webhooks and e-mail addresses left out (pipelines.hide_secrets), as everywhere else they read pipelines.
    hide=False: laid out the same with nothing left out, to tell whether anything would be."""
    if data is None or not path.startswith("pipelines/"):
        return data
    try:
        d = json.loads(data)
    except ValueError:
        return pl.HIDDEN.encode() if hide else data
    if hide and isinstance(d, dict) and "steps" in d:
        d["steps"] = pl.hide_secrets(d["steps"])
    return dump(d)


def split(path: str) -> tuple[str, str]:
    """(folder, item name) of a file; ("", "") when it isn't an item's."""
    top, _, rest = path.partition("/")
    if top not in KINDS or not rest or "/" in rest:
        return "", ""
    ext = EXT.get(top, "")
    if ext and not rest.endswith(ext):
        return "", ""
    rest = rest[:-len(ext)] if ext else rest
    if safe(unsafe(rest)) != rest:                # (not as the export would write it: it could never agree)
        return "", ""
    return top, unsafe(rest)


# ── out ───────────────────────────────────────────────────────────────────
def notebook_text(data: bytes) -> bytes:
    """A notebook without what running it leaves behind."""
    try:
        nb = json.loads(data)
        for c in nb.get("cells", []):
            if c.get("cell_type") == "code":
                c["outputs"], c["execution_count"] = [], None
            c.pop("id", None)
            if isinstance(c.get("source"), list):
                c["source"] = "".join(c["source"])
            c["source"] = c.get("source", "").splitlines(keepends=True)
            m = c.get("metadata") or {}
            c["metadata"] = {k: v for k, v in m.items() if k not in ("execution", "papermill", "collapsed", "scrolled", "ExecuteTime")}
        meta = nb.get("metadata") or {}
        nb["metadata"] = {k: v for k, v in meta.items() if k in ("kernelspec", "poldrix", "language_info", "dependencies")}
        if isinstance(nb["metadata"].get("poldrix"), dict):          # (the workspace it's in says itself)
            nb["metadata"]["poldrix"] = {k: v for k, v in nb["metadata"]["poldrix"].items() if k != "workspace"}
        nb["metadata"].pop("language_info", None)
        return dump({"cells": nb.get("cells", []), "metadata": nb["metadata"], "nbformat": 4, "nbformat_minor": 5})
    except (ValueError, AttributeError, TypeError):
        return data


def _open(steps: list[dict]) -> list[dict]:
    """Steps with their JSON texts as JSON (readable, and comparable line by line)."""
    out = []
    for s in steps:
        s = {k: v for k, v in s.items() if v not in ("", None)}
        for k in JSON_FIELDS:
            if isinstance(s.get(k), str):
                try:
                    v = json.loads(s[k])
                except ValueError:
                    continue
                if isinstance(v, (list, dict)):
                    s[k] = _open(v) if k == "inner" else v
        out.append(s)
    return out


def _close(steps: list[dict]) -> list[dict]:
    out = []
    for s in steps:
        s = dict(s)
        for k in JSON_FIELDS:
            if isinstance(s.get(k), (list, dict)):
                s[k] = json.dumps(_close(s[k]) if k == "inner" else s[k])
        out.append(s)
    return out


def exported(p: dict) -> bool:
    from . import pipelines as pl
    return not pl.is_notebook_run(p) and not any(s["kind"] == "report" for s in p["steps"])


def pipeline_text(pid: str, p: dict) -> bytes:
    return dump({"steps": _open(bundle._named_actions(pid, p["steps"])), "parameters": p["settings"]["parameters"], "parallel": p["settings"]["parallel"],
                 "schedules": pl.schedules_of(p)})


def query_text(q: dict) -> bytes:
    """A query as a .sql file: what it runs on in the first line; a visual query's steps in the second (Query Studio), the
    SQL they make below (readable, and what other tools run)."""
    steps = f"-- visual: {json.dumps(json.loads(q['spec']), ensure_ascii=False)}\n" if q.get("mode") == "visual" and q.get("spec") else ""
    return f"-- runs on: {q['target']}\n{steps}{q['sql'].rstrip()}\n".encode()


class Left(str):
    """A note on an item that is here but not in the export, so it isn't deleted elsewhere for it."""
    path = ""


def left(top: str, name: str, why: str) -> Left:
    n = Left(f"{KINDS[top][1]} {name}: {why}")
    n.path = f"{top}/{safe(name)}{EXT.get(top, '')}"
    return n


def left_out(*notes) -> set[str]:
    return {n.path for ns in notes for n in ns if isinstance(n, Left)}


async def export(user, pid: str, items_only: bool = False) -> tuple[dict[str, bytes], list[str]]:
    """({path: bytes}, what was left out and why): a Left names the path that can't be compared. items_only: without the
    lakehouses' tables (their DDL is a query per table: slow over many workspaces) and workspace.json, for searching items."""
    out, notes, total = {}, [], 0

    def put(top, name, ext, data):
        path = f"{top}/{safe(name)}{ext}"
        if RESERVED.match(path.partition("/")[2]):
            notes.append(left(top, name, "git doesn't take this name"))
        elif path in out:
            notes.append(f"{KINDS[top][1]} {name}: there are two of that name; only one is included")
        else:
            out[path] = data
    for f in await nbstore.list_files(pid):
        nb = f["name"].endswith(".ipynb")
        if f["size"] > MAX_FILE and not nb:
            notes.append(left("files", f["name"], f"too large ({f['size'] // 1024 // 1024} MB)"))
            continue
        data, _ = await nbstore.read(pid, f["name"])
        data = notebook_text(data) if nb else data
        try:
            data.decode("utf-8")
        except UnicodeDecodeError:
            notes.append(left("notebooks" if nb else "files", f["name"][:-6] if nb else f["name"], "not text"))
            continue
        total += len(data)
        if total > MAX_TOTAL:
            raise ApiError("This workspace's notebooks and files are too large together (40 MB).")
        put("notebooks" if nb else "files", f["name"][:-6] if nb else f["name"], ".ipynb" if nb else "", data)
    for p in pl.list_for(pid):
        if exported(p):
            put("pipelines", p["name"], ".json", pipeline_text(pid, p))
    for q in db.q("select * from queries where project_id=? order by name", pid):
        put("queries", q["name"], ".sql", query_text(q))
    for x in variables.list_for(pid):
        put("libraries", x["name"], ".json", dump({"sets": x["sets"], "variables": x["variables"]}))
    models = {x["id"]: x["name"] for x in semantic.list_for(pid)}
    for x in semantic.list_for(pid):
        put("semantic_models", x["name"], ".ossie.yaml", ossie.dumps(ossie.document(x)).encode())
    for a in agents.list_for(pid):
        put("agents", a["name"], ".json", dump({"tables": a["tables"], "instructions": a["instructions"], "examples": a["examples"], "certified_only": a["certified_only"],
                                                **({"model": models[a["model_id"]]} if a.get("model_id") in models else {})}))
    for x in scorecards.list_for(pid):
        put("scorecards", x["name"], ".json", dump(scorecards.definition(x, models)))
    for x in udf.list_for(pid):
        put("functions", x["name"], ".py", x["source"].encode())
    reports, more = await reportdefs.export(pid)
    for title, d in reports.items():
        put("reports", title, ".json", dump(d))
    notes += [left("reports", title, why) if title and title not in reports else why for title, why in more]
    if items_only:
        return out, notes
    for path, data, why in await tables_out(user, pid):
        if why:
            notes.append(why)
        else:
            out[path] = data
    streams = sorted(t["short"] for t in await rt.topics(pid)) if rt.info(pid) else []
    out["workspace.json"] = dump({"format": "poldrix-items/1", "eventstreams": streams, "lakehouses": sorted(
        lh["sql_endpoint"] for lh in await svc.lakehouses(user, pid) if lh.get("sql_endpoint"))})
    return out, notes


# ── tables as DDL, and the rest of a lakehouse ───────────
SKIP_SCHEMAS = ("information_schema", "monitoring")       # (monitoring: Studio's own export, made where it's on)
LAKEHOUSE_FORMAT = "poldrix-lakehouse/1"


def _ddl_clean(sql: str) -> str:
    """SHOW CREATE's text without what belongs to this copy (where its files are, their format's version)."""
    sql = re.sub(r"(?im)^[ \t]*(?:data_)?location\s*=\s*'[^']*',?\s*\n", "", sql)
    sql = re.sub(r"(?im)^[ \t]*format_version\s*=\s*\d+,?\s*\n", "", sql)
    sql = re.sub(r",(\s*\))\s*$", r"\1", sql.strip())
    return sql.strip() + "\n"


async def tables_out(user, pid: str) -> list[tuple[str, bytes | None, str | None]]:
    """[(path, text, None) | (path, None, why it's left out)] for every lakehouse: its tables, views and lake views as DDL
    (table shortcuts are in the lakehouse's own file), and lakehouses/<name>.json."""
    from . import lakeviews, shortcuts
    out = []
    gate = asyncio.Semaphore(4)                            # (the SQL engine runs six of a person's queries at once)

    async def ddl_of(*table):
        async with gate:
            try:
                return await _show_create(user, *table)
            except (ApiError, IndexError) as e:
                return e
    for lh in await svc.lakehouses(user, pid):
        cat = lh.get("sql_endpoint")
        if not cat:
            continue
        lvs = {(v["schema"], v["name"]): v for v in lakeviews.list_for(cat)}
        cuts = {s["path"] for s in shortcuts.list_for(cat, "table")}
        try:
            schemas = [s for s in await svc.explore(user, cat)        # (product_<slug>: a subscription's views, each stage its own)
                       if s["schema"] not in SKIP_SCHEMAS and not s["schema"].startswith("product_")]
        except ApiError as e:
            out.append(("", None, f"Tables of {cat}: {e}"))
            continue
        out.append((f"lakehouses/{safe(cat)}.json", dump(lakehouse_definition(pid, cat, schemas)), None))
        asked = [(sch["schema"], t["name"], t["kind"]) for sch in schemas for t in sch["tables"]
                 if f"{sch['schema']}.{t['name']}" not in cuts and (sch["schema"], t["name"]) not in lvs]
        ddls = dict(zip([a[:2] for a in asked], await asyncio.gather(*(ddl_of(cat, *a) for a in asked))))
        for sch in schemas:
            for t in sch["tables"]:
                if f"{sch['schema']}.{t['name']}" in cuts:
                    continue
                full = ".".join((cat, sch["schema"], t["name"]))
                path = f"tables/{safe(full)}.sql"
                lv = lvs.get((sch["schema"], t["name"]))
                if lv:
                    dialect = f"-- dialect: {lv['dialect']}\n" if lv.get("dialect") else ""   # how its select is written
                    out.append((path, ("-- materialized lake view\n" + dialect + lv["source"].strip().rstrip(";") + "\n").encode(), None))
                    continue
                ddl = ddls[(sch["schema"], t["name"])]
                if isinstance(ddl, Exception):
                    out.append((path, None, f"Table {cat}.{sch['schema']}.{t['name']}: {str(ddl)[:120]}"))
                    continue
                out.append((path, (("-- view\n" if t["kind"] == "view" else "-- table\n") + ddl).encode(), None))
    return out


async def _show_create(user, cat, sch, name, kind) -> str:
    _, rows = await svc.run_sql(user, f'SHOW CREATE {"VIEW" if kind == "view" else "TABLE"} {svc._q(cat, sch, name)}')
    return _ddl_clean(rows[0][0])


def lakehouse_definition(pid: str, cat: str, schemas: list[dict]) -> dict:
    """What a lakehouse is besides its tables' DDL. People (who hears of quality checks, owners) and row and column security
    rules aren't in it: the rules only a workspace's admins may see, and the workspace's history and repository are read by
    more; only the tables they hold for are named. Forwarding names (a moved table's old address) and schemas holding only
    those stay out too: they're for the stage's own readers, and another stage starts at the new address."""
    from . import datagov, quality, shortcuts, tablesecurity
    here = {f"{s['schema']}.{t['name']}" for s in schemas for t in s["tables"]}
    files = {}
    for s in shortcuts.list_for(cat, "files"):
        src = s["source"]
        files[s["path"]] = ({"lakehouse": src["lakehouse"], "path": src.get("path") or ""} if "lakehouse" in src else
                            {"connection": src.get("connection", ""), "bucket": src.get("bucket", ""), "prefix": src.get("prefix") or ""})
    checks = {f"{x['schema_name']}.{x['table_name']}": {"checks": [quality.portable(c) for c in x["checks"] if not c.get("template_id")],
                                                        "schedule": x["schedule"] or ""} for x in quality.list_for(pid, cat)}
    info, cols, fmts, labels = datagov.all_info(pid), {}, {}, {}
    for r in db.q("select ref, col, description, format, label from column_info where project_id=? and ref like ? and "
                  "(coalesce(description, '') != '' or coalesce(format, '') != '' or coalesce(label, '') != '')", pid, f"table:{cat}.%"):
        if r["description"]:
            cols.setdefault(r["ref"], {})[r["col"]] = r["description"]
        if r["format"]:
            fmts.setdefault(r["ref"], {})[r["col"]] = r["format"]
        if r["label"]:
            labels.setdefault(r["ref"], {})[r["col"]] = r["label"]
    about = {}
    for key in sorted(here):
        ref = datagov.table_ref(cat, *key.split(".", 1))
        d, c, f, n = (info.get(ref) or {}).get("description") or "", cols.get(ref) or {}, fmts.get(ref) or {}, labels.get(ref) or {}
        if d or c or f or n:
            about[key] = {"description": d, "columns": c, **({"formats": f} if f else {}), **({"display_names": n} if n else {})}
    from . import forwarding
    old = {f"{n['schema']}.{n['table']}" for n in forwarding.names(cat, switched=False)}    # (old names after a move: for this stage's readers only)
    return {"format": LAKEHOUSE_FORMAT,
            "schemas": sorted(s["schema"] for s in schemas
                              if not s["tables"] or any(f"{s['schema']}.{t['name']}" not in old for t in s["tables"])),
            "table_shortcuts": {s["path"]: s["source"]["table"] for s in shortcuts.list_for(cat, "table") if s["path"] not in old},
            "files_shortcuts": files, "quality": {k: v for k, v in checks.items() if k in here}, "descriptions": about,
            "security": sorted(f"{x['schema_name']}.{x['table_name']}" for x in tablesecurity.list_for(pid) if x["catalog"] == cat)}


# Columns of SHOW CREATE TABLE's text: `   name type [NOT NULL] [COMMENT '…'],`
_COLUMN = re.compile(r"""^\s+("(?:[^"]|"")*"|[^\s"]+)\s+(.+?)(\s+NOT\s+NULL)?(?:\s+COMMENT\s+'(?:[^']|'')*')?,?\s*$""")


def ddl_columns(ddl: str) -> dict[str, str]:
    """{column: type (NOT NULL included)} of a CREATE TABLE as Trino shows it."""
    m = re.search(r"\(\s*\n(.*?)\n\)", ddl, re.S)
    out = {}
    for line in (m[1].splitlines() if m else []):
        c = _COLUMN.match(line)
        if c:
            name = c[1][1:-1].replace('""', '"') if c[1].startswith('"') else c[1]
            out[name] = c[2].strip() + (" NOT NULL" if c[3] else "")
    return out


def _without_comments(ddl: str) -> str:
    """The DDL without COMMENT '…' (descriptions come with the lakehouse's file) and with its spacing evened."""
    return " ".join(re.sub(r"(?<!\s)\s+COMMENT\s+'(?:[^']|'')*'", "", ddl).split())


def table_differences(want: str, have: str) -> list[str]:
    """How a table here differs from its DDL in the files, in words ([] when only descriptions differ)."""
    a, b = ddl_columns(want), ddl_columns(have)
    out = [f"column {c} ({a[c]}) isn't here" for c in a if c not in b]
    out += [f"column {c}: {b[c]} here, {a[c]} in the file" for c in a if c in b and a[c].lower() != b[c].lower()]
    out += [f"column {c} ({b[c]}) isn't in the file" for c in b if c not in a]
    if not out and _without_comments(want) != _without_comments(have):
        out.append("its column order or properties (partitioning, sorting, format) differ")
    return out


_QUOTED = re.compile(r"""'(?:[^']|'')*'|"(?:[^"]|"")*\"""")
# What a table's file may set (not where its data goes: location, data_location, extra_properties)
TABLE_PROPERTIES = {"format", "format_version", "partitioning", "sorted_by", "compression_codec", "max_commit_retry", "max_previous_versions",
                    "delete_after_commit_enabled", "object_store_layout_enabled", "orc_bloom_filter_columns", "orc_bloom_filter_fpp",
                    "parquet_bloom_filter_columns"}
_TABLE_HEAD = re.compile(r"(?i)\s*create\s+table\s+(?:if\s+not\s+exists\s+)?")


def _table_ddl(sql: str) -> list[str] | None:
    """The name's parts when `sql` is a CREATE TABLE with its columns, as SHOW CREATE writes it, and nothing else. None: anything
    else (AS SELECT, LIKE another table, a place for its files, a second statement)."""
    from . import viewsec
    m = _TABLE_HEAD.match(sql)
    i, name = m.end() if m else 0, []
    while m and len(name) < 3 and (p := viewsec._IDENT.match(sql, i)):
        name.append(p[0][1:-1].replace('""', '"') if p[0].startswith('"') else p[0].lower())
        i = p.end()
        if sql[i:i + 1] != ".":
            break
        i += 1
    bare = _QUOTED.sub(lambda q: q[0][0] * 2, sql[i:])
    if not m or not name or "--" in bare or "/*" in bare or ";" in bare.strip().removesuffix(";"):
        return None
    rest = _QUOTED.sub(lambda q: "''" if q[0][0] == "'" else q[0], sql[i:]).strip().removesuffix(";").strip()       # (names as they are)
    end = viewsec._parens(rest, 0)
    if not end or re.search(r"(?i)[(,]\s*like\b", _QUOTED.sub('""', rest[:end])):
        return None
    tail = re.sub(r"(?i)^\s*comment\s+(?:u&)?''", "", rest[end:]).strip()
    if tail:
        w = re.match(r"(?i)with\s*", tail)
        if not w or viewsec._parens(tail, w.end()) != len(tail):
            return None
        names = [re.split(r"[\s,(]", x.rstrip())[-1] for x in tail.split("=")[:-1]]         # (what's before each =)
        if any(x.strip('"').lower() not in TABLE_PROPERTIES for x in names):
            return None
    return name


def _is_its_own(kind: str, body: str, name: str):
    """A file in tables/ makes the table or view it's named after and does nothing else: whoever brings it in (Git) runs it with their
    own rights, and didn't write it."""
    from . import lakeviews, viewsec
    cat = name.partition(".")[0]
    if kind == "materialized lake view":
        d = re.match(r"(?i)^\s*--\s*dialect:\s*(\w+)\s*\n", body)
        v = lakeviews.parse_create(body[d.end():] if d else body, cat, d[1] if d else "spark")
        got = [v["catalog"], v["schema"], v["name"]]
    elif kind == "view":
        v = viewsec.parse(body)
        got = v.name if v and v.security == "INVOKER" and len(svc.split_sql(body)) == 1 else None
    else:
        got = _table_ddl(body) if kind == "table" else None
    if not got:
        raise ApiError("not applied: the file isn't the definition of one table or view as Studio writes it (CREATE TABLE with its columns, without "
                       "AS, LIKE, a location or other unusual properties; or CREATE VIEW)")
    if len(got) != 3 or got[0] != cat or safe(".".join(got)).lower() != safe(name).lower():
        raise ApiError(f"not applied: the file is named {name}, and it makes {'.'.join(got)}")


async def _table_in(user, pid: str, name: str, data: bytes, ctx: dict | None = None) -> str:
    """A table, view or lake view made from its DDL if it isn't there. One that is: a view is made again when it differs
    (it holds no data); a table or lake view stays as it is (it has data), and how it differs is reported."""
    from . import lakefiles, lakeviews, shortcuts, viewsec
    cat, _, rest = name.partition(".")
    sch, _, tbl = rest.partition(".")
    if lakefiles.project_of(cat) != pid:
        raise ApiError(f"lakehouse {cat} isn't in this workspace (map it to one of this stage's)")
    text = data.decode("utf-8")
    kind = text.split("\n", 1)[0].strip("- ").strip()
    body = text.split("\n", 1)[1] if text.startswith("--") else text
    if kind == "view":                           # (as its reader: whoever applies a DEFINER view would become its owner)
        body = viewsec.as_invoker(body)
    await asyncio.to_thread(_is_its_own, kind, body, name)
    existing = {(s["schema"], t["name"]): t["kind"] for s in await svc.explore(user, cat) for t in s["tables"]}
    if (sch, tbl) in existing:
        if shortcuts.get(cat, "table", f"{sch}.{tbl}"):
            return "there already as a table shortcut (left as it is)"
        lv = next((v for v in lakeviews.list_for(cat) if (v["schema"], v["name"]) == (sch, tbl)), None)
        is_kind = "materialized lake view" if lv else existing[(sch, tbl)]
        if is_kind != kind:
            raise ApiError(f"there already as a {is_kind}, a {kind} in the file: left as it is")
        if lv:
            d = re.match(r"(?i)^\s*--\s*dialect:\s*(\w+)\s*\n", body)
            if " ".join(lv["source"].strip().rstrip(";").split()) == " ".join((body[d.end():] if d else body).strip().rstrip(";").split()):
                return "there already, the same"
            raise ApiError("there already, made from another query: not applied (making a lake view again rewrites its data: "
                           "run its CREATE OR REPLACE MATERIALIZED LAKE VIEW yourself)")
        have = await _show_create(user, cat, sch, tbl, kind)
        if kind == "view":
            if " ".join(viewsec.as_invoker(have).split()) == " ".join(body.split()):
                return "there already, the same"
            await svc.run_sql(user, re.sub(r"(?is)^\s*create\s+(or\s+replace\s+)?view", "CREATE OR REPLACE VIEW", body, count=1))
            return "replaced (a view: it runs as its reader)"
        diff_ = table_differences(body, have)
        if diff_:
            raise ApiError("there already, and differs from the file: " + "; ".join(diff_) + ". Not applied: a table here keeps its data and "
                           "its columns (ALTER TABLE it yourself if it should change)")
        return "there already, the same"
    await svc.run_sql(user, f"CREATE SCHEMA IF NOT EXISTS {svc._q(cat, sch)}")
    if kind == "materialized lake view":
        d = re.match(r"(?i)^\s*--\s*dialect:\s*(\w+)\s*\n", body)        # written by the export above; none: Spark (older files)
        await lakeviews.execute(user, body[d.end():] if d else body, cat, dialect=d.group(1) if d else "spark")
        _made(ctx, cat, sch, tbl)
        return "made (a lake view: refresh it to fill it)"
    if kind == "view":
        await svc.run_sql(user, re.sub(r"(?is)^\s*create\s+(or\s+replace\s+)?view", "CREATE OR REPLACE VIEW", body, count=1))
        return "made (a view: it runs as its reader)"
    await svc.run_sql(user, re.sub(r"(?is)^\s*create\s+table\s+(if\s+not\s+exists\s+)?", "CREATE TABLE IF NOT EXISTS ", body, count=1))
    _made(ctx, cat, sch, tbl)
    return "made (empty: its data comes from its pipelines)"


def _made(ctx, cat, sch, tbl):
    if ctx is not None:
        ctx.setdefault("made", set()).add((cat, sch, tbl))


async def _lakehouse_first(user, pid: str, cat: str, data: bytes) -> tuple[dict, list[str], list[str]]:
    """A lakehouse's schemas and shortcuts (before its tables: views may read shortcuts). (definition, done, problems)"""
    from . import lakefiles, shortcuts
    if lakefiles.project_of(cat) != pid:
        raise ApiError(f"lakehouse {cat} isn't in this workspace (map it to one of this stage's)")
    if not (await nbstore.access(user, pid))[1]:
        raise Forbidden("changing a lakehouse needs contributor access")
    d = _json(cat, data)
    if d.get("format") not in (None, LAKEHOUSE_FORMAT):
        raise ApiError(f"not a lakehouse definition this Studio reads ({str(d.get('format'))[:40]})")
    done_, problems = [], []
    present = await svc.explore(user, cat)
    schemas = {s["schema"] for s in present}
    objects = {(s["schema"], t["name"]) for s in present for t in s["tables"]}
    for sch in d.get("schemas") or []:
        if not isinstance(sch, str) or not re.match(r"^[a-z_][a-z0-9_]{0,62}$", sch):
            problems.append(f"schema {str(sch)[:60]!r}: not a schema name")
        elif sch not in schemas:
            await svc.run_sql(user, f"CREATE SCHEMA IF NOT EXISTS {svc._q(cat, sch)}")
            done_.append(f"made schema {sch}")
    for path, src in sorted((d.get("table_shortcuts") or {}).items()):
        sch, _, name = str(path).partition(".")
        have = shortcuts.get(cat, "table", path)
        if have:
            if have["source"].get("table") != src:
                problems.append(f"table shortcut {path}: reads {have['source'].get('table')} here, {src} in the file (left as it is)")
        elif (sch, name) in objects:
            problems.append(f"table shortcut {path}: a table or view of that name is here (left as it is)")
        else:
            try:
                await shortcuts.create_table(user, cat, sch, name, str(src))
                done_.append(f"made table shortcut {path}")
            except ApiError as e:
                problems.append(f"table shortcut {path}: {e}")
    for path, src in sorted((d.get("files_shortcuts") or {}).items()):
        have = shortcuts.get(cat, "files", path)
        if not isinstance(src, dict):
            problems.append(f"Files shortcut {path}: not a source")
        elif have:
            if {k: v or "" for k, v in have["source"].items()} != {k: v or "" for k, v in src.items()}:
                problems.append(f"Files shortcut {path}: reads another source here (left as it is)")
        else:
            try:
                if "lakehouse" in src:
                    await shortcuts.create_files_internal(user, pid, cat, path, str(src["lakehouse"]), str(src.get("path") or ""))
                else:
                    await shortcuts.create_files_external(user, pid, cat, path, str(src.get("connection") or ""), str(src.get("bucket") or ""),
                                                          str(src.get("prefix") or ""))
                done_.append(f"made Files shortcut {path}")
            except ApiError as e:
                problems.append(f"Files shortcut {path}: {e}")
    return d, done_, problems


async def _lakehouse_then(user, pid: str, cat: str, d: dict, ctx: dict) -> tuple[list[str], list[str]]:
    """After the tables: quality checks and descriptions as the file says, row and column security where the file says a table has it."""
    from . import datagov, quality, shortcuts, tablesecurity
    done_, problems = [], []
    objects = {f"{s['schema']}.{t['name']}" for s in await svc.explore(user, cat) for t in s["tables"]}
    for key, q in sorted((d.get("quality") or {}).items()):
        sch, _, tbl = key.partition(".")
        if key not in objects:
            problems.append(f"quality checks of {key}: no such table here")
            continue
        have = quality.find(pid, cat, sch, tbl)
        want = q.get("checks") or [] if isinstance(q, dict) else []
        try:
            unchanged = have and [quality.portable(c) for c in have["checks"] if not c.get("template_id")] == [quality.portable(quality.clean(c)) for c in want]
        except ApiError:
            unchanged = False                             # (save says what's wrong with it)
        if unchanged and (have["schedule"] or "") == (q.get("schedule") or ""):
            continue
        try:                                              # (who hears of it stays as it is here)
            await quality.save(user, pid, cat, sch, tbl, want, q.get("schedule") or "", have["emails"] if have else "", have["webhook"] if have else "")
            done_.append(f"set the quality checks of {key}")
        except ApiError as e:
            problems.append(f"quality checks of {key}: {e}")
    for key, x in sorted((d.get("descriptions") or {}).items()):
        sch, _, tbl = key.partition(".")
        if key not in objects or not isinstance(x, dict):
            problems.append(f"description of {key}: no such table here")
            continue
        ref = datagov.table_ref(cat, sch, tbl)
        desc, cols = str(x.get("description") or ""), {str(c): str(t) for c, t in (x.get("columns") or {}).items()}
        fmts = {str(c): str(f) for c, f in (x.get("formats") or {}).items() if str(f) in datagov.FORMATS}
        now = datagov.columns_info(pid, ref)
        changed = {c: t for c, t in cols.items() if (now.get(c) or {}).get("description", "") != t}
        refmt = {c: f for c, f in fmts.items() if (now.get(c) or {}).get("format", "") != f}
        names = {str(c): " ".join(str(n).split())[:datagov.LABEL_MOST] for c, n in (x.get("display_names") or {}).items()}
        rename = {c: n for c, n in names.items() if (now.get(c) or {}).get("label", "") != n}
        new_desc = desc != datagov.info(pid, ref)["description"]
        if not changed and not new_desc and not refmt and not rename:
            continue
        if new_desc:
            datagov.save_info(pid, ref, user.username, description=desc)
        for c in {*changed, *refmt, *rename}:
            datagov.save_column(pid, ref, c, changed.get(c, (now.get(c) or {}).get("description", "")), (now.get(c) or {}).get("term_id"),
                                user.username, refmt.get(c), rename.get(c))
        if new_desc or changed:
            await datagov.write_comments(user, pid, cat, sch, tbl, desc if new_desc else None, changed or None, may_write_data=True)
        done_.append(f"described {key}")
    rules_from = ctx.get("rules_from") or {}
    admin = "read_grants" in await svc.allowed(user, pid)
    for key in d.get("security") or []:
        sch, _, tbl = str(key).partition(".")
        if key not in objects or tablesecurity.get(pid, cat, sch, tbl) or shortcuts.get(cat, "table", key):
            continue                                      # (a shortcut is read with each reader's access to its source: its rules hold)
        src, why = None, "the files don't hold rules (only admins see them)"
        if rules_from.get(cat) and admin:
            spid, scat = rules_from[cat]
            if "read_grants" in await svc.allowed(user, spid):
                src = tablesecurity.get(spid, scat, sch, tbl)
            else:
                why = "only an admin of both workspaces copies rules"
        if src and admin:
            try:
                await tablesecurity.save(user, pid, cat, sch, tbl, src["definition"])
                done_.append(f"copied the row and column security of {key}")
                continue
            except ApiError as e:
                why = str(e)
        if (cat, sch, tbl) in ctx.get("made", set()) and admin:
            try:
                await tablesecurity.save(user, pid, cat, sch, tbl, CLOSED)
            except ApiError as e:
                problems.append(f"{key} has row and column security there, not here, and closing it failed: {e}")
                continue
            problems.append(f"{key} has row and column security there: made it here closed to viewers (no rows) until an admin sets its rules ({why})")
        else:
            problems.append(f"{key} has row and column security there, not here: an admin should set its rules ({why})")
    return done_, problems


CLOSED = {"rows": [{"people": ["*"], "filter": "false"}], "columns": []}


# ── comparing ─────────────────────────────────────────────────────────────
def renamed(files: dict[str, bytes], renames: dict[str, str]) -> dict[str, bytes]:
    """The files with lakehouse names replaced (a stage has its own lakehouses): in tables/ the file's name too."""
    if not renames:
        return dict(files)
    out = {}
    for p, d in files.items():
        if p.startswith("tables/"):
            lh, _, rest = p[7:].partition(".")
            p = f"tables/{renames.get(lh, lh)}.{rest}"
        elif p.startswith("lakehouses/") and p.endswith(".json"):
            lh = p[11:-5]
            p = f"lakehouses/{renames.get(lh, lh)}.json"
        out[p] = d if p == "workspace.json" else bundle.rewrite(d.decode("utf-8"), renames, code=p.startswith(("notebooks/", "files/", "functions/"))).encode()
    return out


def without_schedules(path: str, data: bytes) -> bytes:
    if not path.startswith("pipelines/"):
        return data
    try:
        d = json.loads(data)
        d.pop("schedules", None)
        return dump(d)
    except (ValueError, AttributeError):
        return data


def compare(new: dict[str, bytes], old: dict[str, bytes], schedules: bool = True) -> list[dict]:
    """What applying `new` to `old` would do: [{path, kind, label, name, change: added | changed | removed | same}]."""
    out = []
    norm = (lambda p, d: d) if schedules else without_schedules
    for path in sorted(set(new) | set(old)):
        top, name = split(path)
        if not top:
            continue
        change = "added" if path not in old else "removed" if path not in new else "same" if norm(path, new[path]) == norm(path, old[path]) else "changed"
        out.append({"path": path, "kind": KINDS[top][0], "label": KINDS[top][1], "name": name, "change": change})
    return out


def diff(new: bytes | None, old: bytes | None, limit: int = 2000) -> list[tuple[str, str]]:
    """Lines of a unified diff as ("+" | "-" | "@" | " ", text)."""
    a, b = (old or b"").decode("utf-8", "replace").splitlines(), (new or b"").decode("utf-8", "replace").splitlines()
    if max(len(old or b""), len(new or b"")) > MAX_DIFF or max(len(a), len(b)) > MAX_DIFF_LINES:      # (comparing lines takes their number squared)
        return [("@", f"Too long to show the difference ({len(a):,} and {len(b):,} lines).")]
    lines = list(difflib.unified_diff(a, b, lineterm=""))[2:]
    out = [(ln[0] if ln[0] in "+-@" else " ", ln[1:] if ln[0] in "+- " else ln) for ln in lines]
    return out[:limit] + ([("@", f"… {len(out) - limit} more lines")] if len(out) > limit else [])


# ── in ────────────────────────────────────────────────────────────────────
def _json(path: str, data: bytes) -> dict:
    try:
        d = json.loads(data)
    except RecursionError:
        raise ApiError(f"{path} is nested too deeply.") from None
    except ValueError as e:
        raise ApiError(f"{path} isn't JSON Studio reads: {e}") from None
    if not isinstance(d, dict):
        raise ApiError(f"{path} isn't an object.")
    return d


_DOTTED = re.compile(r"(?<![\w.])\w+(?:\.\w+)*")


def tables_in_order(entries: list[tuple[str, str, bytes]]) -> list[tuple[str, str, bytes]]:
    """Table files (path, name "lakehouse.schema.table", data) with what each reads first: a lake view after the tables and
    lake views of the bundle that its SQL names (in full, or as schema.table in its own lakehouse). Cycles keep their order."""
    names = {e[1].lower(): e for e in entries}
    plain = {n for n in names if _DOTTED.fullmatch(n)}
    odd, deep = [n for n in names if n not in plain], max((n.count(".") + 1 for n in names), default=0)
    reads: dict[str, set[str]] = {}
    for _, name, data in entries:
        text = data.decode("utf-8", "replace").lower()
        lh = name.lower().split(".")[0]
        own = name.lower()
        said = set()                                       # (every dotted name of the text and its beginnings: looked up, not each table searched for)
        for m in _DOTTED.finditer(text):
            parts = m[0].split(".", deep)[:deep]
            said.update(".".join(parts[:k]) for k in range(1, len(parts) + 1))
        reads[own] = {n for x in said for n in (x, f"{lh}.{x}") if n in plain and n != own}
        reads[own] |= {n for n in odd if n != own and any(x in text and re.search(rf"(?<![\w.]){re.escape(x)}(?!\w)", text)
                                                          for x in (n, *([n.split(".", 1)[1]] if n.startswith(lh + ".") else [])))}
    out, done, busy = [], set(), set()

    def visit(n):
        if n in done or n in busy:
            return
        busy.add(n)
        for d in sorted(reads[n]):
            visit(d)
        busy.discard(n)
        done.add(n)
        out.append(names[n])
    for _, name, _ in entries:
        visit(name.lower())
    return out


async def apply(user, pid: str, ws_name: str, files: dict[str, bytes], remove=(), schedules: bool = True, rules_from: dict | None = None) -> list[dict]:
    """Make the workspace's items these (only the ones given), and delete `remove`. One that can't be
    applied doesn't stop the others: [{path, ok, message}]. rules_from: {lakehouse here: (workspace id, lakehouse)} whose
    row and column security a deployment copies (definitions don't hold the rules)."""
    log = []
    ctx: dict = {"rules_from": rules_from or {}}
    lakehouses_now: list[tuple[str, str, dict, list[str], list[str]]] = []

    def done(path, message, ok=True):
        log.append({"path": path, "ok": ok, "message": message})
    todo = {top: [] for top in ORDER}
    for path, data in files.items():
        top, name = split(path)
        if top:
            if len(data) > MAX_FILE * 4:
                done(path, "too large", False)
                continue
            todo[top].append((path, name, data))
    todo["tables"] = tables_in_order(todo["tables"])
    if todo["pipelines"] and pl.identity(pid) is None:
        await pl.enable(user, pid, ws_name)
    parsed = []  # (all are kept until the last is read: a pipeline comes after those it runs)

    def steps_of(path, data):
        d = _json(path, data)
        return d, _close(d.get("steps") or [])
    for path, name, data in todo["pipelines"]:
        try:
            d, steps = await asyncio.to_thread(steps_of, path, data)
            parsed.append({"path": path, "name": name, "steps": steps, "d": d})
        except (ApiError, AttributeError, TypeError, ValueError, RecursionError) as e:
            done(path, str(e), False)
    for top in ORDER:
        for path, name, data in (todo[top] if top != "pipelines" else []):
            try:
                if top == "lakehouses":                   # (in two parts: schemas and shortcuts now, the rest after the tables)
                    lakehouses_now.append((path, name, *await _lakehouse_first(user, pid, name, data)))
                    continue
                done(path, await _one(user, pid, top, name, data, ctx))
            except (ApiError, httpx.HTTPError, LookupError, ValueError, TypeError, AttributeError, RecursionError) as e:
                done(path, str(e) or type(e).__name__, False)
        if top == "tables":
            for path, name, d, did, problems in lakehouses_now:
                try:
                    more, worse = await _lakehouse_then(user, pid, name, d, ctx)
                    did, problems = did + more, problems + worse
                except (ApiError, httpx.HTTPError, LookupError, ValueError, TypeError, AttributeError, RecursionError) as e:
                    problems = problems + [str(e) or type(e).__name__]
                said = "; ".join(did) or "the same"
                done(path, f"{said}. Not applied: {'; '.join(problems)}" if problems else said, not problems)
    for p in bundle._callees_first(parsed):
        try:
            done(p["path"], _pipeline(user, pid, p, schedules))
        except (ApiError, LookupError, ValueError, TypeError, AttributeError, RecursionError) as e:
            done(p["path"], str(e) or type(e).__name__, False)
    models_in = {n for top in ("models", "semantic_models") for _, n, _ in todo[top]}
    for path in sorted(remove, key=lambda x: -ORDER.index(split(x)[0]) if split(x)[0] else 0):
        top, name = split(path)
        try:
            if top in ("models", "semantic_models") and name in models_in:     # (the same model in the other format: models/x.json became semantic_models/x.ossie.yaml)
                done(path, "kept: it comes in the other format")
            elif top:
                done(path, await _remove(user, pid, top, name))
        except (ApiError, httpx.HTTPError) as e:
            done(path, str(e) or type(e).__name__, False)
    return log


def _model_id(pid: str, d: dict) -> int | None:
    if not d.get("model"):
        return None
    have = next((x["id"] for x in semantic.list_for(pid) if x["name"] == d["model"]), None)
    if have is None:
        raise ApiError(f"needs the semantic model {d['model']}, which isn't here")
    return have


def _one_of(table: str, pid: str, name: str):
    """Names say which item is meant: there may be only one of it."""
    if db.q(f"select count(*) n from {table} where project_id=? and name=?", pid, name)[0]["n"] > 1:
        raise ApiError("there are two of that name here: rename one first")


async def _one(user, pid, top, name, data, ctx: dict | None = None) -> str:
    if top == "tables":
        return await _table_in(user, pid, name, data, ctx)
    if top in ("notebooks", "files"):
        fn = name + (".ipynb" if top == "notebooks" else "")
        had = any(f["name"] == fn for f in await nbstore.list_files(pid))
        if top == "notebooks":
            nb = _json(fn, data)
            if not isinstance(nb.get("cells"), list):
                raise ApiError("not a notebook")
        await nbstore.write(pid, fn, data, by=user.username)
        return "replaced" if had else "added"
    if top == "libraries":
        have = next((x for x in variables.list_for(pid) if x["name"] == name), None)
        d = _json(name, data)
        active = have["active"] if have and have["active"] in (d.get("sets") or []) else ""
        variables.save(pid, have and have["id"], name, d, active, user)
        return "replaced" if have else "added"
    if top == "models":                                   # (the format before Ossie)
        have = next((x for x in semantic.list_for(pid) if x["name"] == name), None)
        await semantic.save(user, pid, have and have["id"], name, _json(name, data))
        return "replaced" if have else "added"
    if top == "semantic_models":
        have = next((x for x in semantic.list_for(pid) if x["name"] == name), None)
        d, report = await ossie.definition_of(user, pid, data.decode("utf-8"), name=name)
        await semantic.save(user, pid, have and have["id"], name, d)
        drafts = [x["name"] for x in report["draft_measures"]]
        return ("replaced" if have else "added") + (f" ({len(drafts)} draft measure{'s' if len(drafts) != 1 else ''} to confirm: {', '.join(drafts[:10])})" if drafts else "")
    if top == "scorecards":
        have = next((x for x in scorecards.list_for(pid) if x["name"] == name), None)
        d = _json(name, data)
        for g in d.get("goals") or []:
            if isinstance(g, dict) and g.get("model"):
                _model_id(pid, g)                         # (says which model isn't here)
        scorecards.save(pid, have and have["id"], name, str(d.get("description") or ""), d.get("goals") or [], user)
        return "replaced" if have else "added"
    if top == "functions":
        have = next((x for x in udf.list_for(pid) if x["name"] == name), None)
        udf.save(pid, have and have["id"], name, data.decode("utf-8"), user)
        return "replaced" if have else "added"
    if top == "reports":
        try:
            return await reportdefs.apply(user, pid, name, _json(name, data))
        except rpt.OAuth2Needed:
            raise ApiError("open a report once first: reports need your permission to query as you") from None
    if top == "agents":
        _one_of("agents", pid, name)
        have = next((x for x in agents.list_for(pid) if x["name"] == name), None)
        d = _json(name, data)
        agents.save(pid, have and have["id"], name, d.get("tables"), d.get("instructions") or "", d.get("examples") or [], user, _model_id(pid, d),
                    certified_only=bool(d["certified_only"]) if "certified_only" in d else None)      # (a file from before it was kept: as it is)
        return "replaced" if have else "added"
    first, _, sql = data.decode("utf-8").partition("\n")                     # a query
    m = re.match(r"^-- runs on: (eventhouse|lakehouse:[a-z][a-z0-9_]*)\s*$", first)
    if not m:
        raise ApiError("the first line says what it runs on: -- runs on: lakehouse:<name>")
    from . import items
    _one_of("queries", pid, name)
    have = db.q("select id from queries where project_id=? and name=?", pid, name)
    mode, spec = "sql", None
    second, _, rest = sql.partition("\n")
    if second.startswith("-- visual: "):                                      # (a visual query: its steps, then their SQL)
        from . import visualquery as vq
        spec, mode, sql = vq.clean(second[len("-- visual: "):]), "visual", rest
        try:
            sql = (await vq.compiled(user, pid, spec))[0]
        except ApiError:                                                     # (its tables aren't here yet: the SQL it came with)
            pass
    items.save_query(pid, have[0]["id"] if have else None, name, m[1], sql.rstrip("\n"), user, mode=mode, spec=spec)
    return "replaced" if have else "added"


def _pipeline(user, pid, p: dict, schedules: bool) -> str:
    from . import alerts, subs
    _one_of("pipelines", pid, p["name"])
    here = {x["name"]: x for x in reversed(pl.list_for(pid))}
    if any(s.get("kind") == "report" for s in pl.all_steps(p["steps"])) or (p["name"] in here and subs.is_sub(here[p["name"]])):
        raise ApiError("a report subscription: those are made and changed on the report's page")
    gone = [n for n in bundle._called(p["steps"]) if n not in here]
    if gone:
        raise ApiError(f"runs the pipeline {', '.join(gone)}, which isn't here")
    have_c = {c["name"] for c in cn.usable(pid)}                          # (its own, and those shared with it: the platform team's)
    missing = sorted({s["connection"] for s in pl.all_steps(p["steps"]) if s.get("connection")} - have_c)
    if missing:
        raise ApiError(f"needs the connection {', '.join(missing)}: add it here first, or have its owner share it (its password isn't copied)")

    def local(s):
        if s.get("kind") == "pipeline" and str(s.get("target", "")).startswith("name:"):
            s = {**s, "target": str(here[s["target"][5:]]["id"])}
        acts = alerts.actions_of(s) if s.get("kind") == "alert" else []
        if acts:
            s = {**s, "actions": json.dumps([{**{k: v for k, v in a.items() if k != "name"}, "pipeline": here[a["name"]]["id"]}
                                             if a.get("kind") == "pipeline" and a.get("name") in here else a for a in acts])}
        return s
    steps, d, old = pl.map_steps(p["steps"], local), p["d"], here.get(p["name"])
    settings = {"parameters": d.get("parameters") or [], "parallel": d.get("parallel") or pl.PARALLEL}
    if old:
        sch = d.get("schedules") or [] if schedules else old["settings"]["schedules"]
        cron = (sch[0]["cron"] if sch else "") if schedules else old["schedule"] or ""
        pl.update(pid, old["id"], p["name"], steps, cron, {**old["settings"], **settings, "schedules": sch}, user=user)
        return "replaced"
    sch = (d.get("schedules") or []) if schedules else []
    pl.create(pid, p["name"], steps, sch[0]["cron"] if sch else "", user, {**settings, "schedules": sch})
    return "added"


async def _remove(user, pid, top, name) -> str:
    from . import recycle
    if top == "tables":
        return "left as it is (tables aren't dropped by a deployment: they hold data; drop it yourself if it should go)"
    if top == "lakehouses":
        return "left as it is (a lakehouse isn't deleted by a deployment: delete it yourself if it should go)"
    if top in ("pipelines", "queries", "agents"):
        _one_of(top, pid, name)
    if top == "reports":
        have = [r["dashboard_id"] for r in rpt.linked(pid) if r["title"] == name]
        if len(have) > 1:
            raise ApiError("there are two of that name here: rename one first")
        for i in have:
            await recycle.report(user, pid, i)
        return "deleted (recycle bin)"
    if top in ("notebooks", "files"):
        await recycle.file(pid, name + (".ipynb" if top == "notebooks" else ""), user)
    elif top == "pipelines":
        p = next((x for x in pl.list_for(pid) if x["name"] == name), None)
        if p:
            await recycle.pipeline(pid, p["id"], user)
    else:
        table, gone = {"queries": ("queries", recycle.query), "libraries": ("variable_libraries", recycle.library), "models": ("semantic_models", recycle.semantic), "semantic_models": ("semantic_models", recycle.semantic), "agents": ("agents", recycle.agent), "functions": ("udfs", recycle.function), "scorecards": ("scorecards", recycle.scorecard)}[top]
        for r in db.q(f"select id from {table} where project_id=? and name=?", pid, name)[:1]:
            gone(pid, r["id"], user)
    return "deleted (recycle bin)"
