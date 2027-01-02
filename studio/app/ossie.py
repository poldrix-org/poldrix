"""Semantic models as Apache Ossie (incubating; once Open Semantic Interchange, OSI): the vendor-neutral YAML other tools read
and write (dbt, Snowflake, Power BI / Fabric through Microsoft's converter, AI agents). The model's own definition (semantic.py)
stays what counts; Ossie is how it goes out and comes in.

Out (version 0.1.1, the released one):
    tables          datasets (source: lakehouse.schema.table), their columns and dimensions fields
    relationships   relationships (an inactive one: only in ours, as Ossie has none)
    measures        metrics, ANSI_SQL with its columns as dataset.column (0.1.1's dialects have no Trino), DAX too when it came from Power BI
    ai_context      what an agent should know: descriptions, governance (descriptions, certification, contact), glossary terms as synonyms
    ours            a custom_extensions entry (vendor COMMON: 0.1.1's vendors have none for us; data {"poldrix": {…}}) on the model,
                    the dimension fields and the metrics: the exact Trino, time, hierarchies, folders, formats, use, inactive
                    relationships, views, hidden columns, the layout and draft measures. Out and in again gives the same model.
In (0.1.x, 0.2.0.dev0 with or without the semantic_model list, 0.3.0.dev0's nonportable_extensions):
    what's ours is taken as it is. Otherwise datasets become tables (a source that isn't lakehouse.schema.table: mapped by the
    caller, or looked up in a lakehouse), plain fields columns, others dimensions; metrics in SQL are rewritten to the model's
    names; DAX by dax.py's rules, else the platform's AI proposes the Trino. Every measure made so is run once as the person; one
    the AI made, or that didn't run, is a draft measure a person confirms (semantic.confirm). It keeps its DAX."""
import json
import re
from collections import Counter

import yaml

from . import dax, semantic as sm
from .services import ApiError

VERSION = "0.1.1"
READS = ("0.1.0", "0.1.1", "0.2.0.dev0", "0.2.0-dev", "0.2.0", "0.3.0.dev0")
VENDOR, KEY, FORMAT = "COMMON", "poldrix", 1
SQL = ("TRINO", "ANSI_SQL", "OSSIE_SQL_2026", "DATABRICKS", "SNOWFLAKE", "BIGQUERY")     # read as SQL, the first there is
MAX_TEXT, MAX_AI = 2_000_000, 30
IDENT = re.compile(r'^\s*(?:(?:[A-Za-z_][\w$]*|"[^"]+")\s*\.\s*)?(?:([A-Za-z_][\w$]*)|"([^"]+)")\s*$')
PBI_FORMATS = {"#,0": ",.0f", "#,##0": ",.0f", "0": ",.0f", "#,0.00": ",.2f", "#,##0.00": ",.2f", "0.00": ",.2f", "$#,0": "$,.0f", "\\$#,0": "$,.0f",
               "$#,0.00": "$,.2f", "\\$#,0.00": "$,.2f", "$#,##0": "$,.0f", "$#,##0.00": "$,.2f", "0%": ".0%", "0.0%": ".1%", "0.00%": ".2%"}


# ── as text ───────────────────────────────────────────────────────────────
class _Loader(yaml.SafeLoader):
    """YAML's own types (is_time: true), and nothing that unfolds."""

    def compose_node(self, parent, index):
        if self.check_event(yaml.events.AliasEvent):
            raise ApiError("Ossie YAML: no anchors or aliases.")
        return super().compose_node(parent, index)


class _Dumper(yaml.SafeDumper):
    def ignore_aliases(self, data):
        return True

    def increase_indent(self, flow=False, indentless=False):
        return super().increase_indent(flow, False)


class _Quoted(str):
    pass


_Dumper.add_representer(str, lambda d, v: d.represent_scalar("tag:yaml.org,2002:str", v, style="|" if "\n" in v else None))
_Dumper.add_representer(_Quoted, lambda d, v: d.represent_scalar("tag:yaml.org,2002:str", str(v), style='"'))


def dumps(doc: dict) -> str:
    return yaml.dump(doc, Dumper=_Dumper, sort_keys=False, allow_unicode=True, width=10_000, default_flow_style=False)


def loads(text: str) -> dict:
    if not isinstance(text, str) or not text.strip():
        raise ApiError("Ossie YAML: a text, please.")
    if len(text) > MAX_TEXT:
        raise ApiError("Ossie YAML: 2 MB at most.")
    try:
        doc = yaml.load(text, Loader=_Loader)            # noqa: S506 — a SafeLoader without aliases
    except yaml.YAMLError as e:
        mark = getattr(e, "problem_mark", None)
        raise ApiError(f"Ossie YAML{f', line {mark.line + 1}' if mark else ''}: {getattr(e, 'problem', None) or 'this can not be read'}.") from None
    except RecursionError:
        raise ApiError("Ossie YAML: nested too deep.") from None
    if not isinstance(doc, dict) or "version" not in doc:
        raise ApiError("This isn't an Ossie document: it has no version (version: 0.1.1, semantic_model: [...]).")
    return doc


def _ext(data: dict) -> list[dict]:
    return [{"vendor_name": VENDOR, "data": json.dumps({KEY: data}, ensure_ascii=False, sort_keys=True, indent=1)}]


def ours(obj) -> dict | None:
    """What Poldrix wrote on an object (its custom_extensions; 0.3's nonportable_extensions), or None."""
    if not isinstance(obj, dict):
        return None
    for e in (obj.get("custom_extensions") or []) + (obj.get("nonportable_extensions") or []):
        if not isinstance(e, dict) or str(e.get("vendor_name") or "").upper() not in (VENDOR, "POLDRIX", "POLDRIX"):
            continue
        data = e.get("data")
        if isinstance(data, str):
            try:
                data = json.loads(data)
            except ValueError:
                continue
        if isinstance(data, dict) and isinstance(data.get(KEY), dict):
            return data[KEY]
    return None


def vendor(obj, name: str) -> dict:
    """Another vendor's data on an object (POWER_BI: what Microsoft's converter kept)."""
    for e in (obj.get("custom_extensions") or []) + (obj.get("nonportable_extensions") or []) if isinstance(obj, dict) else []:
        if isinstance(e, dict) and str(e.get("vendor_name") or "").upper() == name:
            data = e.get("data")
            try:
                data = json.loads(data) if isinstance(data, str) else data
            except ValueError:
                return {}
            return data if isinstance(data, dict) else {}
    return {}


def dialects(expr) -> dict[str, str]:
    """{DIALECT: expression} of an expression object (0.3's sql: OSSIE_SQL_2026; the spec's own examples also give the list itself)."""
    if isinstance(expr, str):
        return {"ANSI_SQL": expr}
    items = expr if isinstance(expr, list) else (expr or {}).get("dialects") or [] if isinstance(expr, dict) else []
    out = {str(i.get("dialect") or "").upper(): str(i.get("expression") or "") for i in items if isinstance(i, dict) and str(i.get("expression") or "").strip()}
    if isinstance(expr, dict) and str(expr.get("sql") or "").strip():
        out["OSSIE_SQL_2026"] = str(expr["sql"])
    return out


def _sql_of(ds: dict[str, str]) -> str:
    return next((ds[k] for k in SQL if k in ds), "")


# ── out ───────────────────────────────────────────────────────────────────
def portable(expr: str, table: str, columns=None) -> str:
    """A measure's Trino as Ossie writes metrics: its own columns as table.column, [measure] as its name."""
    toks, out = sm.TOKEN.findall(expr), []
    for k, before, after in sm.around(toks):
        if k.startswith("["):
            out.append(k[1:-1].strip().partition("@")[0].strip())
            continue
        ident = k[1:-1] if k.startswith('"') else k.lower() if re.match(r"[A-Za-z_]", k) else ""
        col = table and ident and before != "." and after not in ("(", ".") and (k.startswith('"') or ident not in sm.KEYWORDS or ident in (columns or ()))
        out.append(f"{table}.{k}" if col and (columns is None or ident in columns) else k)
    return "".join(out)


def _human(name: str) -> str:
    return name.replace("_", " ").strip()


def _ai(instructions: list[str], synonyms=()) -> dict | None:
    text = " ".join(x.strip() for x in instructions if x and x.strip())
    syn = list(dict.fromkeys(s for s in synonyms if s))
    out = {**({"instructions": text} if text else {}), **({"synonyms": syn} if syn else {})}
    return out or None


def document(x: dict, cols: dict | None = None, context: dict | None = None) -> dict:
    """The model as an Ossie document. cols: {table: {column: type}} as the person sees them (all columns are fields; without them, the
    ones the model names). context: what governance says of its tables (governance()). Neither is in what's ours: the same model
    gives the same document without them (Git)."""
    d, name, cols, context = x["definition"], x["name"], cols or {}, context or {}
    date = str((d.get("time") or {}).get("date") or "")
    dims = {}
    for v in d.get("dimensions") or []:
        dims.setdefault(v["table"], []).append(v)
    keys = {}
    for r in d.get("relationships") or []:
        if not r.get("inactive"):
            keys.setdefault(r["to"].split(".")[0], set()).add(r["to"].split(".")[1])
    named = {}                                           # (the columns the model names, when its columns aren't known)
    for r in d.get("relationships") or []:
        for side in (r["from"], r["to"]):
            named.setdefault(side.split(".")[0], []).append(side.split(".")[1])
    for f in [date, *(v for hh in d.get("hierarchies") or [] for v in hh["levels"]), *(d.get("hidden") or [])]:
        if sm.FIELD.match(f or ""):
            named.setdefault(f.split(".")[0], []).append(f.split(".")[1])
    datasets = []
    for t in d["tables"]:
        tn, gov = t["name"], context.get(t["name"]) or {}
        mine = {v["name"] for v in dims.get(tn, [])}
        have = list(cols.get(tn) or {}) or list(dict.fromkeys([*t.get("columns", {}), *named.get(tn, [])]))
        fields = []
        for c in have:
            if c in mine:
                continue
            typ = (cols.get(tn) or {}).get(c, "")
            f = {"name": c, "expression": {"dialects": [{"dialect": "ANSI_SQL", "expression": c if re.match(r"^[a-z_][a-z0-9_]*$", c) else sm.q(c)}]}}
            if t.get("columns", {}).get(c):
                f["description"] = t["columns"][c]
            f["dimension"] = {"is_time": f"{tn}.{c}" == date or bool(sm.DATED.match(typ))}
            g = (gov.get("columns") or {}).get(c) or {}
            ctx = _ai([g.get("description", "") if g.get("description") != t.get("columns", {}).get(c) else "", f"Type: {typ}." if typ else "",
                       f"Glossary term {g['term']}: {g['definition']}" if g.get("term") and g.get("definition") else "",
                       f"{tn}.{c} is the model's date: measures can be asked over time by it." if f"{tn}.{c}" == date else ""],
                      [*( [g["term"]] if g.get("term") else []), *(g.get("synonyms") or [])])
            if ctx:
                f["ai_context"] = ctx
            fields.append(f)
        for v in dims.get(tn, []):
            f = {"name": v["name"], "expression": {"dialects": [{"dialect": "ANSI_SQL", "expression": v["expression"]}]}}
            if v.get("description"):
                f["description"] = v["description"]
            f["dimension"] = {"is_time": v["name"] == date or bool(cols and sm.DATED.match(str(x.get("types", {}).get(v["name"]) or "")))}
            f["custom_extensions"] = _ext({"dimension": True, "expression": v["expression"], **({"folder": v["folder"]} if v.get("folder") else {})})
            fields.append(f)
        ds = {"name": tn, "source": t["table"]}
        if len(keys.get(tn, ())) == 1:
            ds["primary_key"] = sorted(keys[tn])
        if t.get("description"):
            ds["description"] = t["description"]
        ctx = _ai([gov.get("description", "") if gov.get("description") != t.get("description") else "", gov.get("endorsement", ""), gov.get("contact", "")], gov.get("terms") or [])
        if ctx:
            ds["ai_context"] = ctx
        if fields:
            ds["fields"] = fields
        datasets.append(ds)
    rels, seen = [], set()
    for r in d.get("relationships") or []:
        if r.get("inactive"):
            continue
        (a, ac), (b, bc) = r["from"].split("."), r["to"].split(".")
        n, k = f"{a}_{ac}_to_{b}", 2
        while n in seen:
            n, k = f"{a}_{ac}_to_{b}_{k}", k + 1
        seen.add(n)
        rels.append({"name": n, "from": a, "to": b, "from_columns": [ac], "to_columns": [bc]})
    metrics = []
    for v in d.get("measures") or []:
        exprs = [{"dialect": "ANSI_SQL", "expression": portable(v["expression"], v["table"], cols.get(v["table"]) if cols.get(v["table"]) else None)}]
        if v.get("dax"):
            exprs.append({"dialect": "DAX", "expression": v["dax"]})
        out = {"name": v["name"], "expression": {"dialects": exprs}}
        if v.get("description"):
            out["description"] = v["description"]
        timed = [f"{r} {sm.TIMES[t].lower()}" for r, t in sm.timed_refs(v["expression"]) if t in sm.TIMES]
        ctx = _ai([f"Over time: {', '.join(timed)} (by {date})." if timed else "",
                   f"Only with the relationship of {', '.join(v['use'])}." if v.get("use") else "", f"Shown as {v['format']}." if v.get("format") else ""], [_human(v["name"])])
        if ctx:
            out["ai_context"] = ctx
        out["custom_extensions"] = _ext({k: v[k] for k in ("expression", "table", "format", "folder", "use") if v.get(k)} | {"expression": v["expression"]})
        metrics.append(out)
    for v in d.get("draft_measures") or []:                   # (only for what reads DAX: Poldrix doesn't use them yet)
        if v.get("dax"):
            metrics.append({"name": v["name"], "expression": {"dialects": [{"dialect": "DAX", "expression": v["dax"]}]}, **({"description": v["description"]} if v.get("description") else {}),
                            "ai_context": {"instructions": "A draft in Poldrix: imported from DAX and not confirmed yet, so it can't be asked there."},
                            "custom_extensions": _ext({"draft": True})})
    model = {"name": name}
    lines = [f"Poldrix semantic model {name}. Ask for metrics grouped by fields (a dimension's name, or dataset.field) with query_semantic_model; "
             "each metric is added up on its own dataset and joined to others along many-to-one relationships only, so rows are never counted twice."]
    if date:
        offer = (d.get("time") or {}).get("offer")
        lines.append(f"Every metric can also be asked over time by {date}: " + ", ".join(f"<metric>@{k} ({sm.TIMES[k].lower()})" for k in sm.TIMES if offer is None or k in offer) + ".")
    for hh in d.get("hierarchies") or []:
        lines.append(f"Drill path {hh['name']}: {' > '.join(hh['levels'])}.")
    if d.get("draft_measures"):
        lines.append(f"Not usable yet (drafts to confirm): {', '.join(v['name'] for v in d['draft_measures'])}.")
    model["ai_context"] = {"instructions": " ".join(lines)}
    model["datasets"] = datasets
    if rels:
        model["relationships"] = rels
    if metrics:
        model["metrics"] = metrics
    rest = {"format": FORMAT}
    if len(dims) and [v["name"] for v in d.get("dimensions") or []] != [v["name"] for t in d["tables"] for v in dims.get(t["name"], [])]:
        rest["dimensions"] = [v["name"] for v in d["dimensions"]]
    inactive = [{"from": r["from"], "to": r["to"], "at": i} for i, r in enumerate(d.get("relationships") or []) if r.get("inactive")]
    if inactive:
        rest["inactive_relationships"] = inactive
    for k in ("time", "hierarchies", "views", "hidden", "layout", "draft_measures"):
        if d.get(k):
            rest[k] = d[k]
    model["custom_extensions"] = _ext(rest)
    return {"version": _Quoted(VERSION), "semantic_model": [model]}


def governance(x: dict, cols: dict) -> dict:
    """{table: {"description", "endorsement", "contact", "terms", "columns": {column: {"description", "term", "definition", "synonyms"}}}} of
    the model's tables the person can read (cols has their columns)."""
    from . import datagov, lakefiles, marks
    terms = {t["id"]: t for t in datagov.terms()}
    out = {}
    for t in x["definition"]["tables"]:
        if not cols.get(t["name"]):
            continue
        parts = t["table"].split(".")
        pid = lakefiles.project_of(parts[0])
        if not pid:
            continue
        ref = datagov.table_ref(*parts)
        i, cinfo, src = datagov.with_source(pid, parts)    # (a shortcut: its source's descriptions where it has none of its own)
        mk = marks.get(pid, ref)
        if src and not (mk.get("state") and not mk.get("expired")):     # (and its source's certification)
            spid = lakefiles.project_of(src.split(".")[0])
            mk = marks.get(spid, datagov.table_ref(*src.split("."))) if spid else mk
        g = {"description": i["description"][:2000], "contact": f"Contact: {i['contact']}." if i["contact"] else "",
             "endorsement": "Certified" + (f": {mk['reason']}" if mk.get("reason") else "") + "." if mk.get("state") == "certified" and not mk.get("expired") else
             "Promoted." if mk.get("state") == "promoted" else "", "columns": {}, "terms": []}
        for c, ci in cinfo.items():
            term = terms.get(ci["term_id"]) if ci.get("term_id") else None
            g["columns"][c] = {"description": ci["description"], **({"term": term["name"], "definition": term["definition"] or "", "synonyms": term["synonyms"]} if term else {})}
            if term:
                g["terms"].append(term["name"])
        g["terms"] = list(dict.fromkeys(g["terms"]))
        out[t["name"]] = g
    return out


async def export(user, x: dict) -> str:
    """The Ossie YAML of a model, as the person: their columns, and governance of the tables they can read."""
    cols = await sm.columns(user, x["definition"])
    return dumps(document(x, cols, governance(x, cols)))


# ── in ────────────────────────────────────────────────────────────────────
def pick(doc: dict, name: str = "") -> dict:
    """The model of a document (0.1: in semantic_model; 0.2 later and 0.3: the document itself)."""
    v = str(doc.get("version") or "")
    if v not in READS and not v.startswith("0.1."):
        raise ApiError(f"Ossie version {v[:20]}: this reads {', '.join(READS[:3])} and the 0.2 and 0.3 drafts.")
    models = doc.get("semantic_model")
    models = models if isinstance(models, list) else [models] if isinstance(models, dict) else [doc] if "datasets" in doc else []
    models = [m for m in models if isinstance(m, dict)]
    if not models:
        raise ApiError("The document has no semantic model (semantic_model: [{name, datasets, …}]).")
    if len(models) > 1:
        hit = [m for m in models if str(m.get("name") or "").lower() == (name or "").lower()]
        if len(hit) != 1:
            raise ApiError(f"The document has {len(models)} models ({', '.join(str(m.get('name')) for m in models)[:300]}): name the one to import.")
        models = hit
    if not isinstance(models[0].get("datasets"), list) or not models[0]["datasets"]:
        raise ApiError("The model has no datasets.")
    return models[0]


class Taken(set):
    """Names in use, and how far the counting got for each (poldrix_name)."""

    def __init__(self, *a):
        super().__init__(*a)
        self.last: dict[str, int] = {}


def poldrix_name(text: str, taken: set[str], word: str = "") -> str:
    """A name the model takes: lowercase, digits and _, starting with a letter; another than those taken (and, with `word`, than SQL's words: date_table)."""
    n = re.sub(r"[^a-z0-9_]+", "_", str(text or "").strip().lower()).strip("_")[:54] or "x"
    n = n if re.match(r"[a-z]", n) else f"m_{n}"[:54]
    n = n + word if word and n in sm.KEYWORDS else n
    last = getattr(taken, "last", {})                       # (where the count for a name was: not from 2 again each time)
    out, k = n, last.get(n, 2)
    while out in taken:
        out, k = f"{n}_{k}", k + 1
    last[n] = k
    taken.add(out)
    return out


def _pbi_format(s: str) -> str:
    return PBI_FORMATS.get(str(s or "").strip(), "")


def _folder(s: str) -> str:
    f = "/".join(p.strip() for p in str(s or "").replace("\\", "/").split("/") if p.strip())
    return f if f and sm.FOLDER.match(f) else ""


async def _source(user, pid: str, ds: dict, lakehouse: str, sources: dict, cache: dict) -> str:
    """lakehouse.schema.table of a dataset ("": it doesn't resolve)."""
    from . import services as svc
    name, src = str(ds.get("name") or ""), str(ds.get("source") or "").strip()
    for k in (name, src, name.lower(), src.lower()):
        if k in sources:
            return str(sources[k]).strip().lower()
    plain = src.replace('"', "").replace("`", "").replace("[", "").replace("]", "")
    parts = [p.strip() for p in plain.split(".")]
    if len(parts) == 3 and sm.TABLE.match(".".join(parts).lower()):
        return ".".join(parts).lower()
    if not lakehouse or not all(re.fullmatch(r"[A-Za-z_][\w$ ]*", p or "") for p in parts) or len(parts) > 3:
        return ""
    if len(parts) == 2:
        return f"{lakehouse}.{parts[0].lower()}.{parts[1].lower()}"
    if lakehouse not in cache:
        _, rows = await svc.run_sql(user, "SELECT table_schema, table_name FROM information_schema.tables WHERE table_schema <> 'information_schema'", catalog=lakehouse, limit=20_000)
        cache[lakehouse] = rows
    want = {parts[0].lower(), re.sub(r"[^a-z0-9_]+", "_", parts[0].lower())}
    hits = sorted((s != "dbo", s, t) for s, t in cache[lakehouse] if t.lower() in want)
    return f"{lakehouse}.{hits[0][1]}.{hits[0][2]}".lower() if hits else ""


def _plain(sql: str) -> str | None:
    """The column a field's SQL is, when it's only a column (sales.amount, "Amount")."""
    m = IDENT.match(sql or "")
    return (m[1] or m[2]).strip().lower() if m else None


def _sql_measure(sql: str, home: str, ds_names: dict[str, str], fields: dict, metric_names: dict[str, str]) -> tuple[str, str]:
    """(Trino of the model, table) of a metric's SQL: dataset.field as the model's columns, other metrics as [name]."""
    toks, out, used = sm.TOKEN.findall(sql), [], set()
    said = [j for j, x in enumerate(toks) if not x.isspace()]
    i = at = 0                                             # (at: how many of `said` are before i)
    while i < len(toks):
        k = toks[i]
        while at < len(said) and said[at] < i:
            at += 1
        word = k[1:-1] if k.startswith('"') else k if re.match(r"[A-Za-z_]", k) else ""
        here = at + (at < len(said) and said[at] == i)
        nxt = said[here:here + 2]
        if word and nxt and toks[nxt[0]] == "." and len(nxt) > 1 and word.lower() in ds_names:
            j = nxt[1]
            f = toks[j][1:-1] if toks[j].startswith('"') else toks[j]
            t, c = fields.get((word.lower(), f.lower()), (ds_names[word.lower()], f.lower()))
            used.add(t)
            out.append(f"\x00{t}\x00{c}\x00")
            i = j + 1
            continue
        before = toks[said[at - 1]] if at else ""
        if word and word.lower() in metric_names and before != "." and not (nxt and toks[nxt[0]] in ("(", ".")):
            out.append(f"[{metric_names[word.lower()]}]")
        else:
            out.append(k)
        i += 1
    table = next(iter(used)) if len(used) == 1 else home if not used else sorted(used)[0]
    refs = any(x.startswith("[") for x in out)
    if refs and not used:
        table = ""

    def col(m):
        t, c = m[1], m[2]
        c = c if re.match(r"^[a-z_][a-z0-9_]*$", c) and c not in sm.KEYWORDS else sm.q(c)
        return c if t == table else f"{t}.{c}"
    return re.sub(r"\x00([^\x00]*)\x00([^\x00]*)\x00", col, "".join(out)), table


async def plan(user, pid: str, text: str, lakehouse: str = "", sources: dict | None = None, name: str = "") -> dict:
    """What an Ossie document becomes here, before anything is checked by running it: {"definition" (tables, relationships, dimensions,
    time, …), "measures": [to make, in order], "tables": [{dataset, source, table}], "unresolved", "notes"}."""
    from . import lakefiles
    from .aside import aside
    doc = await aside(loads, text)                         # (a large model's takes seconds)
    model = pick(doc, name)
    lakehouse, sources = str(lakehouse or "").strip().lower(), {str(k): str(v) for k, v in (sources or {}).items()} if isinstance(sources, dict) else {}
    if lakehouse and lakefiles.project_of(lakehouse) != pid:
        raise ApiError(f"{lakehouse} isn't a lakehouse of this workspace.")
    rest, notes = ours(model) or {}, []
    taken, tables_taken = Taken(), Taken()
    d: dict = {"tables": [], "relationships": [], "dimensions": [], "measures": []}
    ds_names, fields, tables_out, unresolved, cache = {}, {}, [], [], {}
    for ds in model["datasets"]:
        if not isinstance(ds, dict) or not ds.get("name"):
            notes.append("A dataset without a name is left out.")
            continue
        tn = poldrix_name(ds["name"], tables_taken, "_table")
        ds_names[str(ds["name"]).lower()] = tn
        ref = await _source(user, pid, ds, lakehouse, sources, cache)
        tables_out.append({"dataset": ds["name"], "source": str(ds.get("source") or ""), "table": ref or None, "as": tn})
        if not ref:
            unresolved.append(str(ds["name"]))
        t = {"name": tn, "table": ref, "description": str(ds.get("description") or ""), "columns": {}}
        for f in ds.get("fields") or []:
            if not isinstance(f, dict) or not f.get("name"):
                continue
            mine, exprs = ours(f), dialects(f.get("expression"))
            if mine and mine.get("dimension"):
                d["dimensions"].append({"name": str(f["name"]), "table": tn, "expression": mine.get("expression") or _sql_of(exprs), "description": str(f.get("description") or ""),
                                        **({"folder": mine["folder"]} if mine.get("folder") else {})})
                fields[(str(ds["name"]).lower(), str(f["name"]).lower())] = (tn, str(f["name"]))
                continue
            sql = _sql_of(exprs)
            col = _plain(sql) if sql else None
            if col:
                fields[(str(ds["name"]).lower(), str(f["name"]).lower())] = (tn, col)
                if f.get("description"):
                    t["columns"][col] = str(f["description"])
            elif sql:
                dn = poldrix_name(f["name"], taken)
                d["dimensions"].append({"name": dn, "table": tn, "expression": sql, "description": str(f.get("description") or "")})
                fields[(str(ds["name"]).lower(), str(f["name"]).lower())] = (tn, dn)
            else:
                notes.append(f"{ds['name']}.{f['name']}: a calculated column in {', '.join(exprs) or 'no dialect'} isn't imported (make it a dimension in SQL).")
        for mt in ds.get("metrics") or []:              # (0.2's later drafts: metrics of a dataset)
            if isinstance(mt, dict):
                model.setdefault("metrics", []).append({**mt, "_table": tn})
        d["tables"].append(t)
    # (relationships)
    active = []
    for r in model.get("relationships") or []:
        if not isinstance(r, dict):
            continue
        a, b = ds_names.get(str(r.get("from") or "").lower()), ds_names.get(str(r.get("to") or "").lower())
        fc, tc = r.get("from_columns") or [], r.get("to_columns") or []
        if not a or not b or len(fc) != 1 or len(tc) != 1:
            notes.append(f"Relationship {r.get('name') or ''} isn't imported: " + ("it names a dataset that isn't there." if not a or not b else "only one column on each side is."))
            continue
        ac = fields.get((str(r["from"]).lower(), str(fc[0]).lower()), (a, str(fc[0]).lower()))[1]
        bc = fields.get((str(r["to"]).lower(), str(tc[0]).lower()), (b, str(tc[0]).lower()))[1]
        active.append({"from": f"{a}.{ac.lower()}", "to": f"{b}.{bc.lower()}"})
    rels = list(active)
    for r in sorted(rest.get("inactive_relationships") or [], key=lambda r: int(r.get("at") or 0)):
        rels.insert(min(int(r.get("at") or 0), len(rels)), {"from": r["from"], "to": r["to"], "inactive": True})
    d["relationships"] = rels
    if rest.get("dimensions"):
        order = {n: i for i, n in enumerate(rest["dimensions"])}
        d["dimensions"].sort(key=lambda v: order.get(v["name"], len(order)))
    for k in ("time", "hierarchies", "views", "hidden", "layout", "draft_measures"):
        if rest.get(k):
            d[k] = rest[k]
    if not d.get("time"):
        marked = Counter((str(x.get("name")).lower(), str(y.get("name")).lower()) for x in model["datasets"] if isinstance(x, dict)
                         for y in x.get("fields") or [] if isinstance(y, dict) and (y.get("dimension") or {}).get("is_time") is True)
        times = [v for k, v in fields.items() for _ in range(marked[k])]
        if len(times) == 1:
            t, c = times[0]
            d["time"] = {"date": c if c in {v["name"] for v in d["dimensions"]} else f"{t}.{c}"}
    # (metrics)
    taken |= {v["name"] for v in d["dimensions"]} | {v["name"] for v in d.get("draft_measures") or []}
    names = {}
    metrics = [mt for mt in model.get("metrics") or [] if isinstance(mt, dict) and mt.get("name") and not (ours(mt) or {}).get("draft")]
    for mt in metrics:
        mine = ours(mt)
        names[str(mt["name"]).lower()] = str(mt["name"]) if mine else poldrix_name(mt["name"], taken)
        taken.add(names[str(mt["name"]).lower()])
    todo = []
    for mt in metrics:
        n, mine, exprs, pbi = names[str(mt["name"]).lower()], ours(mt), dialects(mt.get("expression")), vendor(mt, "POWER_BI")
        one = {"name": n, "source_name": str(mt["name"]), "description": str(mt.get("description") or ""), "format": _pbi_format(pbi.get("formatString")),
               **({"folder": _folder(pbi.get("displayFolder"))} if _folder(pbi.get("displayFolder")) else {}), **({"dax": exprs["DAX"]} if exprs.get("DAX") else {})}
        if mine and mine.get("expression"):
            one.update({"how": "poldrix", "expression": mine["expression"], "table": mine.get("table") or "", "format": mine.get("format") or "",
                        **({"folder": mine["folder"]} if mine.get("folder") else {}), **({"use": mine["use"]} if mine.get("use") else {})})
            if not mine.get("folder"):
                one.pop("folder", None)
        elif _sql_of(exprs):
            e, t = _sql_measure(_sql_of(exprs), mt.get("_table", ""), ds_names, fields, names)
            one.update({"how": "sql", "expression": e, "table": t})
        elif exprs.get("DAX"):
            one.update({"how": "dax", "expression": "", "table": ""})
        else:
            notes.append(f"Metric {mt['name']}: no expression in SQL or DAX ({', '.join(exprs) or 'none'}); left out.")
            continue
        todo.append(one)
    by = {x["name"]: x for x in todo}

    def deps(x):
        if x["how"] == "dax":
            return [names[r.lower()] for r in dax.measure_refs(x["dax"]) if r.lower() in names]
        return [r for r in sm.refs(x["expression"]) if r in by]
    order, state = [], {}

    def visit(n, path=()):
        if state.get(n) == 2:
            return
        if n in path:
            by[n]["cycle"] = True
            return
        for r in deps(by[n]):
            if r in by:
                visit(r, (*path, n))
        state[n] = 2
        order.append(by[n])
    for x in todo:
        visit(x["name"])
    cols_map = {(ds, f): v for (ds, f), v in fields.items()}
    return {"name": str(model.get("name") or ""), "definition": d, "measures": order, "tables": tables_out, "unresolved": unresolved, "notes": notes, "fields": cols_map,
            "ds_names": ds_names, "names": names, "ours": bool(rest)}


def _names(p: dict, cols: dict) -> dax.Names:
    """What the DAX of a document names, in the model."""
    tables = dict(p["ds_names"])
    columns = {}
    for (ds, f), (t, c) in p["fields"].items():
        if c in cols.get(t, {}):
            columns[(ds, f)] = (t, c)
    for ds, t in p["ds_names"].items():                  # (a column named as it's called in the table)
        for c in cols.get(t, {}):
            columns.setdefault((ds, c.lower()), (t, c))
    d = p["definition"]
    return dax.Names(tables, columns, dict(p["names"]), {}, str((d.get("time") or {}).get("date") or ""), {v["name"] for v in d["dimensions"]} | {v["name"] for v in d.get("draft_measures") or []})


async def _ask_ai(user, d: dict, cols: dict, one: dict, names: dax.Names, why: str) -> tuple[str, str, str]:
    """(expression, table, "") the AI proposes for a DAX measure; ("", "", why not) when it can't."""
    from . import aiconfig, aifunctions as af
    conn = aiconfig.model_for("modeling", with_key=True)
    if conn is None or not aiconfig.allowed(user):
        return "", "", f"no rule fits ({why}) and AI isn't available to you"
    tables = "\n".join(f"- {t['name']} ({', '.join(f'{c} {typ}' for c, typ in list(cols.get(t['name'], {}).items())[:60])})" for t in d["tables"])
    known = "\n".join(f"- [{m['name']}] = {m['expression'][:200]}" for m in d["measures"][:100]) or "(none)"
    mapping = "\n".join(f"- {ds}[{f}] is {t}.{c}" for (ds, f), (t, c) in list(names.columns.items())[:300])
    system = ("You translate one Power BI DAX measure into a measure of a semantic model in Trino SQL. Answer with one JSON object and nothing else: "
              '{"expression": "...", "table": "..."}.\n'
              "expression: either aggregates of the columns of ONE table, such as sum(amount), count(DISTINCT customer_id), sum(amount) FILTER (WHERE region = 'x') "
              "(then table is that table's name; columns of related tables as table.column), or made of other measures in square brackets, such as "
              "[profit] / nullif([sales], 0), where [sales@ytd], [sales@py], [sales@yoy] take one over time by the model's date (then table is an empty string). "
              "Never mix the two. No SELECT, no sub-queries, no window functions, no comments. Divide with nullif(..., 0).\n"
              f"Tables:\n{tables}\nThe DAX names:\n{mapping}\nMeasures (DAX names lowercase with _):\n{known}\nThe model's date: {names.time or 'none'}")
    ask = f"The DAX measure {one['source_name']}:\n{one['dax'][:3000]}"
    try:
        af._count(user.sub, 1)
    except ApiError as e:
        return "", "", str(e)
    async with af._one:
        text, err = await af._one_text(aiconfig.quick(conn), system, ask)
    if err:
        return "", "", f"the AI model didn't answer: {err[:200]}"
    m = re.search(r"\{.*\}", text or "", re.S)
    try:
        a = json.loads(m[0]) if m else {}
        e = sm.check_expression(str(a.get("expression") or "").strip(), "The formula")
        return e, "" if sm.refs(e) else str(a.get("table") or "").strip().lower(), ""
    except (ApiError, ValueError, TypeError, AttributeError):
        return "", "", "the AI's answer wasn't a usable formula"


async def _runs(user, pid: str, d: dict, name: str) -> str:
    """"" when a measure runs on the data (one value, as the person); else why not."""
    from . import modeling
    try:
        await modeling.run(user, pid, d, [name], limit=1)
        return ""
    except ApiError as e:
        return sm._why(e)
    except (ValueError, TypeError, KeyError, AttributeError) as e:
        return str(e) or type(e).__name__


def summary(p: dict) -> dict:
    """What a plan would make, for a person to look at first."""
    d = p["definition"]
    return {"model": p["name"], "tables": p["tables"], "unresolved": p["unresolved"], "relationships": len(d["relationships"]),
            "dimensions": [v["name"] for v in d["dimensions"]], "measures": [{"name": x["name"], "from": {"poldrix": "poldrix (as it was)", "sql": "SQL (checked by running it)",
                                                                                                     "dax": "DAX (rules, else AI: checked; uncertain ones become drafts)"}[x["how"]],
                                                                                         **({"dax": x["dax"]} if x.get("dax") else {})} for x in p["measures"]],
            "draft_measures": [v["name"] for v in d.get("draft_measures") or []], "time": (d.get("time") or {}).get("date") or "", "notes": p["notes"], "same_as_exported": p["ours"]}


async def definition_of(user, pid: str, text: str, lakehouse: str = "", sources: dict | None = None, name: str = "", ai: bool = True) -> tuple[dict, dict]:
    """(the definition to save, the report: drafts and why, what was translated how, notes). Measures are checked one by one as the person."""
    p = await plan(user, pid, text, lakehouse, sources, name)
    if p["unresolved"]:
        raise ApiError(f"These datasets' sources aren't tables here: {', '.join(p['unresolved'][:20])}. Say which table each is (sources: "
                       '{"<dataset or source>": "<lakehouse>.<schema>.<table>"}), or give the lakehouse they are in.')
    d, notes = p["definition"], list(p["notes"])
    if p["ours"] and all(x["how"] == "poldrix" for x in p["measures"]):     # (ours, as it was: semantic.save checks it all)
        d["measures"] = [{k: x[k] for k in ("name", "table", "expression", "description", "format", "folder", "use", "dax") if x.get(k)} for x in p["measures"]]
        return d, {"translated": [], "draft_measures": [{"name": v["name"], "why": v.get("why", "")} for v in d.get("draft_measures") or []], "notes": notes}
    from . import modeling
    base = sm.clean({**d, "measures": [], "draft_measures": [], "views": []})
    modeling.mine(pid, [t["table"] for t in base["tables"]])
    cols = await sm.columns(user, base)
    for t in base["tables"]:
        if not cols[t["name"]]:
            raise ApiError(f"There's no table {t['table']} (or you can't read it).")
    keep = []
    for r in d["relationships"]:
        bad = [s for s in (r["from"], r["to"]) if s.split(".")[1] not in cols.get(s.split(".")[0], {})]
        if bad:
            notes.append(f"Relationship {r['from']} → {r['to']}: {bad[0].split('.')[0]} has no column {bad[0].split('.')[1]}; left out.")
        else:
            keep.append(r)
    d["relationships"] = keep
    for t in d["tables"]:
        t["columns"] = {c: v for c, v in t["columns"].items() if c in cols.get(t["name"], {})}
    names, made, drafts, report, ai_left = _names(p, cols), [], list(d.get("draft_measures") or []), [], MAX_AI
    dims_ok = []
    for v in d["dimensions"]:                            # (one that doesn't work is left out, said why)
        why = ""
        try:
            await modeling.checked(user, pid, {**d, "time": None, "measures": [], "dimensions": [*dims_ok, v]}, v["name"])
        except ApiError as e:
            why = sm._why(e)
        if why:
            notes.append(f"Dimension {v['name']}: {why}; left out.")
        else:
            dims_ok.append(v)
    d["dimensions"] = dims_ok
    if d.get("time") and not _date_ok(d, cols):
        notes.append(f"The date {d['time']['date']} isn't a field here; the model has no time.")
        d.pop("time")
    names.time = str((d.get("time") or {}).get("date") or "")
    draft_names = {v["name"] for v in drafts}

    def as_draft(x, expression, table, why):
        drafts.append({"name": x["name"], "table": table, "expression": expression, "description": x["description"], "format": x.get("format") or "",
                       **({"folder": x["folder"]} if x.get("folder") else {}), "dax": x.get("dax") or "", "why": why[:300]})
        draft_names.add(x["name"])
        report.append({"name": x["name"], "from": x["how"], "draft": True, "why": why[:300], **({"expression": expression} if expression else {})})

    def measure(x, e, t):
        return {"name": x["name"], "table": "" if sm.refs(e) else t, "expression": e, "description": x["description"], "format": x.get("format") or "",
                **({"folder": x["folder"]} if x.get("folder") else {}), **({"use": x["use"]} if x.get("use") else {}), **({"dax": x["dax"]} if x.get("dax") else {})}
    for x in p["measures"]:
        if x.get("cycle"):
            as_draft(x, "", "", "it's made of itself (through other measures)")
            continue
        waits = [r for r in (dax.measure_refs(x["dax"]) if x["how"] == "dax" else sm.refs(x["expression"])) if names.measures.get(r.lower(), r) in draft_names]
        if waits:
            as_draft(x, "", "", f"it uses the draft measure {names.measures.get(waits[0].lower(), waits[0])}: confirm that one first")
            continue
        if x["how"] in ("poldrix", "sql"):
            one = measure(x, x["expression"], x["table"])
            why = await _runs(user, pid, {**d, "measures": [*made, one]}, x["name"])
            if why:
                as_draft(x, x["expression"], x["table"], f"the check failed: {why}")
            else:
                made.append(one)
                report.append({"name": x["name"], "from": x["how"], "expression": x["expression"]})
            continue
        try:
            got = dax.translate(x["dax"], names, x["name"])
        except dax.NoRule as e:
            if not ai or ai_left <= 0:
                as_draft(x, "", "", f"no rule fits ({e})" + ("; too many for the AI in one import" if ai else ""))
                continue
            ai_left -= 1
            e2, t2, why = await _ask_ai(user, {**d, "measures": made}, cols, x, names, str(e))
            if not e2:
                as_draft(x, "", "", why)
                continue
            check = await _runs(user, pid, {**d, "measures": [*made, measure(x, e2, t2)]}, x["name"]) if not any(t and not d.get("time") for _, t in sm.timed_refs(e2)) else "the model has no date"
            as_draft(x, e2, t2, "AI-made: " + ("it ran; check that it means the same" if not check else f"and the check failed: {check}"))
            continue
        if got["time"] and not d.get("time"):
            d["time"] = {"date": got["time"]}
            if not _date_ok(d, cols):
                d.pop("time")
                names.time = ""
                as_draft(x, "", "", f"over time by {got['time']}, which isn't a date field here")
                continue
            notes.append(f"The model's date is {got['time']} (the DAX asks over time by it).")
        helpers = [{**hh, "description": f"Part of {x['name']} (imported from DAX).", "format": x.get("format") or "", **({"folder": x["folder"]} if x.get("folder") else {})} for hh in got["helpers"]]
        one = measure(x, got["expression"], got["table"])
        why = await _runs(user, pid, {**d, "measures": [*made, *helpers, one]}, x["name"])
        if why:
            names.formulas.pop(x["name"], None)
            as_draft(x, got["expression"], got["table"], f"translated by rules, but the check failed: {why}")
            continue
        made += [*helpers, one]
        report.append({"name": x["name"], "from": "dax", "expression": got["expression"], **({"helpers": [hh["name"] for hh in helpers]} if helpers else {})})
    d["measures"] = made
    if drafts:
        d["draft_measures"] = drafts
    views = []
    for v in d.get("views") or []:
        if all(str(m).partition("@")[0] in {x["name"] for x in made} for m in v.get("measures") or []):
            views.append(v)
        else:
            notes.append(f"View {v.get('name')}: one of its measures is a draft; left out.")
    d["views"] = views
    return d, {"translated": report, "draft_measures": [{"name": v["name"], "why": v.get("why", "")} for v in drafts], "notes": notes}


def _date_ok(d: dict, cols: dict) -> bool:
    date = d["time"]["date"]
    if date in {v["name"] for v in d["dimensions"]}:
        return True
    f = sm.FIELD.match(date)
    return bool(f and f[2] in cols.get(f[1], {}) and (not cols[f[1]][f[2]] or sm.DATED.match(cols[f[1]][f[2]])))


async def import_model(user, pid: str, name: str, text: str, lakehouse: str = "", sources: dict | None = None, mid: int | None = None, ai: bool = True) -> dict:
    """An Ossie document saved as a semantic model (mid: in place of that one)."""
    name = (name or "").strip().lower()
    if not sm.NAME.match(name):
        raise ApiError("Name: lowercase letters, digits and _, starting with a letter.")
    d, report = await definition_of(user, pid, text, lakehouse, sources, name, ai)
    n = await sm.save(user, pid, mid, name, d)
    return {"id": n, "measures": len(d["measures"]), **report}
