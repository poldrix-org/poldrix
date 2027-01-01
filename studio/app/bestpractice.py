"""Best practices, checked (docs/best-practices.md): warnings in MCP tool answers, and a score per workspace and domain.

Warnings go in the answers of MCP tools only, on purpose: an AI agent reads them and
proposes the better way; people get the score and the docs. A warning never stops anything. advise(tool, args, answer)
is called by the MCP tool wrapper after every successful call that changes something, and adds "best_practice": [...]
when something in the call goes against a practice.

The score (score / domain_score) counts, per workspace:
- data: tables shared or in products ready (readiness.py), copies flagged and not dismissed (copyflags.py: another
  team's data, or rules lost), its products certified, forwarding names standing more than 30 days, landing pipelines
  (a Copy step) with a quality step, product tables with a data contract;
- layout: lakehouses not named after a layer, schemas named by layer (bronze_, silver_, gold_, product_);
- item names: engineering items carrying their type's prefix (pl_, nb_, df_, q_, sm_, fn_, es_); what people open
  (reports, apps, data agents) named for people, in Title Case words ("Customer Book",
  not rpt_gold_customer_book).
Each check is a share of what passes; the score is their mean (checks with nothing to count are left out)."""
import re
import time
from urllib.parse import quote

from . import db

PREFIXES = {"pipeline": "pl_", "notebook": "nb_", "dataflow": "df_", "query": "q_", "semantic": "sm_", "function": "fn_",
            "eventstream": "es_"}
FRIENDLY = {"report": "report", "app": "app", "agent": "data agent"}   # (named for the people who open them)
OLD_PREFIXES = ("rpt_", "app_", "ag_")
LAYERS = ("bronze_", "silver_", "gold_", "product_")
LAYER_LAKEHOUSE = re.compile(r"_(bronze|silver|gold)$", re.I)
FORWARDING_DAYS = 30

# tool -> (item type, name argument, "id" argument meaning an existing item is changed)
NAMED = {"create_pipeline": ("pipeline", "name", None), "write_notebook": ("notebook", "notebook", None),
         "save_dataflow": ("dataflow", "name", "id"), "save_query": ("query", "name", "query_id"),
         "create_report": ("report", "title", None), "save_semantic_model": ("semantic", "name", "id"),
         "save_data_agent": ("agent", "name", "id"), "save_app": ("app", "name", None), "save_functions": ("function", "name", None),
         "create_eventstream": ("eventstream", "name", None)}


def _base(name: str) -> str:
    return str(name or "").rsplit("/", 1)[-1].removesuffix(".ipynb").strip()


def name_ok(kind: str, name: str) -> bool:
    if kind in FRIENDLY:
        return _friendly_ok(_base(name))
    p = PREFIXES.get(kind)
    return not p or _base(name).lower().startswith(p)


SMALL = {"a", "an", "and", "as", "at", "by", "for", "in", "of", "on", "or", "the", "to", "vs", "with"}


def _friendly_ok(name: str) -> bool:
    """Words for people: no underscores or type prefix, each word capitalised (small words may stay small after the first)."""
    words = name.split()
    if not words or "_" in name or name.lower().startswith(OLD_PREFIXES):
        return False
    return all(w[:1].isupper() or not w[:1].isalpha() or (i and w.lower() in SMALL) for i, w in enumerate(words))


def friendly(name: str) -> str:
    """A technical name as people would read it: rpt_gold_customer_book -> Customer Book (prefix and layer gone)."""
    words = re.sub(r"[_\s]+", " ", _base(name)).split()
    if words and (words[0].lower() + "_") in (*OLD_PREFIXES, *PREFIXES.values()):
        words = words[1:]
    if len(words) > 1 and words[0].lower() in ("bronze", "silver", "gold"):
        words = words[1:]
    return " ".join(w if any(c.isupper() for c in w[1:]) else w if (i and w.lower() in SMALL) else w[:1].upper() + w[1:]
                    for i, w in enumerate(words))


def schema_ok(schema: str) -> bool:
    """A layer's schema, or one Studio keeps itself (workspace monitoring's)."""
    from . import monitoring
    s = str(schema or "").lower()
    return s.startswith(LAYERS) or s == monitoring.NAMESPACE


# ── warnings in MCP answers ─────────────────────────────────────────────────────────────────────────────────────────
_TABLE = re.compile(r'\b([a-z_][a-z0-9_]*)\.([a-z_][a-z0-9_]*)\.([a-z_][a-z0-9_]*)\b', re.I)
_WRITES = re.compile(r'^\s*(create\s+(or\s+replace\s+)?table\s+(if\s+not\s+exists\s+)?([\w."]+)\s*(\([^)]*\)\s*)?(with\s*\([^)]*\)\s*)?as\b'
                     r'|insert\s+into\s+([\w."]+)|merge\s+into\s+([\w."]+))', re.I | re.S)
_SCHEMA = re.compile(r'^\s*create\s+schema\s+(if\s+not\s+exists\s+)?([\w."]+)', re.I)


def _copy_warning(sql: str, default_lakehouse: str = "") -> str | None:
    """A CREATE TABLE AS / INSERT / MERGE that reads another workspace's tables or a product's views: reference, don't copy."""
    from . import lakefiles
    m = _WRITES.match(sql or "")
    if not m:
        return None
    target = (m.group(4) or m.group(7) or m.group(8) or "").replace('"', "")
    parts = target.split(".")
    t_cat = parts[0] if len(parts) == 3 else default_lakehouse
    t_pid = lakefiles.project_of(t_cat) if t_cat else None
    if not t_pid:
        return None
    body = sql[m.end():]
    others = sorted({".".join(x) for x in _TABLE.findall(body)
                     if x[1].lower().startswith("product_") or (lakefiles.project_of(x[0]) not in (None, t_pid))})
    if not others:
        return None
    return (f"This writes {target} from {', '.join(others[:3])}: another team's data copied into a table loses its rules and "
            "goes stale. Best practice: reference, don't copy (a view over the product's views, or a shortcut). If the person "
            "has a reason (an aggregate above the rules' grain, a snapshot, a measured speed need), keep it and record the "
            "reason with dismiss_copy_flag.")


def _share_warnings(args: dict) -> list[str]:
    from . import products as pr
    out = []
    lh, schema = str(args.get("lakehouse") or "").lower(), str(args.get("schema") or "").lower()
    tables = [schema + "." + str(args.get("table") or "").lower()] if args.get("table") else [str(t).lower() for t in args.get("tables") or []]
    for p in pr.all_products():
        v = pr.latest(p["id"])
        if not v or p["catalog"] != lh:
            continue
        hit = [t for t in tables if t in {f"{x['schema']}.{x['table']}" for x in v["tables"]}]
        if hit:
            out.append(f"{', '.join(hit)} {'is' if len(hit) == 1 else 'are'} in the data product {p['name']}: best practice is a "
                       "product before a table share (subscribe_product gives them versions, a warranty and its rules).")
    return out


def advise(tool: str, args: dict, answer) -> list[str]:
    """Warnings for one MCP call (empty: nothing to say). Never raises."""
    try:
        out: list[str] = []
        if tool in NAMED:
            kind, arg, id_arg = NAMED[tool]
            if not (id_arg and args.get(id_arg)) and args.get(arg) and not name_ok(kind, args[arg]):
                if kind in FRIENDLY:
                    out.append(f"A {FRIENDLY[kind]} is named for the people who open it, in Title Case words, without a type prefix "
                               f"(e.g. {friendly(args[arg])!r}); rename_item renames it.")
                else:
                    out.append(f"Item names start with their type: {PREFIXES[kind]}<layer>_<subject> (e.g. {PREFIXES[kind]}"
                               f"{'silver_' if kind in ('pipeline', 'notebook', 'dataflow') else ''}{re.sub(r'[^a-z0-9]+', '_', _base(args[arg]).lower()).strip('_')}); "
                               "rename_item renames it.")
        if tool == "create_lakehouse" and LAYER_LAKEHOUSE.search(str(args.get("name") or "")):
            out.append("Layers are schemas, not lakehouses: one lakehouse per team per stage (sales, sales_test, sales_dev) "
                       "with bronze_<source>, silver_<area> and gold_<subject> schemas.")
        if tool == "create_table" and not schema_ok(args.get("schema")):
            out.append(f"Schemas carry their layer: bronze_<source>, silver_<area>, gold_<subject> (not {args.get('schema')!r}).")
        if tool == "run_sql":
            sql = str(args.get("sql") or "")
            if w := _copy_warning(sql, str(args.get("lakehouse") or "")):
                out.append(w)
            if (m := _SCHEMA.match(sql)) and not schema_ok(m.group(2).replace('"', "").split(".")[-1]):
                out.append("Schemas carry their layer: bronze_<source>, silver_<area>, gold_<subject>.")
        if tool in ("share_table", "share_tables"):
            out += _share_warnings(args)
        return out
    except Exception:                                              # noqa: BLE001 — advice never breaks a call
        return []


# ── the score ───────────────────────────────────────────────────────────────────────────────────────────────────────
def _check(key: str, label: str, passed: int, total: int, findings: list[str], items: list[dict], says: str = "") -> dict:
    """findings: finished sentences (MCP best_practice_score). items: beside them, what each is about (_item). says: what every
    finding of this check says, for a page that names it once."""
    return {"check": key, "label": label, "passed": passed, "total": total, "pct": round(100 * passed / total) if total else None,
            "findings": findings[:20], "items": items[:20], "says": says}


def _item(kind: str, id_, name: str, url: str | None = None, rest: str = "", members: bool = False) -> dict:
    """What a finding is about: {"kind": table | product | pipeline | lakehouse | schema | an item's type, "id", "name", "url":
    where it's fixed, "rest": what is said of this one alone, "members": only the workspace's members open that page}."""
    return {"kind": kind, "id": id_, "name": name, "url": url, "rest": rest, "members": members}


def _table_item(pid: str, name: str, part: str, rest: str = "") -> dict:
    return _item("table", name, name, f"/governance/t/{pid}/{'/'.join(quote(x, safe='') for x in name.split('.', 2))}#{part}", rest)


def _ready_item(pid: str, x: dict) -> dict:
    """A table that lacks something, on the part of its page that gives it: its description, its people, or its masks."""
    from .readiness import WHAT
    if x["missing"] == [WHAT["private"]]:
        c, s, t = x["table"].split(".", 2)
        return _item("table", x["table"], x["table"], f"/w/{pid}/lh/{c}?schema={quote(s)}&table={quote(t)}#security", f"lacks {x['missing'][0]}", True)
    return _table_item(pid, x["table"], "gov-about" if WHAT["description"] in x["missing"] else "gov-people", f"lacks {', '.join(x['missing'])}")


def _lands(p: dict) -> bool:
    """A pipeline that lands data in tables: it copies into a table, or (named pl_bronze_…) a notebook or script of it
    does the landing. One that only copies files into the lakehouse's Files has no table to check yet."""
    from . import pipelines as pl
    steps = list(pl.all_steps(p["steps"]))
    if any(s.get("kind") == "copy" and not (s.get("target") or "").startswith("Files/") for s in steps):
        return True
    return p["name"].lower().startswith("pl_bronze_") and any(s.get("kind") in ("notebook", "script") for s in steps)


async def score(pid: str, items: list[dict] | None = None) -> dict:
    """{"score": 0-100 or None, "checks": [...]} of one workspace (items: items.workspace_items' list, else read)."""
    from . import (contracts, copyflags, datagov, forwarding, marks, pipelines as pl, products as pr, readiness, services as svc)
    checks = []
    inv = datagov.inventory(pid)
    # data
    relied = sorted(marks.relied_on(pid))
    tables = [tuple(r[len("table:"):].split(".", 2)) for r in relied]
    nr = readiness.of_tables(pid, tables)
    checks.append(_check("readiness", "Shared tables ready (description, owner, steward, private data handled)", len(tables) - len(nr), len(tables),
                         [f"{x['table']} lacks {', '.join(x['missing'])}" for x in nr], [_ready_item(pid, x) for x in nr]))
    flags = copyflags.open_for(pid)
    checks.append(_check("copies", "Tables not copied without a reason (another team's data, or rules lost)", len(inv) - len(flags), len(inv),
                         [f"{t}: {copyflags.text(fs[0])}" for t, fs in flags.items()],
                         [_table_item(pid, t, "gov-copies", copyflags.text(fs[0])) for t, fs in flags.items()]))
    from . import productlife
    prods = [p for p in pr.all_products() if p["project_id"] == pid and pr.latest(p["id"])
             and not ((ls := productlife.lines(p["id"])) and all(x["state"] == "retired" for x in ls))]   # (a retired one: nothing to certify)
    unc = [p for p in prods if not pr.certified(p)]
    checks.append(_check("certified", "Data products certified", len(prods) - len(unc), len(prods), [f"{p['name']} isn't certified" for p in unc],
                         [_item("product", p["id"], p["name"], f"/products/{p['id']}#certification") for p in unc], "Not certified"))
    fw = [n for r in db.q("select catalog from lakehouses where project_id=?", pid) for n in forwarding.names(r["catalog"], switched=False)]
    old = [n for n in fw if time.time() - (n["at"] or 0) > FORWARDING_DAYS * 86400]
    checks.append(_check("forwarding", f"Forwarding names retired within {FORWARDING_DAYS} days", len(fw) - len(old), len(fw),
                         [f"{n['old']} (forwarding to {n['moved_to']}): plan_retire_forwarding" for n in old],
                         [_item("table", n["old"], n["old"], f"/w/{pid}/lh/{n['old'].split('.', 1)[0]}", f"forwards to {n['moved_to']}", True) for n in old]))
    landing = [p for p in pl.list_for(pid) if _lands(p)]
    noq = [p for p in landing if not any(s.get("kind") == "quality" for s in pl.all_steps(p["steps"]))]
    checks.append(_check("landing_quality", "Landing pipelines end with a quality step", len(landing) - len(noq), len(landing),
                         [f"{p['name']} has no quality step" for p in noq],
                         [_item("pipeline", p.get("id"), p["name"], f"/w/{pid}/pipelines/{p['id']}" if p.get("id") else None, members=True) for p in noq],
                         "No quality step"))
    ptabs = sorted({(p["catalog"], t["schema"], t["table"]) for p in prods for t in pr.latest(p["id"])["tables"]})
    noc = [".".join(t) for t in ptabs if not contracts.state(*t)["contract"]]
    checks.append(_check("contracts", "Product tables with a data contract", len(ptabs) - len(noc), len(ptabs), [f"{t} has no contract" for t in noc],
                         [_table_item(pid, t, "gov-contract") for t in noc], "No contract"))
    # layout
    lhs = [r["catalog"] for r in db.q("select catalog from lakehouses where project_id=?", pid)]
    bad_lh = [c for c in lhs if LAYER_LAKEHOUSE.search(c)]
    checks.append(_check("lakehouses", "Lakehouses named after the team, not a layer", len(lhs) - len(bad_lh), len(lhs),
                         [f"{c}: layers are schemas" for c in bad_lh],
                         [_item("lakehouse", c, c, f"/w/{pid}/lh/{c}", members=True) for c in bad_lh], "Layers are schemas"))
    schemas = sorted({(c, s) for c, s, _ in inv})
    bad_s = [f"{c}.{s}" for c, s in schemas if not schema_ok(s)]
    checks.append(_check("schemas", "Schemas named by layer (bronze_, silver_, gold_, product_)", len(schemas) - len(bad_s), len(schemas),
                         [f"{x}: rename to bronze_/silver_/gold_<…>" for x in bad_s],
                         [_item("schema", x, x, f"/w/{pid}/lh/{x.split('.', 1)[0]}?schema={quote(x.split('.', 1)[1])}", members=True) for x in bad_s],
                         "Rename to bronze_/silver_/gold_<…>"))
    # item names
    if items is None:
        from . import items as itm
        try:
            items = await itm.workspace_items(await svc._ops(), pid)
        except Exception:                                          # noqa: BLE001 — scored without item names
            items = []
    copies = {pr.model_copy_name(p, mj, mn) for p in pr.all_products()            # (Studio names a subscription's model copy)
              for mj, mn in {(v["major"], v["minor"]) for v in pr.versions(p["id"])}}
    named = [i for i in items if (i.get("type") in PREFIXES or i.get("type") in FRIENDLY) and not i.get("hidden")
             and not (i["type"] == "semantic" and i.get("name") in copies)]
    bad_i = [i for i in named if not name_ok(i["type"], i["name"])]
    checks.append(_check("item_names", "Items named for their readers: engineering items with their type's prefix (pl_, nb_, df_, q_, sm_, "
                         "fn_, es_), reports, apps and data agents in Title Case words",
                         len(named) - len(bad_i), len(named), [f"{i['type']} {i['name']}" for i in bad_i],
                         [_item(i["type"], i.get("ref"), f"{i['type']} {i['name']}", i.get("url"), members=True) for i in bad_i]))
    counted = [c["pct"] for c in checks if c["pct"] is not None]
    return {"score": round(sum(counted) / len(counted)) if counted else None, "checks": checks}


async def domain_score(did, names: dict[str, str]) -> dict:
    """The domain's workspaces' scores and their mean: {"score", "workspaces": [{"pid", "workspace", "score", "checks"}]}."""
    import asyncio
    from . import datagov
    pids = [p for p in datagov.workspaces_of(did) if p in names]
    got = await asyncio.gather(*(score(p) for p in pids))
    ws = [{"pid": p, "workspace": names[p], **s} for p, s in zip(pids, got)]
    vals = [w["score"] for w in ws if w["score"] is not None]
    return {"score": round(sum(vals) / len(vals)) if vals else None, "workspaces": sorted(ws, key=lambda w: (w["score"] is None, w["score"] or 0))}


# ── the guide, as a page ────────────────────────────────────────────────────────────────────────────────────────────
def _inline(t: str) -> str:
    import html
    t = html.escape(t, quote=False)
    t = re.sub(r"`([^`]+)`", r"<code>\1</code>", t)
    t = re.sub(r"\*\*([^*]+)\*\*", r"<b>\1</b>", t)
    t = re.sub(r"(?<![\w*])\*([^*]+)\*(?![\w*])", r"<i>\1</i>", t)
    t = re.sub(r"~~([^~]+)~~", r"<s>\1</s>", t)
    t = re.sub(r"\[([^\]]+)\]\(#([a-z0-9-]+)\)", r'<a href="#\2">\1</a>', t)
    return re.sub(r"\[([^\]]+)\]\([^)]+\)", r"\1", t)           # (links to other docs: their name; the docs aren't served)


def _slug(h: str) -> str:
    return re.sub(r"[^a-z0-9]+", "-", h.lower()).strip("-")


def guide_html() -> tuple[str, list[tuple[str, str]]]:
    """docs/best-practices.md (Studio's copy) as HTML, and its sections [(slug, heading)]: headings, paragraphs, lists
    (a line indented under an item continues it), tables, code, bold, italics."""
    from pathlib import Path
    lines = (Path(__file__).parent / "guides" / "best-practices.md").read_text().splitlines()
    out, toc, para, items, table = [], [], [], [], []
    ordered = False

    def flush():
        nonlocal para, items, table
        if para:
            out.append(f"<p>{_inline(' '.join(para))}</p>")
        if items:
            tag = "ol" if ordered else "ul"
            out.append(f"<{tag}>" + "".join(f"<li>{_inline(' '.join(i))}</li>" for i in items) + f"</{tag}>")
        if table:
            rows = [[c.strip() for c in r.strip().strip("|").split("|")] for r in table if not re.match(r"^\s*\|[-| :]+\|\s*$", r)]
            out.append('<div class="table-scroll"><table class="items"><thead><tr>' + "".join(f"<th>{_inline(c)}</th>" for c in rows[0])
                       + "</tr></thead><tbody>" + "".join("<tr>" + "".join(f"<td>{_inline(c)}</td>" for c in r) + "</tr>" for r in rows[1:])
                       + "</tbody></table></div>")
        para, items, table = [], [], []
    for ln in lines:
        s = ln.strip()
        if s.startswith("#"):
            flush()
            n = len(s) - len(s.lstrip("#"))
            h = s.lstrip("#").strip()
            if n == 1:
                continue
            out.append(f'<h{n} id="{_slug(h)}">{_inline(h)}</h{n}>')
            if n == 2:
                toc.append((_slug(h), h))
        elif not s:
            if not table and not items:
                flush()
            elif items and not ln.startswith("  "):
                pass
        elif s.startswith("|"):
            if para or items:
                if items:                                         # (a table inside a list item: after the list)
                    pass
            table.append(s)
        elif re.match(r"^(- |\d+\. )", ln):
            if table or para:
                flush()
            ordered = bool(re.match(r"^\d+\. ", ln))
            items.append([re.sub(r"^(- |\d+\. )", "", ln).strip()])
        elif items and ln.startswith("  "):
            if table:
                flush()
            items[-1].append(s) if items else para.append(s)
        else:
            if items or table:
                flush()
            para.append(s)
    flush()
    return "\n".join(out).replace("<p>How to build on Poldrix the way it is designed to be used. ", "<p>", 1), toc      # (the page says it under its title)
