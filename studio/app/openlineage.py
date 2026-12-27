"""OpenLineage: which tables (and Files) each write read from, as the engines report it.

Senders (POST /api/v1/openlineage, OpenLineage run events):
* Trino's openlineage event listener, for every write through the SQL engine (notebooks' lh.sql,
  pipeline SQL steps, the SQL editor, lake views): a platform key (POLDRIX_LINEAGE_KEY); the job
  name carries who ran it and the client's source ("notebook:<workspace>/<file>",
  "pipeline:<id>", "poldrix-studio", ...).
* Spark in notebooks and pipeline notebook steps (openlineage-spark listener, set up by
  `poldrix.lakehouse().spark()`): a key signed for that person or workspace identity
  (`key_for(username)`, expiring after a day), so an event is attributed to whoever's session sent it.
* PyIceberg writes in notebooks (poldrix.py reports them itself, same signed key): the inputs are
  what that kernel read since its previous PyIceberg write.

Each completed run becomes `lineage_writes` rows: (output table) <- (input table or Files path),
via (notebook / pipeline / SQL / Studio), by whom, when. governance.py pushes the table → table
ones into the governance catalog; the table page's Lineage tab shows all of them."""
import hashlib
import hmac
import json
import os
import re
import time

from . import config, db

SCHEMA = """
create table if not exists openlineage_events (
  id integer primary key autoincrement, received real, sender text, body text);
create table if not exists lineage_writes (
  out_catalog text, out_schema text, out_table text, src_kind text, src text,
  via_kind text, via text, who text, engine text, last_seen real, runs integer default 1,
  primary key (out_catalog, out_schema, out_table, src_kind, src, via_kind, via));
"""
KEEP_RAW = 300                    # recent raw events, for looking into what an engine sends


def init():
    _secret()                       # refuse to start without the signing secret
    with db.conn() as c:
        c.executescript(SCHEMA)


KEY_TTL = 24 * 3600               # a signed key's lifetime (a Spark session keeps the one it started with)


def _secret() -> bytes:
    """The signing secret: its own (STUDIO_LINEAGE_SIGNING_KEY), so rotating it touches nothing
    else and nothing else's rotation silently invalidates or weakens it. No secret, no keys."""
    s = os.environ.get("STUDIO_LINEAGE_SIGNING_KEY", "")
    if len(s) < 32:
        raise RuntimeError("STUDIO_LINEAGE_SIGNING_KEY is not set (scripts/gen-env.sh)")
    return s.encode()


def _sig(username: str, exp: int) -> str:
    return hmac.new(_secret(), f"ol2:{username}:{exp}".encode(), hashlib.sha256).hexdigest()[:40]


def key_for(username: str, now: float | None = None) -> tuple[str, int]:
    """The key a person's (or workspace identity's) Spark / PyIceberg sessions send lineage with,
    and when it expires (KEY_TTL from now)."""
    exp = int(now if now is not None else time.time()) + KEY_TTL
    return f"ol2:{username}:{exp}:{_sig(username, exp)}", exp


def sender(authorization: str, now: float | None = None) -> tuple[str, str] | None:
    """("trino", "") for the SQL engine, ("spark", username) for a signed, unexpired key, None
    otherwise."""
    tok = authorization[7:].strip() if authorization.lower().startswith("bearer ") else ""
    platform = os.environ.get("POLDRIX_LINEAGE_KEY", "")
    if platform and hmac.compare_digest(tok, platform):
        return "trino", ""
    m = re.fullmatch(r"ol2:([^:]{1,200}):([0-9]{10}):([0-9a-f]{40})", tok)
    if not m:
        return None
    now = now if now is not None else time.time()
    exp = int(m[2])
    if not now < exp <= now + KEY_TTL + 60:
        return None
    try:
        ok = hmac.compare_digest(_sig(m[1], exp), m[3])
    except RuntimeError:
        return None
    return ("spark", m[1]) if ok else None


MAX_INPUTS, MAX_OUTPUTS, MAX_PAIRS = 200, 50, 2000   # per event: a write's real sources fit easily
WRITE_GRANTS = {"project_admin", "data_admin", "create", "write"}   # contributor and up


async def receive(engine: str, who: str, event: dict):
    db.x("insert into openlineage_events (received, sender, body) values (?,?,?)",
         time.time(), f"{engine}:{who}", json.dumps(event)[:200_000])
    db.x("delete from openlineage_events where id <= (select max(id) from openlineage_events) - ?", KEEP_RAW)
    if event.get("eventType") != "COMPLETE":
        return
    if engine == "spark" and str(event.get("producer") or "").endswith("/pyiceberg"):
        engine = "pyiceberg"                     # poldrix.py's report of a PyIceberg write, same key
    event = {**event, "inputs": list(event.get("inputs") or [])[:MAX_INPUTS],
             "outputs": list(event.get("outputs") or [])[:MAX_OUTPUTS]}
    lhs = _lakehouses()
    if engine != "trino":
        # Trino is the engine itself (it checked the write); a signed key only proves who sent the
        # event: it counts for outputs in workspaces where the sender may write, and names only
        # sources the sender can read (no edges drawn from other people's tables)
        keep_out = []
        for o in event["outputs"]:
            d = dataset(o, lhs)
            cat = (d[1].split(".")[0] if d[0] == "table" else d[1].split("/")[0]) if d else None
            if cat and await _can(who, lhs.get(cat, {}).get("project_id"), write=True):
                keep_out.append(o)
        keep_in = []
        for i in event["inputs"]:
            d = dataset(i, lhs)
            if d and d[0] in ("table", "files"):
                cat = d[1].split(".")[0] if d[0] == "table" else d[1].split("/")[0]
                if not await _can(who, lhs.get(cat, {}).get("project_id")):
                    continue
            keep_in.append(i)
        event = {**event, "inputs": keep_in, "outputs": keep_out}
    rows = rows_of(engine, who, event)[:MAX_PAIRS]
    if rows:
        record_many(rows)


_roles: dict[tuple, tuple[float, set]] = {}


async def _can(username: str, pid: str | None, write: bool = False) -> bool:
    """Has this person (or workspace identity) a role in the workspace (write: contributor or up)?"""
    if not pid:
        return False
    hit = _roles.get((username, pid))
    if hit and time.time() - hit[0] < 300:
        grants = hit[1]
    else:
        from . import services as svc
        subs = {r["sub"] for r in db.q("select distinct sub from sessions where username=?", username)}
        subs |= {r["sa_user_id"] for r in db.q("select sa_user_id, client_id from identities")
                 if r["sa_user_id"] and f"service-account-{(r['client_id'] or '').lower()}" == username.lower()}
        grants = set()
        if subs:
            try:
                a = (await svc.lk(await svc._ops(), "GET", "/permissions/project/assignments", pid))["assignments"]
                grants = {x.get("type") for x in a if x.get("user") in {f"oidc~{s}" for s in subs}}
            except Exception:
                grants = set()
        _roles[(username, pid)] = (time.time(), grants)
    return bool(grants & WRITE_GRANTS) if write else bool(grants)


# ── what an event means ────────────────────────────────────────────────────────
def _lakehouses() -> dict[str, dict]:
    return {r["catalog"]: r for r in db.q("select catalog, project_id, warehouse_name from lakehouses")}


def dataset(ds: dict, lhs: dict) -> tuple[str, str] | None:
    """("table", "lh.schema.table") | ("files", "lh/Files/path") | ("external", "...") | None."""
    ns, name = str(ds.get("namespace") or ""), str(ds.get("name") or "")
    if ns.startswith("trino://") or ns == "poldrix":
        parts = name.split(".")
        if len(parts) == 3 and parts[0] in lhs and not parts[2].startswith("_upsert_"):   # (a copy's temporary table)
            return "table", name
        return None
    if ns == "poldrix-files":
        return "files", name
    if ns == "url" or ns.startswith("connection:"):
        return "external", (ns.removeprefix("connection:") + ": " if ns != "url" else "") + name
    # Spark: storage lives under s3://<bucket>/ws/<project>/<warehouse>/...; an Iceberg table also
    # names itself in the symlinks facet ("schema.table", the catalog's URL as namespace)
    lh, rest = None, ""
    if ns.startswith(("s3://", "s3a://")) and ns.split("://", 1)[1].split("/")[0] == config.S3_BUCKET:
        key = (ns.split("://", 1)[1].split("/", 1)[1:] or [""])[0].strip("/")
        key = "/".join(x for x in (key, name.strip("/")) if x)
        m = re.match(r"^ws/([^/]+)/([^/]+)(?:/(.*))?$", key)
        if m:
            lh = next((c for c, r in lhs.items() if r["project_id"] == m[1] and r["warehouse_name"] == m[2]), None)
            rest = m[3] or ""
    for ident in ((ds.get("facets") or {}).get("symlinks") or {}).get("identifiers") or []:
        parts = str(ident.get("name") or "").split(".")
        if len(parts) == 3 and parts[0] in lhs:
            return "table", ".".join(parts)
        if len(parts) == 2 and lh:
            return "table", f"{lh}.{parts[0]}.{parts[1]}"
    if lh and (rest == "Files" or rest.startswith("Files/")):
        return "files", f"{lh}/{rest}"
    return None


def via_of(source: str) -> tuple[str, str]:
    """What ran it: ("notebook", "shared/<folder>/<file>"), ("pipeline", "<id>[:<notebook>]"),
    ("sql", "Studio") or ("sql", <client>)."""
    source = (source or "").strip()
    if source.startswith("notebook:"):
        path = source.split(":", 1)[1]
        i = path.find("shared/")
        return "notebook", path[i:] if i >= 0 else path
    if source.startswith("pipeline:") and source.split(":")[1].isdigit():
        return "pipeline", source.split(":", 1)[1]
    if source in ("poldrix-studio", "poldrix-maintenance") or source.startswith("poldrix-checks"):
        return "sql", "Studio"
    return "sql", source or "SQL"


def _person(sub: str) -> str:
    r = db.q("select username from sessions where sub=? and username is not null order by created_at desc limit 1", sub)
    if r:
        return r[0]["username"]
    r = db.q("select project_id from identities where sa_user_id=?", sub)
    return "workspace identity" if r else sub


def rows_of(engine: str, who: str, event: dict) -> list[dict]:
    lhs = _lakehouses()
    job = event.get("job") or {}
    if engine == "trino":                     # job name "<source>,<user>,<query id>"
        parts = str(job.get("name") or "").rsplit(",", 2)
        source, who = (parts[0], _person(parts[1])) if len(parts) == 3 else ("", "")
    else:
        source = str(job.get("namespace") or "")
        if who.startswith("service-account-ws-"):
            who = "workspace identity"
    via_kind, via = via_of(source)
    pipe_ws = None
    if via_kind == "pipeline":
        p = db.q("select project_id from pipelines where id=?", int(via.split(":")[0]))
        pipe_ws = p[0]["project_id"] if p else ""
    ins = [d for d in (dataset(x, lhs) for x in event.get("inputs") or []) if d]
    views = {(r["catalog"], r["schema_name"], r["name"]) for r in db.q("select catalog, schema_name, name from lake_views")}
    out = []
    for o in event.get("outputs") or []:
        d = dataset(o, lhs)
        if not d or d[0] != "table":
            if d and d[0] == "files":            # a copy into Files: Files rows keyed by the folder
                for k, src in ins:
                    out.append(dict(out_catalog=d[1].split("/", 1)[0], out_schema="", out_table=d[1].split("/", 1)[1],
                                    src_kind=k, src=src, via_kind=via_kind, via=via, who=who, engine=engine))
            continue
        c, s, t = d[1].split(".")
        if (c, s, t) in views:                   # lake views have their own lineage (lakeviews.py)
            continue
        vk, v = via_kind, via
        if pipe_ws is not None and pipe_ws != lhs.get(c, {}).get("project_id"):
            vk, v = "sql", "a pipeline"         # the source text is the client's: only this workspace's pipelines are named
        for k, src in ins:
            if (k, src) == ("table", d[1]):      # MERGE/UPDATE reading itself
                continue
            out.append(dict(out_catalog=c, out_schema=s, out_table=t, src_kind=k, src=src,
                            via_kind=vk, via=v, who=who, engine=engine))
    return out


_UPSERT = ("insert into lineage_writes (out_catalog, out_schema, out_table, src_kind, src, via_kind, via, who, "
           "engine, last_seen) values (?,?,?,?,?,?,?,?,?,?) on conflict (out_catalog, out_schema, out_table, "
           "src_kind, src, via_kind, via) do update set who=excluded.who, engine=excluded.engine, "
           "last_seen=excluded.last_seen, runs=runs+1")


def record(out_catalog, out_schema, out_table, src_kind, src, via_kind, via, who, engine):
    record_many([dict(out_catalog=out_catalog, out_schema=out_schema, out_table=out_table, src_kind=src_kind,
                      src=src, via_kind=via_kind, via=via, who=who, engine=engine)])


def record_many(rows: list[dict]):
    """Upsert write records in one transaction, then let the governance push follow."""
    now = time.time()
    with db.conn() as c:
        c.executemany(_UPSERT, [(r["out_catalog"], r["out_schema"], r["out_table"], r["src_kind"], str(r["src"])[:1000],
                                 r["via_kind"], str(r["via"])[:500], str(r["who"])[:200], r["engine"], now) for r in rows])
    from . import governance
    governance.poke()


def into(catalog, schema, table) -> list[dict]:
    """What wrote this table, from where."""
    return db.q("select * from lineage_writes where out_catalog=? and out_schema=? and out_table=? "
                "order by last_seen desc", catalog, schema, table)


def out_of(catalog, schema, table) -> list[dict]:
    """Tables written from this one."""
    return db.q("select * from lineage_writes where src_kind='table' and src=? order by last_seen desc",
                f"{catalog}.{schema}.{table}")


def forget_table(catalog, schema, table):
    """A dropped table: its writes go (as a source it stays in others' history: it did feed them)."""
    db.x("delete from lineage_writes where out_catalog=? and out_schema=? and out_table=?", catalog, schema, table)


def forget_lakehouse(catalog):
    db.x("delete from lineage_writes where out_catalog=?", catalog)
