"""Shortcuts (Fabric: OneLake shortcuts): data that lives elsewhere, shown in a lakehouse as if it
were its own, without copying.

Table shortcuts: `<lakehouse>.<schema>.<name>` reads `<source lakehouse>.<schema>.<table>`. Stored
as an Iceberg view (SECURITY INVOKER, so readers need their own access to the source) with two
SQL representations, Trino's and Spark's: the SQL endpoint, reports and notebooks' Spark all read
it. (Poldrix registers every lakehouse a person can see as a Spark catalog, so the view's source
resolves in Spark too.)

Files shortcuts: a folder under Files/ that shows a folder elsewhere:
  - in another lakehouse (`{"lakehouse": ..., "path": ...}`): read with the reader's own access
    (Studio's Files browser resolves the path; notebooks get read access to the source folder
    in their Files credentials and Poldrix maps `Files/<shortcut>/...` to it);
  - in an S3 bucket through a connection (`{"connection": ..., "bucket": ..., "prefix": ...}`):
    mounted into the lakehouse's Files by SeaweedFS (remote storage), so the bucket's keys stay
    on the server and every engine reads it like the lakehouse's own files.
Files shortcuts are read-only.
"""
import asyncio
import json
import re
import time

from . import db
from .services import ApiError, _q, _rest, run_sql

SCHEMA = """
create table if not exists shortcuts (
  catalog text, kind text, path text, source text, created_by text, created_at real,
  primary key (catalog, kind, path));
"""
NAME = re.compile(r"^[a-z][a-z0-9_]{0,62}$")


def init():
    with db.conn() as c:
        c.executescript(SCHEMA)


STALE = re.compile(r"View '([^'.]+)\.([^'.]+)\.([^'.]+)' is stale", re.I)


async def heal_stale(message: str) -> bool:
    """A table shortcut whose source gained or lost columns: Trino keeps a view's columns from when it was made and then refuses it
    ("View 'lh.s.t' is stale ... stored view column count (11) does not match ... (12)"). Make it again, as its
    workspace's identity, with Spark's reading of it too. True when it was a shortcut and was made again."""
    m = STALE.search(message or "")
    if not m:
        return False
    catalog, schema, name = m.groups()
    try:
        return await remake(catalog, schema, name)
    except Exception as e:                                # noqa: BLE001 — the reader gets the original error
        print(f"studio: re-making the shortcut {catalog}.{schema}.{name}: {e!r}", flush=True)
        return False


async def remake(catalog: str, schema: str, name: str, user=None) -> bool:
    """Make a recorded table shortcut again from its source as it is now (its columns), Trino's and Spark's reading of it: as its
    workspace's identity when the workspace has one, else as `user` (somebody who may write there; None: not at all). False when it
    isn't a recorded table shortcut or there's nobody to make it as; raises when making it fails."""
    sc = get(catalog, "table", f"{schema}.{name}")
    if not sc or not (sc["source"] or {}).get("table"):
        return False
    from . import lakefiles, maintenance, pipelines as pl
    pid = lakefiles.project_of(catalog)
    if not pid:
        return False
    parts = sc["source"]["table"].split(".")
    sql = f"CREATE OR REPLACE VIEW {_q(catalog, schema, name)} SECURITY INVOKER AS SELECT * FROM {_q(*parts)}"
    if pl.identity(pid) is not None:
        tok = maintenance.Token(pid)
        import types
        who = types.SimpleNamespace(token=await tok.get())
        await _allow_replace(who, catalog, schema, name)
        await maintenance._sql(tok, sql, catalog)
        await add_spark_dialect(who, catalog, schema, name, parts)
    elif user is not None:
        await _allow_replace(user, catalog, schema, name)
        await run_sql(user, sql)
        await add_spark_dialect(user, catalog, schema, name, parts)
    else:
        return False
    forget_health(pid, f"{catalog}:table:{schema}.{name}")
    print(f"studio: re-made the shortcut {catalog}.{schema}.{name} (its source's columns changed)", flush=True)
    return True


def _row(r: dict) -> dict:
    return {**r, "source": json.loads(r["source"])}


def list_for(catalog: str, kind: str | None = None) -> list[dict]:
    rows = db.q("select * from shortcuts where catalog=?" + (" and kind=?" if kind else "") + " order by path",
                catalog, *([kind] if kind else []))
    return [_row(r) for r in rows]


def get(catalog: str, kind: str, path: str) -> dict | None:
    rows = db.q("select * from shortcuts where catalog=? and kind=? and path=?", catalog, kind, path)
    return _row(rows[0]) if rows else None


def forget(catalog: str, kind: str | None = None, path: str | None = None):
    from . import governance
    governance.poke()
    db.x("delete from shortcuts where catalog=?" + (" and kind=?" if kind else "") + (" and path=?" if path else ""),
         catalog, *([kind] if kind else []), *([path] if path else []))


def _record(catalog, kind, path, source: dict, who: str):
    db.x("insert or replace into shortcuts values (?,?,?,?,?,?)", catalog, kind, path, json.dumps(source), who, time.time())


# ── table shortcuts ─────────────────────────────────────────────────────
def _spark_sql(parts: list[str]) -> str:
    return "SELECT * FROM " + ".".join("`" + p.replace("`", "``") + "`" for p in parts)


async def create_table(user, catalog: str, schema: str, name: str, source: str):
    from . import governance
    try:
        return await _create_table(user, catalog, schema, name, source)
    finally:
        governance.poke()


async def _create_table(user, catalog: str, schema: str, name: str, source: str):
    parts = source.strip().split(".")
    if len(parts) != 3 or not all(parts):
        raise ApiError("Source as <lakehouse>.<schema>.<table>")
    if not NAME.match(name) or not NAME.match(schema):
        raise ApiError("Shortcut and schema names: lowercase letters, digits and _.")
    if parts[0] == catalog and parts[1] == schema and parts[2] == name:
        raise ApiError("A shortcut can't point at itself.")
    await run_sql(user, f"CREATE SCHEMA IF NOT EXISTS {_q(catalog, schema)}")
    await run_sql(user, f"CREATE VIEW {_q(catalog, schema, name)} SECURITY INVOKER AS SELECT * FROM {_q(*parts)}")
    try:
        await add_spark_dialect(user, catalog, schema, name, parts)
    except Exception:
        await run_sql(user, f"DROP VIEW IF EXISTS {_q(catalog, schema, name)}")
        raise
    _record(catalog, "table", f"{schema}.{name}", {"table": ".".join(parts)}, getattr(user, "username", "") or "")


# Trino's CREATE OR REPLACE VIEW writes only its own (trino) reading; Iceberg refuses a new version that drops the spark
# one unless the view allows it ("Cannot replace view due to loss of view dialects"). Shortcuts allow it: the spark
# reading is put back right after (add_spark_dialect), and the view keeps its uuid and so its grants.
REPLACE_OK = {"replace.drop-dialect.allowed": "true"}


async def _allow_replace(user, catalog: str, schema: str, name: str):
    """Let a shortcut made before REPLACE_OK be made again by Trino (its view gets the property; nothing else changes)."""
    path = f"/{_warehouse(catalog)}/namespaces/{schema}/views/{name}"
    v = await _rest(user, "GET", path)
    if not v or all(v["metadata"].get("properties", {}).get(k) == val for k, val in REPLACE_OK.items()):
        return
    await _rest(user, "POST", path, json={
        "requirements": [{"type": "assert-view-uuid", "uuid": v["metadata"]["view-uuid"]}],
        "updates": [{"action": "set-properties", "updates": REPLACE_OK}]})


async def add_spark_dialect(user, catalog: str, schema: str, name: str, parts: list[str]):
    """Give the view a Spark SQL representation next to Trino's (Iceberg views carry one per
    engine), so Spark reads the shortcut too."""
    wh = _warehouse(catalog)
    path = f"/{wh}/namespaces/{schema}/views/{name}"
    v = await _rest(user, "GET", path)
    if not v:
        raise ApiError(f"view {catalog}.{schema}.{name} not found in the catalog")
    meta = v["metadata"]
    cur = next(x for x in meta["versions"] if x["version-id"] == meta["current-version-id"])
    allowed = all(meta.get("properties", {}).get(k) == val for k, val in REPLACE_OK.items())
    if allowed and any(r.get("dialect") == "spark" and r.get("sql") == _spark_sql(parts) for r in cur["representations"]):
        return                                                    # already there
    reps = [r for r in cur["representations"] if r.get("dialect") != "spark"]
    version = {**cur, "version-id": max(x["version-id"] for x in meta["versions"]) + 1,
               "timestamp-ms": int(time.time() * 1000),
               "representations": reps + [{"type": "sql", "sql": _spark_sql(parts), "dialect": "spark"}]}
    await _rest(user, "POST", path, json={
        "requirements": [{"type": "assert-view-uuid", "uuid": meta["view-uuid"]}],
        "updates": [{"action": "add-view-version", "view-version": version},
                    {"action": "set-current-view-version", "view-version-id": -1},
                    {"action": "set-properties", "updates": REPLACE_OK}]})


def _warehouse(catalog: str) -> str:
    rows = db.q("select warehouse_id from lakehouses where catalog=?", catalog)
    if not rows:
        raise ApiError(f"no lakehouse {catalog!r}")
    return rows[0]["warehouse_id"]


# ── Files shortcuts ─────────────────────────────────────────────────────
def _norm(path: str) -> str:
    from .lakefiles import _clean
    return _clean(path)


def files_shortcut_at(catalog: str, path: str) -> tuple[dict, str] | None:
    """(shortcut, rest of the path inside it) when `path` is in a Files shortcut of `catalog`."""
    path = _norm(path)
    best = None
    for s in list_for(catalog, "files"):
        if path == s["path"] or path.startswith(s["path"] + "/"):
            if best is None or len(s["path"]) > len(best["path"]):
                best = s
    if best is None:
        return None
    return best, path[len(best["path"]):].lstrip("/")


async def resolve(user, pid: str, catalog: str, path: str, write: bool = False) -> tuple[str, str, str]:
    """Where a Files path really is: (workspace id, lakehouse, path). Shortcuts are read-only;
    an internal one needs read access to its source lakehouse (the reader's own access, as in
    Fabric); an external one is mounted in this lakehouse's own Files, so the path stays."""
    if not write:
        from . import dataroles                       # (a reader: only their data access roles' folders)
        await dataroles.check_files(user, pid, catalog, "Files/" + _norm(path), folder=True)
    hit = files_shortcut_at(catalog, path)
    if hit is None:
        return pid, catalog, _norm(path)
    sc, rest = hit
    if write:
        raise ApiError(f"Files/{sc['path']} is a shortcut (read-only): write to its source instead.")
    src = sc["source"]
    if "lakehouse" not in src:                                     # external: a SeaweedFS mount
        return pid, catalog, _norm(path)
    from . import lakefiles, nbstore
    spid = lakefiles.project_of(src["lakehouse"])
    if spid is None:
        raise ApiError(f"The shortcut's source lakehouse {src['lakehouse']!r} no longer exists.")
    if not (await nbstore.access(user, spid))[0]:
        raise ApiError(f"You can't read {src['lakehouse']} (the source of Files/{sc['path']}).")
    out = "/".join(p for p in (src.get("path", ""), rest) if p)
    from . import dataroles
    await dataroles.check_files(user, spid, src["lakehouse"], "Files/" + out, folder=True)
    return spid, src["lakehouse"], out


def decorate(catalog: str, folder: str, entries: list[dict], listed_from: str | None = None) -> list[dict]:
    """A listing as the lakehouse shows it: internal shortcuts appear as folders in their parent,
    folders that are shortcuts carry where they point, and a listing read from a shortcut's
    source gets paths in this lakehouse's terms."""
    folder = _norm(folder)
    if listed_from is not None:                    # entries are the source's: re-root their paths
        for e in entries:
            e["path"] = "/".join(p for p in (folder, e["name"]) if p)
    names = {e["name"] for e in entries}
    for s in list_for(catalog, "files"):
        parent, _, name = s["path"].rpartition("/")
        if parent != folder:
            continue
        label = (f"{s['source']['lakehouse']}/Files/{s['source'].get('path', '')}".rstrip("/")
                 if "lakehouse" in s["source"] else
                 f"s3://{s['source']['bucket']}/{s['source'].get('prefix', '')}".rstrip("/"))
        if name not in names:
            entries.append({"name": name, "path": s["path"], "dir": True, "size": 0, "modified": None})
        for e in entries:
            if e["name"] == name:
                e["dir"], e["shortcut"] = True, label
    return sorted(entries, key=lambda f: (not f["dir"], f["name"].lower()))


def read_prefixes(catalog: str) -> list[tuple[str, str]]:
    """(shortcut path, source lakehouse) of the internal Files shortcuts, for Files credentials."""
    return [(s["path"], s["source"]["lakehouse"]) for s in list_for(catalog, "files") if "lakehouse" in s["source"]]


async def create_files_internal(user, pid: str, catalog: str, path: str, src_lakehouse: str, src_path: str = ""):
    from . import lakefiles, nbstore
    path, src_path = _norm(path), _norm(src_path)
    if not path:
        raise ApiError("Give the shortcut a folder name.")
    await _check_free(pid, catalog, path)
    spid = lakefiles.project_of(src_lakehouse)
    if spid is None:
        raise ApiError(f"No lakehouse {src_lakehouse!r}.")
    if src_lakehouse == catalog:
        raise ApiError("Point the shortcut at another lakehouse (within one, use the folder itself).")
    if not (await nbstore.access(user, spid))[0]:
        raise ApiError(f"You can't read {src_lakehouse}.")
    _record(catalog, "files", path, {"lakehouse": src_lakehouse, "path": src_path}, getattr(user, "username", "") or "")


async def _check_free(pid, catalog, path):
    from . import lakefiles
    if files_shortcut_at(catalog, path):
        raise ApiError(f"Files/{path} is already in a shortcut.")
    if any(s["path"].startswith(path + "/") for s in list_for(catalog, "files")):
        raise ApiError(f"Files/{path} contains a shortcut already.")
    parent, _, name = path.rpartition("/")
    if any(e["name"] == name for e in await lakefiles.listing(pid, catalog, parent)):
        raise ApiError(f"Files/{path} already exists; pick a new folder name for the shortcut.")


# External (S3 through a connection): SeaweedFS remote storage, mounted into the lakehouse's Files
def _remote_name(pid: str, connection: str) -> str:
    return "c" + pid.replace("-", "")[-10:] + re.sub(r"[^a-z0-9]", "", connection)[:20]


_SHELL_SAFE = re.compile(r"^[A-Za-z0-9 ._/:=+-]+$")
_SAFE_SEGMENT = re.compile(r"^[A-Za-z0-9._-]{1,200}$")


def _shell_word(v: str, what: str) -> str:
    """A value that goes into a `weed shell` command: one word, no spaces or line breaks
    (the shell runs as SeaweedFS's admin, so anything else could be a second command)."""
    if not v or not re.fullmatch(r"[A-Za-z0-9._/:=+-]{1,1024}", v) or ".." in v.split("/"):
        raise ApiError(f"{what} contains characters a bucket shortcut can't use (letters, digits, . _ - / only).")
    return v


async def _weed(*commands: str) -> str:
    """Run `weed shell` commands against the platform's SeaweedFS (Studio's image has the binary).
    Every command is one line of shell-safe words (see _shell_word)."""
    for c in commands:
        if not _SHELL_SAFE.fullmatch(c):
            raise ApiError("refusing an unsafe storage command")
    import asyncio
    import os
    master = os.environ.get("SEAWEED_MASTER", "seaweed-master:9333")
    filer = os.environ.get("SEAWEED_FILER", "seaweed-filer:8888")
    p = await asyncio.create_subprocess_exec(
        "weed", "shell", f"-master={master}", f"-filer={filer}",
        stdin=asyncio.subprocess.PIPE, stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.STDOUT)
    out, _ = await asyncio.wait_for(p.communicate(("\n".join(commands) + "\nexit\n").encode()), timeout=300)
    text = out.decode(errors="replace")
    low = text.lower()
    if p.returncode or "error" in low or "failed" in low:
        raise ApiError("SeaweedFS: " + " ".join(text.split())[-400:])
    return text


def _check_remote_reachable(host: str, port: int) -> str | None:
    """SeaweedFS fetches a mounted bucket's files itself. A bucket on a private address (a MinIO on the
    LAN) needs a gateway entry for host:port, and SeaweedFS must be allowed to fetch from private
    addresses at all (SEAWEED_REMOTE_ALLOW_PRIVATE, its SSRF guard). Say so now rather than fail on the first read."""
    import ipaddress
    import socket
    from . import gateway
    from .connections import is_test_host
    if is_test_host(host) and gateway.private_s3():
        return None                                      # the test fixture
    try:
        addrs = sorted({ipaddress.ip_address(a[4][0].split("%")[0]) for a in socket.getaddrinfo(host, None)}, key=lambda a: (a.version, str(a)))
    except socket.gaierror:
        raise ApiError(f"Can't resolve {host!r}.")
    gateway.check(host, port, list(addrs), "a bucket")
    if not all(a.is_global for a in addrs) and not gateway.private_s3():
        raise ApiError(f"{host} is on a private network. Shortcuts to S3 on a private address also need the storage servers "
                       "to fetch from private addresses: SEAWEED_REMOTE_ALLOW_PRIVATE=true in the platform's .env, then "
                       "redeploy storage (a platform admin; see Configuration → Gateway).")
    return str(addrs[0])          # the address that was checked (a plain-http bucket is mounted at it: create_files_external)


async def create_files_external(user, pid: str, catalog: str, path: str, connection: str, bucket: str, prefix: str = ""):
    from . import connections as cn, lakefiles
    path = _norm(path)
    if not path:
        raise ApiError("Give the shortcut a folder name.")
    if not re.match(r"^[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]$", bucket or ""):
        raise ApiError("Bucket names: lowercase letters, digits, dots and hyphens.")
    prefix = _norm(prefix)
    await _check_free(pid, catalog, path)
    c = cn.get(pid, connection, with_secret=True)
    if c["kind"] != "s3":
        raise ApiError(f"{connection} isn't an S3 connection.")
    addr = _check_remote_reachable(c["host"], c["port"])
    if not all(_SAFE_SEGMENT.match(p) for p in path.split("/")):
        raise ApiError("A bucket shortcut's folder name: letters, digits, . _ - (no spaces).")
    if prefix and not all(_SAFE_SEGMENT.match(p) for p in prefix.split("/")):
        raise ApiError("Bucket prefix: letters, digits, . _ - and / only.")
    rname = _remote_name(pid, connection)
    endpoint = cn.s3_endpoint(c)
    if addr and endpoint.startswith("http://"):
        # a bucket over plain http, on your network or the internet: the storage servers get the address that was checked,
        # not the name, so DNS can't send them elsewhere later (https keeps the name: its certificate is checked)
        endpoint = cn.s3_endpoint({**c, "host": f"[{addr}]" if ":" in addr else addr})
    await _weed(f"remote.configure -name={_shell_word(rname, 'name')} -type=s3"
                f" -s3.access_key={_shell_word(c['username'], 'The access key')}"
                f" -s3.secret_key={_shell_word(c['password'], 'The secret key')}"
                f" -s3.endpoint={_shell_word(endpoint, 'The endpoint')}"
                f" -s3.region={_shell_word(c['database'] or 'us-east-1', 'The region')}"
                + (" -s3.force_path_style" if cn.s3_path_style(c) else ""))
    folder = _shell_word(lakefiles.lakehouse_prefix(pid, catalog) + "/Files/" + path, "The folder")
    await _weed(f"remote.mount -dir={folder} -remote={rname}/{_shell_word(bucket, 'The bucket')}"
                + (f"/{_shell_word(prefix, 'The prefix')}" if prefix else ""))
    _record(catalog, "files", path, {"connection": connection, "bucket": bucket, "prefix": prefix},
            getattr(user, "username", "") or "")


async def sync_external(pid: str, catalog: str, path: str):
    """Pick up files added to / removed from the bucket since the mount (or the last sync)."""
    from . import lakefiles
    await _weed("remote.meta.sync -dir=" + _shell_word(f"{lakefiles.lakehouse_prefix(pid, catalog)}/Files/{_norm(path)}", "The folder"))


async def remove_files(pid: str, catalog: str, path: str):
    """Remove a Files shortcut (never the source's data)."""
    from . import lakefiles
    lakefiles.lakehouse_key(pid, catalog)             # the lakehouse must be this workspace's
    sc = get(catalog, "files", _norm(path))
    if sc is None:
        raise ApiError("No shortcut there.")
    if "lakehouse" not in sc["source"]:
        folder = _shell_word(lakefiles.lakehouse_prefix(pid, catalog) + "/Files/" + sc["path"], "The folder")
        await _weed(f"remote.unmount -dir={folder}")
        forget(catalog, "files", sc["path"])
        await lakefiles.delete(pid, catalog, sc["path"])     # the empty mount point (the bucket is untouched)
        return
    forget(catalog, "files", sc["path"])


async def sync_all_external():
    """Background: keep mounted buckets' listings fresh (if the bucket's address is still one it may reach)."""
    from . import connections as cn, lakefiles
    for s in [r for r in db.q("select * from shortcuts where kind='files'") if '"connection"' in r["source"]]:
        pid = lakefiles.project_of(s["catalog"])
        if pid:
            try:
                c = cn.get(pid, json.loads(s["source"])["connection"], with_secret=False)
                await asyncio.to_thread(_check_remote_reachable, c["host"], c["port"])
                await sync_external(pid, s["catalog"], s["path"])
            except Exception as e:
                print(f"studio: syncing shortcut {s['catalog']}/Files/{s['path']} failed: {e}", flush=True)


# ── the workspace's Shortcuts page: what each points at, and whether it still works ──────────
# (Fabric shows shortcuts in the lakehouse explorer only; Studio gathers a workspace's in one item, as WWI's department
#  workspaces have dozens, and says which no longer work and why.)
STATES = {                     # state -> (label, what to do)
    "ok": ("OK", ""),
    "stale": ("Stale", "Its source's columns changed: Heal makes it again with the columns the source has now."),
    "unshared": ("Not shared", "Its source's workspace no longer shares the table with this one: ask them to share it again, or remove the shortcut."),
    "unreadable": ("Not readable", "You can't read its source: ask that workspace for access, or remove the shortcut."),
    "gone": ("Source gone", "What it points at no longer exists: remove the shortcut."),
    "missing": ("Broken", "The shortcut itself is gone from the catalog (dropped outside Studio): remove it here."),
    "unknown": ("Unknown", "It couldn't be checked just now: Check now tries again."),
}
HEALTH_FOR = 600               # seconds a person's check of a workspace's shortcuts is kept
CHECK_TIMEOUT = 5.0            # seconds per shortcut
CHECK_AT_ONCE = 8
_health: dict = {}             # (sub, pid) -> (at, {key: {"state", "note"}})


def key_of(s: dict) -> str:
    """"<lakehouse>:<table|files>:<path>": a shortcut's key (its item ref is "shortcut:" + this)."""
    return f"{s['catalog']}:{s['kind']}:{s['path']}"


def forget_health(pid: str | None = None, key: str | None = None):
    """Checks to make again: of a workspace (None: all), or only of one of its shortcuts."""
    for k in [k for k in _health if pid is None or k[1] == pid]:
        if key is None:
            _health.pop(k, None)
        else:
            _health[k][1].pop(key, None)


def describe(pid: str, s: dict, ws_names: dict | None = None) -> dict:
    """A shortcut as lists show it: its name, where it opens (the lakehouse's table or Files), a one-line detail, and where it
    points (source workspace, lakehouse, table or folder; or an S3 bucket) with the group it's listed under."""
    from . import lakefiles
    lh, src = s["catalog"], s["source"] or {}
    names = ws_names or {}
    if s["kind"] == "table":
        sch, _, t = s["path"].partition(".")
        slh, _, rest = (src.get("table") or "").partition(".")
        spid = lakefiles.project_of(slh) if slh else None
        to = {"workspace": names.get(spid, "this workspace" if spid == pid else "(gone)" if spid is None else spid),
              "lakehouse": slh, "what": rest, "pid": spid}
        here, url = f"{lh} › {s['path']}", f"/w/{pid}/lh/{lh}?schema={sch}&table={t}"
        detail = f"{lh}.{s['path']} → {src.get('table')}"
    else:
        url, here = f"/w/{pid}/lh/{lh}?pane=files", f"{lh}/Files/{s['path']}"
        if "lakehouse" in src:
            spid = lakefiles.project_of(src["lakehouse"])
            to = {"workspace": names.get(spid, "this workspace" if spid == pid else "(gone)" if spid is None else spid),
                  "lakehouse": src["lakehouse"], "what": f"Files/{src.get('path', '')}".rstrip("/"), "pid": spid}
            dest = f"{src['lakehouse']}/Files/{src.get('path', '')}"
        else:
            to = {"workspace": f"S3 · {src.get('connection', '')}", "lakehouse": src.get("bucket", ""),
                  "what": src.get("prefix", "") or "(the whole bucket)", "pid": None, "s3": True}
            dest = f"s3://{src.get('bucket', '')}/{src.get('prefix', '')}"
        detail = f"{lh}/Files/{s['path']} → {dest.rstrip('/')}"
    return {"key": key_of(s), "ref": "shortcut:" + key_of(s), "name": s["path"].rsplit("/", 1)[-1].rsplit(".", 1)[-1],
            "kind": s["kind"], "lakehouse": lh, "path": s["path"], "here": here, "url": url, "detail": detail, "to": to,
            "group": f"{to['workspace']} › {to['lakehouse']}", "created_by": s.get("created_by") or "", "created_at": s.get("created_at")}


def of_lakehouses(catalogs) -> list[dict]:
    return [s for c in catalogs for s in list_for(c)]


async def _get(h, user, path: str, params: dict | None = None) -> tuple[int, dict | None]:
    """A catalog read as this person: (status, body). 404 and 403 are answers here, not errors."""
    from . import config
    r = await h.get(f"{config.LAKEKEEPER}/catalog/v1{path}", headers={"Authorization": f"Bearer {user.token}"}, params=params)
    try:
        body = r.json() if r.status_code < 300 and r.content else None
    except ValueError:
        body = None
    return r.status_code, body


def _columns(meta: dict, view: bool) -> list[str] | None:
    """The column names of a view's current version, or of a table's current schema (Iceberg REST metadata)."""
    meta = (meta or {}).get("metadata") or {}
    if view:
        cur = next((v for v in meta.get("versions", []) if v.get("version-id") == meta.get("current-version-id")), None)
        sid = (cur or {}).get("schema-id")
    else:
        sid = meta.get("current-schema-id")
    sch = next((x for x in meta.get("schemas", []) if x.get("schema-id") == sid), None)
    return None if sch is None else [f.get("name", "").lower() for f in sch.get("fields", [])]


def _enc(x: str) -> str:
    import urllib.parse
    return urllib.parse.quote(x, safe="")


async def _check_one(h, user, pid: str, s: dict, shared: set, ws_names: dict) -> dict:
    """One shortcut's state, as `user` reads it (shortcuts are SECURITY INVOKER: each reader's own access counts)."""
    from . import lakefiles
    src = s["source"] or {}
    if s["kind"] == "files":
        if "lakehouse" not in src:                                     # an S3 bucket, through a connection of this workspace
            from . import connections as cn
            if src.get("connection") not in {c["name"] for c in cn.list_for(pid)}:
                return {"state": "gone", "note": f"Its connection {src.get('connection')} was deleted."}
            return {"state": "ok", "note": "An S3 bucket, mounted: everyone who can read this lakehouse reads it."}
        spid = lakefiles.project_of(src["lakehouse"])
        if spid is None:
            return {"state": "gone", "note": f"The lakehouse {src['lakehouse']} no longer exists."}
        from . import nbstore
        if not (await nbstore.access(user, spid))[0]:
            return {"state": "unreadable", "note": f"You can't read {src['lakehouse']} ({ws_names.get(spid, 'another workspace')})."}
        return {"state": "ok", "note": ""}
    parts = (src.get("table") or "").split(".")
    if len(parts) != 3:
        return {"state": "unknown", "note": "Its source isn't recorded as <lakehouse>.<schema>.<table>."}
    slh, ssch, stab = parts
    spid = lakefiles.project_of(slh)
    if spid is None:
        return {"state": "gone", "note": f"The lakehouse {slh} no longer exists."}
    sch, _, name = s["path"].partition(".")
    vs, view = await _get(h, user, f"/{_warehouse(s['catalog'])}/namespaces/{_enc(sch)}/views/{_enc(name)}")
    if vs == 404:
        return {"state": "missing", "note": f"{s['catalog']}.{s['path']} isn't in the catalog any more."}
    if vs >= 400:
        return {"state": "unknown", "note": f"Reading the shortcut: {vs}."}
    swh = _warehouse(slh)
    ts, table = await _get(h, user, f"/{swh}/namespaces/{_enc(ssch)}/tables/{_enc(stab)}", {"snapshots": "refs"})
    is_view = False
    if ts == 404:                                                      # (a shortcut to a view, or to another shortcut)
        ts, table = await _get(h, user, f"/{swh}/namespaces/{_enc(ssch)}/views/{_enc(stab)}")
        is_view = True
    other = spid != pid
    ws = ws_names.get(spid, "its workspace")
    if ts in (401, 403) or (ts == 404 and other and src["table"].lower() not in shared):
        if other and src["table"].lower() not in shared:
            return {"state": "unshared", "note": f"{ws} doesn't share {src['table']} with this workspace (any more)."}
        return {"state": "unreadable", "note": f"You can't read {src['table']}."}
    if ts == 404:
        return {"state": "gone", "note": f"{src['table']} no longer exists."}
    if ts >= 400:
        return {"state": "unknown", "note": f"Reading {src['table']}: {ts}."}
    have, now = _columns(view, True), _columns(table, is_view)
    if have is not None and now is not None and have != now:
        added, dropped = [c for c in now if c not in have], [c for c in have if c not in now]
        what = "; ".join(x for x in (("new: " + ", ".join(added[:5])) if added else "", ("gone: " + ", ".join(dropped[:5])) if dropped else "") if x)
        return {"state": "stale", "note": f"{src['table']} has other columns now ({what or 'in another order'})."}
    if other and src["table"].lower() not in shared:
        return {"state": "ok", "note": f"Not shared with this workspace: only people who can read {ws} see its rows."}
    return {"state": "ok", "note": ""}


async def check(user, pid: str, rows: list[dict], fresh: bool = False) -> dict[str, dict]:
    """{key: {"state", "note"}} of these shortcuts of a workspace, as `user` reads them: kept HEALTH_FOR seconds per person and
    workspace (fresh: check again); CHECK_AT_ONCE at a time, at most CHECK_TIMEOUT seconds each (then "unknown")."""
    import httpx
    from . import datagov, sharing
    k = (user.sub, pid)
    at, got = _health.get(k, (0, {}))
    if fresh or time.time() - at >= HEALTH_FOR:
        at, got = time.time(), {}
    todo = [s for s in rows if key_of(s) not in got]                  # (only what isn't known yet: one healed, one new)
    if not todo:
        return {key_of(s): got[key_of(s)] for s in rows}
    shared = {f"{r['catalog']}.{r['schema_name']}.{r['table_name']}".lower() for r in sharing.shared_with(pid)}
    ws_names = await datagov.workspace_names()
    gate = asyncio.Semaphore(CHECK_AT_ONCE)
    async with httpx.AsyncClient(timeout=CHECK_TIMEOUT) as h:
        async def one(s):
            async with gate:
                try:
                    return key_of(s), await asyncio.wait_for(_check_one(h, user, pid, s, shared, ws_names), CHECK_TIMEOUT)
                except asyncio.TimeoutError:
                    return key_of(s), {"state": "unknown", "note": f"No answer within {int(CHECK_TIMEOUT)} seconds."}
                except Exception as e:                                 # noqa: BLE001 — one shortcut doesn't hide the others
                    return key_of(s), {"state": "unknown", "note": str(e)[:200]}
        got = {**got, **dict(await asyncio.gather(*(one(s) for s in todo)))}
    for x in [x for x, (a, _) in _health.items() if time.time() - a > HEALTH_FOR]:
        _health.pop(x, None)
    _health[k] = (at, got)
    return {key_of(s): got[key_of(s)] for s in rows}


def cached(user, pid: str) -> dict[str, dict]:
    """What the last check (still fresh) found, without checking: the page shows it at once."""
    at, got = _health.get((user.sub, pid), (0, {}))
    return got if time.time() - at < HEALTH_FOR else {}


async def heal(user, pid: str, key: str) -> str:
    """The Shortcuts page's Heal: make a table shortcut again from its source's columns now. Returns its name."""
    catalog, kind, path = (key.split(":", 2) + ["", ""])[:3]
    if not db.q("select 1 from lakehouses where catalog=? and project_id=?", catalog, pid) or kind != "table" or not get(catalog, kind, path):
        raise ApiError("No such table shortcut in this workspace.")
    schema, _, name = path.partition(".")
    try:
        ok = await remake(catalog, schema, name, user)
    except ApiError:
        raise
    except Exception as e:                                             # noqa: BLE001
        raise ApiError(f"Couldn't make {catalog}.{path} again: {e}") from None
    if not ok:
        raise ApiError(f"Couldn't make {catalog}.{path} again.")
    return f"{catalog}.{path}"
