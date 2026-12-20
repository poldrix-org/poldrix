"""SQL databases (Fabric: SQL database; mirrored into a lakehouse).

One Postgres for the platform (compose `sqldb`: 256 MB, wal_level=logical); each "SQL database" item is a database there,
owned by a role of its own (NOLOGIN), with a read-only role next to it. People connect with a login role of their own, made
when they ask for it (Connect: the password is shown once; asking again gives a new one): contributors and up get the owner
role (tables, data), viewers the read-only one, readers none. The host is reachable from notebooks and pipeline runs
(`sqldb:5432`), not from outside.

Studio itself:
- makes databases and roles as the superuser, which pg_hba (deploy/sqldb-hba.conf) admits from Studio's own network only, and
  never runs anybody's SQL on that connection;
- runs the SQL editor's statements (and query_sql_database's) on the person's own editor login of the database
  (`<db>_e<hash of their sub>`, no superuser, made on first use, password sealed in Studio's database, given to nobody): what a
  person may do there is what their level may do, whatever the SQL says. Never on a login shared by people: Postgres lets any
  login change its own password (a DO block can `SET ROLE NONE` first), so a shared one could be taken over and kept after its
  taker lost their role. An editor login is one person's, follows their level (members_changed drops it when it changes) and
  is let in from Studio's network only (pg_hba); a password changed from inside is set again by Studio on the next use.

Each database is watched: over MAX_BYTES its people's logins pause (Studio's editor still works, to delete rows or drop tables
and VACUUM) until it's smaller again. Deleting one keeps it in the recycle bin (every login off) for the usual days; purging
drops the database, its slots and roles, its mirror and its connection. "Mirror it" makes a mirror pipeline: everything first, then
every 5 minutes only the rows that changed. Its runs read rows on a read-only login of the database, without REPLICATION (on a
shared server a replication login, whose password a workspace connection holds, could take a base backup of every database;
physical replication is refused by pg_hba too). Studio keeps the replication slot with its own login and tells a run, which
proves it's that run, the keys that changed (changes). The publication lists the tables with a primary key only.
"""
import asyncio
import hashlib
import os
import re
import secrets
import time

from psycopg import sql as S

from . import crypto, db
from .services import ApiError, Forbidden

HOST, PORT = os.environ.get("SQLDB_HOST", "sqldb"), int(os.environ.get("SQLDB_PORT", "5432"))
ADMIN = os.environ.get("SQLDB_ADMIN_USER", "sqldb")
MAX_BYTES = int(os.environ.get("SQLDB_MAX_BYTES", str(2 * 2**30)))
MAX_ROWS = 1000
QUERY_SECONDS = 30
NAME_RE = re.compile(r"^[A-Za-z][A-Za-z0-9 _-]{0,59}$")
WRITERS = ("admin", "member", "contributor")

SCHEMA = """
create table if not exists sql_databases (id integer primary key autoincrement, project_id text, name text, dbname text unique,
  created_by text, created_at real, deleted_at real, read_only integer default 0, bytes integer default 0, checked real);
create unique index if not exists ux_sql_databases_live on sql_databases(project_id, name) where deleted_at is null;
create table if not exists sqldb_logins (db_id integer, sub text, role text, level text, created_at real, primary key (db_id, sub));
create table if not exists sqldb_editors (db_id integer, sub text, role text, level text, secret text, created_at real, primary key (db_id, sub));
"""


def init():
    with db.conn() as c:
        c.executescript(SCHEMA)


def _password() -> str:
    return os.environ.get("SQLDB_ADMIN_PASSWORD", "")


def _connect(dbname: str = "sqldb", autocommit: bool = True, user: str = "", password: str = ""):
    """As the superuser (no user): search_path pg_catalog only, as a startup option, which ALTER DATABASE / ROLE settings don't
    override. Workspaces own their databases and its public schema: a function or operator they put there must never be what a
    superuser's query resolves to. And time limits, so a lock or a huge job doesn't hold a Studio thread."""
    import psycopg
    opts = {} if user else {"options": "-c search_path=pg_catalog,pg_temp -c statement_timeout=150000 -c lock_timeout=5000"}
    return psycopg.connect(host=HOST, port=PORT, user=user or ADMIN, password=password or _password(), dbname=dbname,
                           autocommit=autocommit, connect_timeout=10, **opts)


def _q(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


def _lit(s: str) -> str:
    return "'" + s.replace("'", "''") + "'"


async def _admin(sql_list: list, dbname: str = "sqldb"):
    """Statements as the superuser (Studio's own: databases and roles), one at a time, autocommit. Never anybody's SQL."""
    def go():
        with _connect(dbname) as c:
            for s in sql_list:
                c.execute(s)
    await asyncio.to_thread(go)


async def _rows_admin(sql: str, args=(), dbname: str = "sqldb"):
    def go():
        with _connect(dbname) as c:
            return c.execute(sql, args).fetchall()
    return await asyncio.to_thread(go)


async def server_setup():
    """Once at start: the maintenance databases closed to everyone but Studio (no listing of workspaces' names through them)."""
    await _admin(["REVOKE CONNECT, TEMPORARY ON DATABASE postgres FROM PUBLIC", "REVOKE CONNECT, TEMPORARY ON DATABASE sqldb FROM PUBLIC",
                  "REVOKE CONNECT, TEMPORARY ON DATABASE template1 FROM PUBLIC"])


def _row(r: dict) -> dict:
    return {**r, "owner": f"{r['dbname']}_owner", "reader": f"{r['dbname']}_read",
            "repl": f"{r['dbname']}_repl"}


def get(pid: str, ref) -> dict:
    r = db.q("select * from sql_databases where project_id=? and (id=? or name=? collate nocase) and deleted_at is null", pid, str(ref), str(ref))
    if not r:
        raise ApiError("No such SQL database in this workspace.")
    return _row(r[0])


def list_for(pid: str) -> list[dict]:
    return [_row(r) for r in db.q("select * from sql_databases where project_id=? and deleted_at is null order by name collate nocase", pid)]


async def _role(user, pid: str) -> str:
    from . import dataroles
    return await dataroles.role_of(user, pid)


def _level_of(role: str) -> str:
    return "owner" if role in WRITERS else "read" if role == "viewer" else ""


async def _level(user, pid: str) -> str:
    """owner (contributors and up), read (viewers), or "" (readers, people without a role)."""
    return _level_of(await _role(user, pid))


# ── making and removing ───────────────────────────────────────────────────
async def create(user, pid: str, name: str) -> dict:
    if await _role(user, pid) not in WRITERS:
        raise ApiError("Contributors and up make SQL databases.")
    name = " ".join((name or "").split())
    if not NAME_RE.match(name):
        raise ApiError("A name: letters, digits, spaces, - and _, up to 60, starting with a letter.")
    if db.q("select 1 from sql_databases where project_id=? and name=? collate nocase and deleted_at is null", pid, name):
        raise ApiError(f"There's a SQL database called {name} already.")
    slug = re.sub(r"[^a-z0-9]+", "_", name.lower()).strip("_")[:30] or "db"
    dbname = f"db_{secrets.token_hex(3)}_{slug}"
    did = db.x("insert into sql_databases (project_id, name, dbname, created_by, created_at) values (?,?,?,?,?)", pid, name, dbname, user.username, time.time())
    try:
        own, read = dbname + "_owner", dbname + "_read"
        await _admin([f"CREATE ROLE {_q(own)} NOLOGIN", f"CREATE ROLE {_q(read)} NOLOGIN",
                      f"CREATE DATABASE {_q(dbname)} OWNER {_q(own)}",
                      f"REVOKE ALL ON DATABASE {_q(dbname)} FROM PUBLIC", f"GRANT CONNECT, TEMPORARY ON DATABASE {_q(dbname)} TO {_q(own)}",
                      f"GRANT CONNECT ON DATABASE {_q(dbname)} TO {_q(read)}"])
        await _admin([f"ALTER SCHEMA public OWNER TO {_q(own)}", "REVOKE ALL ON SCHEMA public FROM PUBLIC", f"GRANT USAGE ON SCHEMA public TO {_q(read)}",
                      f"ALTER DEFAULT PRIVILEGES FOR ROLE {_q(own)} IN SCHEMA public GRANT SELECT ON TABLES TO {_q(read)}",
                      f"ALTER DEFAULT PRIVILEGES FOR ROLE {_q(own)} GRANT USAGE ON SCHEMAS TO {_q(read)}"], dbname)
    except Exception:
        db.x("delete from sql_databases where id=?", did)        # (and whatever was made: half a database helps nobody)
        await _drop_everything(dbname, [])
        raise
    return _row(db.q("select * from sql_databases where id=?", did)[0])


def _login_name(d: dict, sub: str) -> str:
    """One per person and database, from their (unique) sub: no two people share one."""
    return f"{d['dbname'][:38]}_u{hashlib.sha256(sub.encode()).hexdigest()[:20]}"


def _editor_name(d: dict, sub: str) -> str:
    """The person's editor login (Studio's SQL editor runs their statements on it): theirs alone, like _login_name, and named
    so pg_hba (deploy/sqldb-hba.conf: `_e` and 20 hex digits at the end) lets it in from Studio's network only."""
    return f"{d['dbname'][:38]}_e{hashlib.sha256(sub.encode()).hexdigest()[:20]}"


async def credentials(user, pid: str, ref) -> dict:
    """The person's own login (made, or given a new password): shown once."""
    d = get(pid, ref)
    level = await _level(user, pid)
    if not level:
        raise Forbidden("Readers don't connect to SQL databases; viewers read, contributors and up change them.")
    if d["read_only"]:
        raise ApiError(f"This database is full (over {MAX_BYTES // 2**30} GB): logins are paused until it's smaller. Delete rows or drop tables in Studio's SQL editor, then VACUUM there.")
    login, pw = _login_name(d, user.sub), secrets.token_urlsafe(24)
    grant, other = (d["owner"], d["reader"]) if level == "owner" else (d["reader"], d["owner"])

    def go():
        with _connect() as c:
            if not c.execute("select 1 from pg_roles where rolname=%s", (login,)).fetchone():
                c.execute(S.SQL("CREATE ROLE {} LOGIN PASSWORD {} CONNECTION LIMIT 10").format(S.Identifier(login), S.Literal(pw)))
            else:
                c.execute(S.SQL("ALTER ROLE {} LOGIN PASSWORD {}").format(S.Identifier(login), S.Literal(pw)))
            c.execute(f"GRANT {_q(grant)} TO {_q(login)}")
            c.execute(f"REVOKE {_q(other)} FROM {_q(login)}")
            c.execute(f"ALTER ROLE {_q(login)} SET role TO {_q(grant)}")      # (what they make belongs to the database's owner role)
    await asyncio.to_thread(go)
    if db.q("select 1 from sqldb_logins where db_id=? and sub=?", d["id"], user.sub):
        db.x("update sqldb_logins set role=?, level=? where db_id=? and sub=?", login, level, d["id"], user.sub)
    else:
        db.x("insert into sqldb_logins values (?,?,?,?,?)", d["id"], user.sub, login, level, time.time())
    return {"host": HOST, "port": PORT, "database": d["dbname"], "user": login, "password": pw, "level": level,
            "url": f"postgresql://{login}:{pw}@{HOST}:{PORT}/{d['dbname']}",
            "reach": "from notebooks and pipeline runs on the platform (not from outside)"}


def _kill(role: str) -> str:
    return f"SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE usename = {_lit(role)}"


def _kill_any(roles: list[str]) -> str:
    return f"SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE usename IN ({', '.join(_lit(r) for r in roles)})"


async def _drop_login(d: dict, role: str):
    """A login gone for good: what it owns goes to the database's owner first (DROP ROLE refuses otherwise)."""
    await _admin([f"ALTER ROLE {_q(role)} NOLOGIN", _kill(role)])
    try:
        await _admin([f"REASSIGN OWNED BY {_q(role)} TO {_q(d['owner'])}", f"DROP OWNED BY {_q(role)}"], d["dbname"])
    except Exception:                                # noqa: BLE001 — the database may be gone already
        pass
    await _admin([f"DROP ROLE IF EXISTS {_q(role)}"])


async def members_changed(pid: str):
    """Logins follow the workspace: who left, or became a reader, loses theirs; a changed role changes what it may do (and ends
    the sessions it had). One that fails is tried again by the loop (every 5 minutes)."""
    from . import dataroles
    dataroles.forget_roles(pid)
    roles = await dataroles.workspace_roles(pid)
    idents = {r["sa_user_id"] for r in db.q("select sa_user_id from identities where project_id=?", pid)}
    for d in [_row(r) for r in db.q("select * from sql_databases where project_id=?", pid)]:   # (deleted ones too: a restore finds them right)
        for lg in db.q("select * from sqldb_logins where db_id=?", d["id"]):
            level = "owner" if lg["sub"] in idents else _level_of(roles.get(f"oidc~{lg['sub']}", ""))
            if level == lg["level"]:
                continue
            try:
                if not level:
                    await _drop_login(d, lg["role"])
                    db.x("delete from sqldb_logins where db_id=? and sub=?", d["id"], lg["sub"])
                else:
                    grant, other = (d["owner"], d["reader"]) if level == "owner" else (d["reader"], d["owner"])
                    await _admin([f"GRANT {_q(grant)} TO {_q(lg['role'])}", f"REVOKE {_q(other)} FROM {_q(lg['role'])}",
                                  f"ALTER ROLE {_q(lg['role'])} SET role TO {_q(grant)}", _kill(lg["role"])])
                    db.x("update sqldb_logins set level=? where db_id=? and sub=?", level, d["id"], lg["sub"])
            except Exception as e:                   # noqa: BLE001
                print(f"studio: SQL database login {lg['role']}: {e!r}"[:300], flush=True)
        for ed in db.q("select * from sqldb_editors where db_id=?", d["id"]):
            level = "owner" if ed["sub"] in idents else _level_of(roles.get(f"oidc~{ed['sub']}", ""))
            if level == ed["level"]:
                continue
            try:                                     # (a changed level: the editor login goes; the next use makes it again)
                await _drop_login(d, ed["role"])
                db.x("delete from sqldb_editors where db_id=? and sub=?", d["id"], ed["sub"])
            except Exception as e:                   # noqa: BLE001
                print(f"studio: SQL database editor login {ed['role']}: {e!r}"[:300], flush=True)


async def _logins_off(d: dict, on: bool = False, editors: bool = True):
    """Every login of the database (people's, the mirror's, and with editors the editor's) off and disconnected; or back on
    (on=True: people's per their role again, via members_changed after). A full database keeps its editor logins (editors=False):
    Studio's editor is how its people delete rows and VACUUM."""
    eds = [r["role"] for r in db.q("select role from sqldb_editors where db_id=?", d["id"])]
    roles = [lg["role"] for lg in db.q("select role from sqldb_logins where db_id=?", d["id"])] + [d["repl"]] + (eds if editors else [])
    have = {r[0] for r in await _rows_admin("SELECT rolname FROM pg_roles WHERE rolname = ANY(%s)", (roles,))}
    stmts = [f"ALTER ROLE {_q(r)} {'LOGIN' if on else 'NOLOGIN'}" for r in roles if r in have]
    if not on:
        keep = "" if editors or not eds else f" AND usename NOT IN ({', '.join(_lit(r) for r in eds)})"
        stmts.append(f"SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE datname = {_lit(d['dbname'])} AND usename <> {_lit(ADMIN)}{keep}")
    if stmts:
        await _admin(stmts)


async def delete(user, pid: str, ref) -> dict:
    """Into the recycle bin: logins off (and disconnected), the database kept until it's purged."""
    if await _role(user, pid) not in WRITERS:
        raise ApiError("Contributors and up delete SQL databases.")
    d = get(pid, ref)
    await _logins_off(d)
    db.x("update sql_databases set deleted_at=? where id=?", time.time(), d["id"])
    from . import recycle
    recycle.add(pid, "sqldb", f"sqldb:{d['id']}", d["name"], {"rows": {}}, user.username)
    return {"deleted": d["name"]}


async def workspace_off(pid: str, off: bool):
    """The workspace was deleted (off) or restored: its databases' logins with it."""
    try:
        for d in list_for(pid):
            await _logins_off(d, on=not off and not d["read_only"])
        if not off:
            await members_changed(pid)
    except Exception as e:                           # noqa: BLE001 — logged; the workspace goes regardless
        print(f"studio: SQL database logins of {pid}: {e!r}"[:300], flush=True)


async def restore(pid: str, did: int):
    d = db.q("select * from sql_databases where id=? and project_id=?", did, pid)
    if not d:
        raise ApiError("It's gone.")
    if db.q("select 1 from sql_databases where project_id=? and name=? collate nocase and deleted_at is null", pid, d[0]["name"]):
        raise ApiError(f"There's a SQL database called {d[0]['name']} again: delete or keep that one, this one can't come back under its name.")
    db.x("update sql_databases set deleted_at=null where id=?", did)
    if not d[0]["read_only"]:
        await _logins_off(_row(d[0]), on=True)
    await members_changed(pid)                        # (who left in between doesn't get theirs back)


async def _drop_everything(dbname: str, logins: list[str]):
    """The database, its slots and its roles, for good (what isn't there is skipped)."""
    stmts = [f"SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE datname = {_lit(dbname)} AND usename <> {_lit(ADMIN)}"]
    for _ in range(3):                                # (a mirror reconnecting in between: its slot is active, so again)
        try:
            await _admin([f"ALTER ROLE {_q(dbname + '_repl')} NOLOGIN"] if await _rows_admin("SELECT 1 FROM pg_roles WHERE rolname = %s", (dbname + "_repl",)) else [])
            await _admin(stmts)
            for (slot,) in await _rows_admin("SELECT slot_name FROM pg_replication_slots WHERE database = %s", (dbname,)):
                await _admin([f"SELECT pg_drop_replication_slot({_lit(slot)})"])
            break
        except Exception:                            # noqa: BLE001
            await asyncio.sleep(2)
    await _admin([f"DROP DATABASE IF EXISTS {_q(dbname)} WITH (FORCE)"])
    for role in [*logins, dbname + "_repl", dbname + "_read", dbname + "_owner"]:
        try:
            await _admin([f"DROP ROLE IF EXISTS {_q(role)}"])
        except Exception as e:                       # noqa: BLE001
            print(f"studio: dropping {role}: {e!r}"[:200], flush=True)


async def purge(did: int):
    """For good: the database, its slots and roles, its logins, its mirror pipeline and connection."""
    r = db.q("select * from sql_databases where id=?", did)
    if not r:
        return
    d = _row(r[0])
    await _drop_everything(d["dbname"], [lg["role"] for lg in db.q("select role from sqldb_logins where db_id=? union all "
                                                                    "select role from sqldb_editors where db_id=?", did, did)])
    from . import connections as cn, pipelines as pl
    for p in db.q("select id from pipelines where project_id=? and name=?", d["project_id"], f"Mirror of {d['name']}"):
        try:
            pl.delete(d["project_id"], p["id"])
        except Exception:                            # noqa: BLE001
            pass
    try:
        cn.delete(d["project_id"], _connection_name(d))
    except Exception:                                # noqa: BLE001
        pass
    db.x("delete from sqldb_logins where db_id=?", did)
    db.x("delete from sqldb_editors where db_id=?", did)
    db.x("delete from sql_databases where id=?", did)


# ── using it ──────────────────────────────────────────────────────────────
_EDITOR_LOCKS: dict = {}


async def _editor(d: dict, sub: str, level: str, fresh: bool = False) -> tuple[str, str]:
    """The person's editor login for their level: made on first use (or when their level changed, which dropped the old one),
    or given a new password (fresh: the sealed one stopped working, i.e. it was changed from inside). Nobody is shown it."""
    async with _EDITOR_LOCKS.setdefault((d["id"], sub), asyncio.Lock()):
        r = db.q("select * from sqldb_editors where db_id=? and sub=?", d["id"], sub)
        if r and r[0]["level"] == level and r[0]["secret"] and not fresh:
            return r[0]["role"], crypto.unseal(r[0]["secret"])
        login, pw = _editor_name(d, sub), secrets.token_urlsafe(24)
        grant, other = (d["owner"], d["reader"]) if level == "owner" else (d["reader"], d["owner"])
        stmts = [S.SQL("CREATE ROLE {} LOGIN PASSWORD {} CONNECTION LIMIT 4").format(S.Identifier(login), S.Literal(pw))]
        if await _rows_admin("SELECT 1 FROM pg_catalog.pg_roles WHERE rolname = %s", (login,)):
            stmts = [S.SQL("ALTER ROLE {} LOGIN PASSWORD {} CONNECTION LIMIT 4").format(S.Identifier(login), S.Literal(pw))]
            if r and r[0]["level"] != level:
                stmts.append(_kill(login))
        stmts += [f"GRANT {_q(grant)} TO {_q(login)}", f"REVOKE {_q(other)} FROM {_q(login)}",
                  f"ALTER ROLE {_q(login)} SET role TO {_q(grant)}",
                  f"ALTER ROLE {_q(login)} SET default_transaction_read_only TO {'off' if level == 'owner' else 'on'}"]
        await _admin(stmts)
        db.x("insert or replace into sqldb_editors (db_id, sub, role, level, secret, created_at) values (?,?,?,?,?,?)",
             d["id"], sub, login, level, crypto.seal(pw), time.time())
        return login, pw


def _bad_login(e: Exception) -> bool:
    """The login's password no longer works, or it was switched off: Studio sets it again (it's the person's own)."""
    m = str(e).lower()
    return "password authentication failed" in m or "not permitted to log in" in m


async def run(user, pid: str, ref, sql: str, limit: int = MAX_ROWS) -> tuple[list[str], list[tuple]]:
    """One statement as the person: on their own editor login for their level (no superuser, no login shared with anybody),
    with a time limit; read-only for viewers (the login's own default, and the transaction)."""
    import psycopg
    from . import services as svc
    d = get(pid, ref)
    level = await _level(user, pid)
    if not level:
        raise ApiError("Readers don't read SQL databases.")
    parts = svc.split_sql(sql or "")
    if len(parts) != 1:
        raise ApiError("One statement at a time.")
    vacuum = bool(re.match(r"(?is)^\s*vacuum\b", parts[0]))

    def go(login, pw):
        with _connect(d["dbname"], autocommit=vacuum, user=login, password=pw) as c:
            try:
                c.execute(f"SET statement_timeout = '{QUERY_SECONDS}s'")
                if level != "owner" and not vacuum:
                    c.execute("SET TRANSACTION READ ONLY")
                cur = c.execute(parts[0])
                cols = [x.name for x in cur.description] if cur.description else []
                rows = cur.fetchmany(limit) if cur.description else []
                if not vacuum:
                    c.commit()
                if not cols:
                    return ["result"], [(cur.statusmessage or "done",)]
                return cols, [tuple(r) for r in rows]
            except psycopg.Error as e:
                if not vacuum:
                    c.rollback()
                raise ApiError(str(e).strip().split("\n")[0][:500]) from None

    login, pw = await _editor(d, user.sub, level)
    try:
        return await asyncio.to_thread(go, login, pw)
    except psycopg.OperationalError as e:
        if not _bad_login(e):
            raise
    login, pw = await _editor(d, user.sub, level, fresh=True)
    return await asyncio.to_thread(go, login, pw)


async def tables(pid: str, ref) -> list[dict]:
    d = get(pid, ref)
    rows = await _rows_admin("""SELECT n.nspname, c.relname, c.relkind, c.reltuples::bigint, pg_total_relation_size(c.oid)
                                FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
                                WHERE c.relkind IN ('r', 'v', 'p', 'm') AND n.nspname NOT IN ('pg_catalog', 'information_schema') AND left(n.nspname, 3) <> 'pg_'
                                ORDER BY 1, 2""", (), d["dbname"])
    return [{"schema": s, "name": n, "kind": {"r": "table", "p": "table", "v": "view", "m": "view"}[k], "rows": max(0, r), "bytes": b}
            for s, n, k, r, b in rows]


async def watch_once() -> int:
    """Sizes noted; over MAX_BYTES a database's logins pause (people's and the mirror's) until it's under again. Changes made."""
    n = 0
    live = db.q("select * from sql_databases where deleted_at is null")
    if not live:
        return 0
    sizes = {name: size for name, size in await _rows_admin("SELECT datname, pg_database_size(datname) FROM pg_database")}
    for r in live:
        size = int(sizes.get(r["dbname"], 0))
        over = size > MAX_BYTES
        db.x("update sql_databases set bytes=?, checked=? where id=?", size, time.time(), r["id"])
        if over != bool(r["read_only"]):
            await _logins_off(_row(r), on=not over, editors=False)
            db.x("update sql_databases set read_only=? where id=?", int(over), r["id"])
            n += 1
    return n


async def loop():
    init()
    try:
        await server_setup()
    except Exception as e:                           # noqa: BLE001
        print(f"studio: SQL databases' server: {e!r}"[:300], flush=True)
    while True:
        await asyncio.sleep(300)
        try:
            await watch_once()
            await publications_once()
            for r in db.q("select distinct project_id from sql_databases"):
                await members_changed(r["project_id"])          # (what a change missed, or failed on)
        except Exception as e:                       # noqa: BLE001 — sqldb not there (yet): next round
            print(f"studio: SQL databases' sizes: {e!r}"[:300], flush=True)


# ── into a lakehouse ──────────────────────────────────────────────
def _connection_name(d: dict) -> str:
    return f"sqldb-{d['dbname'].replace('_', '-')}"[:60]          # (from the unique database name: never somebody's own connection)


async def mirror(user, pid: str, ref, lakehouse: str, schema: str = "") -> dict:
    """A mirror pipeline of the database into a lakehouse (everything first, then every 5 minutes only the rows that changed), on
    a connection Studio keeps: a read-only login of this database, without REPLICATION (which would reach every database on the
    server: BASE_BACKUP). Studio keeps the replication slot and tells the run which keys changed (changes)."""
    from . import connections as cn, lakefiles, pipelines as pl
    if await _role(user, pid) not in WRITERS:
        raise ApiError("Contributors and up mirror SQL databases.")
    d = get(pid, ref)
    if lakefiles.project_of(lakehouse) != pid:
        raise ApiError("Pick a lakehouse of this workspace.")
    if pl.identity(pid) is None:
        raise ApiError("Pipelines aren't enabled in this workspace (Settings).")
    repl, pw = d["repl"], secrets.token_urlsafe(24)

    def go():
        with _connect() as c:
            if not c.execute("select 1 from pg_roles where rolname=%s", (repl,)).fetchone():
                c.execute(S.SQL("CREATE ROLE {} LOGIN NOREPLICATION PASSWORD {} CONNECTION LIMIT 4").format(S.Identifier(repl), S.Literal(pw)))
            else:
                c.execute(S.SQL("ALTER ROLE {} LOGIN NOREPLICATION PASSWORD {}").format(S.Identifier(repl), S.Literal(pw)))
            c.execute(f"GRANT {_q(d['reader'])} TO {_q(repl)}")
            c.execute(f"REVOKE {_q(d['owner'])} FROM {_q(repl)}")
            c.execute(f"ALTER ROLE {_q(repl)} RESET role")
            c.execute(f"ALTER ROLE {_q(repl)} SET default_transaction_read_only TO on")
    await asyncio.to_thread(go)
    cname = _connection_name(d)
    await cn.save(pid, "postgres", cname, HOST, PORT, d["dbname"], repl, pw, user, test=True, internal=True)       # (insert or replace: a new password)
    name = f"Mirror of {d['name']}"
    existing = db.q("select id from pipelines where project_id=? and name=?", pid, name)
    if existing:
        return {"pipeline": existing[0]["id"], "connection": cname, "name": name, "existing": True}
    pipe = pl.create(pid, name, [{"kind": "mirror", "connection": cname, "source_url": "public", "lakehouse": lakehouse,
                                  "target": schema or re.sub(r"[^a-z0-9_]", "_", d["name"].lower())[:40] or "sqldb", "mode": "cdc"}],
                     "*/5 * * * *", user)
    return {"pipeline": pipe, "connection": cname, "name": name, "existing": False}


# ── the mirror's changes (change by change): Studio keeps the slot ──────────────────
# A replication login on this shared server could base-backup every database, so no workspace gets one. The mirror's run reads
# rows on the database's read-only login and asks Studio (as the run itself: api.connection_changes) for the keys that changed.
SLOT_RE, PEEK, MAX_TABLE_KEYS, MAX_KEYS = re.compile(r"poldrix_[0-9a-f]{16}"), 50_000, 200_000, 500_000
SLOT_BUDGET = 24                                      # (of max_replication_slots=32: some room for the server's own)


def by_connection(pid: str, name: str) -> dict | None:
    for r in db.q("select * from sql_databases where project_id=?", pid):
        d = _row(r)
        if _connection_name(d) == name:
            return d
    return None


def _slot_here(c, slot: str, dbname: str) -> tuple | None:
    r = c.execute("SELECT database, wal_status, active FROM pg_catalog.pg_replication_slots WHERE slot_name = %s::name", (slot,)).fetchone()
    if r and r[0] != dbname:
        raise ApiError("That slot belongs to another database.")
    return r


def _publication(c):
    """poldrix_cdc: the database's tables with a primary key, nothing else. (A published table without a replica identity refuses
    UPDATE and DELETE: one that lost its key leaves the publication here, at the latest on the mirror's next run.)"""
    from psycopg import sql as S
    want = {(r[0], r[1]) for r in c.execute("""SELECT n.nspname, c.relname FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
        WHERE c.relkind IN ('r', 'p') AND NOT c.relispartition AND c.relpersistence = 'p' AND c.relreplident <> 'n'
          AND n.nspname NOT IN ('pg_catalog', 'information_schema') AND left(n.nspname, 3) <> 'pg_'
          AND EXISTS (SELECT 1 FROM pg_index i WHERE i.indrelid = c.oid AND i.indisprimary)""").fetchall()}
    if not c.execute("SELECT 1 FROM pg_publication WHERE pubname = 'poldrix_cdc'").fetchone():
        c.execute("CREATE PUBLICATION poldrix_cdc WITH (publish_via_partition_root = true)")
    have = {(r[0], r[1]) for r in c.execute("SELECT schemaname, tablename FROM pg_catalog.pg_publication_tables WHERE pubname = 'poldrix_cdc'").fetchall()}
    for sch, t in have - want:
        c.execute(S.SQL("ALTER PUBLICATION poldrix_cdc DROP TABLE {}").format(S.Identifier(sch, t)))
    for sch, t in want - have:
        c.execute(S.SQL("ALTER PUBLICATION poldrix_cdc ADD TABLE {}").format(S.Identifier(sch, t)))


def changes_sync(d: dict, op: str, body: dict) -> dict:
    """prepare (the publication; is there a slot to go on from?) · create · peek (keys that changed, up to `end`) · advance · waiting."""
    from . import pgoutput
    slot = str(body.get("slot") or "")
    if not SLOT_RE.fullmatch(slot):
        raise ApiError("Not a mirror's slot name.")
    with _connect(d["dbname"]) as c:
        if op == "prepare":
            _publication(c)
            r = _slot_here(c, slot, d["dbname"])
            if r and r[1] == "lost":
                c.execute("SELECT pg_catalog.pg_drop_replication_slot(%s::name)", (slot,))
                return {"have": False, "lost": True}
            return {"have": bool(r)}
        if op == "create":
            if not _slot_here(c, slot, d["dbname"]):
                mine = [r["dbname"] for r in db.q("select dbname from sql_databases where project_id=?", d["project_id"])]
                per_db, per_ws, total = c.execute("SELECT count(*) FILTER (WHERE database = %s::name), count(*) FILTER (WHERE database::text = ANY(%s::text[])), count(*) "
                                                  "FROM pg_catalog.pg_replication_slots", (d["dbname"], mine)).fetchone()
                if per_db >= 4:
                    raise ApiError("This database has 4 mirrors already: delete one first.")
                if per_ws >= 8 or total >= SLOT_BUDGET:
                    raise ApiError("No room for another mirror of a SQL database (8 per workspace, "
                                   f"{SLOT_BUDGET} on the server): delete one first, or ask a platform admin.")
                c.execute("SELECT pg_catalog.pg_create_logical_replication_slot(%s::name, 'pgoutput'::name)", (slot,))
            return {"ok": True}
        if not _slot_here(c, slot, d["dbname"]):
            raise ApiError("The mirror's slot is gone: the next run copies everything again.")
        if op == "waiting":
            r = c.execute("SELECT pg_catalog.pg_wal_lsn_diff(pg_catalog.pg_current_wal_lsn(), restart_lsn) FROM pg_catalog.pg_replication_slots WHERE slot_name = %s::name", (slot,)).fetchone()
            return {"bytes": int(r[0] or 0) if r else None}
        if op == "advance":
            to = str(body.get("to") or "")
            if not re.fullmatch(r"[0-9A-F]{1,8}/[0-9A-F]{1,8}", to):
                raise ApiError("advance to: an LSN.")
            c.execute("SELECT pg_catalog.pg_replication_slot_advance(%s::name, %s::pg_lsn) WHERE (SELECT confirmed_flush_lsn FROM pg_catalog.pg_replication_slots "
                      "WHERE slot_name = %s::name) OPERATOR(pg_catalog.<) %s::pg_lsn AND %s::pg_lsn OPERATOR(pg_catalog.<=) pg_catalog.pg_current_wal_lsn()", (slot, to, slot, to, to))
            return {"ok": True}
        if op != "peek":
            raise ApiError("unknown operation")
        schema, pks = str(body.get("schema") or "public"), body.get("keys") or {}
        if not isinstance(pks, dict) or not all(isinstance(v, list) and all(isinstance(x, str) for x in v) for v in pks.values()):
            raise ApiError("keys: {table: [key columns]}.")
        end = str(body.get("end") or "") or c.execute("SELECT pg_catalog.pg_current_wal_lsn()::text").fetchone()[0]
        if not re.fullmatch(r"[0-9A-F]{1,8}/[0-9A-F]{1,8}", end):
            raise ApiError("end: an LSN.")
        keys, gone, last, n, total = {}, set(), None, 0, 0
        with c.transaction(), c.cursor(name="poldrix_changes") as cur:
            cur.itersize = 5_000
            cur.execute("SELECT data FROM pg_catalog.pg_logical_slot_peek_binary_changes(%s::name, %s::pg_lsn, %s::int, "
                        "VARIADIC ARRAY['proto_version', '1', 'publication_names', 'poldrix_cdc']::text[])", (slot, end, PEEK))
            for what, x, row in pgoutput.decode((bytes(r[0]) for r in cur), {}):
                n += 1
                if what == "commit":
                    last = x
                    continue
                if x[0] != schema or x[1] not in pks:
                    continue
                if what == "truncate" or x[1] in gone:          # (truncated, or too many changes: copied whole)
                    gone.add(x[1])
                    keys.pop(x[1], None)
                    continue
                pk = pks[x[1]]
                if pk and all(k in row for k in pk):
                    ks = keys.setdefault(x[1], set())
                    before = len(ks)
                    ks.add(tuple(row[k] for k in pk))
                    total += len(ks) - before
                    if len(ks) > MAX_TABLE_KEYS or total > MAX_KEYS:
                        total -= len(ks)
                        gone.add(x[1])
                        keys.pop(x[1], None)
        return {"end": end, "n": n, "last": pgoutput.lsn(last) if last is not None else None,
                "keys": {t: [list(k) for k in v] for t, v in keys.items()}, "truncated": sorted(gone)}


async def changes(d: dict, op: str, body: dict) -> dict:
    return await asyncio.wait_for(asyncio.to_thread(changes_sync, d, op, body), 170)


async def drop_slot(d: dict, slot: str):
    if SLOT_RE.fullmatch(slot):
        for (s,) in await _rows_admin("SELECT slot_name FROM pg_catalog.pg_replication_slots WHERE slot_name = %s::name AND database = %s::name AND NOT active", (slot, d["dbname"])):
            await _admin([f"SELECT pg_catalog.pg_drop_replication_slot({_lit(s)}::name)"])
    if not await _rows_admin("SELECT 1 FROM pg_catalog.pg_replication_slots WHERE database = %s::name", (d["dbname"],)):
        await _admin(["DROP PUBLICATION IF EXISTS poldrix_cdc"], d["dbname"])      # (no mirror left: no table stays published)


async def publications_once():
    """Every 5 minutes, whether or not their mirrors run: a table that lost its key leaves the publication (its UPDATEs would
    fail), and a database without mirrors has none."""
    for r in db.q("select * from sql_databases where deleted_at is null"):
        d = _row(r)
        try:
            if await _rows_admin("SELECT 1 FROM pg_catalog.pg_replication_slots WHERE database = %s::name", (d["dbname"],)):
                await asyncio.to_thread(lambda: _with(d["dbname"], _publication))
            elif await _rows_admin("SELECT 1 FROM pg_catalog.pg_publication WHERE pubname = 'poldrix_cdc'", (), d["dbname"]):
                await _admin(["DROP PUBLICATION IF EXISTS poldrix_cdc"], d["dbname"])
        except Exception as e:                       # noqa: BLE001 — the database may be away (recycle bin): next round
            print(f"studio: publication of {d['dbname']}: {e!r}"[:200], flush=True)


def _with(dbname: str, fn):
    with _connect(dbname) as c:
        return fn(c)
