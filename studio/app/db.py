"""Studio's own state: sessions, and the items Lakekeeper doesn't know about
(SQL endpoints and notebooks). Workspaces, lakehouses and permissions live in
Lakekeeper/OpenFGA and are always read from there."""
import sqlite3
import threading
import time
from contextlib import contextmanager

from . import config

SCHEMA = """
create table if not exists sessions (
  id text primary key, sub text, username text, name text,
  access_token text, refresh_token text, expires_at real, created_at real);
-- a session's newest ID token (sealed): sent as id_token_hint at logout, so Keycloak signs out without asking and
-- returns to Studio (auth.logout)
create table if not exists session_id_tokens (session_id text primary key, id_token text);
-- when a person was last seen with a second factor (auth.require_second_factor: checked again after an hour)
create table if not exists second_factor (sub text primary key, checked_at real);
-- when a person's Keycloak tokens were ended (disabled, or a role taken away): Studio's bearer API refuses every token
-- issued to them until then, though signed and unexpired (auth.end_bearer_tokens, api._verify)
create table if not exists bearer_ended (sub text primary key, at real);
create table if not exists lakehouses (
  catalog text primary key, project_id text, warehouse_id text, warehouse_name text,
  created_by text, created_at real);
create table if not exists reports (
  project_id text, dashboard_id integer, title text, created_by text, created_at real,
  primary key (project_id, dashboard_id));
create table if not exists native_reports (
  dashboard_id integer primary key, project_id text not null, title text not null,
  settings_json text not null default '{}', layout_json text not null default '{}',
  css text not null default '', created_by text, created_at real, updated_at real);
create table if not exists native_charts (
  id integer primary key autoincrement, dashboard_id integer not null, name text not null,
  viz_type text not null, table_ref text not null default '',
  params_json text not null default '{}', created_at real, updated_at real);
create table if not exists datasets (
  project_id text, dataset_id integer, catalog text, schema_name text, table_name text,
  primary key (project_id, dataset_id));
create table if not exists nb_use (username text primary key, at real);
create table if not exists prefs (
  sub text primary key, theme text);
create table if not exists workspace_owners (
  project_id text primary key, sub text, created_at real);
create table if not exists workspace_aliases (
  name text, project_id text, renamed_at real, primary key (name, project_id));
create table if not exists quotas (
  sub text primary key, workspaces integer);
create table if not exists mlflow_pending_delete (
  project_id text primary key, since real);
create table if not exists superset_roles (
  sub text, project_id text, primary key (sub, project_id));
create table if not exists notebooks (
  id integer primary key autoincrement, project_id text, name text, lakehouse text,
  path text, owner text, created_at real, unique(owner, path));
"""


# Open connections kept for reuse: opening one parses the whole schema (~200 tables), ~0.8 ms, and a page runs dozens
# of queries. Each `with conn()` still has a connection to itself (checked out, so nested uses get another one), commits
# when its block ends and rolls back when it fails, as a fresh connection that is then closed would. Kept for the current
# database file only (tests switch files), at most POOL_IDLE idle.
POOL_IDLE = 8
_pool: list = []
_pool_path = None
_pool_lock = threading.Lock()


def _open(path):
    # wait up to 15 s for a writer instead of failing with "database is locked" (requests,
    # background loops and sample threads all write); WAL (set in init) lets readers go on meanwhile
    c = sqlite3.connect(path, timeout=15, check_same_thread=False)
    c.execute("pragma synchronous=NORMAL")
    c.row_factory = sqlite3.Row
    return c


def _take(path):
    global _pool_path
    with _pool_lock:
        if _pool_path != path:
            old, _pool[:] = list(_pool), []
            _pool_path = path
        else:
            old = []
            if _pool:
                return _pool.pop(), old
    return None, old


def _give(c, path):
    with _pool_lock:
        if path == _pool_path and len(_pool) < POOL_IDLE:
            _pool.append(c)
            return
    c.close()


@contextmanager
def conn():
    path = config.DB_PATH
    c, stale = _take(path)
    for o in stale:
        o.close()
    if c is None:
        c = _open(path)
    done = False
    try:
        yield c
        c.commit()
        done = True
    finally:
        if not done:
            try:
                c.rollback()
            except sqlite3.Error:
                c.close()
                c = None
        if c is not None:
            if c.in_transaction or c.row_factory is not sqlite3.Row:
                c.close()                                  # (left in an odd state by its user: not reused)
            else:
                _give(c, path)


INDEXES = [("pipelines", "project_id"), ("queries", "project_id"), ("lakehouses", "project_id"),
           ("run_nonces", "run_id"), ("tour_runs", "sub"), ("superset_roles", "project_id"),
           ("workspace_aliases", "project_id"), ("lake_view_runs", "catalog, started"), ("stream_rule_events", "status"),
           ("alert_events", "pipeline_id"), ("monitoring_runs", "project_id, at"), ("mail_sent", "pid, at"),
           ("deployment_runs", "deployment_id"), ("item_shares", "to_pid, kind"), ("sessions", "sub")]


def ensure_indexes():
    """Indexes on the columns pages filter by (after every module created its tables)."""
    with conn() as c:
        have = {r[0] for r in c.execute("select name from sqlite_master where type='table'")}
        for t, col in INDEXES:
            if t in have:
                c.execute(f"create index if not exists ix_{t}_{col.replace(', ', '_')} on {t}({col})")


def init():
    with conn() as c:
        c.execute("pragma journal_mode=WAL")
        # workspace_aliases was keyed by name alone (names aren't unique across people): rekey
        pk = [r[1] for r in c.execute("pragma table_info(workspace_aliases)") if r[5]]
        if pk == ["name"]:
            c.execute("alter table workspace_aliases rename to workspace_aliases_old")
        c.executescript(SCHEMA)
        if pk == ["name"]:
            c.execute("insert or ignore into workspace_aliases select name, project_id, renamed_at from workspace_aliases_old")
            c.execute("drop table workspace_aliases_old")
        if "query_lens" not in [r[1] for r in c.execute("pragma table_info(prefs)")]:
            c.execute("alter table prefs add column query_lens text")        # the view a new query opens in (Query Studio)
        if "status_bar" not in [r[1] for r in c.execute("pragma table_info(prefs)")]:
            c.execute("alter table prefs add column status_bar integer")     # the server's status along the bottom (platform admins)


def q(sql, *args):
    with conn() as c:
        return [dict(r) for r in c.execute(sql, args).fetchall()]


def x(sql, *args):
    with conn() as c:
        cur = c.execute(sql, args)
        return cur.lastrowid


def claim(sql, *args) -> bool:
    """An UPDATE that only one caller wins (its WHERE holds for one of them): True for the one whose update changed a row."""
    with conn() as c:
        return c.execute(sql, args).rowcount > 0


def now():
    return time.time()
