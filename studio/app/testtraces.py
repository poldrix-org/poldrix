"""The live tests' people and workspaces (POLDRIX_TEST_USERS), so the platform-wide pages (audit log, query
insights, capacity) can leave their traces out. Nothing is thrown away: a workspace's own pages show
everything, and the platform's do with "Also the tests'"."""
import os

from . import db

NAMES = {x.strip() for x in os.environ.get("POLDRIX_TEST_USERS", "poldrix-tester,poldrix-tester2,poldrix-dev,poldrix-dev2," + ",".join(f"poldrix-tester{n}" for n in range(3, 9))).split(",") if x.strip()}
SCHEMA = """
create table if not exists test_people (sub text primary key);
create table if not exists test_workspaces (pid text primary key);
"""
NOT_PEOPLE = "sub not in (select sub from test_people)"


def init():
    with db.conn() as c:
        c.executescript(SCHEMA)
    learn()


def person(sub: str, username: str, groups: set[str] | frozenset = frozenset()):
    """At sign-in: one of the automated test accounts (by its name, or the group poldrix-test) is kept as one."""
    if sub and (username in NAMES or "poldrix-test" in groups):
        db.x("insert or ignore into test_people values (?)", sub)


def workspace(pid: str, sub: str):
    if db.q("select 1 from test_people where sub=?", sub):
        db.x("insert or ignore into test_workspaces values (?)", pid)


def learn():
    """From what was recorded before: the test people's sessions and audit lines, and the workspaces only they worked in."""
    marks = ",".join("?" * len(NAMES)) or "''"
    have = {r["name"] for r in db.q("select name from sqlite_master where type='table'")}
    for t, col in (("sessions", "username"), ("audit", "who")):
        if t in have:
            db.x(f"insert or ignore into test_people select distinct sub from {t} where {col} in ({marks}) and sub != ''", *NAMES)
    if "audit" in have:
        db.x("insert or ignore into test_workspaces select project_id from audit where project_id != '' group by project_id having min(case when sub in (select sub from test_people) then 1 else 0 end) = 1")
    if "workspace_owners" in have:
        db.x("insert or ignore into test_workspaces select project_id from workspace_owners where sub in (select sub from test_people)")


def workspaces() -> set[str]:
    return {r["pid"] for r in db.q("select pid from test_workspaces")}
