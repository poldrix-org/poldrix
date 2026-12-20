"""A person's name where Studio keeps a copy of it next to their id: the roles they hold now (table, domain and product
owners and stewards, platform admins, group members, product watchers, quality incident owners) and their sessions (the
name at the top of the page). Called when the name changes: the directory's update of an account (SCIM, the test
directory) and every sign-in (Keycloak's own accounts change names there). What someone did stays as it was
(requests, drafts, the recycle bin, the audit log): history keeps the name of the time."""
import sqlite3

from . import db

KEPT = (("asset_info", "owner_sub", "owner_name"), ("asset_info", "steward_sub", "steward_name"),
        ("domain_people", "sub", "name"), ("platform_admins", "sub", "name"), ("people_group_members", "sub", "name"),
        ("product_watchers", "person_sub", "name"), ("products", "owner_sub", "owner_name"),
        ("quality_incidents", "owner_sub", "owner_name"), ("sessions", "sub", "name"))


def follow(sub: str, name: str) -> int:
    """Every kept copy of this person's name becomes `name`; how many rows changed."""
    return follow_all({sub: name})


def follow_all(new: dict[str, str]) -> int:
    """follow() for many people at once ({sub: name}), in one connection: only copies that differ are written."""
    new = {s: (n or "").strip() for s, n in new.items() if s and (n or "").strip()}
    if not new:
        return 0
    n = 0
    with db.conn() as c:
        have = {r[0] for r in c.execute("select name from sqlite_master where type='table'")}
        for table, sub_col, name_col in KEPT:
            if table not in have:
                continue
            try:
                n += sum(c.execute(f'update "{table}" set "{name_col}"=? where "{sub_col}"=? and coalesce("{name_col}", "") != ?',
                                   (name, sub, name)).rowcount for sub, name in new.items())
            except sqlite3.OperationalError:          # (a table of an older shape: its copy stays)
                continue
    return n
