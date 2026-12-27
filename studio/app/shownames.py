"""What people see in place of a sign-in name or an id: a person's own name, and a workspace's pipelines by the workspace.

    names = await shownames.of([sub, username, …])      # {what you gave: what to show}; what isn't known shows as it is

One answer for every page (audit log, query insights, runs, history), from Studio's own sign-ins and Keycloak's people, kept
five minutes. A workspace's name shows only to who may see it: pass `workspaces` ({project id: name}, that person's own), or
leave it out on pages for platform admins."""
import logging
import time

from . import db

log = logging.getLogger("studio")
KEEP = 300
_people: tuple[float, dict[str, str]] = (0.0, {})
SERVICE = "service-account-"


async def _known() -> dict[str, str]:
    """{sub, username or e-mail (lower case): name} of everyone."""
    global _people
    if time.time() - _people[0] < KEEP:
        return _people[1]
    out = {}
    try:
        from . import people
        for p in await people.people():
            for k in (p["sub"], p.get("username"), p.get("email")):
                if k and p.get("name"):
                    out[k.lower()] = p["name"]
    except Exception as e:                                # noqa: BLE001 — (Keycloak away: the sign-ins below)
        log.warning("shownames: %s", e)
    for r in db.q("select sub, username, name from sessions where coalesce(name, '') <> '' order by created_at"):
        for k in (r["sub"], r["username"]):
            if k:
                out.setdefault(k.lower(), r["name"])
    _people = (time.time(), out)
    return out


def forget():
    global _people
    _people = (0.0, {})


async def of(keys, workspaces: dict[str, str] | None = None) -> dict[str, str]:
    keys = {k for k in keys if k}
    if not keys:
        return {}
    known, out = await _known(), {}
    ids = {}
    for r in db.q("select sa_user_id, client_id, project_id from identities"):
        ids[r["sa_user_id"]] = r["project_id"]
        ids[f"{SERVICE}{r['client_id']}".lower()] = r["project_id"]
    mine = {k: ids.get(k) or ids.get(k.lower()) for k in keys}
    if workspaces is None and any(mine.values()):
        try:
            from . import datagov
            workspaces = await datagov.workspace_names()
        except Exception as e:                            # noqa: BLE001
            log.warning("shownames: %s", e)
    for k in keys:
        if mine[k]:
            ws = (workspaces or {}).get(mine[k])
            out[k] = f"Pipelines of {ws}" if ws else "Pipelines of another workspace"
        else:
            out[k] = known.get(k.lower()) or k
    return out


async def like(text: str, workspaces: dict[str, str] | None = None) -> list[str]:
    """The ids and sign-in names (lower case) shown under a name that holds `text`: a filter by person finds people by what
    the page calls them. `workspaces`: as of()."""
    text = (text or "").strip().lower()
    if not text:
        return []
    services = [r[k] if k == "sa_user_id" else f"{SERVICE}{r[k]}" for r in db.q("select sa_user_id, client_id from identities")
                for k in ("sa_user_id", "client_id") if r[k]]
    shown = {**await _known(), **await of(services, workspaces)}
    return sorted({k.lower() for k, name in shown.items() if text in name.lower()})
