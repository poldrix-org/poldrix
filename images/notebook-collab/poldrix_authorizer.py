"""A workspace's co-editing server: who may change things in it.

The hub lets in the workspace's members it was told to share the server with (Studio: /hub/api/poldrix/collab). Every one
of them may read: open notebooks, watch edits and outputs as they happen. Writing, running code, terminals: only the
workspace's writers (contributors and admins: the "writers" property of the hub group in POLDRIX_COLLAB_WRITERS, kept by
Studio; properties, as the hub resets people's group memberships to their Keycloak groups at each sign-in) and the server's
own user. Viewers watch."""
import os
import time

import requests
from jupyter_server.auth.authorizer import Authorizer

_cache = {"at": 0.0, "names": frozenset()}
TTL = 20                                                   # (seconds: a member made a viewer can't write for longer)


def writers() -> frozenset:
    if time.time() - _cache["at"] < TTL:
        return _cache["names"]
    api, tok, group = os.environ.get("JUPYTERHUB_API_URL"), os.environ.get("JUPYTERHUB_API_TOKEN"), os.environ.get("POLDRIX_COLLAB_WRITERS")
    names = frozenset()
    if api and tok and group:
        try:
            r = requests.get(f"{api}/groups/{group}", headers={"Authorization": f"token {tok}"}, timeout=2)
            names = frozenset((r.json().get("properties") or {}).get("writers") or []) if r.ok else frozenset()
        except Exception:                                  # noqa: BLE001 — (the hub away: nobody new writes)
            names = frozenset()
    _cache.update(at=time.time(), names=names)
    return names


def may_write(name: str) -> bool:
    return bool(name) and (name == os.environ.get("JUPYTERHUB_USER") or name in writers())


# What a viewer may read: the lab itself and what it shows (notebooks, outputs, the kernels' and sessions' lists, the
# collaboration rooms). Anything else (a handler added by an extension, which may do more than its name says) only for writers.
VIEWER_READS = frozenset({"api", "contents", "kernels", "kernelspecs", "sessions", "config", "events", "lab", "listings",
                          "settings", "themes", "translations", "licenses", "workspaces", "server", "csp", "nbconvert"})


class WorkspaceAuthorizer(Authorizer):
    def is_authorized(self, handler, user, action, resource):
        name = getattr(user, "username", None) or getattr(user, "name", "") or ""
        if may_write(name):
            return True
        if action == "read" and resource in VIEWER_READS:
            return True
        if type(handler).__name__ == "DocSessionHandler":    # (opening a document's room: a PUT that only finds its id)
            return True
        self.log.info("poldrix: %s may not %s %s (%s): a viewer", name, action, resource, type(handler).__name__)
        return False
