"""Superset for Poldrix: reports on the lakehouse SQL endpoints.

* Login: Keycloak (realm "poldrix"). The Superset username is the Keycloak `sub`, so it
  matches the principal Trino derives from the token (no impersonation needed).
* Data: every query reaches Trino with the *viewer's own* Keycloak token (per-user
  database OAuth2), so OPA/OpenFGA decide what each person sees, as everywhere else.
* Roles: every signed-in user gets Gamma + sql_lab + poldrix_builder (create datasets), and
  one role per workspace they hold a role of viewer or higher in (not readers), `poldrix_ws_<workspace id>`, which grants access to
  that workspace's lakehouses (catalog_access on [Lakehouses].[<lakehouse>]) and its dashboards
  (DASHBOARD_RBAC). So people see, query and build on their own workspaces' datasets, charts
  and dashboards only. Studio decides who belongs where and tells Superset through
  /poldrix/internal/sync (shared secret); members of `poldrix-admins` also get Admin.
"""
import os

from flask_appbuilder.security.manager import AUTH_OAUTH
from superset.security import SupersetSecurityManager

DOMAIN = os.environ["POLDRIX_DOMAIN"]
ISSUER = f"https://auth.{DOMAIN}/realms/poldrix"
OIDC = f"{ISSUER}/protocol/openid-connect"
PUBLIC_URL = f"https://reports.{DOMAIN}"

SECRET_KEY = os.environ["SUPERSET_SECRET_KEY"]
SQLALCHEMY_DATABASE_URI = os.environ.get("SUPERSET_DATABASE_URI") or (
    f"postgresql+psycopg2://superset:{os.environ['SUPERSET_DB_PASSWORD']}@poldrix-db:5432/superset")

ENABLE_PROXY_FIX = True
PREFERRED_URL_SCHEME = "https"
SESSION_COOKIE_SECURE = True
SESSION_COOKIE_SAMESITE = "Lax"

# Content-Security-Policy (Talisman): Superset's own policy (scripts only from itself, with a
# nonce), without its telemetry pixel and outside image hosts; map tiles stay (map charts). Studio (https://DOMAIN) may
# show Superset in an iframe: frame-ancestors, and no X-Frame-Options (which would forbid every other site).
TALISMAN_ENABLED = True
CONTENT_SECURITY_POLICY_WARNING = False
TALISMAN_CONFIG = {
    "content_security_policy": {
        "base-uri": ["'self'"],
        "default-src": ["'self'"],
        "img-src": ["'self'", "blob:", "data:"],
        "worker-src": ["'self'", "blob:"],
        "connect-src": ["'self'", "https://tile.openstreetmap.org", "https://tile.osm.ch", "https://a.basemaps.cartocdn.com"],
        "object-src": "'none'",
        "style-src": ["'self'", "'unsafe-inline'"],
        "font-src": ["'self'", "data:"],
        "script-src": ["'self'", "'strict-dynamic'"],
        "frame-ancestors": ["'self'", f"https://{DOMAIN}"],
        "form-action": ["'self'", f"https://auth.{DOMAIN}"],
    },
    "content_security_policy_nonce_in": ["script-src"],
    "frame_options": None,
    "force_https": False,                               # (Traefik does)
    "session_cookie_secure": True,
}
TALISMAN_DEV_CONFIG = TALISMAN_CONFIG
# (Superset's frontend asks for a telemetry pixel from scarf.sh; whether it does is decided when the frontend is built, so
# the policy is what stops it: img-src has no outside hosts.)

# ── login ──
AUTH_TYPE = AUTH_OAUTH
OAUTH_PROVIDERS = [{
    "name": "keycloak",
    "icon": "fa-key",
    "token_key": "access_token",
    "remote_app": {
        "client_id": "superset",
        "client_secret": os.environ["SUPERSET_CLIENT_SECRET"],
        "server_metadata_url": f"{ISSUER}/.well-known/openid-configuration",
        "api_base_url": f"{OIDC}/",
        "client_kwargs": {"scope": "openid email profile"},
    },
}]
AUTH_USER_REGISTRATION = True
AUTH_USER_REGISTRATION_ROLE = "Gamma"
BASE_ROLES = ["Gamma", "sql_lab", "poldrix_builder"]
AUTH_ROLES_MAPPING = {"*everyone*": BASE_ROLES, "poldrix-admins": ["Admin"]}
AUTH_ROLES_SYNC_AT_LOGIN = True
WS_ROLE_PREFIX = "poldrix_ws_"
POLDRIX_SYNC_SECRET = os.environ.get("POLDRIX_SUPERSET_SYNC_SECRET", "")


def poldrix_bearer_stands(claims) -> bool:
    """Studio's word that a bearer token wasn't ended (a disable, a sign-out everywhere, a second-factor reset) after it
    was issued; False when Studio can't be asked (a bearer comes from Studio's side anyway)."""
    import requests
    if not POLDRIX_SYNC_SECRET:
        return False
    try:
        r = requests.get("http://studio:8000/api/v1/internal/superset/bearer",
                         params={"sub": claims.get("sub") or "", "iat": claims.get("iat") or 0},
                         headers={"Authorization": f"Bearer {POLDRIX_SYNC_SECRET}"}, timeout=5)
        return r.status_code == 200 and r.json().get("ok") is True
    except Exception:
        return False


def poldrix_workspaces_of(sub):
    """Studio's record of a person's workspaces, or None if Studio can't be reached."""
    import requests
    if not sub or not POLDRIX_SYNC_SECRET:
        return None
    try:
        r = requests.get("http://studio:8000/api/v1/internal/superset/workspaces", params={"sub": sub},
                         headers={"Authorization": f"Bearer {POLDRIX_SYNC_SECRET}"}, timeout=5)
        return r.json().get("workspaces") if r.status_code == 200 else None
    except Exception:
        return None


class PoldrixSecurityManager(SupersetSecurityManager):
    def _oauth_calculate_user_roles(self, userinfo):
        """Sign-in: base roles from the Keycloak groups, workspace roles from Studio (which
        knows who belongs where); if Studio can't be asked, keep the ones the person has."""
        roles = super()._oauth_calculate_user_roles(userinfo)
        pids = poldrix_workspaces_of(userinfo.get("username"))
        if pids is None:
            user = self.find_user(username=userinfo.get("username"))
            ws = [r for r in user.roles if r.name.startswith(WS_ROLE_PREFIX)] if user else []
        else:
            ws = [self.find_role(WS_ROLE_PREFIX + p) or self.add_role(WS_ROLE_PREFIX + p) for p in pids]
        return roles + [r for r in ws if r not in roles]

    def oauth_user_info(self, provider, response=None):
        if provider != "keycloak":
            return super().oauth_user_info(provider, response)
        return self.poldrix_user_info(self.appbuilder.sm.oauth_remotes[provider].userinfo(token=response))

    def poldrix_user_info(self, me: dict) -> dict:
        """Keycloak claims (userinfo or a verified access token) -> FAB user info."""
        login = me.get("preferred_username") or me["sub"]
        email = me.get("email") or f"{login}@users.poldrix.invalid"
        other = self.find_user(email=email)
        if other is not None and other.username != me["sub"]:
            # emails are unique in Superset; a re-created Keycloak user (new sub) must not
            # take over or collide with the old account
            email = f"{me['sub']}@users.poldrix.invalid"
        return {
            "username": me["sub"],                       # = Trino principal
            "email": email,
            "first_name": me.get("given_name") or login,
            "last_name": me.get("family_name") or "",
            "role_keys": ["*everyone*", *me.get("groups", [])],
        }


# ── downloads: the platform's switch (Studio's Tenant settings) and its private data policy ──
POLDRIX_EXPORT_PERMS = {("can_csv", "Superset"), ("can_export_csv", "SQLLab")}
_poldrix_dl = {"at": 0.0, "on": True}


def poldrix_downloads_on() -> bool:
    """Studio's downloads switch, asked every 15 s; Studio away: the last answer (exports themselves ask again, and fail
    closed: poldrix_check_export)."""
    import time as _t
    import requests as _rq
    if _t.time() - _poldrix_dl["at"] >= 15:
        try:
            r = _rq.get("http://studio:8000/api/v1/internal/superset/downloads", headers={"Authorization": f"Bearer {POLDRIX_SYNC_SECRET}"}, timeout=3)
            if r.ok:
                _poldrix_dl["on"] = bool(r.json().get("on", True))
        except Exception:                                  # noqa: BLE001
            pass
        _poldrix_dl["at"] = _t.time()
    return _poldrix_dl["on"]


# ── brands (Studio's brands.py): each brand's palette is a categorical colour scheme, poldrix_brand_<id> ──
# Superset only knows schemes from its settings (EXTRA_CATEGORICAL_COLOR_SCHEMES, read at start); brands come and go, so
# the schemes are added to what every page is sent (its bootstrap data, which Superset keeps for 60 s), asked from Studio
# at most every 30 s (Studio away: the last answer).
_poldrix_schemes = {"at": 0.0, "v": []}


def poldrix_brand_schemes() -> list:
    import time as _t
    import requests as _rq
    if POLDRIX_SYNC_SECRET and _t.time() - _poldrix_schemes["at"] >= 30:
        try:
            r = _rq.get("http://studio:8000/api/v1/internal/superset/brand-schemes", headers={"Authorization": f"Bearer {POLDRIX_SYNC_SECRET}"}, timeout=3)
            if r.ok:
                _poldrix_schemes["v"] = [x for x in r.json().get("schemes") or [] if isinstance(x, dict) and x.get("id") and x.get("colors")]
        except Exception:                                  # noqa: BLE001
            pass
        _poldrix_schemes["at"] = _t.time()
    return _poldrix_schemes["v"]


def COMMON_BOOTSTRAP_OVERRIDES_FUNC(data):              # noqa: N802 — Superset's setting
    schemes = poldrix_brand_schemes()
    if not schemes:
        return {}
    have = [x for x in data.get("extra_categorical_color_schemes") or [] if not str(x.get("id", "")).startswith("poldrix_brand_")]
    return {"extra_categorical_color_schemes": have + schemes}


class PoldrixDownloadsSecurityManager(PoldrixSecurityManager):
    """The CSV and Excel menus (chart, dashboard, SQL Lab) and Superset's own checks of them follow the switch."""
    def can_access(self, permission_name, view_name):
        if (permission_name, view_name) in POLDRIX_EXPORT_PERMS and not poldrix_downloads_on():
            return False
        return super().can_access(permission_name, view_name)

    def get_user_roles_permissions(self, user):
        perms = super().get_user_roles_permissions(user)
        if poldrix_downloads_on():
            return perms
        return {role: [p for p in ps if tuple(p[:2]) not in POLDRIX_EXPORT_PERMS] for role, ps in perms.items()}


CUSTOM_SECURITY_MANAGER = PoldrixDownloadsSecurityManager

# ── Studio calls the API as the signed-in person ──
# A Keycloak access token issued to Studio (azp=studio), sent as "Authorization: Bearer",
# signs that person in for the request (same account and roles as a browser login).
BEARER_CLIENTS = {"studio"}


# ── ... and its queries run with that same token ──
# A request Studio makes as someone (an agent's add_chart, the report page, a subscription's render) brings a fresh
# Keycloak token for that person, made for Trino too (audience "trino", like the one Superset's own Lakehouses
# authorization gets). Its queries use it, so nobody has to authorize the Lakehouses database in a browser first before
# an agent can build a report as them. Only for that request, only for the person it names (the signed-in account is
# its sub), only to our own Trino; it's never stored. Without one (a browser), Superset's stored token as before.
def poldrix_request_token_for(claims: dict, username) -> bool:
    """Whether a verified bearer token may run this person's queries: Studio's, for this account, made for Trino."""
    aud = claims.get("aud") or []
    aud = [aud] if isinstance(aud, str) else list(aud)
    return (claims.get("azp") in BEARER_CLIENTS and bool(username) and claims.get("sub") == username
            and "trino" in aud)


def poldrix_request_token(orig, current, ours):
    """Superset's get_oauth2_access_token(config, database_id, user_id, db_engine_spec), taking the request's own token
    first. current() -> (Superset user id, token) of the request's bearer, or None; ours(database_id) -> it's our
    Trino (the token goes nowhere else)."""
    def get(config, database_id, user_id, db_engine_spec):
        mine = current()
        if mine and mine[0] == user_id and ours(database_id):
            return mine[1]
        return orig(config, database_id, user_id, db_engine_spec)
    return get


def _poldrix_thread_safe_celery_binding():
    """Celery binds a task on its first use, and that isn't thread-safe (Task.bind marks the class bound before it makes
    its request stack). Superset runs SQL Lab's task inline on gunicorn's threads, so right after a start the first
    queries arriving together would fail with "'NoneType' object has no attribute 'push'" until a restart.
    Celery._task_from_fun also puts a new task in its table before it binds it, so another thread can take it unbound.
    One lock around both makes them wait for each other."""
    import threading
    import celery.app.base as cb
    import celery.app.task as ct
    if getattr(ct.Task, "_poldrix_locked", False):
        return
    lock, plain_bind, plain_from_fun = threading.RLock(), ct.Task.bind.__func__, cb.Celery._task_from_fun

    def bind(cls, a):
        with lock:
            return plain_bind(cls, a)

    def task_from_fun(self, *a, **k):
        with lock:
            return plain_from_fun(self, *a, **k)
    ct.Task.bind = classmethod(bind)
    cb.Celery._task_from_fun = task_from_fun
    ct.Task._poldrix_locked = True


def _poldrix_embed_frame_ancestors(app):
    """Reports in other sites (Studio's embed.py): a report inside Studio's embed page inside another site is framed by
    both, and frame-ancestors is checked against every page above it, so Superset's policy allows the sites Studio's
    platform admins listed too (asked every minute; Studio away: the last list)."""
    import re as _re
    import time as _t
    import requests as _rq
    cache = {"at": 0.0, "v": ""}
    mine = f"frame-ancestors 'self' https://{DOMAIN}"

    def sites():
        if _t.time() - cache["at"] < 60:
            return cache["v"]
        v = cache["v"]
        try:
            r = _rq.get("http://studio:8000/api/v1/internal/embed/sites", headers={"Authorization": f"Bearer {POLDRIX_SYNC_SECRET}"}, timeout=3)
            if r.ok:
                v = " ".join(x for x in r.json().get("sites") or [] if _re.fullmatch(r"https://[a-z0-9*.:-]+", x))
        except Exception:                                  # noqa: BLE001
            pass
        cache.update(at=_t.time(), v=v)
        return v
    inner = app.wsgi_app

    def wsgi(environ, start_response):
        # (only a dashboard shown on its own, as the embed page shows it; Superset's own pages stay Studio's alone)
        standalone = environ.get("PATH_INFO", "").startswith("/superset/dashboard/") and "standalone" in environ.get("QUERY_STRING", "")

        def sr(status, headers, exc_info=None):
            extra = sites() if standalone else ""
            if extra:
                headers = [(k, v.replace(mine, f"{mine} {extra}")) if k.lower() == "content-security-policy" else (k, v) for k, v in headers]
            return start_response(status, headers, exc_info)
        return inner(environ, sr)
    app.wsgi_app = wsgi


def _poldrix_export_sql(path, args, form, body):
    """What an export request will read, as (sql, catalog, schema, what), or None when it isn't an export. A chart's data:
    the columns and metrics it asks for, from its dataset's table (a dataset that is SELECT * FROM one table, as Studio makes
    them) or from its SQL; SQL Lab: the query's SQL."""
    import json as _j
    import re as _re
    from superset import db as _db
    from superset.connectors.sqla.models import SqlaTable
    from superset.models.slice import Slice
    from superset.models.sql_lab import Query
    fmt = lambda v: str(v or "").lower() in ("csv", "xlsx")
    qc = None
    if path.rstrip("/") == "/api/v1/chart/data":
        qc = body if isinstance(body, dict) and body else (_j.loads(form.get("form_data") or "{}") if form.get("form_data") else {})
        if not fmt(qc.get("result_format")):
            return None
    elif (m := _re.fullmatch(r"/api/v1/chart/(\d+)/data/?", path)) and fmt(args.get("format")):
        sl = _db.session.get(Slice, int(m.group(1)))
        qc = _j.loads(sl.query_context or "{}") if sl else {}
    elif path.startswith("/superset/explore_json") and (str(args.get("csv", "")).lower() == "true" or fmt(args.get("format")) or fmt(args.get("result_format"))):
        fd = _j.loads(args.get("form_data") or form.get("form_data") or "{}")
        ds = str(fd.get("datasource") or "")
        qc = {"datasource": {"id": int(ds.split("__")[0])} if ds.split("__")[0].isdigit() else {}, "queries": [{"columns": fd.get("groupby") or fd.get("all_columns") or [], "metrics": fd.get("metrics") or []}]}
    elif path.startswith("/api/v1/sqllab/export/") or path.rstrip("/") == "/api/v1/sqllab/export_streaming":
        cid = path.rstrip("/").rsplit("/", 1)[-1] if path.startswith("/api/v1/sqllab/export/") else form.get("client_id")
        q = _db.session.query(Query).filter_by(client_id=cid).one_or_none() if cid else None
        if q is None:
            return (None, "", "", "SQL Lab export")      # (None: what it reads can't be told; Studio decides as such)
        return (q.executed_sql or q.sql or "", q.catalog or "", q.schema or "", "SQL Lab export")
    else:
        return None
    dsid = ((qc or {}).get("datasource") or {}).get("id")
    ds = _db.session.get(SqlaTable, int(dsid)) if str(dsid or "").isdigit() else None
    if ds is None:
        return (None, "", "", "chart export")
    source = f'({ds.sql}) AS t' if ds.sql else ".".join('"' + p + '"' for p in (ds.schema, ds.table_name) if p)
    if ds.sql and (m := _re.fullmatch(r"\s*select\s+\*\s+from\s+([\w\".]+)\s*;?\s*", ds.sql, _re.I)):
        source = m.group(1)
    metrics = {m.metric_name: m.expression for m in ds.metrics}
    exprs = []
    for q in (qc or {}).get("queries") or []:
        for c in (q.get("columns") or []) + (q.get("groupby") or []):
            exprs.append(c if isinstance(c, str) else (c.get("sqlExpression") or c.get("column_name") or "*"))
        for mt in q.get("metrics") or []:
            if isinstance(mt, str):
                exprs.append(metrics.get(mt, "*"))
            else:
                exprs.append(mt.get("sqlExpression") or ((mt.get("column") or {}).get("column_name")) or "count(*)")
    cols = ", ".join(e if _re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", e or "") is None else f'"{e}"' for e in exprs if e) or "*"
    return (f"SELECT {cols} FROM {source}", ds.catalog or "", ds.schema or "", f"export of chart data ({ds.table_name})")


def _poldrix_downloads(app):
    """Every CSV and Excel export asks Studio first (its downloads switch, then the private data policy on what the export
    reads); Studio not answering: refused."""
    import requests as _rq
    from flask import g, jsonify, request

    @app.before_request
    def poldrix_check_export():
        try:
            got = _poldrix_export_sql(request.path, request.args, request.form if request.mimetype != "application/json" else {},
                                    request.get_json(silent=True) if request.mimetype == "application/json" else None)
        except Exception as e:                           # noqa: BLE001 — (can't tell what it reads: Studio decides as such)
            app.logger.warning("poldrix: reading an export request: %s", e)
            got = (None, "", "", "export")
        if got is None:
            return None
        sql, catalog, schema, what = got
        from flask_login import current_user
        user = getattr(g, "user", None) or current_user
        try:
            r = _rq.post("http://studio:8000/api/v1/internal/superset/download-check", timeout=15,
                         headers={"Authorization": f"Bearer {POLDRIX_SYNC_SECRET}"},
                         json={"sql": sql or "", "unknown": sql is None, "catalog": catalog, "schema": schema, "what": what,
                               "sub": getattr(user, "username", "") or ""})
            res = r.json() if r.ok else {"ok": False, "message": f"Studio didn't check this download ({r.status_code})."}
        except Exception:                                  # noqa: BLE001
            res = {"ok": False, "message": "Downloads are checked by Studio, which can't be reached right now: try again in a minute."}
        if not res.get("ok"):
            return jsonify(message=res.get("message"), errors=[{"message": res.get("message"), "error_type": "GENERIC_BACKEND_ERROR", "level": "error"}]), 403
        return None


# ── Studio's sync (POST /poldrix/internal/sync below), a function per part of its body ──
def _ws_role(sm, pid):
    name = WS_ROLE_PREFIX + str(pid)
    return sm.find_role(name) or sm.add_role(name)


def _person(sm, sub):
    return sm.find_user(username=sub)


def _sync_roles_of_workspaces(sm, body, out):
    from superset import db as sdb
    from superset.models.dashboard import Dashboard
    for pid, w in (body.get("workspaces") or {}).items():
        role = _ws_role(sm, pid)
        want = {sm.get_catalog_perm("Lakehouses", c) for c in w.get("catalogs") or []}
        for pv in list(role.permissions):          # lakehouses that left the workspace
            if pv.permission.name == "catalog_access" and pv.view_menu.name not in want:
                sm.del_permission_role(role, pv)
        for perm in want:
            sm.add_permission_role(role, sm.add_permission_view_menu("catalog_access", perm))
        shared = w.get("shared") or {}             # Studio: reports shared with other workspaces (their roles see them too, read-only)
        for dash_id in w.get("dashboards") or []:
            d = sdb.session.get(Dashboard, int(dash_id))
            roles = [role] + [_ws_role(sm, p) for p in shared.get(str(dash_id), []) if p != pid]
            if d is not None and sorted(r.name for r in d.roles) != sorted(r.name for r in roles):
                d.roles = roles
            if d is not None and not d.published:      # (a workspace's report has no draft: its role reaches published ones only)
                d.published = True
        out["workspaces"] += 1


def _sync_people(sm, body, out):
    from superset import db as sdb
    from superset.models.dashboard import Dashboard
    base = [r for r in (sm.find_role(n) for n in BASE_ROLES) if r]
    for u in body.get("users") or []:
        user = _person(sm, u["sub"])
        if user is None:                           # never signed in to Superset yet
            continue
        keep = [r for r in user.roles if not r.name.startswith(WS_ROLE_PREFIX) and r.name != "Alpha"]
        user.roles = keep + [r for r in base if r not in keep] + [_ws_role(sm, p) for p in u.get("workspaces") or []]
        if "edits" in u:                           # who may edit a workspace's reports: its contributors (Superset: the owners)
            edits = set(u["edits"])
            owned = u.get("dashboards")              # {workspace: its own dashboards}: shared ones carry its role too, never its owners
            ps = dict.fromkeys([*(u.get("workspaces") or []), *(owned or {})])   # (owned: also workspaces whose role they don't get, a reader's: never an owner there)
            for p in [x for x in ps if x not in (u.get("unknown") or [])]:
                q = sdb.session.query(Dashboard)
                q = q.filter(Dashboard.id.in_([int(x) for x in owned.get(p) or []])) if owned is not None else q.filter(Dashboard.roles.any(id=_ws_role(sm, p).id))
                for d in q.all():
                    for thing in [d, *d.slices]:
                        if p in edits and user not in thing.owners:
                            thing.owners = thing.owners + [user]
                        elif p not in edits and user in thing.owners:
                            thing.owners = [o for o in thing.owners if o != user]
        out["users"] += 1


def _sync_sign_outs(sm, body, out):
    for s in body.get("sign_out") or []:
        user = _person(sm, s.get("sub"))
        if user is None:
            continue
        user.roles = [r for r in user.roles if not r.name.startswith(WS_ROLE_PREFIX) and r.name != "Admin"]
        if s.get("disable"):
            user.active = False
        out["signed_out"] = out.get("signed_out", 0) + 1
    for sub_ in body.get("enable") or []:
        user = _person(sm, sub_)
        if user is not None:
            user.active = True


def _sync_grants(sm, body, out):
    from superset import db as sdb
    from superset.models.dashboard import Dashboard
    for g in body.get("grant") or []:
        user, role = _person(sm, g["sub"]), _ws_role(sm, g["workspace"])
        if user is not None and role not in user.roles:
            user.roles = user.roles + [role]
    for g in body.get("revoke") or []:
        user, name = _person(sm, g["sub"]), WS_ROLE_PREFIX + str(g["workspace"])
        if user is not None:
            user.roles = [r for r in user.roles if r.name != name]
            for d in (sdb.session.get(Dashboard, int(i)) for i in g.get("dashboards") or []):    # (owners get in without the role)
                for thing in [d, *d.slices] if d is not None else []:
                    if user in thing.owners:
                        thing.owners = [o for o in thing.owners if o != user]


def _sync_realtime(sm, body, out):
    from superset import db as sdb
    # live reports: a workspace's eventhouse as a database of its own, read-only, for its role only
    from superset.models.core import Database
    out["realtime"] = {}
    for pid, uri in (body.get("realtime") or {}).items():
        name = f"Eventhouse {pid}"
        d = sdb.session.query(Database).filter_by(database_name=name).one_or_none()
        if not uri:                                # real-time is off, or the workspace is gone
            if d is not None:
                from superset.connectors.sqla.models import SqlaTable
                if sdb.session.query(SqlaTable).filter_by(database_id=d.id).count() == 0:
                    sdb.session.delete(d)
            continue
        if d is None:
            d = Database(database_name=name)
            sdb.session.add(d)
        if not d.password or uri != d.sqlalchemy_uri_decrypted:
            d.set_sqlalchemy_uri(uri)
        d.expose_in_sqllab, d.allow_ctas, d.allow_cvas, d.allow_dml, d.allow_file_upload = True, False, False, False, False
        d.cache_timeout = 0
        sdb.session.flush()
        sm.add_permission_role(_ws_role(sm, pid), sm.add_permission_view_menu("database_access", d.perm or sm.get_database_perm(d.id, name)))
        out["realtime"][pid] = d.id


def _sync_metrics(sm, body, out):
    from superset import db as sdb
    # a semantic model's measures: saved metrics of its views' datasets (marked, so only those are replaced)
    out["metrics"] = {}
    for ds_id, wanted in (body.get("metrics") or {}).items():
        from superset.connectors.sqla.models import SqlaTable, SqlMetric
        t = sdb.session.get(SqlaTable, int(ds_id))
        if t is None:
            continue
        names = {m["name"]: m for m in wanted}
        have = {m.metric_name: m for m in t.metrics}
        for n, m in have.items():
            if '"poldrix"' in (m.extra or "") and n not in names:
                sdb.session.delete(m)
        for n, w in names.items():
            m = have.get(n)
            if m is None:
                m = SqlMetric(metric_name=n, table_id=t.id)
                sdb.session.add(m)
            m.expression, m.verbose_name, m.extra = w["expression"], w.get("label") or n, '{"poldrix": true}'
            m.d3format = w.get("format") or None
        out["metrics"][ds_id] = len(names)


def _sync_export_reports(sm, body, out):
    import json
    from superset import db as sdb
    from superset.models.dashboard import Dashboard
    # reports as text (Studio's Git sync and deployment; Studio checked who asks, and whose they are)
    out["reports"] = {}
    for dash_id in body.get("report_export") or []:
        from superset.connectors.sqla.models import SqlaTable
        d = sdb.session.get(Dashboard, int(dash_id))
        if d is None:
            continue
        used = {c.datasource_id for c in d.slices if c.datasource_type == "table"}
        try:
            for f in json.loads(d.json_metadata or "{}").get("native_filter_configuration") or []:
                used |= {t["datasetId"] for t in f.get("targets") or [] if isinstance(t.get("datasetId"), int)}
        except (ValueError, AttributeError, TypeError):
            pass
        out["reports"][str(d.id)] = {
            "position": d.position_json or "", "metadata": d.json_metadata or "", "css": d.css or "",
            "charts": [{"id": c.id, "name": c.slice_name, "type": c.viz_type, "params": c.params or "", "query_context": c.query_context or "",
                        "dataset": c.datasource_id if c.datasource_type == "table" else None} for c in d.slices],
            "datasets": [{"id": t.id, "name": t.table_name, "sql": t.sql or "", "database": t.database.database_name,
                          "columns": {c.column_name: c.type or "" for c in t.columns if not c.expression}}
                         for t in (sdb.session.get(SqlaTable, i) for i in used) if t is not None]}


def _sync_apply_report(sm, body, out):
    import json
    from flask import abort
    from superset import db as sdb
    from superset.models.dashboard import Dashboard
    a = body.get("report_apply")
    if a:
        from superset.connectors.sqla.models import SqlaTable
        from superset.models.slice import Slice
        d, user = sdb.session.get(Dashboard, int(a["dashboard"])), _person(sm, a["sub"])
        if d is None:
            abort(404)
        # columns the charts use that the dataset doesn't know: its table may not be there yet
        for i, cols in (a.get("columns") or {}).items():
            from superset.connectors.sqla.models import TableColumn
            t = sdb.session.get(SqlaTable, int(i))
            if t is not None:
                have = {c.column_name for c in t.columns}
                for n, typ in cols.items():
                    if n not in have:
                        sdb.session.add(TableColumn(column_name=n, type=typ or None, table_id=t.id, groupby=True, filterable=True,
                                                    is_dttm=typ.lower().startswith(("timestamp", "date"))))
        called, taken = {}, set()                  # (as Studio names them: reportdefs.names)
        for c in sorted(d.slices, key=lambda c: c.id):
            base = (c.slice_name or "Chart").strip() or "Chart"
            n, k = base, 2
            while n in taken:
                n, k = f"{base} ({k})", k + 1
            taken.add(n)
            called[n] = c
        now = {}
        for w in a["charts"]:
            t = sdb.session.get(SqlaTable, int(w["dataset"]))
            if t is None:
                abort(400)
            c = called.get(w["name"])
            if c is None or any(x.id != d.id for x in c.dashboards):      # (one that's on another report too stays as it is there)
                c = Slice(slice_name=w["name"], owners=[user] if user else [])
                sdb.session.add(c)
                c.dashboards = [d]
            elif c.slice_name != w["name"] and not w["name"].startswith(c.slice_name or "Chart"):
                c.slice_name = w["name"]
            c.viz_type, c.datasource_id, c.datasource_type, c.datasource_name = w["type"], t.id, "table", t.table_name
            c.perm, c.schema_perm, c.catalog_perm = t.perm, t.schema_perm, t.catalog_perm
            c.params, c.query_context = w["params"], w["query_context"]
            now[w["name"]] = c
        sdb.session.flush()
        keep = {c.id for c in now.values()}
        for c in list(d.slices):
            if c.id not in keep:
                d.slices.remove(c)
                sdb.session.flush()
                if not c.dashboards or all(x.id == d.id for x in c.dashboards):
                    c.dashboards = []
                    sdb.session.delete(c)
        d.slices = list(now.values())
        layout = {}
        for k, n in (a.get("layout") or {}).items():
            if isinstance(n, dict) and n.get("type") == "CHART":
                m = dict(n.get("meta") or {})
                c = now.get(m.pop("chart", None))
                if c is None:
                    continue
                n = {**n, "meta": {**m, "chartId": c.id, "sliceName": c.slice_name, "uuid": str(c.uuid)}}
            elif isinstance(n, dict) and n.get("type") == "HEADER":
                n = {**n, "meta": {**(n.get("meta") or {}), "text": d.dashboard_title}}
            layout[k] = n
        for n in layout.values():
            if isinstance(n, dict) and isinstance(n.get("children"), list):
                n["children"] = [x for x in n["children"] if x in layout]
        meta = dict(a.get("metadata") or {})
        for f in meta.get("native_filter_configuration") or []:
            ex = (f.get("scope") or {}).get("excluded")
            if isinstance(ex, list):
                f["scope"]["excluded"] = [now[x].id for x in ex if x in now]
        d.position_json, d.json_metadata, d.css = json.dumps(layout) if layout else "", json.dumps(meta), a.get("css") or ""
        sdb.session.flush()
        out["applied"] = d.id


def _sync_apply_brand(sm, body, out):
    import json
    from superset import db as sdb
    from superset.models.dashboard import Dashboard
    ba = body.get("brand_apply")
    if ba:                                         # a workspace's brand on its dashboards (Studio's brands.apply_reports)
        from superset.models.core import Theme
        theme, spec = None, ba.get("theme")
        if spec:                                   # (the brand's theme, found by its key: a renamed brand keeps it)
            theme = sdb.session.query(Theme).filter(Theme.theme_name.like(f"%{spec['key']}")).first()
            if theme is None:
                theme = Theme(is_system=False, is_system_default=False, is_system_dark=False)
                sdb.session.add(theme)
            theme.theme_name, theme.json_data = spec["name"], json.dumps(spec["json"])
            sdb.session.flush()
        n = 0
        for x in ba.get("dashboards") or []:
            d = sdb.session.get(Dashboard, int(x["id"]))
            if d is None:
                continue
            d.json_metadata, d.css = json.dumps(x.get("metadata") or {}), x.get("css") or ""
            if theme is not None:
                d.theme_id = theme.id
            elif d.theme is not None and "[poldrix brand " in (d.theme.theme_name or ""):
                d.theme_id = None
            n += 1
        for key in ba.get("drop_themes") or []:     # (a deleted brand's theme, once no dashboard has it)
            for t in sdb.session.query(Theme).filter(Theme.theme_name.like(f"%{key}")).all():
                if not sdb.session.query(Dashboard).filter_by(theme_id=t.id).count():
                    sdb.session.delete(t)
        out["branded"] = n


def _sync_usage(sm, body, out):
    from superset import db as sdb
    u = body.get("usage") or {}
    if u:                                          # how often dashboards were opened, per person and day
        import datetime as dt
        from superset.models.core import Log
        from sqlalchemy import func
        day = func.date(Log.dttm)
        since = dt.datetime.utcnow() - dt.timedelta(days=min(int(u.get("days") or 30), 400))
        rows = sdb.session.query(Log.dashboard_id, sm.user_model.username, sm.user_model.first_name, sm.user_model.last_name, day, func.count(), func.max(Log.dttm)).join(
            sm.user_model, sm.user_model.id == Log.user_id).filter(Log.action == "dashboard", Log.dashboard_id.in_([int(i) for i in u.get("dashboards") or []]), Log.dttm >= since).group_by(
            Log.dashboard_id, sm.user_model.username, sm.user_model.first_name, sm.user_model.last_name, day).limit(50_000)
        out["usage"] = [{"dash": d, "sub": s, "name": f"{a or ''} {b or ''}".strip(), "day": str(x), "n": n, "last": m.isoformat()} for d, s, a, b, x, n, m in rows]


def _sync_purge(sm, body, out):
    from superset import db as sdb
    from superset.models.dashboard import Dashboard
    p = body.get("purge") or {}
    if p:                                          # deleted for good in Studio
        from superset.connectors.sqla.models import SqlaTable
        from superset.models.slice import Slice
        dashes = [d for d in (sdb.session.get(Dashboard, int(i)) for i in p.get("dashboards") or []) if d is not None]
        tables = [t for t in (sdb.session.get(SqlaTable, int(i)) for i in p.get("datasets") or []) if t is not None]
        gone = {d.id for d in dashes}
        charts = {c.id: c for d in dashes for c in d.slices if all(x.id in gone for x in c.dashboards)}
        for t in tables:
            for c in sdb.session.query(Slice).filter_by(datasource_id=t.id, datasource_type="table"):
                charts[c.id] = c
        for c in charts.values():
            c.dashboards = []
            sdb.session.delete(c)
        for d in dashes:
            d.slices, d.roles = [], []
            sdb.session.delete(d)
        for t in tables:
            sdb.session.delete(t)
        out["purged"] = len(dashes) + len(charts) + len(tables)


SYNC_PARTS = (_sync_roles_of_workspaces, _sync_people, _sync_sign_outs, _sync_grants, _sync_realtime, _sync_metrics,
              _sync_export_reports, _sync_apply_report, _sync_apply_brand, _sync_usage, _sync_purge)      # (in this order)


def FLASK_APP_MUTATOR(app):
    _poldrix_thread_safe_celery_binding()
    _poldrix_embed_frame_ancestors(app)
    _poldrix_downloads(app)
    import threading as _th
    _warm, _warm_lock = {"done": False}, _th.Lock()

    @app.before_request
    def poldrix_bind_celery_tasks():
        """The first request makes and binds SQL Lab's task, alone, before any query can use it (see above)."""
        if _warm["done"]:
            return
        with _warm_lock:
            if _warm["done"]:
                return
            try:
                from superset import sql_lab
                from superset.extensions import celery_app
                t = sql_lab.get_sql_results
                t = t._get_current_object() if hasattr(t, "_get_current_object") else t
                for x in [t, *list(celery_app.tasks.values())]:
                    _ = x.request_stack.top if x.request_stack is not None else None
            except Exception as e:                       # noqa: BLE001 — (then as before)
                app.logger.warning("poldrix: binding Celery tasks first: %s", e)
            _warm["done"] = True
    import jwt as pyjwt
    from flask import request, session
    from flask_login import current_user, login_user

    jwks = pyjwt.PyJWKClient(f"{OIDC}/certs", cache_keys=True, lifespan=3600)

    @app.before_request
    def poldrix_bearer_login():
        auth = request.headers.get("Authorization", "")
        if not auth.startswith("Bearer "):
            return
        tok = auth[7:]
        try:
            claims = pyjwt.decode(tok, jwks.get_signing_key_from_jwt(tok).key, algorithms=["RS256"],
                                  issuer=ISSUER, options={"verify_aud": False,
                                                          "require": ["exp", "sub", "azp"]})
        except Exception:
            return                     # not ours: FAB's own JWT handling still applies
        if claims.get("azp") not in BEARER_CLIENTS:
            return
        if not poldrix_bearer_stands(claims):     # (ended at Studio: no sign-in, so no role sync that undoes a sign-out)
            return
        if not current_user.is_authenticated:
            from superset.extensions import appbuilder
            user = appbuilder.sm.auth_user_oauth(appbuilder.sm.poldrix_user_info(claims))
            if not user:               # (FAB refuses an inactive account: disabled in Studio, see sync "sign_out")
                return
            login_user(user)
            request.environ["poldrix.bearer_login"] = True     # (this request's only: no browser session made of it)
        if poldrix_request_token_for(claims, current_user.username):     # (its queries run with it: see above)
            request.environ["poldrix.request_token"] = (current_user.id, tok)      # (this request's only, like its header)

    @app.after_request
    def poldrix_bearer_no_session(response):
        """A sign-in by bearer token is for that one request: its sign-in is taken out of the session again, so no cookie
        signs anyone in after the token (or its ending at Studio). The rest of the session stays: Studio's next write
        needs the CSRF token it holds (reports.SupersetClient.call fetches it, then posts with it)."""
        if request.environ.get("poldrix.bearer_login"):
            for k in ("_user_id", "_fresh", "_id", "_remember", "_remember_seconds"):
                session.pop(k, None)
        return response

    def _request_token():
        from flask import has_request_context
        return request.environ.get("poldrix.request_token") if has_request_context() else None

    def _our_trino(database_id):
        from superset import db as sdb
        from superset.models.core import Database
        d = sdb.session.get(Database, database_id)
        return d is not None and d.url_object.get_backend_name() == "trino" and d.url_object.host == f"trino.{DOMAIN}"

    import superset.models.core as _models_core      # (Database's engine asks this name for the token)
    _models_core.get_oauth2_access_token = poldrix_request_token(_models_core.get_oauth2_access_token, _request_token, _our_trino)

    @app.route("/poldrix/internal/sync", methods=["POST"])
    def poldrix_internal_sync():
        """Studio -> Superset: which lakehouses and dashboards belong to which workspace, and who
        belongs to which workspace. Body (all parts optional):
          {"workspaces": {pid: {"catalogs": [...], "dashboards": [ids]}},
           "users": [{"sub": ..., "workspaces": [pid, ...]}],      # the full set for that person
           "grant": [{"sub": ..., "workspace": pid}], "revoke": [{"sub": ..., "workspace": pid, "dashboards": [ids]}],
           "realtime": {pid: database URI or null}, "purge": {"dashboards": [ids], "datasets": [ids]},
           "sign_out": [{"sub": ..., "disable": bool}], "enable": [sub, ...]}
        sign_out: someone Studio signed out everywhere (disabled, left, a reset second factor, admin role gone): their
        workspace roles and Admin go at once (their open Superset session sees nothing; a new sign-in gives back what
        they have then), and a disabled account is made inactive (FAB then refuses its session and any sign-in).
        enable: an account enabled again."""
        import hmac
        from flask import abort, jsonify
        from superset import db as sdb
        from superset.extensions import appbuilder
        if not POLDRIX_SYNC_SECRET or not hmac.compare_digest(
                request.headers.get("Authorization", ""), f"Bearer {POLDRIX_SYNC_SECRET}"):
            abort(401)
        sm = appbuilder.sm
        body = request.get_json(force=True, silent=True) or {}
        out = {"workspaces": 0, "users": 0}
        for part in SYNC_PARTS:
            part(sm, body, out)
        sdb.session.commit()
        return jsonify(out)

    from superset.extensions import csrf
    csrf.exempt(poldrix_internal_sync)

    @app.route("/poldrix/go")
    def poldrix_go():
        """Studio embeds go through here: straight on when signed in, else silent Keycloak SSO first."""
        from urllib.parse import quote, urlparse
        from flask import redirect
        nxt = request.args.get("next", "/")
        if urlparse(nxt).netloc or not nxt.startswith("/") or nxt.startswith("//"):
            nxt = "/"
        if not current_user.is_authenticated:      # sign in, then come back through here
            return redirect("/login/keycloak?next=" + quote("/poldrix/go?next=" + quote(nxt, safe=""), safe=""))
        url = _lakehouses_authorization()
        if url:
            session["poldrix_next"] = nxt
            return redirect(url)
        return redirect(nxt)

    def _lakehouses_authorization():
        """Charts query Trino with the viewer's own OAuth2 token for the Lakehouses database.
        A person without one yet would see "Authorization needed" in every chart; start that
        dance here instead (silent: they're signed in to Keycloak) and come back afterwards."""
        from flask import g
        from superset import db as sdb
        from superset.exceptions import OAuth2RedirectError
        from superset.models.core import Database, DatabaseUserOAuth2Tokens
        try:
            d = sdb.session.query(Database).filter_by(database_name="Lakehouses").one_or_none()
            if d is None or d.get_oauth2_config() is None:
                return None
            g.user = current_user
            if sdb.session.query(DatabaseUserOAuth2Tokens).filter_by(
                    user_id=current_user.id, database_id=d.id).first():
                return None
            d.db_engine_spec.start_oauth2_dance(d)
        except OAuth2RedirectError as e:
            return e.error.extra["url"]
        except Exception as e:           # never block the dashboard itself
            app.logger.warning("poldrix: Lakehouses authorization check failed: %r", e)
        return None

    # Keycloak's reason when the Lakehouses authorization fails (Superset only keeps "400 Bad Request")
    from superset.db_engine_specs.base import BaseEngineSpec
    _orig_token = BaseEngineSpec.get_oauth2_token.__func__

    def _get_oauth2_token(cls, config, code, code_verifier=None):
        import requests as _rq
        from flask import g
        try:
            return _orig_token(cls, config, code, code_verifier)
        except _rq.HTTPError as e:
            try:
                j = e.response.json()
                g.poldrix_oauth_error = j.get("error_description") or j.get("error") or e.response.text[:300]
            except ValueError:
                g.poldrix_oauth_error = e.response.text[:300]
            raise
    BaseEngineSpec.get_oauth2_token = classmethod(_get_oauth2_token)

    # A refresh token Keycloak no longer knows (offline session gone: revoked, expired,
    # Keycloak restored from a backup) comes back as a plain HTTP 400. Superset only drops
    # the stored token and restarts the authorization for the engine's own OAuth2
    # exception, so without this the dead token stays and every chart fails for good.
    _orig_fresh = BaseEngineSpec.get_oauth2_fresh_token.__func__

    def _get_oauth2_fresh_token(cls, config, refresh_token):
        import requests as _rq
        try:
            return _orig_fresh(cls, config, refresh_token)
        except _rq.HTTPError as e:
            r = e.response
            try:
                err = (r.json() or {}).get("error") if r is not None else None
            except ValueError:
                err = None
            if r is not None and r.status_code in (400, 401) and err in ("invalid_grant", "invalid_token"):
                app.logger.info("poldrix: refresh token rejected by Keycloak (%s); re-authorizing", err)
                raise cls.oauth2_exception(f"refresh token rejected: {err}") from e
            raise
    BaseEngineSpec.get_oauth2_fresh_token = classmethod(_get_oauth2_fresh_token)

    HINTS = {
        "offline tokens not allowed": "Your Keycloak account may not hold offline tokens (it lacks the realm's "
                                      "default role, default-roles-poldrix). An administrator can add that role to "
                                      "your account in Keycloak (Users → you → Role mapping).",
        "code not valid": "The sign-in code expired or was used twice. Reload the report to try again.",
        "pkce": "The sign-in took too long (over 5 minutes). Reload the report to try again.",
    }

    def _auth_failed_page(reason, nxt):
        import html
        from flask import make_response
        hint = next((h for k, h in HINTS.items() if k in (reason or "").lower()),
                    "Reload the report to try again; if it keeps failing, an administrator can look up this "
                    "reason in Keycloak's events.")
        body = f"""<!doctype html><meta charset="utf-8"><title>Authorization failed</title>
<style>body{{font:15px/1.5 system-ui,sans-serif;margin:40px;max-width:640px;color:#1f2937}}
code{{background:#f3f4f6;padding:2px 5px;border-radius:4px}}a{{color:#0f766e}}</style>
<h2>Couldn't authorize reports to read the lakehouses for you</h2>
<p>Charts run their queries as you, so Superset first gets a personal token for the lakehouses from
Keycloak (once). Keycloak refused: <code>{html.escape(reason or "no reason given")}</code></p>
<p><b>What to do:</b> {html.escape(hint)}</p>
<p><a href="{html.escape(nxt or '/')}">Retry</a></p>"""
        r = make_response(body, 400)
        r.headers["Content-Type"] = "text/html; charset=utf-8"
        return r

    @app.after_request
    def poldrix_after_oauth2(response):
        """Back to the dashboard after the Lakehouses authorization (instead of Superset's
        self-closing popup page); a readable page when it fails."""
        if request.path.rstrip("/") == "/api/v1/database/oauth2":
            from flask import g, redirect
            if response.status_code == 200:
                nxt = session.pop("poldrix_next", None)
                if nxt:
                    return redirect(nxt)
            elif response.status_code >= 400:
                nxt = session.pop("poldrix_next", None)
                return _auth_failed_page(getattr(g, "poldrix_oauth_error", None) or f"HTTP {response.status_code}",
                                         "/poldrix/go?next=" + __import__("urllib.parse").parse.quote(nxt or "/", safe=""))
        return response

# ── data: per-user OAuth2 for the Trino connection ──
DATABASE_OAUTH2_CLIENTS = {
    "Trino": {
        "id": "superset",
        "secret": os.environ["SUPERSET_CLIENT_SECRET"],
        "scope": "openid offline_access",           # offline: survives idle SSO sessions
        "redirect_uri": f"{PUBLIC_URL}/api/v1/database/oauth2/",
        "authorization_request_uri": f"{OIDC}/auth",
        "token_request_uri": f"{OIDC}/token",
        "request_content_type": "data",
    },
}
DATABASE_OAUTH2_REDIRECT_URI = f"{PUBLIC_URL}/api/v1/database/oauth2/"

FEATURE_FLAGS = {"DASHBOARD_RBAC": True,
                 # chart data may differ per viewer (row and column security): never shared between people if caching is turned on
                 "CACHE_IMPERSONATION": True, "CACHE_QUERY_BY_USER": True}
SQLLAB_TIMEOUT = 300


# ── Looks like Poldrix (Studio's accent and name; the logo leads back to Studio) ──
# Superset follows the browser's light/dark preference when both themes are set, like Studio.
APP_NAME = "Poldrix reports"
FAVICONS = [{"href": "/static/assets/images/poldrix.svg"}]      # (Poldrix's mark, images/superset/poldrix.svg)
_POLDRIX_TOKENS = {
    "brandAppName": APP_NAME, "brandLogoAlt": "poldrix", "brandLogoHref": f"https://{DOMAIN}/",
    "brandLogoUrl": "/static/assets/images/poldrix.svg", "brandLogoMargin": "18px 0",
    "brandLogoHeight": "24px", "brandSpinnerUrl": None, "brandSpinnerSvg": None,
    "colorPrimary": "#0f7b6c", "colorLink": "#0f7b6c", "colorError": "#b42318", "colorWarning": "#b7791f",
    "colorSuccess": "#1f7a3f", "colorInfo": "#0e64b4",
    "fontUrls": [], "fontFamily": "Inter, Helvetica, Arial, sans-serif",
    "fontFamilyCode": "'IBM Plex Mono', 'Courier New', monospace",
    "transitionTiming": 0.3, "brandIconMaxWidth": 37, "fontSizeXS": "8", "fontSizeXXL": "28",
    "fontWeightNormal": "400", "fontWeightLight": "300", "fontWeightStrong": "500", "fontWeightBold": "700",
    "colorEditorSelection": "#e3f3f0",
}
THEME_DEFAULT = {"token": _POLDRIX_TOKENS, "algorithm": "default"}
THEME_DARK = {"token": {**_POLDRIX_TOKENS, "colorPrimary": "#2bb3a0", "colorLink": "#44c4b2",
                        "colorEditorSelection": "#163a35"}, "algorithm": "dark"}


# ── the eventhouse's cluster-wide system views, kept out of SQL Lab and charts on an eventhouse ─────────────
# (an identical copy of Studio's app/rwguard.py ALLOWED, BLOCKED, OUTBOUND, blocked() and what it uses: tests/unit/test_rwguard.py)
import functools
import re

RW_ALLOWED = frozenset({
    "rw_relations", "rw_tables", "rw_materialized_views", "rw_views", "rw_sources", "rw_sinks", "rw_indexes",
    "rw_columns", "rw_schemas", "rw_functions", "rw_secrets", "rw_subscriptions", "rw_types", "rw_description",
    "rw_depend", "rw_connections", "rw_system_tables", "rw_features", "rw_relation_info", "rw_table_stats",
})
RW_BLOCKED = frozenset({
    "rw_event_logs", "rw_databases", "rw_users", "rw_user_secrets", "rw_streaming_jobs", "rw_streaming_job_info",
    "rw_streaming_job_config", "rw_streaming_parallelism", "rw_actors", "rw_actor_infos", "rw_actor_splits",
    "rw_actor_id_to_ddl", "rw_fragments", "rw_fragment_infos", "rw_fragment_id_to_ddl", "rw_fragment_parallelism",
    "rw_fragment_backfill_progress", "rw_table_fragments", "rw_internal_tables", "rw_internal_table_info",
    "rw_ddl_progress", "rw_backfill_info", "rw_cdc_progress", "rw_recovery_info", "rw_meta_snapshot",
    "rw_worker_nodes", "rw_worker_actor_count", "rw_resource_groups", "rw_rate_limit", "rw_refresh_table_state",
    "rw_sink_decouple", "rw_sink_log_store_tables", "rw_kafka_job_lag", "rw_kafka_source_metrics",
    "rw_unmigrated_tables", "rw_iceberg_all_files", "rw_iceberg_files", "rw_iceberg_snapshots",
    "rw_iceberg_compaction_schedules", "iceberg_tables", "iceberg_namespace_properties",
    "rw_hummock_branched_objects", "rw_hummock_checkpoint_version", "rw_hummock_compact_task_assignment",
    "rw_hummock_compact_task_progress", "rw_hummock_compaction_group_configs", "rw_hummock_current_version",
    "rw_hummock_meta_configs", "rw_hummock_pinned_versions", "rw_hummock_snapshot", "rw_hummock_sstables",
    "rw_hummock_table_change_log", "rw_hummock_table_watermark", "rw_hummock_version_deltas",
    # pg_catalog views of the whole cluster (other workspaces' databases and users) and view definitions by id
    "pg_database", "pg_roles", "pg_user", "pg_shadow", "pg_authid", "pg_auth_members", "pg_stat_activity",
    "pg_locks", "pg_shdescription", "pg_tablespace", "pg_get_viewdef", "pg_get_indexdef",
})
# table functions that read from other servers (file_scan's s3/gcs/azblob at any endpoint): the platform calling them
RW_OUTBOUND = frozenset({"file_scan", "postgres_query", "mysql_query"})
RW_BLOCKED = RW_BLOCKED | RW_OUTBOUND
_extra: set = set()
_WORD = re.compile(r"[a-z_][a-z0-9_$]*")
ALLOWED, BLOCKED = RW_ALLOWED, RW_BLOCKED
STARTS = frozenset("""select with values table explain describe desc analyze create drop alter insert update delete truncate comment show set
    reset flush refresh begin start commit rollback abort end grant revoke wait declare fetch close discard""".split())
SHOWS = frozenset("""tables views materialized internal sources sinks indexes index columns create schemas functions subscriptions
    connections secrets time timezone search_path server_version transaction cursors subscription function""".split())                # (not: processlist, jobs, databases, cluster, parameters, all, …)
_FIRST = re.compile(r"\s*([a-z_]\w*|\S)?\s*([a-z_]\w*|\S)?")      # (however much space is before or between them)
CLUSTER = "statements about the whole eventhouse"


def started(sql: str) -> str | None:
    """CLUSTER when a statement of `sql` isn't one of STARTS, or shows what's the whole cluster's."""
    for d in (True, False):
        for e in (True, False):
            for part in _scan(sql or "", d, e, texts=False).lower().split(";"):
                first, second = _FIRST.match(part).groups()
                if first is None or not d and first == "$":                   # (nothing; or the rest of a $$ … ; … $$, read as if it weren't one)
                    continue
                if first != "(" and first not in STARTS or first == "show" and second and second not in SHOWS \
                        or first in ("describe", "desc", "explain") and second == "fragment" \
                        or first == "alter" and second in ("system", "fragment", "worker", "compaction", "resource"):
                    return CLUSTER
    return None


def blocked(sql: str) -> str | None:
    """The first system view `sql` names that it may not, or None."""
    s = (sql or "").lower()
    if re.search(r"\bu&['\"]", s):           # escaped identifiers could spell one
        return "U& escapes"
    s = s.replace('"', "")                    # "rw_event_logs" is rw_event_logs
    words = _WORD.findall(s)
    for w in words:
        if w in BLOCKED or w in _extra:
            return w
    if (bad := started(sql)):
        return bad
    for m in (m for x in readings(sql) for m in re.finditer(r"\brw_catalog\s*\.\s*([a-z_][a-z0-9_$]*)", x)):
        if m.group(1) not in ALLOWED:         # (a newer RisingWave's view: closed until it's checked)
            return m.group(1)
    return None


_COMMENT = re.compile(r"--[^\n]*|/\*.*?(?:\*/|\Z)", re.S)
_TEXT = re.compile(r"'(?:[^']|'')*'|\"(?:[^\"]|\"\")*\"|" + _COMMENT.pattern, re.S)


def _nested(s: str) -> str:
    """Without block comments, those within others too."""
    out, depth, at = [], 0, 0
    for m in re.finditer(r"/\*|\*/", s):
        if m[0] == "/*":
            if not depth:
                out.append(s[at:m.start()])
            depth += 1
        elif depth:
            depth -= 1
            at = m.end()
    return " ".join([*out, *([] if depth else [s[at:]])])


_PIECE = re.compile(r"""(?P<word>[a-z_0-9\u0080-\U0010ffff][\w$]*)|(?P<text>'(?:[^']|'')*')|(?P<name>"(?:[^"]|"")*")|(?P<line>--[^\n]*)|(?P<open>/\*)|(?P<dollar>\$(?:[a-z_]\w*)?\$)""", re.I)
_ESCAPED = re.compile(r"'(?:[^'\\]|\\.|'')*'", re.S)
_EDGE = re.compile(r"/\*|\*/")


def _scan(s: str, dollars: bool, escapes: bool, nested: bool = True, texts: bool = True) -> str:
    """The text without its comments (texts=False: nor what's in quotes), read from left to right as an engine does: a comment in a string isn't one, nor is a string in a
    comment. Where engines differ ($…$ texts, E'…\\'…', comments in comments) the caller asks both ways. In the case it's written in: $A$ isn't $a$."""
    out, at, i = [], 0, 0
    while (m := _PIECE.search(s, i)):
        i, kind = m.end(), m.lastgroup
        if kind == "word" and escapes and m[0] in ("e", "E") and (t := _ESCAPED.match(s, i)):
            i = t.end()
            if not texts:
                out.append(s[at:m.start()] + " ''")
                at = i
        elif kind in ("text", "name") and not texts:
            out.append(s[at:m.start()] + (" ''" if kind == "text" else ' "x"'))
            at = i
        elif kind == "dollar":
            if dollars:
                before = m.start()
                end = s.find(m[0], i)
                i = len(s) if end < 0 else end + len(m[0])
                if not texts:
                    out.append(s[at:before] + " ''")
                    at = i
            else:
                i = m.start() + 1
        elif kind in ("line", "open"):
            out.append(s[at:m.start()])
            if kind == "open":
                depth = 1
                while depth and (e := _EDGE.search(s, i)):
                    i, depth = e.end(), depth - 1 if e[0] == "*/" else depth + 1 if nested else depth
                if depth:
                    i = len(s)
            at = i
    return " ".join([*out, s[at:]])


@functools.lru_cache(maxsize=2)                             # (one statement is read for several things)
def readings(sql: str) -> list[str]:
    """People's SQL (lower case, names without their quotes) as a guard has to read it: as written, without comments (create/**/connection;
    nested ones), and without strings and comments (a '/*' or '--' in a string hides nothing)."""
    s = (sql or "").lower()
    return [x.replace('"', " ") for x in dict.fromkeys(
        (s, *((_scan(sql, d, e, n).lower() for d in (True, False) for e in (True, False) for n in (True, False)) if "--" in s or "/*" in s else ()), _COMMENT.sub(" ", s), _nested(s), _TEXT.sub(lambda m: m[0] if m[0][0] == '"' else " ", s)))]


def SQL_QUERY_MUTATOR(sql, database=None, **kwargs):     # noqa: N802 — Superset's setting
    """Queries on a workspace's eventhouse database may not read RisingWave's cluster-wide system views."""
    if database is not None and (database.database_name or "").startswith("Eventhouse "):
        bad = blocked(sql)
        if bad:
            from superset.exceptions import SupersetException
            raise SupersetException(f"{bad} isn't available here: it reaches other servers." if bad in RW_OUTBOUND else
                                    f"{bad} isn't available here: it shows other workspaces' eventhouse data.")
    return sql
