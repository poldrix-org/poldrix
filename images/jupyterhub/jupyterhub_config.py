"""JupyterHub for Poldrix: Keycloak login, one Docker container per user.

Notebooks act as the user everywhere with the user's Keycloak access token (audiences:
lakekeeper, trino). The hub keeps the user's *offline* refresh token in auth_state and
refreshes the access token before it expires; notebook servers ask /hub/api/poldrix/token for
the current *access* token with their own server token (see `poldrix.token()` in the notebook
image). The refresh token never leaves the hub: notebook code (anyone's shared notebook, run
by a colleague) must not be able to read a long-lived credential (decision 0003).
"""
import base64
import json
import os
import sys
import time

c = get_config()  # noqa: F821

DOMAIN = os.environ["POLDRIX_DOMAIN"]
REALM = f"https://auth.{DOMAIN}/realms/poldrix/protocol/openid-connect"
STUDIO = f"https://{DOMAIN}"
FRAME_CSP = {"Content-Security-Policy": f"frame-ancestors 'self' {STUDIO}"}

# ── hub ──
c.JupyterHub.bind_url = "http://0.0.0.0:8000"
c.JupyterHub.hub_ip = "0.0.0.0"
c.JupyterHub.hub_connect_ip = "jupyterhub"
c.JupyterHub.db_url = "sqlite:////srv/jupyterhub/data/jupyterhub.sqlite"
# a hub restart (every deploy of this image) leaves people's notebook servers running: the hub
# finds them again at start-up (DockerSpawner state is in the database); the idle culler still stops them
c.JupyterHub.cleanup_servers = False
c.JupyterHub.cookie_secret_file = "/srv/jupyterhub/data/jupyterhub_cookie_secret"
c.JupyterHub.tornado_settings = {"headers": FRAME_CSP}
c.JupyterHub.default_url = "/hub/home"

# ── login: Keycloak ──
c.JupyterHub.authenticator_class = "generic-oauth"
c.GenericOAuthenticator.client_id = "jupyterhub"
c.GenericOAuthenticator.client_secret = os.environ["JUPYTERHUB_CLIENT_SECRET"]
NB_HOST = os.environ.get("NOTEBOOKS_HOST") or f"notebooks.{DOMAIN}"
c.GenericOAuthenticator.oauth_callback_url = f"https://{NB_HOST}/hub/oauth_callback"
if os.environ.get("NOTEBOOKS_USER_SUBDOMAINS", "").lower() in ("1", "true", "yes"):
    # one origin per person (<name>.NB_HOST): a page in one person's server can't act on the
    # hub or on anyone else's server as whoever opens it (decision 0003)
    c.JupyterHub.subdomain_host = f"https://{NB_HOST}"
c.GenericOAuthenticator.authorize_url = f"{REALM}/auth"
c.GenericOAuthenticator.token_url = f"{REALM}/token"
c.GenericOAuthenticator.userdata_url = f"{REALM}/userinfo"
if os.environ.get("POLDRIX_TLS_MODE") == "local":
    # an evaluation install's own certificate (--try): the hub calls Keycloak through curl, which reads none of
    # SSL_CERT_FILE, REQUESTS_CA_BUNDLE or CURL_CA_BUNDLE, so it gets the trust bundle by name
    c.GenericOAuthenticator.http_request_kwargs = {"ca_certs": "/etc/poldrix-local-ca/ca-certificates.crt"}
# out of Keycloak too, then back to the hub's front page (its sign-in), not to a Keycloak page on auth.<domain>
c.GenericOAuthenticator.logout_redirect_url = (f"{REALM}/logout?client_id=jupyterhub"
                                               f"&post_logout_redirect_uri=https%3A%2F%2F{NB_HOST}%2F")
# offline_access: the refresh token survives Keycloak's 30-minute session idle timeout,
# so long-idle notebooks can still get fresh tokens
c.GenericOAuthenticator.scope = ["openid", "profile", "email", "offline_access"]
c.GenericOAuthenticator.username_claim = "preferred_username"
c.GenericOAuthenticator.manage_groups = True
c.GenericOAuthenticator.auth_state_groups_key = "oauth_user.groups"
c.GenericOAuthenticator.admin_groups = {"poldrix-admins"}
c.GenericOAuthenticator.allow_all = True          # data access is still governed by Lakekeeper/OpenFGA
c.Authenticator.auto_login = True
c.Authenticator.enable_auth_state = True          # needs JUPYTERHUB_CRYPT_KEY
c.Authenticator.refresh_pre_spawn = True
c.Authenticator.auth_refresh_age = int(os.environ.get("AUTH_REFRESH_AGE", "300"))  # re-check at most every 5 min
REFRESH_WHEN_LEFT = int(os.environ.get("TOKEN_REFRESH_WHEN_LEFT", "3600"))


def _expires_at(jwt: str) -> float:
    try:
        return json.loads(base64.urlsafe_b64decode(jwt.split(".")[1] + "=="))["exp"]
    except Exception:
        return 0


# Co-editing: one shared server per workspace, run by a hub user that isn't a person (poldrix-ws-<id>, made by
# Studio through /hub/api/poldrix/collab): it never signs in to Keycloak; its token is the workspace identity's, from Studio.
WS_PREFIX = "poldrix-ws-"


def _no_person_as_a_workspace_server(authenticator, handler, authentication):
    """No sign-in lands on a workspace's co-editing hub user (poldrix-ws-<id>: Studio makes it through the hub API, never a
    person): an account that happens to carry such a name (a directory pushing one) is refused, not let into the
    workspace identity's server and token. (Studio's directory refuses such names too: directory.reserved_username.)"""
    if authentication and str(authentication.get("name") or "").lower().startswith(WS_PREFIX):
        authenticator.log.warning("refused a sign-in as %s: a workspace's co-editing server, not a person", authentication["name"])
        return None
    return authentication


c.GenericOAuthenticator.post_auth_hook = _no_person_as_a_workspace_server
COLLAB_IMAGE = os.environ["NOTEBOOK_COLLAB_IMAGE"]     # (compose.yaml passes it with the release's tag, as NOTEBOOK_IMAGE)
STUDIO_INTERNAL = os.environ.get("STUDIO_INTERNAL_URL", "http://studio:8000/api/v1/internal")


def writers_group(name: str) -> str:
    return f"{name}-writers"


async def refresh_before_expiry(authenticator, user, auth_state):
    """Refresh proactively: hand out tokens with at least ~REFRESH_WHEN_LEFT seconds left
    (OAuthenticator's default only refreshes after a token has already been rejected)."""
    if user.name.startswith(WS_PREFIX):
        return True                                   # (a workspace's co-editing server: no Keycloak login to refresh)
    if not auth_state or not auth_state.get("access_token"):
        return None                                   # default handling -> new login
    if _expires_at(auth_state["access_token"]) - time.time() > REFRESH_WHEN_LEFT:
        # still fresh enough, but is the Keycloak session behind it? (someone disabled or signed out everywhere: Studio
        # ends their Keycloak sessions, and the token's userinfo stops answering) Checked every auth_refresh_age.
        try:
            await authenticator.httpfetch(authenticator.userdata_url, method="GET", parse_json=True,
                                          headers={"Authorization": f"Bearer {auth_state['access_token']}"})
        except Exception as e:
            if getattr(e, "code", None) in (401, 403):
                authenticator.log.info(f"{user.name}: their Keycloak session ended; login required")
                return False
        return True
    refresh_token = auth_state.get("refresh_token")
    if not refresh_token:
        return False
    try:
        token_info = await authenticator.get_token_info(
            None, authenticator.build_refresh_token_request_params(refresh_token))
    except Exception as e:
        authenticator.log.info(f"token refresh for {user.name} failed: {e}; login required")
        return False
    token_info.setdefault("refresh_token", refresh_token)
    authenticator.log.info(f"refreshed access token for {user.name}")
    return await authenticator._token_to_auth_model(token_info)


c.GenericOAuthenticator.refresh_user_hook = refresh_before_expiry

# ── servers: one container per user ──
c.JupyterHub.spawner_class = "docker"
c.DockerSpawner.image = os.environ["NOTEBOOK_IMAGE"]
c.DockerSpawner.pull_policy = "ifnotpresent"
# notebook containers live on their own network: only the hub and the public HTTPS edge
# are reachable from user code, never the internal services (filer, OPA, databases...)
c.DockerSpawner.network_name = os.environ.get("NOTEBOOK_NETWORK", "poldrix_nb")
c.DockerSpawner.remove = True
c.DockerSpawner.name_template = "poldrix-nb-{username}"
c.DockerSpawner.notebook_dir = "/home/jovyan/work"
c.DockerSpawner.volumes = {"poldrix-nb-{username}": "/home/jovyan/work"}
if os.environ.get("POLDRIX_TLS_MODE") == "local":
    c.DockerSpawner.volumes["poldrix-nb-local-ca"] = {"bind": "/etc/poldrix-local-ca", "mode": "ro"}
    c.DockerSpawner.environment = {
        "SSL_CERT_FILE": "/etc/poldrix-local-ca/ca-certificates.crt",
        "REQUESTS_CA_BUNDLE": "/etc/poldrix-local-ca/ca-certificates.crt",
        "CURL_CA_BUNDLE": "/etc/poldrix-local-ca/ca-certificates.crt",
        "JAVA_TOOL_OPTIONS": "-Djavax.net.ssl.trustStore=/etc/poldrix-local-ca/cacerts -Djavax.net.ssl.trustStorePassword=changeit",
    }
c.DockerSpawner.mem_limit = os.environ.get("NOTEBOOK_MEM_LIMIT", "2G")
c.DockerSpawner.cpu_limit = float(os.environ.get("NOTEBOOK_CPU_LIMIT", "2"))
c.DockerSpawner.http_timeout = 120
# hardened: no capabilities, no privilege gain through setuid binaries (the image has none left)
c.DockerSpawner.extra_host_config = {"cap_drop": ["ALL"], "security_opt": ["no-new-privileges:true"]}
c.DockerSpawner.start_timeout = 300
c.Spawner.default_url = "/lab"
c.Spawner.args = [
    "--ServerApp.tornado_settings=" + json.dumps({"headers": FRAME_CSP}),
    "--ServerApp.contents_manager_class=poldrix_contents.PoldrixContentsManager",
    # window.jupyterapp: Studio's notebook shell drives the embedded JupyterLab through it
    # (images/notebook/poldrix-embed.js). Same origin only: any script there could already act as you.
    "--LabApp.expose_app_in_browser=True",
    # a kernel idle this long is shut down even with its notebook open in a tab (each one holds
    # memory: a Spark session alone is 1 GB+ of the server's 2 GB); never while it's running code
    f"--MappingKernelManager.cull_idle_timeout={int(os.environ.get('NOTEBOOK_KERNEL_IDLE_TIMEOUT', '1800'))}",
    "--MappingKernelManager.cull_interval=300",
    "--MappingKernelManager.cull_connected=True",
    "--MappingKernelManager.cull_busy=False",
]


async def pass_identity(spawner):
    """Give the notebook server the user's (fresh) Keycloak token. A workspace's co-editing server: its own image (with
    jupyter-collaboration and the read-only rule for viewers), 4 GB / 2 CPUs, and no token at start (it asks the hub)."""
    if spawner.user.name.startswith(WS_PREFIX):
        spawner.image = COLLAB_IMAGE
        spawner.mem_limit = os.environ.get("COLLAB_MEM_LIMIT", "4G")
        spawner.cpu_limit = float(os.environ.get("COLLAB_CPU_LIMIT", "2"))
        spawner.environment.update({"POLDRIX_DOMAIN": DOMAIN, "POLDRIX_TOKEN": "", "POLDRIX_USER": spawner.user.name,
                                    "POLDRIX_COLLAB": "1", "POLDRIX_COLLAB_WRITERS": writers_group(spawner.user.name)})
        return
    auth_state = await spawner.user.get_auth_state() or {}
    spawner.environment.update({
        "POLDRIX_DOMAIN": DOMAIN,
        "POLDRIX_TOKEN": auth_state.get("access_token", ""),
        "POLDRIX_USER": spawner.user.name,
    })


c.Spawner.pre_spawn_hook = pass_identity
# notebook servers may ask for their user's current access token (custom:poldrix:token), never
# for auth_state itself (it holds the offline refresh token)
BASE_SERVER_SCOPES = ["users:activity!user", "access:servers!server", "read:users:name!user", "custom:poldrix:token!user"]


def server_token_scopes(spawner):
    """A co-editing server may also read its workspace's writers group (its read-only rule for everybody else)."""
    if spawner.user.name.startswith(WS_PREFIX):
        return [*BASE_SERVER_SCOPES, f"read:groups!group={writers_group(spawner.user.name)}"]
    return BASE_SERVER_SCOPES


c.Spawner.server_token_scopes = server_token_scopes
c.JupyterHub.custom_scopes = {
    "custom:poldrix:token": {"description": "Get the user's current Keycloak access token (not the refresh token)."},
    "custom:poldrix:server-token": {"description": "Mint a short-lived token that only reaches, or only "
                                                 "starts/stops, one user's notebook server (Studio)."},
    "custom:poldrix:collab": {"description": "Make a workspace's co-editing user and share its server with the workspace's "
                                           "members (poldrix-ws- users only; Studio)."},
}


def _token_handler():
    from jupyterhub.apihandlers.base import APIHandler
    from jupyterhub.user import User
    from tornado import web

    class PoldrixToken(APIHandler):
        """GET /hub/api/poldrix/token -> {"access_token": ...}: refreshed first if it's close to
        expiry (refresh_user_hook), for a token holding custom:poldrix:token for its own user."""
        async def get(self):
            user = self.current_user
            if not isinstance(user, User):
                raise web.HTTPError(403, "a user's (or their server's) token is required")
            if not any(sc == "custom:poldrix:token" or sc.startswith("custom:poldrix:token!")
                       for sc in self.expanded_scopes):
                raise web.HTTPError(403, "missing scope custom:poldrix:token")
            if user.name.startswith(WS_PREFIX):        # (a co-editing server: the workspace identity's token, from Studio)
                import urllib.parse
                from tornado.httpclient import AsyncHTTPClient, HTTPClientError
                try:
                    r = await AsyncHTTPClient().fetch(f"{STUDIO_INTERNAL}/collab/token?user={urllib.parse.quote(user.name)}",
                                                      headers={"Authorization": f"Bearer {os.environ['STUDIO_HUB_TOKEN']}"},
                                                      request_timeout=30)
                except HTTPClientError as e:
                    raise web.HTTPError(502, f"Studio: {e.code}") from None
                self.set_header("Cache-Control", "no-store")
                self.write({"access_token": json.loads(r.body or b"{}").get("access_token", "")})
                return
            await self.refresh_auth(user, force=False)
            st = await user.get_auth_state() or {}
            self.set_header("Cache-Control", "no-store")
            self.write({"access_token": st.get("access_token", "")})
    return PoldrixToken


# What a server token minted for Studio may do: nothing else (no custom:poldrix:token, no tokens of
# its own), so holding this scope never yields a person's Keycloak token or more of the hub.
SERVER_TOKEN_KINDS = {
    "access": (lambda name: [f"access:servers!server={name}/"], 60),     # Monitor: list/stop sessions
    "manage": (lambda name: [f"servers!user={name}"], 300),              # start / stop / restart it
}


def _server_token_handler():
    from jupyterhub.apihandlers.base import APIHandler
    from tornado import web

    class PoldrixServerToken(APIHandler):
        """POST /hub/api/poldrix/server-token/<user> {"kind": "access" | "manage"} -> {"token": ...}:
        for a holder of custom:poldrix:server-token (Studio's service), a token of that user limited
        to their default server, valid 60 s (access) or 5 min (manage)."""
        async def post(self, name):
            if not any(sc == "custom:poldrix:server-token" or sc.startswith("custom:poldrix:server-token!")
                       for sc in self.expanded_scopes):
                raise web.HTTPError(403, "missing scope custom:poldrix:server-token")
            kind = (self.get_json_body() or {}).get("kind", "access")
            if kind not in SERVER_TOKEN_KINDS:
                raise web.HTTPError(400, f"kind must be one of {sorted(SERVER_TOKEN_KINDS)}")
            user = self.find_user(name)
            if user is None:
                raise web.HTTPError(404, "no such user")
            scopes, ttl = SERVER_TOKEN_KINDS[kind]
            token = user.new_api_token(note=f"poldrix server-token ({kind}) for {self.current_user.name}",
                                       expires_in=ttl, scopes=scopes(user.name))
            self.log.info("poldrix: %s minted a %s server token for %s", self.current_user.name, kind, user.name)
            self.set_header("Cache-Control", "no-store")
            self.write({"token": token, "expires_in": ttl})
    return PoldrixServerToken


def _collab_handler():
    from jupyterhub import orm
    from jupyterhub.apihandlers.base import APIHandler
    from tornado import web

    class PoldrixCollab(APIHandler):
        """POST /hub/api/poldrix/collab/<poldrix-ws-…> {"writers": [names], "readers": [names]} (Studio, custom:poldrix:collab):
        makes the workspace's co-editing user if needed, sets its writers group, and shares its server with exactly
        these people (others' shares removed). Only poldrix-ws- users: it can't touch a person's server or group."""
        async def post(self, name):
            if not any(sc == "custom:poldrix:collab" or sc.startswith("custom:poldrix:collab!") for sc in self.expanded_scopes):
                raise web.HTTPError(403, "missing scope custom:poldrix:collab")
            if not name.startswith(WS_PREFIX) or not name[len(WS_PREFIX):].replace("-", "").isalnum():
                raise web.HTTPError(400, "not a workspace co-editing user")
            if not self.settings.get("subdomain_host"):    # (one origin for every server: a writer's page could drive others')
                raise web.HTTPError(400, "co-editing needs servers on their own subdomains (NOTEBOOKS_USER_SUBDOMAINS)")
            body = self.get_json_body() or {}
            writers = sorted({str(x) for x in body.get("writers") or []})
            readers = sorted({str(x) for x in body.get("readers") or []} - set(writers))
            user = self.find_user(name)
            if user is None:
                user = self.user_from_username(name)
            elif await user.get_auth_state():               # (somebody signed in with that name: a person, not ours)
                raise web.HTTPError(409, f"{name} is a person's account, not a workspace's co-editing server")
            for n in writers + readers:                    # (members who never opened a notebook: the hub makes them now,
                if not n.startswith(WS_PREFIX) and self.find_user(n) is None:   #  as at their first sign-in, so they can be shared)
                    self.user_from_username(n)
            gname = writers_group(name)
            group = orm.Group.find(self.db, gname) or orm.Group(name=gname)
            self.db.add(group)
            # the writers as the group's properties, not its members: the authenticator (manage_groups) sets everybody's
            # groups to their Keycloak groups at each sign-in, so memberships made here wouldn't last
            demoted = sorted(set((group.properties or {}).get("writers") or []) - set(writers))
            group.properties = {"writers": writers}
            self.db.commit()
            # its server may read its writers group (its read-only rule for everybody else): a token never holds more
            # than its owner may do, so the workspace user gets a role of its own for exactly that, nothing more
            from jupyterhub import roles as hub_roles
            rname = f"{name}-collab"
            hub_roles.create_role(self.db, {"name": rname, "description": "read its own co-editing writers group",
                                            "scopes": [f"read:groups!group={gname}"]})
            if not any(r.name == rname for r in user.orm_user.roles):
                hub_roles.grant_role(self.db, user.orm_user, rname)
            spawner = user.get_spawner("", replace_failed=True).orm_spawner      # (the row of its default server)
            self.db.commit()                                                     # (a new user's: it has its id only now)
            want = {n: orm.User.find(self.db, n) for n in writers + readers}
            keep = {u.id for u in want.values() if u is not None}
            revoked = []
            for sh in self.db.query(orm.Share).filter_by(spawner_id=spawner.id, owner_id=spawner.user.id).all():
                if sh.user_id is not None and sh.user_id not in keep:
                    revoked.append(sh.user.name if sh.user else str(sh.user_id))
                    self.db.delete(sh)
            granted = []
            for n, u in want.items():
                if u is not None and orm.Share.find(self.db, spawner, u) is None:
                    orm.Share.grant(self.db, spawner, u)
                    granted.append(n)
            self.db.commit()
            self.log.info("poldrix: co-editing %s: %d writers, %d readers; shared now with %s, no more with %s", name, len(writers), len(readers), granted or "nobody new", revoked or "nobody")
            if (revoked or demoted) and user.spawners[""].active:
                # (someone lost access or may no longer write: their open kernels, terminals and editors end with the server;
                #  everyone else opens it again)
                self.log.info("poldrix: co-editing %s stopped: %s lost access", name, revoked + demoted)
                await self.stop_single_user(user, "")
            self.write({"user": name, "writers": writers, "shared": sorted(n for n, u in want.items() if u is not None),
                        "unknown": sorted(n for n, u in want.items() if u is None)})
    return PoldrixCollab


def _no_confirm_for_workspace_servers():
    """A workspace's co-editing server (poldrix-ws-) is the platform's, and Studio decided who may enter it: no "Authorize
    access" page before it (that page asks whether a server you don't own may identify you). Every other client: as before."""
    from jupyterhub.apihandlers import auth
    plain = auth.OAuthAuthorizeHandler.needs_oauth_confirm
    if getattr(plain, "_poldrix", False):
        return

    def needs_oauth_confirm(self, user, oauth_client, requested_scopes):
        if (oauth_client.identifier or "").startswith(f"jupyterhub-user-{WS_PREFIX}"):
            return False
        return plain(self, user, oauth_client, requested_scopes)
    needs_oauth_confirm._poldrix = True
    auth.OAuthAuthorizeHandler.needs_oauth_confirm = needs_oauth_confirm


_no_confirm_for_workspace_servers()

c.JupyterHub.extra_handlers = [(r"/api/poldrix/token", _token_handler()),
                               (r"/api/poldrix/server-token/([^/]+)", _server_token_handler()),
                               (r"/api/poldrix/collab/([^/]+)", _collab_handler())]

# ── services: Studio (creates notebooks, starts servers) and the idle culler ──
c.JupyterHub.services = [
    {"name": "studio", "api_token": os.environ["STUDIO_HUB_TOKEN"]},
    {"name": "idle-culler",
     "command": [sys.executable, "-m", "jupyterhub_idle_culler",
                 f"--timeout={os.environ.get('NOTEBOOK_IDLE_TIMEOUT', '3600')}"]},
]
# Tests' clean-up (tests/studio_e2e.py, scripts/reset_test_residue.py): stop and remove the test
# users' servers and hub records, nobody else's. Studio's own role can't (it has no admin rights).
TEST_HUB_USERS = ("poldrix-tester", "poldrix-tester2", "poldrix-dev", "poldrix-dev2",
                  *(f"poldrix-tester{n}" for n in range(3, 9)))     # (e2e runs side by side: a pair per run, tests/studio_e2e.py SLOTS)
# Only on a test site (POLDRIX_TEST_SITE=1): a token left in an ordinary install's environment registers nothing.
TEST_SITE = os.environ.get("POLDRIX_TEST_SITE") == "1" and bool(os.environ.get("POLDRIX_TEST_HUB_TOKEN"))
if TEST_SITE:
    c.JupyterHub.services.append({"name": "tests", "api_token": os.environ["POLDRIX_TEST_HUB_TOKEN"]})
c.JupyterHub.load_roles = [
    # users may get their own current access token (custom:poldrix:token); a server token can
    # never hold more than its owner (see server_token_scopes). Not auth_state: refresh token.
    {"name": "user", "scopes": ["self", "custom:poldrix:token!user"]},
    # Studio reads who has a server and, per call to a person's server, gets a 60-second token for
    # that one server from /hub/api/poldrix/server-token (its own token never travels to user
    # servers). Not admin:users (it includes every user's auth state) and not `tokens` (it could
    # mint any token a user could hold, their Keycloak token included).
    {"name": "studio", "services": ["studio"],
     "scopes": ["list:users", "read:users", "read:servers", "custom:poldrix:server-token", "custom:poldrix:collab"]},
    *([{"name": "tests", "services": ["tests"],
        "scopes": ["list:users"] + [f"{sc}!user={u}" for u in TEST_HUB_USERS
                                    for sc in ("read:users", "read:servers", "delete:servers", "admin:users")]}]
      if TEST_SITE else []),
    {"name": "idle-culler", "services": ["idle-culler"],
     "scopes": ["list:users", "read:users:activity", "read:servers", "delete:servers"]},
]

# Poldrix's mark in the hub's pages (sign-in, the spawn page, the admin page)
c.JupyterHub.logo_file = "/srv/jupyterhub/poldrix.svg"
