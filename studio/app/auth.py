"""OIDC login against Keycloak (confidential client "studio"); tokens stay server-side."""
import base64
import json
import re
import secrets
import time
import urllib.parse
from dataclasses import dataclass

import httpx
from fastapi import Request
from fastapi.responses import RedirectResponse

from . import crypto, config, db

# __Host- names: the browser takes them only from this exact host over HTTPS (no Domain, Path=/), so
# a sibling site under the same parent domain can't plant a session (login fixation) or any other Studio cookie
COOKIE = "__Host-studio_session"
STATE_COOKIE = "__Host-studio_state"
PAT_COOKIE = "__Host-studio_pat"
CONSENT_COOKIE = "__Host-studio_consent"


@dataclass
class User:
    sid: str
    sub: str
    username: str
    name: str
    token: str
    pat: str = ""                     # (a personal access token's id: its access token is renewed from it, tokens.py)

    @property
    def lakekeeper_id(self):
        return f"oidc~{self.sub}"

    @property
    def claims(self) -> dict:
        """The access token's claims (Studio's own session or a verified bearer)."""
        try:
            part = self.token.split(".")[1]
            return json.loads(base64.urlsafe_b64decode(part + "=" * (-len(part) % 4)))
        except (IndexError, ValueError):
            return {}

    @property
    def groups(self) -> set[str]:
        return set(self.claims.get("groups") or [])

    @property
    def kind(self) -> str:
        """admin (poldrix-admins), creator (poldrix-creators) or guest (docs/onboarding.md)."""
        g = self.groups
        return "admin" if "poldrix-admins" in g else "creator" if "poldrix-creators" in g else "guest"


class StepUpRequired(Exception):
    """A sensitive page needs a sign-in (password + 2FA) within the last `max_age` seconds."""
    def __init__(self, max_age: int):
        self.max_age = max_age


def require_recent_auth(user: "User", max_age: int = 86400):
    """Step-up (docs/onboarding.md): the person's last real sign-in (auth_time, kept across token
    refreshes) must be recent; otherwise Keycloak asks for password and 2FA again."""
    auth_time = int(user.claims.get("auth_time") or 0)
    if time.time() - auth_time <= max_age:
        return
    fresh = db.q("select created_at from sessions where id=?", user.sid) if user.sid else []
    if fresh and time.time() - fresh[0]["created_at"] < 120:   # just came back from Keycloak, still old
        from .services import ApiError
        raise ApiError("Keycloak didn't ask for a fresh sign-in. Sign out and sign in again.")
    raise StepUpRequired(max_age)


class LoginRequired(Exception):
    pass


class SecondFactorUnknown(Exception):
    """Keycloak couldn't say whether a person who never showed a second factor here has one: not let in on a guess."""


class SecondFactorRequired(Exception):
    """Signed in, but no second factor yet: Studio's /second-factor page lets the person choose one (docs/onboarding.md)."""


# A second factor is each person's own choice: a passkey or an authenticator app (Studio's /second-factor page starts
# Keycloak's own setup page for it). Studio shows nothing else until there is one; the other apps' sign-in refuses who
# has none (deploy/init.sh, flow browser-apps). On a test site (POLDRIX_TEST_SITE=1) the automated test accounts are
# exempt; anywhere else nobody is (deploy/init.sh makes the group and its exemption on test sites only).
SECOND_FACTORS = ("otp", "webauthn", "webauthn-passwordless")
RECOVERY_CODES = "recovery-authn-codes"      # (a way in when the second factor is lost; never one on its own)
SETUP_ACTIONS = {"passkey": "webauthn-register", "app": "CONFIGURE_TOTP", "codes": "CONFIGURE_RECOVERY_AUTHN_CODES"}
EXEMPT_GROUP = "poldrix-test"
RECHECK = 3600
UNKNOWN_GRACE = 86400       # (Keycloak can't say: only a second factor seen within the last day lets someone on)


async def credential_types(token: str) -> set[str] | None:
    """The kinds of credential a person has set up (password, otp, webauthn, recovery codes...), asked with their own token
    (Keycloak's account API); None when Keycloak can't say."""
    try:
        async with httpx.AsyncClient(timeout=8) as h:
            r = await h.get(f"{config.ISSUER}/account/credentials",
                            headers={"Authorization": f"Bearer {token}", "Accept": "application/json"})
        if r.status_code != 200:
            return None
        return {c["type"] for c in r.json() if c.get("userCredentialMetadatas")}
    except (httpx.HTTPError, ValueError, KeyError, TypeError, AttributeError):
        return None


async def second_factors(token: str) -> set[str] | None:
    """The kinds of second factor a person has set up (recovery codes don't count: they're the way back in); None when
    Keycloak can't say."""
    have = await credential_types(token)
    return None if have is None else have & set(SECOND_FACTORS)


def signed_in_through(claims: dict) -> str:
    """The identity provider this sign-in went through ("directory"), "" for a password here: Keycloak's note on
    the session (deploy/init.sh maps it into the token), never the account's attributes (a directory account given a
    password some way signs in locally all the same)."""
    return str(claims.get("identity_provider") or "")


async def require_second_factor(user: "User"):
    """SecondFactorRequired when the person has no second factor yet. Once they have, asked again after an hour. When
    Keycloak can't say: someone Studio saw with one within the last day goes on (not everybody locked out while Keycloak's
    account API is down); anyone else is stopped (SecondFactorUnknown: "try again"), never let in on a guess."""
    if config.TEST_SITE and EXEMPT_GROUP in user.groups:
        return
    rows = db.q("select checked_at from second_factor where sub=?", user.sub)
    if rows and time.time() - rows[0]["checked_at"] < RECHECK:
        return
    have = await second_factors(user.token)
    if have is None:
        if rows and time.time() - rows[0]["checked_at"] < UNKNOWN_GRACE:
            return
        raise SecondFactorUnknown()
    if have:
        db.x("insert or replace into second_factor values (?,?)", user.sub, time.time())
        return
    db.x("delete from second_factor where sub=?", user.sub)
    raise SecondFactorRequired()


def end_bearer_tokens(sub: str):
    """Every Keycloak token issued to this person until now stops working at Studio's bearer API (api._verify: notebooks,
    MCP, pipelines' and ML's calls), though signed and not expired yet: a notebook's token lives up to two hours, and
    Keycloak's sign-out can't call it back. For a disable and a role taken away (people.set_enabled, directory/kc.revoke);
    tokens issued after it (enabled again, a new sign-in) work."""
    db.x("insert or replace into bearer_ended values (?,?)", sub, time.time())


def bearer_ended(claims: dict) -> bool:
    """A token issued (iat) before its person's tokens were ended (end_bearer_tokens). One indexed lookup a request."""
    r = db.q("select at from bearer_ended where sub=?", str(claims.get("sub") or ""))
    try:
        iat = float(claims.get("iat") or 0)
    except (TypeError, ValueError):
        iat = 0.0
    return bool(r) and iat <= r[0]["at"]


def second_factor_redirect(method: str) -> RedirectResponse:
    """Keycloak's own setup page for a passkey, an authenticator app or recovery codes (an application-initiated action);
    back at /callback, and from there: after a passkey or an app, the offer of recovery codes; after the codes, home (or
    to the choice again, when the person cancelled)."""
    state = secrets.token_urlsafe(24)
    params = {
        "client_id": config.CLIENT_ID, "response_type": "code", "scope": "openid profile email",
        "redirect_uri": f"{config.PUBLIC_URL}/callback", **_code_params(state), "kc_action": SETUP_ACTIONS[method],
    }
    r = RedirectResponse(f"{config.REALM}/auth?{urllib.parse.urlencode(params)}", status_code=303)
    nxt = "/" if method == "codes" else "/second-factor/recovery"
    r.set_cookie(STATE_COOKIE, f"{state}|{nxt}", max_age=600, httponly=True, secure=True, samesite="lax")
    return r


def _claims(jwt: str) -> dict:
    return json.loads(base64.urlsafe_b64decode(jwt.split(".")[1] + "=="))


def _derived(kind: str, state: str) -> str:
    """A value only Studio can work out from a sign-in's state (an HMAC with Studio's client secret): its PKCE verifier and
    its nonce. Bound to the state, so to the browser that holds the state cookie, without another cookie."""
    import hashlib
    import hmac
    mac = hmac.new(config.CLIENT_SECRET.encode(), f"{kind}:{state}".encode(), hashlib.sha256).digest()
    return base64.urlsafe_b64encode(mac).rstrip(b"=").decode()


def _code_params(state: str) -> dict:
    """What every sign-in sent to Keycloak carries besides its state: a PKCE challenge (S256) and a nonce, so a code that
    leaked (a log, a proxy) can't be redeemed in another browser's sign-in."""
    import hashlib
    challenge = base64.urlsafe_b64encode(hashlib.sha256(_derived("pkce", state).encode()).digest()).rstrip(b"=").decode()
    return {"state": state, "code_challenge": challenge, "code_challenge_method": "S256", "nonce": _derived("nonce", state)}


async def _exchange(request: Request, state: str) -> dict:
    """Redeem the callback's code for tokens with the sign-in's PKCE verifier; the ID token must carry its nonce."""
    async with httpx.AsyncClient() as h:
        r = await h.post(f"{config.REALM}/token", data={
            "grant_type": "authorization_code", "code": request.query_params["code"],
            "redirect_uri": f"{config.PUBLIC_URL}/callback", "code_verifier": _derived("pkce", state),
            "client_id": config.CLIENT_ID, "client_secret": config.CLIENT_SECRET})
        r.raise_for_status()
        tok = r.json()
    if not tok.get("id_token") or _claims(tok["id_token"]).get("nonce") != _derived("nonce", state):   # (scope openid: always one)
        from .services import ApiError
        raise ApiError("That sign-in didn't come back as the one started here: sign in again.")
    return tok


def _local(path: str) -> str:
    """Only paths on Studio itself (not //host or /\\host, which browsers treat as other sites)."""
    if not path.startswith("/") or path.startswith(("//", "/\\")) or "\\" in path or "://" in path:
        return "/"
    return path


def idp_hint() -> str:
    """Keycloak's identity provider people sign in with, when a directory is connected (docs/directory.md)."""
    from . import directory
    return directory.IDP if directory.CONNECTED else ""


def login_redirect(request: Request) -> RedirectResponse:
    state = secrets.token_urlsafe(24)
    nxt = request.query_params.get("next", "/")
    params = {
        "client_id": config.CLIENT_ID, "response_type": "code", "scope": "openid profile email",
        "redirect_uri": f"{config.PUBLIC_URL}/callback", **_code_params(state),
    }
    hint = idp_hint()
    if hint and request.query_params.get("local") != "1":
        params["kc_idp_hint"] = hint                    # straight to the directory's sign-in; ?local=1: the break-glass admins' own
    max_age = request.query_params.get("max_age", "")
    if max_age.isdigit() and int(max_age) <= 86400:     # step-up: Keycloak re-authenticates (password + 2FA)
        params["max_age"] = max_age                     # when the last sign-in is older than this
    r = RedirectResponse(f"{config.REALM}/auth?{urllib.parse.urlencode(params)}")
    r.set_cookie(STATE_COOKIE, f"{state}|{nxt}", max_age=600, httponly=True, secure=True,
                 samesite="lax")
    return r


TOKEN_THEN = {"excel-addin": "/excel-addin/connected"}       # where a new token goes instead of the tokens page (addin.py)
TOKEN_SIGN_IN_AGE = 86400       # (a personal access token is made only within a day of a real sign-in: step-up)


def _session_bound(rand: str, sid: str) -> str:
    """A token flow's state: random, and tied to the Studio session that started it (only Studio can make the tie)."""
    return f"{rand}.{_derived('pat-session', rand + ':' + sid)[:22]}"


def token_redirect(request: Request, label: str, days: int, then: str = "", sid: str = "") -> RedirectResponse:
    """New personal access token: one more trip through Keycloak for an offline refresh token. The caller has checked a
    sign-in within the last day (require_recent_auth); Keycloak is held to the same (max_age), so an older SSO session
    asks for the password and second factor again. then: a TOKEN_THEN key, the page that gets it. sid: the session that
    asks; the callback makes the token only in that same session."""
    state = _session_bound(secrets.token_urlsafe(24), sid or request.cookies.get(COOKIE) or "")
    params = {
        "client_id": config.CLIENT_ID, "response_type": "code",
        "scope": "openid profile email offline_access",
        "redirect_uri": f"{config.PUBLIC_URL}/callback", **_code_params(state), "max_age": str(TOKEN_SIGN_IN_AGE),
    }
    r = RedirectResponse(f"{config.REALM}/auth?{urllib.parse.urlencode(params)}", status_code=303)
    label = base64.urlsafe_b64encode(label.encode()[:80]).decode()
    r.set_cookie(PAT_COOKIE, f"{state}|{days}|{label}" + (f"|{then}" if then in TOKEN_THEN else ""), max_age=600, httponly=True, secure=True,
                 samesite="lax")
    return r


async def _token_callback(request: Request, state: str, days: str, label: str, then: str = "") -> RedirectResponse:
    """The token is made only in the Studio session that started it (its state is tied to that session), still signed in
    with a second factor (current_user), only for the account Keycloak signed in now being that same person, and only
    when that sign-in is within a day (its auth_time: the step-up Keycloak was asked for)."""
    from . import tokens
    from .services import ApiError
    me = await current_user(request)
    if _session_bound(state.rpartition(".")[0], me.sid) != state:
        raise ApiError("That token request was started in another session: no token was made. Ask for it again here.")
    tok = await _exchange(request, state)
    claims = _claims(tok["access_token"])
    if claims["sub"] != me.sub:
        raise ApiError("That sign-in isn't the one you're using here: no token was made. Sign out and in again.")
    if time.time() - float(claims.get("auth_time") or 0) > TOKEN_SIGN_IN_AGE + 300:
        raise ApiError("Keycloak didn't ask for a fresh sign-in: no token was made. Sign out and in again, then ask again.")
    if tok.get("refresh_token") is None:
        return RedirectResponse(f"{TOKEN_THEN.get(then, '/tokens')}?error=offline")
    tid = tokens.create(tok, base64.urlsafe_b64decode(label.encode()).decode(errors="replace"),
                        tokens.LIFETIMES.get(days, 90))
    resp = RedirectResponse(f"{TOKEN_THEN.get(then, '/tokens')}?created={tid}")
    resp.delete_cookie(PAT_COOKIE, secure=True, httponly=True, samesite="lax")
    return resp


def consent_redirect(nxt: str) -> RedirectResponse:
    """The person lets Studio open reports as them while they're away (subs.py): an offline token,
    through Keycloak, then back to `nxt`."""
    state = secrets.token_urlsafe(24)
    r = RedirectResponse(f"{config.REALM}/auth?" + urllib.parse.urlencode({
        "client_id": config.CLIENT_ID, "response_type": "code", "scope": "openid profile email offline_access",
        "redirect_uri": f"{config.PUBLIC_URL}/callback", **_code_params(state)}), status_code=303)
    r.set_cookie(CONSENT_COOKIE, f"{state}|{nxt}", max_age=600, httponly=True, secure=True, samesite="lax")
    return r


async def _consent_callback(request: Request, state: str, nxt: str) -> RedirectResponse:
    from . import subs
    me = await current_user(request)
    tok = await _exchange(request, state)
    from .services import ApiError
    if _claims(tok["access_token"])["sub"] != me.sub or not tok.get("refresh_token"):
        raise ApiError("That sign-in isn't the one you're using here: sign out and in again.")
    subs.store_grant(me.sub, me.username, tok["refresh_token"])
    resp = RedirectResponse(_local(nxt), status_code=303)
    resp.delete_cookie(CONSENT_COOKIE, secure=True, httponly=True, samesite="lax")
    return resp


async def register_in_lakekeeper(access_token: str):
    """Make sure Lakekeeper knows this user (so others can find and add them), with the name and e-mail they have now:
    without update-if-exists Lakekeeper keeps what it saw at their first sign-in, and a rename never reaches it."""
    async with httpx.AsyncClient() as h:
        await h.post(f"{config.MGMT}/user", json={"update-if-exists": True},
                     headers={"Authorization": f"Bearer {access_token}"})


async def callback(request: Request) -> RedirectResponse:
    c_state, _, c_next = (request.cookies.get(CONSENT_COOKIE) or "|").partition("|")
    if c_state and request.query_params.get("state") == c_state and "code" in request.query_params:
        return await _consent_callback(request, c_state, c_next)
    pat_state, _, rest = (request.cookies.get(PAT_COOKIE) or "||").partition("|")
    if pat_state and request.query_params.get("state") == pat_state and "code" in request.query_params:
        days, _, label = rest.partition("|")
        label, _, then = label.partition("|")
        return await _token_callback(request, pat_state, days, label, then)
    state, _, nxt = (request.cookies.get(STATE_COOKIE) or "|").partition("|")
    if state and request.query_params.get("state") == state and request.query_params.get("kc_action_status") == "cancelled":
        return RedirectResponse("/second-factor?cancelled=1")      # (the setup of a second factor, cancelled)
    if not state or request.query_params.get("state") != state or "code" not in request.query_params:
        return RedirectResponse("/login")       # (also when Keycloak answers with ?error=)
    tok = await _exchange(request, state)
    claims = _claims(tok["access_token"])
    sid = secrets.token_urlsafe(32)
    db.x("insert into sessions values (?,?,?,?,?,?,?,?)", sid, claims["sub"],
         claims.get("preferred_username", claims["sub"]),
         claims.get("name") or claims.get("preferred_username", ""),
         crypto.seal(tok["access_token"]), crypto.seal(tok.get("refresh_token")),
         time.time() + tok["expires_in"], time.time())
    _keep_id_token(sid, tok)
    from . import audit, names
    names.follow(claims["sub"], claims.get("name") or "")        # (a name changed since: its copies follow)
    audit.record(claims.get("preferred_username", claims["sub"]), claims["sub"], "studio", "Signed in")
    from . import testtraces
    testtraces.person(claims["sub"], claims.get("preferred_username", ""), set(claims.get("groups") or []))
    from . import platformalerts                 # (a platform admin: where platform alerts go; Studio may not read the admins' group)
    platformalerts.saw(claims["sub"], claims.get("email") or "", claims.get("name") or claims.get("preferred_username", ""), set(claims.get("groups") or []))
    await register_in_lakekeeper(tok["access_token"])
    from .directory import engine as directory_engine    # (docs/directory.md: applied at once; a local sign-in is told)
    await directory_engine.signed_in(claims)
    # an invited person's first sign-in: their workspace role, and they start in that workspace
    from . import people
    me = User(sid=sid, sub=claims["sub"], username=claims.get("preferred_username", claims["sub"]),
              name=claims.get("name") or "", token=tok["access_token"])
    first = bool(db.q("select 1 from invites where sub=? and accepted_at is null", me.sub))
    await people.accept(me)
    if first and _local(nxt) == "/":
        nxt = people.landing(me) or "/welcome"
    resp = RedirectResponse(_local(nxt))
    # as long as a remembered Keycloak session (30 days): the session ends earlier when Keycloak's
    # does (the refresh fails), e.g. after POLDRIX_SESSION_IDLE_DAYS (default 7) without use (deploy/init.sh)
    resp.set_cookie(COOKIE, sid, httponly=True, secure=True, samesite="lax", max_age=30 * 86400)
    resp.delete_cookie(STATE_COOKIE, secure=True, httponly=True, samesite="lax")
    return resp


async def current_user(request: Request) -> User:
    return await user_from_sid(request.cookies.get(COOKIE))


async def current_user_any(request: Request) -> User:
    """The signed-in person, also before they have a second factor (only for the page where they choose one)."""
    return await user_from_sid(request.cookies.get(COOKIE), second_factor=False)


async def user_from_sid(sid: str | None, second_factor: bool = True) -> User:
    """The person of a Studio session (its token refreshed when it's about to end); LoginRequired when there's none."""
    rows = db.q("select * from sessions where id=?", sid) if sid else []
    if not rows:
        raise LoginRequired()
    s = rows[0]
    s["access_token"], s["refresh_token"] = crypto.unseal(s["access_token"]), crypto.unseal(s["refresh_token"])
    if s["expires_at"] < time.time() + 60:
        async with _refresh_lock(sid):     # concurrent requests: one refresh, the others reuse it
            rows = db.q("select * from sessions where id=?", sid)
            if not rows:
                raise LoginRequired()
            s = rows[0]
            s["access_token"], s["refresh_token"] = crypto.unseal(s["access_token"]), crypto.unseal(s["refresh_token"])
            if s["expires_at"] < time.time() + 60:
                await _refresh(sid, s)
    from . import audit
    user = User(sid=sid, sub=s["sub"], username=s["username"], name=s["name"],
                token=s["access_token"])
    if second_factor:
        await require_second_factor(user)
    audit.seen(user)
    from . import platformalerts
    platformalerts.seen(user)
    return user


_locks: dict = {}


def _refresh_lock(sid):
    import asyncio
    if len(_locks) > 5000:
        _locks.clear()
    return _locks.setdefault(sid, asyncio.Lock())


async def _refresh(sid, s):
    if not s["refresh_token"]:
        raise LoginRequired()
    async with httpx.AsyncClient() as h:
        r = await h.post(f"{config.REALM}/token", data={
            "grant_type": "refresh_token", "refresh_token": s["refresh_token"],
            "client_id": config.CLIENT_ID, "client_secret": config.CLIENT_SECRET})
    if r.status_code != 200:
        db.x("delete from sessions where id=?", sid)
        raise LoginRequired()
    tok = r.json()
    s["access_token"] = tok["access_token"]
    db.x("update sessions set access_token=?, refresh_token=?, expires_at=? where id=?",
         crypto.seal(tok["access_token"]), crypto.seal(tok.get("refresh_token", s["refresh_token"])),
         time.time() + tok["expires_in"], sid)
    _keep_id_token(sid, tok)


def _keep_id_token(sid: str, tok: dict):
    if tok.get("id_token"):
        db.x("insert or replace into session_id_tokens values (?,?)", sid, crypto.seal(tok["id_token"]))


async def renewed(user: "User") -> str | None:
    """A new access token for a session whose token a service refused although it hasn't run out
    (Keycloak may lose track of a session's token; a long MCP call outlives its access token); None when Keycloak refuses
    too, or it's neither a session nor a personal access token. The user carries the new token on from then."""
    if user.pat:
        from . import tokens
        try:
            user.token = await tokens.renewed(user.pat, user.token)
        except tokens.Invalid:
            return None
        return user.token
    rows = db.q("select * from sessions where id=?", user.sid) if user.sid else []
    if not rows:
        return None
    async with _refresh_lock(user.sid):
        rows = db.q("select * from sessions where id=?", user.sid)
        if not rows:
            return None
        s = rows[0]
        s["access_token"], s["refresh_token"] = crypto.unseal(s["access_token"]), crypto.unseal(s["refresh_token"])
        if s["access_token"] == user.token:            # (else another request renewed it already)
            try:
                await _refresh(user.sid, s)
            except LoginRequired:
                return None
        user.token = s["access_token"]
        return s["access_token"]


def logout(request: Request, then: str = "/") -> RedirectResponse:
    """Out of Studio and of Keycloak, back to Studio's front door (its sign-in), or to then: one of Studio's own pages
    (the Excel add-in's sign-in, to sign in as someone else). With the session's ID token as a hint Keycloak signs out
    without its own "Do you want to log out?" page on auth.<domain>, which people mistook for a place to sign in."""
    sid = request.cookies.get(COOKIE)
    if not re.fullmatch(r"/(?![/\\])[A-Za-z0-9/_.-]*", then or ""):           # (Studio's own paths only: no //host, no query)
        then = "/"
    params = {"client_id": config.CLIENT_ID, "post_logout_redirect_uri": f"{config.PUBLIC_URL}{then}"}
    if sid:
        t = db.q("select id_token from session_id_tokens where session_id=?", sid)
        if t and t[0]["id_token"]:
            params["id_token_hint"] = crypto.unseal(t[0]["id_token"])
        db.x("delete from session_id_tokens where session_id=? or session_id not in (select id from sessions)", sid)
        rows = db.q("select sub, username from sessions where id=?", sid)
        if rows:
            from . import audit
            audit.record(rows[0]["username"], rows[0]["sub"], "studio", "Signed out")
        db.x("delete from sessions where id=?", sid)
    r = RedirectResponse(f"{config.REALM}/logout?{urllib.parse.urlencode(params)}")
    r.delete_cookie(COOKIE, secure=True, httponly=True, samesite="lax")
    return r
