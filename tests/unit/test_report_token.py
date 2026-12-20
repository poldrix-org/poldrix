"""Reports built as someone through Studio (an agent's add_chart, the report page, a subscription) run their queries with
the token Studio sends, so nobody authorizes the Lakehouses database in a browser first: Superset's side
(superset_config.py) uses it only for that person and our Trino; Studio's side keeps it fresh and renews it once when
Trino refused it."""
import ast
import asyncio

import httpx
import pytest

from app import reports as rpt
from app.auth import User
from support import repo_path

SUPERSET = repo_path("images/superset/superset_config.py")


def _superset_namespace():
    tree = ast.parse(SUPERSET.read_text())
    keep = [n for n in tree.body
            if (isinstance(n, ast.Assign) and any(getattr(t, "id", "") == "BEARER_CLIENTS" for t in n.targets))
            or (isinstance(n, ast.FunctionDef) and n.name in ("poldrix_request_token_for", "poldrix_request_token"))]
    ns: dict = {}
    exec(compile(ast.Module(body=keep, type_ignores=[]), "superset_config", "exec"), ns)
    return ns


NS = _superset_namespace()
STUDIO = {"azp": "studio", "sub": "s-alice", "aud": ["lakekeeper", "trino"]}


@pytest.mark.parametrize("claims, username, ok", [
    (STUDIO, "s-alice", True),
    ({**STUDIO, "aud": "trino"}, "s-alice", True),                   # (one audience comes as a string)
    (STUDIO, "s-bob", False),                                        # signed in as someone else
    (STUDIO, None, False),
    ({**STUDIO, "azp": "superset"}, "s-alice", False),               # not Studio's
    ({**STUDIO, "azp": "jupyterhub"}, "s-alice", False),
    ({**STUDIO, "aud": ["lakekeeper"]}, "s-alice", False),           # not made for Trino
    ({**STUDIO, "aud": None}, "s-alice", False),
])
def test_which_bearer_tokens_run_queries(claims, username, ok):
    assert NS["poldrix_request_token_for"](claims, username) is ok


def test_the_requests_token_goes_to_its_own_person_and_our_trino_only():
    calls = []

    def orig(config, database_id, user_id, spec):
        calls.append((database_id, user_id))
        return "stored"

    mine = {"v": (7, "REQUEST-TOKEN")}
    get = NS["poldrix_request_token"](orig, lambda: mine["v"], lambda database_id: database_id == 1)
    assert get({}, 1, 7, None) == "REQUEST-TOKEN" and calls == []
    assert get({}, 1, 8, None) == "stored"                           # another person's query: never this token
    assert get({}, 2, 7, None) == "stored"                           # another database: the token stays at home
    mine["v"] = None
    assert get({}, 1, 7, None) == "stored"                           # a browser: Superset's stored token, as before
    assert calls == [(1, 8), (2, 7), (1, 7)]


def test_superset_config_patches_the_name_the_engine_uses():
    text = SUPERSET.read_text()
    assert "_models_core.get_oauth2_access_token = poldrix_request_token(" in text
    assert 'request.environ["poldrix.request_token"]' in text        # (per request, not app-wide)


def _sc(handler, token="T1", sid="sid1"):
    sc = rpt.Superset(User(sid=sid, sub="s-alice", username="alice", name="Alice", token=token))
    sc.h = httpx.AsyncClient(base_url="https://reports.test", headers={"Authorization": f"Bearer {token}"},
                             transport=httpx.MockTransport(handler))
    sc._csrf = "csrf"
    return sc


REDIRECT = {"errors": [{"error_type": "OAUTH2_REDIRECT", "message": "x", "extra": {"url": "https://auth/x"}}]}


def test_a_refused_token_is_renewed_once_and_the_call_retried(monkeypatch):
    from app import auth, services
    seen = []

    def handler(req):
        seen.append(req.headers["Authorization"])
        return httpx.Response(200, json={"ok": 1}) if req.headers["Authorization"] == "Bearer T2" else \
            httpx.Response(400, json=REDIRECT)

    async def renewed(user):
        user.token = "T2"
        return "T2"

    async def keep_fresh(user):
        pass
    monkeypatch.setattr(auth, "renewed", renewed)
    monkeypatch.setattr(services, "keep_fresh", keep_fresh)
    sc = _sc(handler)
    assert asyncio.run(sc.call("POST", "/api/v1/chart/data", json={"a": 1})) == {"ok": 1}
    assert seen == ["Bearer T1", "Bearer T2"]


def test_still_refused_after_renewing_asks_for_the_authorization(monkeypatch):
    from app import auth, services
    n = {"renewed": 0}

    async def renewed(user):
        n["renewed"] += 1
        user.token = "T2"
        return "T2"

    async def keep_fresh(user):
        pass
    monkeypatch.setattr(auth, "renewed", renewed)
    monkeypatch.setattr(services, "keep_fresh", keep_fresh)
    with pytest.raises(rpt.OAuth2Needed) as e:
        asyncio.run(_sc(lambda req: httpx.Response(400, json=REDIRECT)).call("GET", "/api/v1/x"))
    assert e.value.url == "https://auth/x" and n["renewed"] == 1     # (once: no loop)


def test_no_renewal_possible_asks_for_the_authorization(monkeypatch):
    from app import auth, services

    async def renewed(user):
        return None

    async def keep_fresh(user):
        pass
    monkeypatch.setattr(auth, "renewed", renewed)
    monkeypatch.setattr(services, "keep_fresh", keep_fresh)
    with pytest.raises(rpt.OAuth2Needed):
        asyncio.run(_sc(lambda req: httpx.Response(400, json=REDIRECT), sid="").call("GET", "/api/v1/x"))


def test_each_call_sends_the_persons_current_token(monkeypatch):
    from app import services
    seen = []

    async def keep_fresh(user):                                       # (about to run out: renewed before the call)
        user.token = "FRESH"
    monkeypatch.setattr(services, "keep_fresh", keep_fresh)
    sc = _sc(lambda req: seen.append(req.headers["Authorization"]) or httpx.Response(200, json={}))
    asyncio.run(sc.call("GET", "/api/v1/dashboard/1"))
    assert seen == ["Bearer FRESH"]
