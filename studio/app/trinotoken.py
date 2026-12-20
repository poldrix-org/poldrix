"""Trino's token for Lakekeeper, from a cache in Studio instead of from Keycloak on every catalog call.

Trino's Iceberg REST catalogs (session type NONE) give every catalog call a new random session id, and Iceberg's
OAuth2 client caches its client-credentials sessions by that id: the cache never hits, so each table access asked
Keycloak for a new token (on a busy install over a thousand a minute). A catalog's `oauth2.server-uri` points here
instead: Trino's own client and secret are checked, and one Keycloak token is handed out until shortly before it
expires. Reachable only inside the stack (Traefik doesn't route /api/v1/internal/), never logged (audit.SKIP).
"""
import asyncio
import base64
import hmac
import time
import urllib.parse

import httpx
from fastapi import APIRouter, Request
from fastapi.responses import JSONResponse

from . import config

router = APIRouter()
PATH = "/api/v1/internal/oauth2/trino-token"
URI = f"http://studio:8000{PATH}"          # (Trino reaches Studio by its service name, as for its event listeners)
CLIENT = "trino"
MARGIN = 60                                # (a token with less left than this is renewed first)
_cache: dict[str, tuple[dict, float]] = {}  # scope -> (Keycloak's answer, when it expires)
_lock = asyncio.Lock()


def _presented(form, authorization: str) -> tuple[str, str]:
    """The client id and secret: in the form (as Iceberg sends them) or as HTTP Basic (RFC 6749 2.3.1)."""
    if authorization[:6].lower() == "basic ":
        try:
            cid, sec = base64.b64decode(authorization[6:].strip()).decode().split(":", 1)
            return urllib.parse.unquote_plus(cid), urllib.parse.unquote_plus(sec)
        except (ValueError, UnicodeDecodeError):
            return "", ""
    return str(form.get("client_id") or ""), str(form.get("client_secret") or "")


def _fresh(hit, now: float) -> bool:
    return bool(hit) and hit[1] - now >= MARGIN


async def _keycloak(scope: str) -> tuple[int, dict]:
    async with httpx.AsyncClient(timeout=15) as h:
        r = await h.post(f"{config.REALM}/token", data={"grant_type": "client_credentials", "client_id": CLIENT,
                                                        "client_secret": config.TRINO_CLIENT_SECRET, "scope": scope})
    try:
        body = r.json()
    except ValueError:
        body = {"error": "server_error", "error_description": "the identity provider's answer wasn't JSON"}
    return r.status_code, body


@router.post(PATH, include_in_schema=False)
async def token(request: Request):
    form = await request.form()
    cid, secret = _presented(form, request.headers.get("authorization", ""))
    if form.get("grant_type") != "client_credentials":
        return JSONResponse({"error": "unsupported_grant_type"}, status_code=400)
    if cid != CLIENT or not hmac.compare_digest(secret.encode(), config.TRINO_CLIENT_SECRET.encode()):
        return JSONResponse({"error": "invalid_client"}, status_code=401)
    scope = str(form.get("scope") or "openid")
    hit = _cache.get(scope)
    if not _fresh(hit, time.time()):
        async with _lock:                  # (one request to Keycloak, however many Trino sends meanwhile)
            hit = _cache.get(scope)
            if not _fresh(hit, time.time()):
                status, body = await _keycloak(scope)
                if status != 200 or "access_token" not in body:
                    return JSONResponse({k: body[k] for k in ("error", "error_description") if k in body} or {"error": "server_error"},
                                        status_code=status if status >= 400 else 502)
                hit = (body, time.time() + int(body.get("expires_in") or 300))
                _cache[scope] = hit
    body, expires = hit
    return JSONResponse({"access_token": body["access_token"], "token_type": body.get("token_type", "Bearer"),
                         "expires_in": max(1, int(expires - time.time())), "scope": body.get("scope", scope)},
                        headers={"Cache-Control": "no-store", "Pragma": "no-cache"})
