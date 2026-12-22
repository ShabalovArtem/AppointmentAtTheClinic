"""Вхід через OpenID Connect із Keycloak (Д3.2): Authorization Code + PKCE.

  1. Клієнт бере GET /v1/auth/oidc/config, створює code_verifier, state і nonce, переходить на сторінку входу
     Keycloak з code_challenge = BASE64URL(SHA-256(code_verifier)).
  2. Keycloak повертає браузер на redirect_uri з ?code&state; клієнт звіряє state.
  3. POST /v1/auth/oidc/callback {code, code_verifier, redirect_uri, nonce}: сервер обмінює код на токени
     (клієнт конфіденційний — секрет лише на сервері), перевіряє id_token і access_token (підпис RS256 за JWKS,
     iss, aud, exp; nonce — у id_token), знаходить або створює локального користувача за (issuer, sub)
     і відкриває звичайну сесію (opaque або jwt). Далі доступ, вихід і WebSocket — як для входу паролем.

Роль береться з realm_access.roles токена доступу на КОЖЕН вхід: staff -> staff, інакше patient. Логін провайдера
не зв'язується з наявним локальним обліковим записом: новий запис має логін kc.<username>.
"""

import hashlib
import json
import re
import secrets
import time
from typing import Any

import httpx
from fastapi import APIRouter, Response
from psycopg import AsyncConnection
from pydantic import BaseModel, ConfigDict, Field

from .. import config, db
from ..jsonlog import log
from ..problems import Problem
from . import jwt, sessions

router = APIRouter(prefix="/v1/auth/oidc")

_jwks: dict[str, Any] = {"keys": {}, "at": 0.0}
JWKS_TTL_S = 300


class Callback(BaseModel):
    model_config = ConfigDict(extra="forbid")
    code: str = Field(min_length=1, max_length=4096)
    code_verifier: str = Field(pattern=r"^[A-Za-z0-9._~-]{43,128}$")  # RFC 7636 §4.1
    redirect_uri: str = Field(max_length=300)
    nonce: str = Field(min_length=16, max_length=128)


def _endpoint(path: str, internal: bool = True) -> str:
    base = config.OIDC_INTERNAL_URL if internal else config.OIDC_ISSUER
    return f"{base}/protocol/openid-connect/{path}"


@router.get("/config")
async def oidc_config() -> dict[str, Any]:
    return {"authorization_endpoint": _endpoint("auth", internal=False), "client_id": config.OIDC_CLIENT_ID,
            "scope": "openid profile", "code_challenge_method": "S256", "redirect_uris": config.OIDC_REDIRECT_URIS,
            "end_session_endpoint": _endpoint("logout", internal=False)}


async def _keys(client: httpx.AsyncClient, kid: str) -> dict[str, Any]:
    """JWKS у кеші на JWKS_TTL_S; невідомий kid (провайдер змінив ключ) — перечитати одразу."""
    if kid not in _jwks["keys"] or time.monotonic() - _jwks["at"] > JWKS_TTL_S:
        reply = await client.get(_endpoint("certs"))
        reply.raise_for_status()
        _jwks["keys"] = {k["kid"]: k for k in reply.json()["keys"] if k.get("use", "sig") == "sig"}
        _jwks["at"] = time.monotonic()
    return _jwks["keys"]


def _kid(token: str) -> str:
    try:
        return json.loads(jwt.b64url_decode(token.split(".")[0])).get("kid", "")
    except ValueError:
        return ""


async def _exchange(body: Callback) -> tuple[dict[str, Any], dict[str, Any]]:
    async with httpx.AsyncClient(timeout=10) as client:
        try:
            reply = await client.post(_endpoint("token"), data={
                "grant_type": "authorization_code", "code": body.code, "redirect_uri": body.redirect_uri,
                "code_verifier": body.code_verifier, "client_id": config.OIDC_CLIENT_ID,
                "client_secret": config.OIDC_CLIENT_SECRET})
        except httpx.HTTPError as exc:
            raise Problem(503, "oidc-unavailable", "Identity provider is unavailable", headers={"Retry-After": "5"}) \
                from exc
        if reply.status_code != 200:
            log("oidc.exchange_failed", status=reply.status_code, error=reply.json().get("error") if reply.content else None)
            raise Problem(401, "oidc-code-rejected", "The identity provider rejected the code",
                          headers={"WWW-Authenticate": "Bearer"})
        tokens = reply.json()
        try:
            id_claims = jwt.decode_rs256(tokens["id_token"], await _keys(client, _kid(tokens["id_token"])),
                                         config.OIDC_ISSUER, config.OIDC_CLIENT_ID)
            access = jwt.decode_rs256(tokens["access_token"], await _keys(client, _kid(tokens["access_token"])),
                                      config.OIDC_ISSUER, config.OIDC_CLIENT_ID)
        except (jwt.InvalidToken, KeyError) as exc:
            log("oidc.token_invalid", reason=str(exc))
            raise Problem(401, "oidc-token-invalid", "Identity token is invalid",
                          headers={"WWW-Authenticate": "Bearer"}) from exc
    if not secrets.compare_digest(str(id_claims.get("nonce", "")), body.nonce):  # захист від підміни відповіді
        raise Problem(401, "oidc-nonce-mismatch", "Identity token nonce does not match",
                      headers={"WWW-Authenticate": "Bearer"})
    if id_claims["sub"] != access.get("sub"):
        raise Problem(401, "oidc-token-invalid", "Identity token is invalid", headers={"WWW-Authenticate": "Bearer"})
    return id_claims, access


def _local_login(username: str, sub: str) -> str:
    clean = re.sub(r"[^a-z0-9._-]", "", username.lower())[:30] or hashlib.sha256(sub.encode()).hexdigest()[:12]
    return f"kc.{clean}"


async def _user_for(conn: AsyncConnection, id_claims: dict[str, Any], role: str) -> dict[str, Any]:
    """Знаходить користувача за (issuer, sub) або створює нового; роль оновлюється з токена."""
    found = await (
        await conn.execute(
            """UPDATE app_user u SET role = %s FROM oidc_identity i
               WHERE i.issuer = %s AND i.subject = %s AND u.id = i.user_id
               RETURNING u.id, u.login, u.name, u.role""",
            (role, config.OIDC_ISSUER, id_claims["sub"]),
        )
    ).fetchone()
    if found is not None:
        await conn.execute("UPDATE oidc_identity SET last_login = now() WHERE issuer = %s AND subject = %s",
                           (config.OIDC_ISSUER, id_claims["sub"]))
        return found
    user_id = f"kc-{hashlib.sha256(id_claims['sub'].encode()).hexdigest()[:12]}"
    name = id_claims.get("name") or id_claims.get("preferred_username") or "Keycloak user"
    login = _local_login(id_claims.get("preferred_username", ""), id_claims["sub"])
    # пароль — випадковий і нікому не відомий: увійти цим записом можна лише через провайдера
    user = await (
        await conn.execute(
            """INSERT INTO app_user (id, login, name, password_hash, role)
               VALUES (%s, %s, %s, crypt(%s, gen_salt('bf', 10)), %s) RETURNING id, login, name, role""",
            (user_id, login, name[:100], secrets.token_urlsafe(32), role),
        )
    ).fetchone()
    await conn.execute("INSERT INTO oidc_identity (issuer, subject, user_id) VALUES (%s, %s, %s)",
                       (config.OIDC_ISSUER, id_claims["sub"], user_id))
    log("oidc.user_created", user_id=user_id, role=role)
    return user


@router.post("/callback")
async def oidc_callback(body: Callback, response: Response) -> dict[str, Any]:
    if body.redirect_uri not in config.OIDC_REDIRECT_URIS:
        raise Problem(400, "oidc-redirect-uri", "redirect_uri is not allowed", f"redirect_uri={body.redirect_uri}")
    id_claims, access = await _exchange(body)
    roles = (access.get("realm_access") or {}).get("roles", [])
    role = "staff" if "staff" in roles else "patient"
    async with db.connection() as conn, conn.transaction():
        user = await _user_for(conn, id_claims, role)
        session = await sessions.open_session(conn, user["id"])
    log("auth.login", user_id=user["id"], method="oidc", role=role)
    response.headers["Cache-Control"] = "no-store"
    return {**session, "user": user, "provider": "keycloak"}
