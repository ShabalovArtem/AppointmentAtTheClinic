"""Сесії входу. Два види токена (AUTH_TOKENS):

  opaque (типово, О3.1) — випадкові 256 біт; у user_session лише SHA-256. Кожен запит шукає сесію в базі,
                          тож вихід (DELETE сесії) діє одразу.
  jwt (Д3.1)            — підписаний HS256 токен {sub, jti, iat, exp, iss}, строк JWT_TTL_MIN. Запит перевіряє
                          підпис і строк без звернення до сесії: токен самодостатній. Тому після виходу старий токен
                          діяв би до exp. Усунення — список відкликаних jti (revoked_jwt): вихід пише туди jti до exp,
                          кожен запит перевіряє його за первинним ключем (JWT_REVOCATION=on). JWT_REVOCATION=off
                          вимикає перевірку — лише для досліду, що показує проблему.

Рядок user_session (SHA-256 від рядка токена) створюється для обох видів: на нього посилаються квитки WebSocket
(ws_ticket), і вихід, видаляючи його, закриває з'єднання цієї сесії (О5.1). Для jwt автентифікація HTTP-запиту
його не читає.
"""

import hashlib
import secrets
import time
from typing import Any

import psycopg

from .. import config
from . import jwt

USER_COLUMNS = "u.id, u.login, u.name, u.role"


def token_hash(token: str) -> str:
    return hashlib.sha256(token.encode()).hexdigest()


def _issue_jwt(user_id: str) -> tuple[str, float]:
    now = int(time.time())
    exp = now + config.JWT_TTL_MIN * 60
    claims = {"iss": config.JWT_ISSUER, "sub": user_id, "jti": secrets.token_urlsafe(16), "iat": now, "exp": exp}
    return jwt.encode_hs256(claims, config.JWT_SECRET), exp


async def open_session(conn: psycopg.AsyncConnection, user_id: str) -> dict[str, Any]:
    if config.AUTH_TOKENS == "jwt":
        token, exp = _issue_jwt(user_id)
        expires = "to_timestamp(%s)"
        arg: float | int = exp
    else:
        token = secrets.token_urlsafe(32)
        expires = "now() + make_interval(hours => %s)"
        arg = config.SESSION_HOURS
    row = await (
        await conn.execute(
            f"""INSERT INTO user_session (token_hash, user_id, expires_at)
                VALUES (%s, %s, {expires}) RETURNING expires_at""",
            (token_hash(token), user_id, arg),
        )
    ).fetchone()
    return {"access_token": token, "token_type": "Bearer", "expires_at": row["expires_at"].isoformat(),
            "token_kind": config.AUTH_TOKENS}


def _jwt_claims(token: str) -> dict[str, Any] | None:
    try:
        return jwt.decode_hs256(token, config.JWT_SECRET, config.JWT_ISSUER)
    except jwt.InvalidToken:
        return None


async def find_user(conn: psycopg.AsyncConnection, token: str) -> dict[str, Any] | None:
    """Роль читається з app_user, а не з токена: її зміна діє з наступного запиту."""
    if config.AUTH_TOKENS == "jwt":
        claims = _jwt_claims(token)
        if claims is None:
            return None
        revoked = "AND NOT EXISTS (SELECT 1 FROM revoked_jwt r WHERE r.jti = %s)" if config.JWT_REVOCATION else ""
        params = (claims["sub"], claims["jti"]) if config.JWT_REVOCATION else (claims["sub"],)
        return await (
            await conn.execute(f"SELECT {USER_COLUMNS} FROM app_user u WHERE u.id = %s {revoked}", params)
        ).fetchone()
    return await (
        await conn.execute(
            f"""SELECT {USER_COLUMNS} FROM user_session s JOIN app_user u ON u.id = s.user_id
                WHERE s.token_hash = %s AND s.expires_at > now() AND s.revoked_at IS NULL""",
            (token_hash(token),),
        )
    ).fetchone()


async def destroy(conn: psycopg.AsyncConnection, token: str) -> None:
    await conn.execute("DELETE FROM user_session WHERE token_hash = %s", (token_hash(token),))
    claims = _jwt_claims(token) if config.AUTH_TOKENS == "jwt" else None
    if claims is not None:  # Д3.1: jti відкликано до кінця строку токена
        await conn.execute(
            """INSERT INTO revoked_jwt (jti, user_id, expires_at) VALUES (%s, %s, to_timestamp(%s))
               ON CONFLICT (jti) DO NOTHING""",
            (claims["jti"], claims["sub"], claims["exp"]),
        )
