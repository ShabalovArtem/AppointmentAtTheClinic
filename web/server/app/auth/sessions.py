"""Сесії входу (таблиця user_session). revoked_at пише лише попередня версія сервера."""

import hashlib
import secrets
from typing import Any

import psycopg

from .. import config


def token_hash(token: str) -> str:
    return hashlib.sha256(token.encode()).hexdigest()


async def open_session(conn: psycopg.AsyncConnection, user_id: str) -> dict[str, Any]:
    token = secrets.token_urlsafe(32)
    row = await (
        await conn.execute(
            """INSERT INTO user_session (token_hash, user_id, expires_at)
               VALUES (%s, %s, now() + make_interval(hours => %s)) RETURNING expires_at""",
            (token_hash(token), user_id, config.SESSION_HOURS),
        )
    ).fetchone()
    return {"access_token": token, "token_type": "Bearer", "expires_at": row["expires_at"].isoformat()}


async def find_user(conn: psycopg.AsyncConnection, token: str) -> dict[str, Any] | None:
    """Роль читається з app_user, а не з токена: її зміна діє з наступного запиту."""
    return await (
        await conn.execute(
            """SELECT u.id, u.login, u.name, u.role FROM user_session s JOIN app_user u ON u.id = s.user_id
               WHERE s.token_hash = %s AND s.expires_at > now() AND s.revoked_at IS NULL""",
            (token_hash(token),),
        )
    ).fetchone()


async def destroy(conn: psycopg.AsyncConnection, token: str) -> None:
    await conn.execute("DELETE FROM user_session WHERE token_hash = %s", (token_hash(token),))
