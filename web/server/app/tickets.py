"""Квитки підключення WebSocket і зв'язок «сесія — з'єднання» (О5.1).

Браузерний `new WebSocket(url)` не передає заголовок Authorization, а довгий токен в адресі потрапив би в
журнали проксі. Тому клієнт звичайним автентифікованим запитом отримує квиток: 256 випадкових біт, дійсний
TICKET_TTL_S і один раз. У базі — лише sha256 квитка й сесія, з якої його видано.

Шлюз погашає квиток одним DELETE … RETURNING: двоє не погасять той самий квиток. Особа з'єднання — це
сесія квитка, а не дані від клієнта. Вихід (POST /v1/auth/logout) у тій самій транзакції, що видаляє
сесію, пише подію session.revoked у notifications (через outbox); шлюзи закривають з'єднання цієї сесії
кодом 1008. Інші сесії того самого користувача (інший браузер) лишаються відкритими.
"""

import hashlib
import secrets
from collections.abc import Collection
from typing import Any

from fastapi import APIRouter, Response
from psycopg import AsyncConnection

from . import config
from . import db
from . import outbox
from .auth.dependencies import BearerToken, User
from .auth.sessions import token_hash
from .jsonlog import log

router = APIRouter(prefix="/v1")

SESSION_REVOKED = "session.revoked"


def _hash(ticket: str) -> str:
    return hashlib.sha256(ticket.encode()).hexdigest()


@router.post("/ws-tickets", status_code=201)
async def issue(user: User, token: BearerToken, response: Response) -> dict[str, Any]:
    ticket = secrets.token_urlsafe(32)
    async with db.connection() as conn:
        row = await (
            await conn.execute(
                """INSERT INTO ws_ticket (ticket_hash, session_hash, expires_at)
                   VALUES (%s, %s, now() + make_interval(secs => %s)) RETURNING expires_at""",
                (_hash(ticket), token_hash(token), config.TICKET_TTL_S),
            )
        ).fetchone()
    response.headers["Cache-Control"] = "no-store"  # у тілі квиток
    log("ws.ticket_issued", user_id=user["id"])
    return {"ticket": ticket, "expires_at": row["expires_at"].isoformat(), "url": "/v1/ws"}


async def redeem(conn: AsyncConnection, ticket: str) -> dict[str, Any] | None:
    """Погашає квиток: {user_id, session, session_expires_at} або None (немає, використаний, сплив, сесії немає)."""
    if not ticket:
        return None
    return await (
        await conn.execute(
            """WITH t AS (DELETE FROM ws_ticket WHERE ticket_hash = %s RETURNING session_hash, expires_at)
               SELECT s.user_id, s.token_hash AS session, s.expires_at AS session_expires_at
               FROM t JOIN user_session s ON s.token_hash = t.session_hash
               WHERE t.expires_at > now() AND s.expires_at > now() AND s.revoked_at IS NULL""",
            (_hash(ticket),),
        )
    ).fetchone()


async def alive_sessions(conn: AsyncConnection, sessions: Collection[str]) -> set[str]:
    rows = await (
        await conn.execute(
            "SELECT token_hash FROM user_session WHERE token_hash = ANY(%s) AND expires_at > now() AND revoked_at IS NULL",
            (list(sessions),),
        )
    ).fetchall()
    return {r["token_hash"] for r in rows}


async def revoke(conn: AsyncConnection, user_id: str, token: str) -> None:
    """Сигнал шлюзам про вихід — у транзакції, що видаляє сесію: обидва фіксуються разом або ніяк.
    session — sha256 токена (не секрет: з нього не відновити токен), той самий, що в квитку."""
    await outbox.add(conn, outbox.NOTIFICATIONS, SESSION_REVOKED, subject=user_id, version=1,
                     data={"user_id": user_id, "session": token_hash(token)})
