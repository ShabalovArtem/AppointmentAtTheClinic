"""Сповіщення користувачу (О4.3; доставка й стрічка — ЛР5).

`add()` працює в транзакції предметної зміни: рядок стрічки notification і подія в outbox для
топіка notifications фіксуються разом зі зміною. Позицію видає лічильник app_user.notification_seq;
UPDATE блокує рядок користувача до COMMIT, тож сповіщення одного користувача фіксуються в порядку
позицій (пізніше зафіксоване не отримає меншої позиції).
"""

import uuid
from typing import Any

from psycopg import AsyncConnection
from psycopg.types.json import Jsonb

from . import outbox


async def add(conn: AsyncConnection, user_id: str, kind: str, payload: dict[str, Any]) -> int | None:
    """Позиція нового сповіщення; None — немає облікового запису (пацієнт лише кол-центру)."""
    row = await (
        await conn.execute(
            "UPDATE app_user SET notification_seq = notification_seq + 1 WHERE id = %s RETURNING notification_seq",
            (user_id,),
        )
    ).fetchone()
    if row is None:
        return None
    position = row["notification_seq"]
    notification_id = uuid.uuid7()
    created = await (
        await conn.execute(
            """INSERT INTO notification (user_id, position, id, kind, payload) VALUES (%s, %s, %s, %s, %s)
               RETURNING created_at""",
            (user_id, position, notification_id, kind, Jsonb(payload)),
        )
    ).fetchone()
    await outbox.add(
        conn, outbox.NOTIFICATIONS, kind, subject=user_id, version=position,
        data={"user_id": user_id, "position": position, "notification_id": str(notification_id), "kind": kind,
              "payload": payload, "created_at": created["created_at"].isoformat()},
    )
    return position
