"""Строк утримання (часова умова картки): held після expires_at -> expired, слоти повертаються.

Працює в кожному екземплярі API. Кандидатів читає без блокувань; кожен запис переводиться окремою
короткою транзакцією в порядку блокувань «день -> запис» (як скасування й закриття дня) з повторною
перевіркою умови, тож два екземпляри не повернуть слоти двічі. Незавершена перевірка поліса для такого
запису завершиться failed (hold-expired) в обробнику.
"""

import asyncio

import psycopg

from . import config
from . import db
from .jsonlog import log


async def expire_once() -> int:
    async with db.connection() as conn:
        due = await (
            await conn.execute(
                """SELECT id, doctor_day_id FROM booking WHERE status = 'held' AND expires_at <= now()
                   ORDER BY expires_at LIMIT %s""",
                (config.CLEANUP_BATCH,),
            )
        ).fetchall()
        expired = 0
        for b in due:
            async with conn.transaction():
                await conn.execute("SELECT 1 FROM doctor_day WHERE id = %s FOR NO KEY UPDATE", (b["doctor_day_id"],))
                row = await (
                    await conn.execute(
                        """UPDATE booking SET status = 'expired', version = version + 1
                           WHERE id = %s AND status = 'held' AND expires_at <= now() RETURNING slots""",
                        (b["id"],),
                    )
                ).fetchone()
                if row is not None:
                    await conn.execute("SELECT release_slots(%s, %s)", (b["doctor_day_id"], row["slots"]))
                    expired += 1
    return expired


async def loop() -> None:
    while True:
        await asyncio.sleep(config.EXPIRY_S)
        try:
            expired = await expire_once()
        except (psycopg.Error, OSError) as exc:
            log("hold.expiry_failed", error=type(exc).__name__)
            continue
        if expired:
            log("hold.expired", count=expired)
