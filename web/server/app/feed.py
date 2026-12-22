"""Стрічка сповіщень користувача (О5.3) і строк зберігання історії (Д5.8).

Позиції суцільні: notifications.add бере наступне значення app_user.notification_seq під блокуванням
рядка користувача, а відкат транзакції відкочує й лічильник. Тому межа head = notification_seq — остання
ЗАФІКСОВАНА позиція, і всі позиції до неї вже в історії. Подія сповіщення потрапляє в Kafka лише після
фіксації (outbox), тож сповіщення з позицією > head дійде до шлюзу після того, як клієнт підписався.

Протокол клієнта: підключитися (ready) → накопичувати живі сповіщення → GET head → GET ?after=курсор до head
→ застосувати накопичені з позицією > курсора. Повтори відкидаються за позицією; прогалина (позиція більша
за курсор + 1) дочитується з історії, а не перескакується.
"""

import asyncio
from dataclasses import dataclass
from typing import Annotated, Any

import psycopg
from fastapi import APIRouter, Query, Response

from . import config
from . import db
from .auth import User
from .jsonlog import log
from .problems import Problem

router = APIRouter(prefix="/v1/me")


def item(row: dict[str, Any]) -> dict[str, Any]:
    """Сповіщення в стрічці і в кадрі шлюзу мають однакову форму."""
    return {"position": row["position"], "id": str(row["id"]), "kind": row["kind"], "payload": row["payload"],
            "created_at": row["created_at"].isoformat()}


@dataclass(frozen=True)
class Page:
    items: list[dict[str, Any]]
    head: int
    trimmed: int


async def read(user_id: str, after: int, limit: int) -> Page:
    """Сторінка стрічки після курсора; межі й рядки - з одного знімка (маршрут стрічки й канал SSE)."""
    async with db.connection() as conn, conn.transaction():
        await conn.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
        user = await (
            await conn.execute("SELECT notification_seq, notification_trimmed FROM app_user WHERE id = %s", (user_id,))
        ).fetchone()
        rows = await (
            await conn.execute(
                """SELECT position, id, kind, payload, created_at FROM notification
                   WHERE user_id = %s AND position > %s ORDER BY position LIMIT %s""",
                (user_id, after, limit),
            )
        ).fetchall()
    return Page([item(r) for r in rows], user["notification_seq"], user["notification_trimmed"])


@router.get("/notifications/head")
async def head(user: User, response: Response) -> dict[str, int]:
    async with db.connection() as conn:
        row = await (
            await conn.execute("SELECT notification_seq, notification_trimmed FROM app_user WHERE id = %s",
                               (user["id"],))
        ).fetchone()
    response.headers["Cache-Control"] = "no-store"
    return {"position": row["notification_seq"], "trimmed": row["notification_trimmed"]}


@router.get("/notifications")
async def notifications(
    user: User,
    response: Response,
    after: Annotated[int, Query(ge=0)] = 0,
    limit: Annotated[int, Query(ge=1, le=config.FEED_LIMIT_MAX)] = 50,
) -> dict[str, Any]:
    """Сповіщення з позицією > after за зростанням."""
    page = await read(user["id"], after, limit)
    if after < page.trimmed:
        # Д5.8: позиції (after, trimmed] видалено — мовчки віддати решту означало б прогалину
        raise Problem(410, "stale-cursor", "Notification history after this cursor was removed",
                      f"after={after}; positions up to {page.trimmed} are gone", trimmed=page.trimmed, head=page.head)
    response.headers["Cache-Control"] = "no-store"
    return {"items": page.items, "head": page.head, "next_after": page.items[-1]["position"] if page.items else after}


_TRIM = """
WITH gone AS (
  DELETE FROM notification WHERE ctid = ANY(ARRAY(
    SELECT ctid FROM notification WHERE created_at < now() - make_interval(hours => %s)
    LIMIT %s FOR UPDATE SKIP LOCKED))
  RETURNING user_id, position)
UPDATE app_user u SET notification_trimmed = greatest(u.notification_trimmed, g.top)
FROM (SELECT user_id, max(position) AS top FROM gone GROUP BY user_id) g
WHERE u.id = g.user_id"""


async def trim_once(retention_h: int | None = None) -> int:
    """Одна порція: видаляє старі сповіщення й піднімає межу notification_trimmed (тією самою командою).
    Межа — найбільша видалена позиція: курсор нижче неї отримає 410, навіть якщо частина рядків іще є."""
    hours = config.NOTIFICATION_RETENTION_H if retention_h is None else retention_h
    async with db.connection() as conn:
        return (await conn.execute(_TRIM, (hours, config.CLEANUP_BATCH))).rowcount


async def trim_loop() -> None:
    while True:
        await asyncio.sleep(config.CLEANUP_S)
        try:
            while (users := await trim_once()) > 0:
                log("notification.trimmed", users=users)
        except (psycopg.Error, OSError) as exc:
            log("notification.trim_failed", error=type(exc).__name__)
