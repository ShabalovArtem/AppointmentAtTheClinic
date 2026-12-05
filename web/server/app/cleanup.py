"""Прибирання прострочених рядків порціями: ключі ідемпотентності (О2.2), сесії входу (О3.1).

Працює в кожному екземплярі; SKIP LOCKED не дає двом екземплярам чекати один на одного.
"""

import asyncio

import psycopg
from psycopg import sql

from . import db
from . import config
from .jsonlog import log


async def loop(name: str, table: str) -> None:
    """Видаляє рядки, у яких expires_at уже минув."""
    query = sql.SQL(
        """DELETE FROM {table} WHERE ctid = ANY(ARRAY(
             SELECT ctid FROM {table} WHERE expires_at < now() LIMIT %s FOR UPDATE SKIP LOCKED))"""
    ).format(table=sql.Identifier(table))
    while True:
        await asyncio.sleep(config.CLEANUP_S)
        total = batches = 0
        try:
            while True:
                async with db.connection() as conn:
                    deleted = (await conn.execute(query, (config.CLEANUP_BATCH,))).rowcount
                total += deleted
                batches += 1
                if deleted < config.CLEANUP_BATCH:
                    break
        except (psycopg.Error, OSError) as exc:
            log(f"{name}.cleanup_failed", error=type(exc).__name__)
        if total:
            log(f"{name}.cleanup", deleted=total, batches=batches, batch_size=config.CLEANUP_BATCH)
