"""Публікатор вихідних подій (О4.2), окремий процес: `python -m app.publisher` (сервіс publisher).

Цикл: транзакція -> порція неопублікованих рядків outbox (FOR UPDATE SKIP LOCKED, найстаріші першими)
-> fault("publisher_before_send") -> надсилання кожного рядка з acks=all (send_and_wait повертається
після підтвердження брокера) -> UPDATE published_at -> COMMIT. Падіння до позначки відкочує
транзакцію: після перезапуску рядки надсилаються знову з тими самими id (не менше одного разу; дублікати
відсіює processed_event обробника). SKIP LOCKED дозволяє запустити кілька копій без подвійної роботи;
порядок подій однієї сутності гарантовано лише з однією копією (так у compose.yaml).
"""

import asyncio
import contextlib
import time
from typing import Any

from aiokafka import AIOKafkaProducer

from . import background
from . import broker
from . import config
from . import db
from . import telemetry
from .faults import fault
from .jsonlog import log

CLEANUP_EVERY_S = 60


async def publish_batch(producer: AIOKafkaProducer) -> int:
    async with db.connection() as conn, conn.transaction():
        rows = await (
            await conn.execute(
                """SELECT id, topic, message_key, envelope, extract(epoch FROM now() - created_at) AS age_s
                   FROM outbox WHERE published_at IS NULL
                   ORDER BY created_at, id LIMIT %s FOR UPDATE SKIP LOCKED""",
                (config.PUBLISH_BATCH,),
            )
        ).fetchall()
        if not rows:
            return 0
        fault("publisher_before_send")  # О4.4: подія зафіксована в outbox, але ще не надіслана
        for r in rows:
            await _send(producer, r)
        await conn.execute("UPDATE outbox SET published_at = now() WHERE id = ANY(%s)", ([r["id"] for r in rows],))
    log("outbox.published", count=len(rows), oldest_age_s=round(float(rows[0]["age_s"]), 3))
    return len(rows)


async def _send(producer: AIOKafkaProducer, row: dict[str, Any]) -> None:
    """Конверт незмінний за повторної публікації; контекст спану публікатора йде лише в заголовку Kafka (Д4.3)."""
    event = row["envelope"]
    headers = {"content-type": "application/cloudevents+json", "ce_id": str(row["id"]), "ce_type": event["type"]}
    with telemetry.span(f"send {row['topic']}", "PRODUCER", parent=event.get(telemetry.TRACEPARENT),
                        **{"messaging.system": "kafka", "messaging.destination.name": row["topic"],
                           "messaging.message.id": str(row["id"]), "cloudevents.event_type": event["type"],
                           "outbox.age_s": round(float(row["age_s"]), 3)}):
        await broker.send(producer, row["topic"], row["message_key"], event, headers={**headers, **telemetry.carrier()})


async def cleanup() -> None:
    """Опубліковані рядки старші за OUTBOX_RETENTION_H видаляються порціями: таблиця не росте без меж."""
    async with db.connection() as conn:
        deleted = (await conn.execute(
            """DELETE FROM outbox WHERE id = ANY(ARRAY(
                 SELECT id FROM outbox WHERE published_at < now() - make_interval(hours => %s)
                 LIMIT %s FOR UPDATE SKIP LOCKED))""",
            (config.OUTBOX_RETENTION_H, config.CLEANUP_BATCH),
        )).rowcount
    if deleted:
        log("outbox.cleanup", deleted=deleted)


async def main(stop: asyncio.Event) -> None:
    telemetry.install()
    await db.open_pool(size=2)
    producer: AIOKafkaProducer | None = None
    next_cleanup = time.monotonic() + CLEANUP_EVERY_S
    while not stop.is_set():
        try:
            if producer is None:
                producer = await broker.start_producer()
            sent = await publish_batch(producer)
            if time.monotonic() >= next_cleanup:
                await cleanup()
                next_cleanup = time.monotonic() + CLEANUP_EVERY_S
        except Exception as exc:  # noqa: BLE001 - брокер чи база недоступні: рядки лишаються в outbox
            log("publisher.error", error=type(exc).__name__, detail=str(exc)[:200])
            if producer is not None:
                with contextlib.suppress(Exception):
                    await producer.stop()
                producer = None
            sent = 0
            await asyncio.sleep(2)
        if sent < config.PUBLISH_BATCH:
            try:
                await asyncio.wait_for(stop.wait(), config.PUBLISH_IDLE_MS / 1000)
            except TimeoutError:
                pass
    # О6.3: цикл виходить лише між порціями — розпочата порція надіслана й позначена (або відкочена цілком)
    log("publisher.drained")
    if producer is not None:
        await producer.stop()
    await db.close_pool()


if __name__ == "__main__":
    background.run(main)
