"""Шлюз WebSocket (ЛР5): `python -m app.gateway`. Два екземпляри (gateway-a, gateway-b) за nginx `location = /v1/ws`.

Підключення (О5.1): Origin — лише CLIENT_ORIGIN, квиток погашається один раз; обидві перевірки ДО accept(),
відмова — HTTP 403 на рукостисканні. Особа з'єднання — сесія квитка.

Доставка (О5.2): кожен шлюз читає топік notifications власною групою споживачів (GROUP_ID = gateway-a /
gateway-b), тож отримує ВСІ сповіщення й пише їх своїм з'єднанням адресата. Історія — у базі (стрічка О5.3),
тому шлюз читає лише нове: після призначення розділів — у кінець топіка, і лише тоді приймає з'єднання.
Кадр ready надсилається ПІСЛЯ реєстрації з'єднання в локальній таблиці: усе, що зафіксовано після того, як
клієнт отримав ready, дійде до нього наживо, а все раніше — є в історії до межі head.

Кадри сервера: ready {instance, connection, heartbeat_s}, notification {position, id, kind, payload,
created_at}, ping. Кадр клієнта: pong. Опис — web/asyncapi.yaml (канал ws).
"""

import asyncio
import contextlib
import json
import time
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

import uvicorn
from aiokafka import AIOKafkaConsumer, ConsumerRebalanceListener
from aiokafka.structs import ConsumerRecord, TopicPartition
from fastapi import FastAPI, WebSocket

from . import config
from . import db
from . import metrics
from . import middleware
from . import problems
from . import service
from . import telemetry
from . import tickets
from .connections import POLICY, TRY_AGAIN_LATER, Connection, Registry
from .jsonlog import log

TOPIC = "notifications"
registry = Registry()
reader_ready = asyncio.Event()


def on_message(record: ConsumerRecord) -> None:
    """Пошкоджене повідомлення пропускається: падіння читача перезапустило б його з кінця топіка."""
    try:
        event = json.loads(record.value)
        data = event["data"]
        user_id = data["user_id"]
        if event["type"] == tickets.SESSION_REVOKED:
            closed = registry.revoke(user_id, data["session"])
            log("gateway.session_revoked", user_id=user_id, connections=closed)
            return
        frame = {"type": "notification", "position": int(data["position"]), "id": data["notification_id"],
                 "kind": data["kind"], "payload": data.get("payload"), "created_at": data.get("created_at")}
    except (ValueError, KeyError, TypeError):
        log("gateway.malformed", partition=record.partition, offset=record.offset)
        return
    targets = registry.deliver(user_id, frame)
    log("gateway.delivered", user_id=user_id, position=data["position"], connections=targets, offset=record.offset)


class _FromEnd(ConsumerRebalanceListener):
    """Після призначення розділів — у кінець топіка; позицію читання визначено одразу, а не ліниво,
    тож повідомлення, надіслане після ready, не буде пропущене."""

    def __init__(self, consumer: AIOKafkaConsumer) -> None:
        self.consumer = consumer

    async def on_partitions_revoked(self, revoked: set[TopicPartition]) -> None:
        reader_ready.clear()

    async def on_partitions_assigned(self, assigned: set[TopicPartition]) -> None:
        if not assigned:
            return
        await self.consumer.seek_to_end(*assigned)
        for tp in assigned:
            await self.consumer.position(tp)
        reader_ready.set()
        log("gateway.reader_ready", partitions=len(assigned))


async def _read() -> None:
    consumer = AIOKafkaConsumer(bootstrap_servers=config.KAFKA_BOOTSTRAP, group_id=config.GROUP_ID,
                                enable_auto_commit=True, auto_offset_reset="latest")
    await consumer.start()
    try:
        consumer.subscribe([TOPIC], listener=_FromEnd(consumer))
        async for record in consumer:
            on_message(record)
    finally:
        reader_ready.clear()
        await consumer.stop()


async def _read_forever() -> None:
    """Читає далі, навіть якщо брокер ще не піднявся або перезапустився."""
    while True:
        try:
            await _read()
        except asyncio.CancelledError:
            raise
        except Exception as exc:  # noqa: BLE001 - читач мусить пережити будь-яку помилку
            log("gateway.reader_error", error=type(exc).__name__)
            await asyncio.sleep(2)


@asynccontextmanager
async def lifespan(_: FastAPI) -> AsyncIterator[None]:
    await db.open_pool(size=4)
    reader = asyncio.create_task(_read_forever())
    log("gateway.started")

    yield

    reader.cancel()
    with contextlib.suppress(asyncio.CancelledError, Exception):
        await reader
    await db.close_pool()
    log("gateway.stopped")


app = FastAPI(lifespan=lifespan, docs_url=None, redoc_url=None, openapi_url=None)
middleware.install(app)
problems.install(app)
app.include_router(service.router)
app.include_router(metrics.router)
telemetry.install(app)


@app.get("/v1/connections")
async def connections() -> dict[str, object]:
    """Скільки з'єднань тримає цей шлюз (Д5.7); з nginx недоступно — лише за портом шлюзу."""
    return {"instance": config.INSTANCE, "connections": registry.count(), "reader_ready": reader_ready.is_set()}


@app.websocket("/v1/ws")
async def channel(socket: WebSocket) -> None:
    origin = socket.headers.get("origin")
    if origin != config.CLIENT_ORIGIN:  # CSWSH: WebSocket не підпорядковується CORS
        log("ws.rejected", reason="origin", origin=origin)
        await socket.close(code=POLICY)  # до accept() — відповідь 403 на рукостисканні
        return
    async with db.connection() as conn:
        holder = await tickets.redeem(conn, socket.query_params.get("ticket", ""))
    if holder is None:
        log("ws.rejected", reason="ticket")
        await socket.close(code=POLICY)
        return

    await socket.accept()
    with contextlib.suppress(TimeoutError):
        await asyncio.wait_for(reader_ready.wait(), config.READY_WAIT_S)
    if not reader_ready.is_set():  # без читача брокера сповіщення не дійдуть — краще чесно відмовити
        log("ws.rejected", reason="reader-not-ready", user_id=holder["user_id"])
        await socket.close(code=TRY_AGAIN_LATER, reason="reader-not-ready")
        return

    left = (holder["session_expires_at"].timestamp() - time.time())
    conn = Connection(socket, holder["user_id"], holder["session"], max(0.0, left))
    registry.add(conn)
    started = time.monotonic()
    try:
        # вихід між погашенням квитка й реєстрацією: його подію шлюз міг прочитати до registry.add
        async with db.connection() as db_conn:
            if not await tickets.session_alive(db_conn, conn.session):
                conn.stop(POLICY, "session-ended")
        conn.offer({"type": "ready", "instance": config.INSTANCE, "connection": conn.id,
                    "heartbeat_s": config.HEARTBEAT_S})
        log("ws.opened", connection=conn.id, user_id=conn.user_id, connections=registry.count())
        code, reason = await conn.run()
    finally:
        registry.remove(conn)
    log("ws.closed", connection=conn.id, user_id=conn.user_id, code=code, reason=reason, sent=conn.sent,
        peak_queue=conn.peak, seconds=round(time.monotonic() - started, 1), connections=registry.count())


if __name__ == "__main__":
    # Протокольні ping-кадри uvicorn вимкнено: розрив виявляє прикладний heartbeat (Д5.5), який бачить і
    # браузерний клієнт; два механізми з різними строками заплутали б дослід.
    uvicorn.run(app, host="0.0.0.0", port=8000, access_log=False, ws_ping_interval=None, ws_ping_timeout=None)
