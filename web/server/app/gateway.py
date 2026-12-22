"""Шлюз сповіщень (ЛР5): `python -m app.gateway`. Два екземпляри (gateway-a, gateway-b) за nginx `location = /v1/ws`.

Підключення (О5.1): Origin — лише CLIENT_ORIGIN, квиток погашається один раз; обидві перевірки ДО accept(),
відмова — HTTP 403 на рукостисканні. Особа з'єднання — сесія квитка.

Доставка (О5.2), DELIVERY_MODE=broadcast: кожен шлюз читає топік notifications власною групою (GROUP_ID = gateway-a /
gateway-b), тож отримує ВСІ сповіщення й пише їх своїм з'єднанням адресата. Історія — у базі (стрічка О5.3),
тому шлюз читає лише нове: після призначення розділів — у кінець топіка, і лише тоді приймає з'єднання.
Кадр ready надсилається ПІСЛЯ реєстрації з'єднання в локальній таблиці: усе, що зафіксовано після того, як
клієнт отримав ready, дійде до нього наживо, а все раніше — є в історії до межі head.

DELIVERY_MODE=routed (Д5.1): топік читає процес router, а шлюз - лише свій канал Redis; реєстр маршрутів - routes.py.
Другий канал, SSE (Д5.3), - sse.py; спільне для обох каналів - hub.py.

Кадри сервера: ready {instance, connection, heartbeat_s}, notification {position, id, kind, payload,
created_at}, ping. Кадр клієнта: pong. Опис — web/asyncapi.yaml (канал ws).

Коректне завершення (О6.3, app/serve.py): SIGTERM — /ready = 503, нові рукостискання — HTTP 503 до погашення
квитка (nginx передає їх іншому шлюзу), наявні з'єднання закриваються кодом 1012 порціями протягом
GATEWAY_DRAIN_S, а не всі разом: клієнти перепідключаються з розсіюванням, без шторму на інший шлюз.
Лише після цього uvicorn закриває слухача.
"""

import asyncio
import json
import time
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from typing import Any

from aiokafka import AIOKafkaConsumer, ConsumerRebalanceListener
from aiokafka.structs import ConsumerRecord, TopicPartition
from fastapi import FastAPI, WebSocket
from fastapi.responses import JSONResponse

from . import broker
from . import cache
from . import config
from . import db
from . import hub
from . import lifecycle
from . import metrics
from . import middleware
from . import problems
from . import routes
from . import serve
from . import service
from . import sse
from . import telemetry
from . import tickets
from .connections import POLICY, SERVICE_RESTART, TRY_AGAIN_LATER, Connection
from .hub import reader_ready, registry
from .jsonlog import log

TOPIC = "notifications"


def on_event(value: bytes | str, parent: str | None = None, **source: Any) -> None:
    """Пошкоджене повідомлення пропускається: падіння читача перезапустило б його з кінця топіка."""
    try:
        event = json.loads(value)
        event_id, data = event["id"], event["data"]
        user_id = data["user_id"]
        if event["type"] == tickets.SESSION_REVOKED:
            closed = registry.revoke(user_id, data["session"])
            log("gateway.session_revoked", user_id=user_id, connections=closed)
            return
        frame = {"type": "notification", "position": int(data["position"]), "id": data["notification_id"],
                 "kind": data["kind"], "payload": data.get("payload"), "created_at": data.get("created_at")}
    except (ValueError, KeyError, TypeError):
        log("gateway.malformed", **source)
        return
    with telemetry.span(f"deliver {TOPIC}", "CONSUMER", parent=parent or event.get(telemetry.TRACEPARENT),
                        **{"messaging.message.id": event_id, "cloudevents.event_type": event["type"]}):
        targets = registry.deliver(user_id, frame)
        log("gateway.delivered", user_id=user_id, position=data["position"], connections=targets, **source,
            **telemetry.trace_field())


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
        await hub.resync()


async def _read_topic() -> None:
    consumer = AIOKafkaConsumer(bootstrap_servers=config.KAFKA_BOOTSTRAP, group_id=config.GROUP_ID,
                                enable_auto_commit=True, auto_offset_reset="latest")
    await consumer.start()
    try:
        consumer.subscribe([TOPIC], listener=_FromEnd(consumer))
        async for record in consumer:
            on_event(record.value, broker.header(record, telemetry.TRACEPARENT),
                     partition=record.partition, offset=record.offset)
    finally:
        reader_ready.clear()
        await consumer.stop()


async def _read_own_channel() -> None:
    """Д5.1: лише події, які router адресував цьому шлюзу. Після розриву з Redis пропущене видно за прогалиною
    позицій, як і після перезапуску читача топіка."""
    async with cache.client().pubsub() as pubsub:
        try:
            await pubsub.subscribe(routes.channel(config.INSTANCE))
            async for message in pubsub.listen():
                if message["type"] == "subscribe":
                    reader_ready.set()
                    log("gateway.reader_ready", channel=message["channel"])
                    await hub.resync()
                elif message["type"] == "message":
                    on_event(message["data"], channel=message["channel"])
        finally:
            reader_ready.clear()


async def _read_forever() -> None:
    """Читає далі, навіть якщо брокер ще не піднявся або перезапустився."""
    read = _read_own_channel if config.DELIVERY_MODE == "routed" else _read_topic
    while True:
        try:
            await read()
        except asyncio.CancelledError:
            raise
        except Exception as exc:  # noqa: BLE001 - читач мусить пережити будь-яку помилку
            log("gateway.reader_error", error=type(exc).__name__)
            await asyncio.sleep(2)


@asynccontextmanager
async def lifespan(_: FastAPI) -> AsyncIterator[None]:
    await db.open_pool(size=4)
    tasks = [asyncio.create_task(_read_forever()), asyncio.create_task(hub.renew_forever())]
    log("gateway.started", delivery_mode=config.DELIVERY_MODE)

    yield

    for task in tasks:
        task.cancel()
    await asyncio.gather(*tasks, return_exceptions=True)
    await hub.finish_removals()
    await cache.close()
    await db.close_pool()
    log("gateway.stopped")


app = FastAPI(lifespan=lifespan, docs_url=None, redoc_url=None, openapi_url=None)
middleware.install(app)
app.add_middleware(sse.SendDeadline)  # останнім: зовнішній шар
problems.install(app)
app.include_router(service.router)
app.include_router(metrics.router)
app.include_router(sse.router)
telemetry.install(app)


@app.get("/v1/connections")
async def connections() -> dict[str, object]:
    """Скільки з'єднань тримає цей шлюз (Д5.7) і його пам'ять (Д5.4); з nginx недоступно — лише за портом шлюзу."""
    return {"instance": config.INSTANCE, "connections": registry.count(), "ws": registry.count("ws"),
            "sse": registry.count("sse"), "reader_ready": reader_ready.is_set(), "rss_mb": hub.rss_mb(),
            "delivery_mode": config.DELIVERY_MODE}


async def _admit(socket: WebSocket) -> dict[str, Any] | None:
    """Перевірки до реєстрації з'єднання. None — з'єднання вже відхилено або закрито."""
    if lifecycle.is_draining():  # до перевірки квитка: квиток лишається чинним для іншого шлюзу
        log("ws.rejected", reason="draining")
        await socket.send_denial_response(
            JSONResponse({"status": "draining"}, status_code=503, headers={"Retry-After": "1"}))
        return None
    origin = socket.headers.get("origin")
    if origin != config.CLIENT_ORIGIN:  # CSWSH: WebSocket не підпорядковується CORS
        log("ws.rejected", reason="origin", origin=origin)
        await socket.close(code=POLICY)  # до accept() — відповідь 403 на рукостисканні
        return None
    async with db.connection() as conn:
        holder = await tickets.redeem(conn, socket.query_params.get("ticket", ""))
    if holder is None:
        log("ws.rejected", reason="ticket")
        await socket.close(code=POLICY)
        return None

    await socket.accept()
    if not await hub.reader_is_ready():  # без читача брокера сповіщення не дійдуть — краще чесно відмовити
        log("ws.rejected", reason="reader-not-ready", user_id=holder["user_id"])
        await socket.close(code=TRY_AGAIN_LATER, reason="reader-not-ready")
        return None
    return holder


@app.websocket("/v1/ws")
async def channel(socket: WebSocket) -> None:
    holder = await _admit(socket)
    if holder is None:
        return
    left = (holder["session_expires_at"].timestamp() - time.time())
    conn = Connection(socket, holder["user_id"], holder["session"], max(0.0, left))
    started = time.monotonic()
    async with hub.attached(conn):
        conn.offer({"type": "ready", "instance": config.INSTANCE, "connection": conn.id,
                    "heartbeat_s": config.HEARTBEAT_S})
        log("ws.opened", connection=conn.id, user_id=conn.user_id, connections=registry.count())
        code, reason = await conn.run()
    log("ws.closed", connection=conn.id, user_id=conn.user_id, code=code, reason=reason, sent=conn.sent,
        peak_queue=conn.peak, seconds=round(time.monotonic() - started, 1), connections=registry.count())


async def drain() -> None:
    """О6.3: закрити наявні з'єднання кодом 1012 кількома порціями протягом GATEWAY_DRAIN_S."""
    conns = registry.all()
    steps = max(1, min(5, len(conns)))
    log("gateway.draining", connections=len(conns), window_s=config.GATEWAY_DRAIN_S, batches=steps)
    for i in range(steps):
        for conn in conns[i::steps]:
            conn.stop(SERVICE_RESTART, "service-restart")
        log("gateway.drain_batch", batch=i + 1, closed=len(conns[i::steps]), left=registry.count())
        if i + 1 < steps:
            await asyncio.sleep(config.GATEWAY_DRAIN_S / steps)
    for _ in range(30):  # кадри закриття відправлено: чекаємо, поки задачі з'єднань завершаться
        if registry.count() == 0:
            break
        await asyncio.sleep(0.1)
    log("gateway.drained", left=registry.count())


if __name__ == "__main__":
    # Протокольні ping-кадри uvicorn вимкнено (serve.run): розрив виявляє прикладний heartbeat (Д5.5), який бачить
    # і браузерний клієнт; два механізми з різними строками заплутали б дослід.
    serve.run(app, drain=drain)
