"""Server-Sent Events - другий канал сповіщень (Д5.3): GET /v1/sse на тих самих шлюзах.

EventSource, як і WebSocket, не передає Authorization, тому вхід той самий: Origin і одноразовий квиток.
На відміну від WebSocket історію дочитує СЕРВЕР: клієнт називає курсор (?after= або Last-Event-ID), шлюз спершу
реєструє канал, тоді читає стрічку після курсора й далі шле живе; повтори й прогалини відсіює за позицією.
Поле id події - позиція, тож курсор клієнта завжди дорівнює останній отриманій події.

Події: ready {instance, connection, heartbeat_s, cursor}, notification (id: позиція), ping,
stale-cursor {trimmed, head} (Д5.8), close {code, reason} - ті самі коди, що у WebSocket.

Автоматичне перепідключення EventSource повторює ту саму адресу з уже погашеним квитком і отримує 403: клієнт бере
новий квиток сам. Канал односторонній, pong немає: зниклого без FIN клієнта шлюз помітить лише за невдалим записом.
"""

import asyncio
import json
import time
from collections.abc import AsyncIterator
from typing import Annotated, Any

from fastapi import APIRouter, Header, Query, Request
from fastapi.responses import JSONResponse, Response, StreamingResponse
from fastapi.sse import format_sse_event
from starlette.types import ASGIApp, Message, Receive, Scope, Send

from . import config
from . import db
from . import feed
from . import hub
from . import lifecycle
from . import tickets
from .connections import POLICY, SseChannel
from .jsonlog import log
from .problems import Problem

router = APIRouter(prefix="/v1")

PATH = "/v1/sse"
PAGE = 100


@router.get("/sse")
async def open_stream(
    request: Request,
    ticket: str = "",
    after: Annotated[int | None, Query(ge=0)] = None,
    last_event_id: Annotated[int | None, Header(ge=0)] = None,
) -> Response:
    if lifecycle.is_draining():  # до перевірки квитка: nginx передасть запит іншому шлюзу з тим самим квитком
        return JSONResponse({"status": "draining"}, status_code=503, headers={"Retry-After": "1"})
    origin = request.headers.get("origin")
    if origin != config.CLIENT_ORIGIN:
        log("sse.rejected", reason="origin", origin=origin)
        raise Problem(403, "foreign-origin", "Origin is not allowed")
    if not await hub.reader_is_ready():
        raise Problem(503, "reader-not-ready", "Gateway does not read notifications yet", headers={"Retry-After": "1"})
    async with db.connection() as conn:
        holder = await tickets.redeem(conn, ticket)
    if holder is None:
        log("sse.rejected", reason="ticket")
        raise Problem(403, "invalid-ticket", "Ticket is unknown, used or expired")
    return _Stream(_events(holder, after if after is not None else last_event_id))


class _Stream(StreamingResponse):
    media_type = "text/event-stream"

    def __init__(self, events: AsyncIterator[bytes]) -> None:
        super().__init__(events, headers={"Cache-Control": "no-store", "X-Accel-Buffering": "no", "Vary": "Origin",
                                          "Access-Control-Allow-Origin": config.CLIENT_ORIGIN})
        self.events = events

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        try:
            await super().__call__(scope, receive, send)
        finally:
            await self.events.aclose()  # клієнт пішов, поки генератор стояв на yield: зняти реєстрацію одразу


def _frame(event: str, data: dict[str, Any], event_id: int | None = None) -> bytes:
    return format_sse_event(event=event, data_str=json.dumps(data, ensure_ascii=False),
                            id=None if event_id is None else str(event_id))


async def _events(holder: dict[str, Any], after: int | None) -> AsyncIterator[bytes]:
    started = time.monotonic()
    left = max(0.0, holder["session_expires_at"].timestamp() - time.time())
    channel = SseChannel(holder["user_id"], holder["session"], left)
    try:
        async with hub.attached(channel):
            log("sse.opened", connection=channel.id, user_id=channel.user_id, connections=hub.registry.count())
            head = (await feed.read(channel.user_id, 0, 0)).head
            cursor = head if after is None else min(after, head)
            if channel.reason is None:  # інакше канал уже відхилено, а ready скинув би паузу перепідключень клієнта
                yield _frame("ready", {"instance": config.INSTANCE, "connection": channel.id,
                                       "heartbeat_s": config.HEARTBEAT_S, "cursor": cursor})
            behind = True  # спершу історія після курсора, далі - живі кадри з черги каналу
            while channel.reason is None:
                if behind:
                    page = await feed.read(channel.user_id, cursor, PAGE)
                    if cursor < page.trimmed:
                        cursor = page.trimmed
                        yield _frame("stale-cursor", {"trimmed": page.trimmed, "head": page.head})
                        continue
                    for item in page.items:
                        cursor = item["position"]
                        yield _frame("notification", item, cursor)
                    behind = len(page.items) == PAGE
                    continue
                remaining = left - (time.monotonic() - started)
                if remaining <= 0:
                    channel.stop(POLICY, "session-expired")
                    break
                try:
                    frame = await channel.next(min(config.HEARTBEAT_S, remaining))
                except TimeoutError:
                    yield _frame("ping", {"time": time.time()})
                    continue
                if frame is None or frame["position"] <= cursor:
                    continue
                if frame["position"] > cursor + 1:
                    behind = True  # прогалина: дочитати зі стрічки, цей кадр прийде звідти ж
                    continue
                cursor = frame["position"]
                yield _frame("notification", {k: v for k, v in frame.items() if k != "type"}, cursor)
            code, reason = channel.reason
            yield _frame("close", {"code": code, "reason": reason})
    finally:
        log("sse.closed", connection=channel.id, user_id=channel.user_id, sent=channel.sent, peak_queue=channel.peak,
            reason=channel.reason[1] if channel.reason else "client-closed", connections=hub.registry.count(),
            seconds=round(time.monotonic() - started, 1))


class SendDeadline:
    """Клієнт SSE, що не читає, зупиняє генератор на записі. Запис довший за SSE_SEND_TIMEOUT_S розриває з'єднання.
    Зовнішній шар ASGI: проміжні обробники застосунку передають дані через власні черги."""

    def __init__(self, app: ASGIApp) -> None:
        self.app = app

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] != "http" or scope["path"] != PATH:
            await self.app(scope, receive, send)
            return
        stuck = False

        async def limited(message: Message) -> None:
            nonlocal stuck
            try:
                await asyncio.wait_for(send(message), config.SSE_SEND_TIMEOUT_S)
            except TimeoutError:
                stuck = True
                raise OSError("client does not read") from None

        try:
            await self.app(scope, receive, limited)
        except Exception:  # noqa: BLE001
            if not stuck:
                raise
            log("sse.stuck", timeout_s=config.SSE_SEND_TIMEOUT_S)
