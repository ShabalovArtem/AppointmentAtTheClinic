"""З'єднання шлюзу та їхня локальна таблиця (О5.2), контрольні сигнали (Д5.5), межа буфера (Д5.6).

Сокет — ресурс процесу, що прийняв рукостискання: інший шлюз у нього не запише, і спільна сесія доступу до
нього не дає. Тому кожен шлюз читає всі сповіщення й пише лише своїм з'єднанням.

Одне з'єднання — три задачі: відправлення (єдиний, хто пише в сокет), читання (pong від клієнта),
контрольні сигнали. Перша причина закриття зупиняє всі три. Кадри для відправлення чекають у черзі
на SEND_BUFFER кадрів; клієнт, що не встигає читати, переповнює її, і з'єднання закривається кодом 1013.
Історія від цього не страждає: клієнт перепідключиться й дочитає пропущене зі стрічки (О5.3).

Коди закриття: 1008 — сесію завершено (вихід або строк); 1013 — переповнено буфер (повільний клієнт);
4000 — немає pong за HEARTBEAT_TIMEOUT_S (з'єднання вважається розірваним).
"""

import asyncio
import contextlib
import json
import time
import uuid
from collections import defaultdict
from typing import Any

from fastapi import WebSocket, WebSocketDisconnect

from . import config
from .jsonlog import log
from .routes import Route

POLICY = 1008
SERVICE_RESTART = 1012  # О6.3: шлюз завершує роботу - не помилка, клієнт перепідключається до іншого
TRY_AGAIN_LATER = 1013
NO_PONG = 4000


class Channel:
    """Спільне для WebSocket і SSE: черга кадрів з межею, причина закриття. Транспорт - у нащадках."""

    kind = ""

    def __init__(self, user_id: str, session: str, session_left_s: float) -> None:
        self.id = uuid.uuid4().hex[:12]
        self.user_id = user_id
        self.session = session
        self.session_left_s = session_left_s
        self.queue: asyncio.Queue[dict[str, Any]] = asyncio.Queue(maxsize=config.SEND_BUFFER)
        self.peak = 0  # найбільша довжина черги — доказ дотримання межі (Д5.6)
        self.sent = 0
        self.reason: tuple[int | None, str] | None = None  # (код закриття або None — клієнт уже пішов, причина)
        self._stopped = asyncio.Event()

    @property
    def route(self) -> Route:
        return Route(self.user_id, config.INSTANCE, self.id)

    def offer(self, frame: dict[str, Any]) -> None:
        """Ставить кадр у чергу; не чекає (читач брокера не блокується на одному клієнті)."""
        if self.reason:
            return
        try:
            self.queue.put_nowait(frame)
        except asyncio.QueueFull:
            log("ws.overflow", connection=self.id, user_id=self.user_id, queued=self.queue.qsize(),
                limit=config.SEND_BUFFER, sent=self.sent)
            self.stop(TRY_AGAIN_LATER, "slow-consumer")
            return
        self.peak = max(self.peak, self.queue.qsize())

    def stop(self, code: int | None, reason: str) -> None:
        if self.reason is None:
            self.reason = (code, reason)
            self._stopped.set()


class SseChannel(Channel):
    """Д5.3: односторонній канал. Кадри забирає генератор відповіді (sse.py)."""

    kind = "sse"

    async def next(self, timeout_s: float) -> dict[str, Any] | None:
        """Наступний кадр; None — канал зупинено (причина в reason); TimeoutError — кадрів за timeout_s не було."""
        frame = asyncio.ensure_future(self.queue.get())
        stopped = asyncio.ensure_future(self._stopped.wait())
        try:
            done, _ = await asyncio.wait({frame, stopped}, timeout=timeout_s, return_when=asyncio.FIRST_COMPLETED)
            if self.reason is not None:
                return None
            if not done:
                raise TimeoutError
            self.sent += 1
            return frame.result()
        finally:
            frame.cancel()
            stopped.cancel()


class Connection(Channel):
    kind = "ws"

    def __init__(self, socket: WebSocket, user_id: str, session: str, session_left_s: float) -> None:
        super().__init__(user_id, session, session_left_s)
        self.socket = socket
        self.last_pong = time.monotonic()

    async def run(self) -> tuple[int | None, str]:
        tasks = [asyncio.create_task(t) for t in (self._send(), self._receive(), self._heartbeat(), self._expire())]
        await self._stopped.wait()
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        code, reason = self.reason
        if code is not None:
            # клієнт, що не читає, може не прийняти кадр закриття: не чекаємо його довше 2 с
            with contextlib.suppress(Exception):
                await asyncio.wait_for(self.socket.close(code=code, reason=reason), 2)
        return code, reason

    async def _send(self) -> None:
        try:
            while True:
                frame = await self.queue.get()
                # чекає, поки транспорт прийме дані (зворотний тиск)
                await self.socket.send_text(json.dumps(frame, ensure_ascii=False))
                self.sent += 1
        except asyncio.CancelledError:
            raise
        except Exception:  # noqa: BLE001 - сокет закрито з іншого боку
            self.stop(None, "send-failed")

    async def _receive(self) -> None:
        try:
            while True:
                text = await self.socket.receive_text()
                with contextlib.suppress(ValueError, AttributeError):
                    if json.loads(text).get("type") == "pong":
                        self.last_pong = time.monotonic()
        except WebSocketDisconnect as exc:
            self.stop(None, f"client-closed:{exc.code}")
        except asyncio.CancelledError:
            raise
        except Exception:  # noqa: BLE001
            self.stop(None, "receive-failed")

    async def _heartbeat(self) -> None:
        """Д5.5: ping кожні HEARTBEAT_S (менше за proxy_read_timeout nginx); без pong — розрив."""
        while True:
            await asyncio.sleep(config.HEARTBEAT_S)
            if time.monotonic() - self.last_pong > config.HEARTBEAT_TIMEOUT_S:
                self.stop(NO_PONG, "heartbeat-timeout")
                return
            self.offer({"type": "ping", "time": time.time()})

    async def _expire(self) -> None:
        """Перевірка під час підключення не обіцяє, що сесія чинна й через годину: строк сесії закриває з'єднання."""
        await asyncio.sleep(self.session_left_s)
        self.stop(POLICY, "session-expired")


class Registry:
    """Локальна таблиця «користувач → з'єднання цього шлюзу»."""

    def __init__(self) -> None:
        self._by_user: dict[str, set[Channel]] = defaultdict(set)

    def add(self, conn: Channel) -> None:
        self._by_user[conn.user_id].add(conn)

    def remove(self, conn: Channel) -> None:
        conns = self._by_user.get(conn.user_id)
        if conns is not None:
            conns.discard(conn)
            if not conns:
                del self._by_user[conn.user_id]

    def deliver(self, user_id: str, frame: dict[str, Any]) -> int:
        conns = list(self._by_user.get(user_id, ()))
        for conn in conns:
            conn.offer(frame)
        return len(conns)

    def revoke(self, user_id: str, session: str) -> int:
        conns = [c for c in self._by_user.get(user_id, ()) if c.session == session]
        for conn in conns:
            conn.stop(POLICY, "session-ended")
        return len(conns)

    def all(self) -> list[Channel]:
        return [c for conns in self._by_user.values() for c in conns]

    def count(self, kind: str | None = None) -> int:
        return sum(1 for conns in self._by_user.values() for c in conns if kind in (None, c.kind))
