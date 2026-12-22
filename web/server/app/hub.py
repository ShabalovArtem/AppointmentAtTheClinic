"""Спільний стан шлюзу для обох каналів, WebSocket (gateway.py) і SSE (sse.py): таблиця з'єднань, готовність
читача сповіщень, запис і подовження маршрутів у реєстрі (Д5.1)."""

import asyncio
from collections.abc import AsyncIterator, Iterable
from contextlib import asynccontextmanager
from pathlib import Path

from . import config
from . import db
from . import routes
from . import tickets
from .connections import POLICY, TRY_AGAIN_LATER, Channel, Registry
from .jsonlog import log

registry = Registry()
reader_ready = asyncio.Event()
_removals: set[asyncio.Task[None]] = set()  # event loop тримає лише слабкі посилання на задачі


async def reader_is_ready() -> bool:
    try:
        await asyncio.wait_for(reader_ready.wait(), config.READY_WAIT_S)
    except TimeoutError:
        return False
    return True


@asynccontextmanager
async def attached(channel: Channel) -> AsyncIterator[None]:
    """Канал у локальній таблиці й у реєстрі маршрутів. Обидва записи з'являються ДО кадру ready: він обіцяє, що все
    зафіксоване пізніше дійде наживо."""
    registry.add(channel)
    try:
        if not await _announce([channel]) and config.DELIVERY_MODE == "routed":
            channel.stop(TRY_AGAIN_LATER, "registry-unavailable")  # без маршруту сповіщення сюди не надійдуть
        # вихід між погашенням квитка й реєстрацією: його подію шлюз міг прочитати до registry.add
        async with db.connection() as conn:
            if not await tickets.alive_sessions(conn, [channel.session]):
                channel.stop(POLICY, "session-ended")
        yield
    finally:
        registry.remove(channel)
        _remove_later([channel])


async def _announce(channels: Iterable[Channel]) -> bool:
    try:
        await routes.renew(c.route for c in channels)
    except routes.ERRORS as exc:
        log("route.renew_failed", error=type(exc).__name__)
        return False
    return True


async def resync() -> None:
    """Після (пере)запуску читача: поки він не читав, повз пройшли й session.revoked, а router міг прибрати маршрути
    живих з'єднань. Пропущене сповіщення клієнт дочитає сам, а відкликану сесію мусить закрити шлюз."""
    channels = registry.all()
    if not channels:
        return
    await _announce(channels)
    async with db.connection() as conn:
        alive = await tickets.alive_sessions(conn, {c.session for c in channels})
    ended = [c for c in channels if c.session not in alive]
    for channel in ended:
        channel.stop(POLICY, "session-ended")
    log("gateway.resynced", connections=len(channels), ended=len(ended))


def _remove_later(channels: Iterable[Channel]) -> None:
    for channel in channels:
        task = asyncio.create_task(routes.remove(channel.route))
        _removals.add(task)
        task.add_done_callback(_removals.discard)


async def renew_forever() -> None:
    while True:
        await asyncio.sleep(config.ROUTE_LEASE_S / 3)
        channels = registry.all()
        await _announce(channels)
        # закрите, поки тривав виклик: подовження могло повернути щойно видалений маршрут
        alive = set(registry.all())
        _remove_later(c for c in channels if c not in alive)


async def finish_removals() -> None:
    if _removals:
        await asyncio.wait(_removals, timeout=config.ROUTE_TIMEOUT_S)


def rss_mb() -> float:
    """Фізична пам'ять процесу (Д5.4)."""
    for line in Path("/proc/self/status").read_text().splitlines():
        if line.startswith("VmRSS:"):
            return round(int(line.split()[1]) / 1024, 1)
    return 0.0
