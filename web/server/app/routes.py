"""Реєстр маршрутів «користувач -> шлюз» з орендою в Redis (Д5.1); він же - джерело присутності (Д5.2).

    ws:route:<user>   ZSET  «шлюз|з'єднання» -> момент, до якого діє оренда (мс, годинник Redis)
    ws:online         ZSET  «користувач|шлюз|з'єднання» -> той самий момент: перелік присутніх без обходу ключів
    ws:seen           ZSET  користувач -> коли його востаннє бачили

Маршрут належить З'ЄДНАННЮ, а не користувачеві. Оренду (ROUTE_LEASE_S) шлюз подовжує кожну її третину для всіх своїх
з'єднань, тож маршрути вбитого шлюзу зникають самі. Час - лише годинник Redis (TIME у Lua): різниця годинників
шлюзів на строк не впливає.

Гонка запізнілого видалення: клієнт перепідключився (c1@A -> c2@B), а A обробляє закриття c1 пізніше. Видалення
«усіх маршрутів користувача» стерло б і c2@B. Тому шлюз видаляє рівно свій запис c1. ROUTE_REMOVE=blind повертає
хибний варіант - лише для досліду web/experiments/lab5/routing_check.py.

Реєстр - підказка, куди надсилати, а не доказ доставки: пропущене клієнт дочитує зі стрічки (О5.3).
"""

import asyncio
from collections.abc import Awaitable, Iterable
from dataclasses import dataclass

from redis.exceptions import RedisError

from . import cache
from . import config
from .jsonlog import log

ERRORS = (RedisError, OSError, TimeoutError)
SEEN_KEEP_MS = 7 * 24 * 3600 * 1000

_NOW = "local t = redis.call('TIME'); local now = t[1] * 1000 + math.floor(t[2] / 1000)\n"

_RENEW = _NOW + """
local lease = tonumber(ARGV[1])
for i = 2, #ARGV, 2 do
  local user, member = ARGV[i], ARGV[i + 1]
  local key = 'ws:route:' .. user
  redis.call('ZADD', key, now + lease, member)
  redis.call('PEXPIRE', key, lease)
  redis.call('ZADD', 'ws:online', now + lease, user .. '|' .. member)
  redis.call('ZADD', 'ws:seen', now, user)
end
redis.call('ZREMRANGEBYSCORE', 'ws:online', '-inf', now)
return now"""

_REMOVE = _NOW + """
local user, member, blind = ARGV[1], ARGV[2], ARGV[3]
redis.call('ZREM', 'ws:online', user .. '|' .. member)
redis.call('ZADD', 'ws:seen', now, user)
redis.call('ZREMRANGEBYSCORE', 'ws:seen', '-inf', now - tonumber(ARGV[4]))
if blind == '1' then return redis.call('DEL', 'ws:route:' .. user) end
return redis.call('ZREM', 'ws:route:' .. user, member)"""

_LOOKUP = _NOW + "return redis.call('ZRANGEBYSCORE', 'ws:route:' .. ARGV[1], '(' .. now, '+inf')"

_ONLINE = _NOW + "return redis.call('ZRANGEBYSCORE', 'ws:online', '(' .. now, '+inf')"


@dataclass(frozen=True)
class Route:
    user_id: str
    gateway: str
    connection: str

    @property
    def member(self) -> str:
        return f"{self.gateway}|{self.connection}"


async def _limited[T](call: Awaitable[T]) -> T:
    return await asyncio.wait_for(call, config.ROUTE_TIMEOUT_S)


async def renew(routes: Iterable[Route]) -> None:
    """Додає маршрути або подовжує їхню оренду (одна й та сама дія)."""
    args = [part for r in routes for part in (r.user_id, r.member)]
    if args:
        await _limited(cache.client().eval(_RENEW, 0, int(config.ROUTE_LEASE_S * 1000), *args))


async def remove(route: Route) -> None:
    """Прибирає маршрут закритого з'єднання; невдача не страшна - запис зникне зі строком оренди."""
    if config.ROUTE_REMOVE_DELAY_MS:  # дослід: закриття оброблено пізніше за нове підключення
        await asyncio.sleep(config.ROUTE_REMOVE_DELAY_MS / 1000)
    blind = config.ROUTE_REMOVE == "blind"
    try:
        removed = await _limited(cache.client().eval(_REMOVE, 0, route.user_id, route.member, int(blind), SEEN_KEEP_MS))
    except ERRORS as exc:
        log("route.remove_failed", user_id=route.user_id, error=type(exc).__name__)
        return
    log("route.removed", user_id=route.user_id, connection=route.connection, blind=blind, removed=removed)


async def lookup(user_id: str) -> list[Route]:
    """Маршрути користувача з чинною орендою."""
    members = await _limited(cache.client().eval(_LOOKUP, 0, user_id))
    return [Route(user_id, *m.split("|", 1)) for m in members]


async def online() -> list[Route]:
    members = await _limited(cache.client().eval(_ONLINE, 0))
    return [Route(*m.split("|", 2)) for m in members]


async def last_seen(user_ids: list[str]) -> dict[str, float]:
    """Секунди від epoch для тих, кого бачили за останні 7 діб."""
    if not user_ids:
        return {}
    scores = await _limited(cache.client().zmscore("ws:seen", user_ids))
    return {u: s / 1000 for u, s in zip(user_ids, scores, strict=True) if s is not None}


def channel(gateway: str) -> str:
    """Канал Redis Pub/Sub, з якого шлюз читає адресовані йому події (DELIVERY_MODE=routed)."""
    return f"ws:gateway:{gateway}"
