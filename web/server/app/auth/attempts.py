"""Обмеження спроб входу (Д3.3), спільне для app-a і app-b: лічильники в Redis.

  login:pair:<логін>:<адреса>  підбір пароля з однієї адреси
  login:user:<логін>           підбір з багатьох адрес; межа вища, щоб стороння особа
                               не блокувала власника кількома спробами

Спроба рахується ДО перевірки пароля: паралельні запити не проскочать між перевіркою та збільшенням
лічильника. Успішний вхід обнуляє лічильники. Невідомі логіни рахуються так само. Якщо Redis
недоступний, вхід дозволено (fail-open): пароль однаково перевіряється.
"""

import hashlib

from fastapi import Request
from redis.exceptions import RedisError

from .. import config
from .. import cache
from ..jsonlog import log
from ..problems import Problem


def client_address(request: Request) -> str:
    """nginx дописує адресу клієнта останньою; попередні значення X-Forwarded-For задає сам клієнт."""
    last = request.headers.get("x-forwarded-for", "").rpartition(",")[2].strip()
    return last or (request.client.host if request.client else "unknown")


def _keys(login: str, address: str) -> tuple[str, str]:
    who = hashlib.sha256(login.encode()).hexdigest()[:32]
    return f"login:pair:{who}:{address}", f"login:user:{who}"


async def _take(key: str, limit: int) -> int:
    """Збільшує лічильник; повертає, скільки секунд чекати, або 0, якщо спробу дозволено."""
    async with cache.client().pipeline(transaction=True) as pipe:
        used, _, ttl = await pipe.incr(key).expire(key, config.LOGIN_WINDOW_S, nx=True).ttl(key).execute()
    return max(1, ttl) if used > limit else 0


async def count(login: str, address: str) -> None:
    pair, user = _keys(login, address)
    try:
        # відхилена за адресою спроба не збільшує загального лічильника: одна адреса не заблокує власника
        wait = await _take(pair, config.LOGIN_ATTEMPTS) or await _take(user, config.LOGIN_ATTEMPTS_TOTAL)
    except (RedisError, OSError) as exc:
        log("login_attempts.unavailable", error=type(exc).__name__)
        return
    if wait:
        log("auth.login_limited")
        raise Problem(429, "too-many-login-attempts", "Too many login attempts", "try again later",
                      headers={"Retry-After": str(wait)})


async def reset(login: str, address: str) -> None:
    try:
        await cache.client().delete(*_keys(login, address))
    except (RedisError, OSError) as exc:
        log("login_attempts.unavailable", error=type(exc).__name__)
