"""Прапорці з окремого сервісу конфігурації (Д6.3): flagd, протокол OFREP (OpenFeature), сервіс flags.

  GET /v1/client-config    {"notification_channel": "ws" | "sse"} для поточного користувача

Два сховища прапорців - навмисно. visit-types (flags.py) залежить від стану ДАНИХ: його вмикає лише команда, яка
перевіряє міграції й версії писачів у тій самій базі. Тут - операційні прапорці без такої умови: канал сповіщень
змінюють правкою web/configs/flags/flags.json без перезапуску, з часткою користувачів. Частку рахує flagd за
id користувача, тож відповідь однакова на app-a й app-b і не «стрибає» між запитами.

Залежність необов'язкова: немає відповіді за FLAGS_TIMEOUT_S - діє останнє відоме значення, далі - типове.
"""

import time
from typing import Annotated, Any

import httpx
from fastapi import APIRouter, Depends, Response

from . import config
from .auth import User
from .jsonlog import log

router = APIRouter(prefix="/v1")

CHANNELS = ("ws", "sse")
CACHE_LIMIT = 10_000


class RemoteFlags:
    def __init__(self) -> None:
        self._http = httpx.AsyncClient(base_url=config.FLAGS_URL, timeout=config.FLAGS_TIMEOUT_S)
        self._cache: dict[tuple[str, str], tuple[str, float]] = {}

    async def text(self, flag: str, user_id: str, allowed: tuple[str, ...]) -> str:
        """Значення прапорця для користувача; allowed[0] - типове (сервіс недоступний, значення невідоме)."""
        key = (flag, user_id)
        value, read_at = self._cache.get(key, (allowed[0], float("-inf")))
        if time.monotonic() - read_at < config.FLAG_CACHE_S:
            return value
        try:
            reply = await self._http.post(f"/ofrep/v1/evaluate/flags/{flag}", json={"context": {"targetingKey": user_id}})
            reply.raise_for_status()
            found = reply.json()["value"]
            if found in allowed:
                value = found
            else:
                log("flag.unknown_value", flag=flag, value=str(found)[:50], keep=value)
        except (httpx.HTTPError, ValueError, KeyError) as exc:
            log("flag.service_failed", flag=flag, error=type(exc).__name__, keep=value)
        if len(self._cache) >= CACHE_LIMIT:
            self._cache.clear()
        self._cache[key] = (value, time.monotonic())  # і після невдачі: недоступний сервіс не сповільнює кожен запит
        return value

    async def close(self) -> None:
        await self._http.aclose()


remote = RemoteFlags()


def get_remote() -> RemoteFlags:
    return remote


@router.get("/client-config")
async def client_config(user: User, response: Response, flags: Annotated[RemoteFlags, Depends(get_remote)]) -> dict[str, Any]:
    response.headers["Cache-Control"] = "no-store"
    return {"notification_channel": await flags.text("notification-channel", user["id"], CHANNELS)}
