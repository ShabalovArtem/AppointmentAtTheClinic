"""Бюджет запиту (Д2.6) і остання межа помилок: відповідь 503/500 будується всередині CORS.

Тайм-аути вкладено: очікування з'єднання (POOL_TIMEOUT_S) і інструкція (STATEMENT_TIMEOUT_MS) коротші за
бюджет усього запиту (REQUEST_BUDGET_S), а він - за тайм-аут nginx (30 с).

ASGI-прошарок, а не BaseHTTPMiddleware: скасування доходить до обробника, psycopg скасовує запит і відкочує
транзакцію. Якщо бюджет вичерпано саме під час COMMIT, результат невідомий - клієнт повторює з тим самим
Idempotency-Key.
"""

import asyncio

from starlette.requests import Request
from starlette.types import ASGIApp, Message, Receive, Scope, Send

from . import problems
from . import config
from .jsonlog import log


class Resilience:
    def __init__(self, app: ASGIApp) -> None:
        self.app = app

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] != "http":
            await self.app(scope, receive, send)
            return
        started = False

        budget = asyncio.timeout(config.REQUEST_BUDGET_S)

        async def tracked_send(message: Message) -> None:
            nonlocal started
            if message["type"] == "http.response.start":
                budget.reschedule(None)  # розпочату відповідь не обривати
                started = True
            await send(message)

        request = Request(scope)
        try:
            async with budget:
                await self.app(scope, receive, tracked_send)
        except Exception as exc:  # noqa: BLE001 - остання межа: клієнт має отримати Problem Details
            if started:
                raise
            # скасована транзакція може завершитись і власною помилкою psycopg, тож тип винятку не важливий
            if budget.expired():
                log("request.budget_exceeded", budget_s=config.REQUEST_BUDGET_S)
                response = problems.overloaded("Request time budget is exceeded").response(request.url.path)
            else:
                response = problems.crash(request, exc)
            await response(scope, receive, send)
