"""Захист браузерних запитів (О3.3): змінювальний запит зі стороннього сайту відхиляється до виконання дії.

CORS лише забороняє чужій сторінці ПРОЧИТАТИ відповідь: просту форму браузер надсилає без preflight,
і дія виконалась би. Тому для методів, що змінюють стан, перевіряється сам запит:
  Origin є        — має дорівнювати CLIENT_ORIGIN (рядок `null` теж відхиляється);
  Origin немає    — відхиляється Sec-Fetch-Site: cross-site.
Запити не з браузера (curl, скрипти) цих заголовків не мають і проходять: їхній доступ вирішує токен.

Sec-Fetch-Site сам по собі недостатній: http://localhost:8082 і :8081 — той самий сайт (same-site),
але різні походження.
"""

from fastapi import FastAPI, Request, Response
from starlette.middleware.base import RequestResponseEndpoint

from . import config
from .jsonlog import log
from .problems import Problem

_SAFE_METHODS = {"GET", "HEAD", "OPTIONS"}


def _is_foreign(request: Request) -> bool:
    origin = request.headers.get("origin")
    if origin is not None:
        return origin != config.CLIENT_ORIGIN
    return request.headers.get("sec-fetch-site") == "cross-site"


async def guard(request: Request, call_next: RequestResponseEndpoint) -> Response:
    if request.method not in _SAFE_METHODS and _is_foreign(request):
        log("origin.refused", method=request.method, origin=request.headers.get("origin", "")[:200])
        return Problem(403, "foreign-origin", "Cross-site request is not allowed").response(request.url.path)
    return await call_next(request)


def install(app: FastAPI) -> None:
    app.middleware("http")(guard)
