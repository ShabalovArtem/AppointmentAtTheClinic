"""The API process (app-a, app-b): `uvicorn app.main:app --host 0.0.0.0 --port 8000`.

Your work goes into new modules that you include below. Where each lab plugs in:
  TODO (O1.4, O1.5) routers of your topic: the main operation and the list with a cursor
  TODO (O2.1-O2.3)  invariant under concurrency, idempotency keys, fault("after_commit_before_response")
  TODO (O4.1-O4.4)  long operation, outbox in the same transaction (publisher and handler are
                    separate processes: app/publisher.py, app/worker.py)
  TODO (O5.1)       POST /v1/ws-tickets; the gateway itself is app/gateway.py
  TODO (O6.3)       SIGTERM: lifecycle.start_draining(), finish started requests
The contract of all routes is openapi.yaml.
"""

import asyncio
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware

from . import auth
from . import cache
from . import cleanup
from . import clinic
from . import config
from . import db
from . import metrics
from . import middleware
from . import origin_guard
from . import problems
from . import resilience
from . import service
from . import telemetry
from .jsonlog import log


@asynccontextmanager
async def lifespan(_: FastAPI) -> AsyncIterator[None]:
    await db.open_pool()
    cleanups = [
        asyncio.create_task(cleanup.loop("idempotency", "idempotency_key")),
        asyncio.create_task(cleanup.loop("session", "user_session")),
    ]

    log("app.started")
    yield

    for task in cleanups:
        task.cancel()
    await asyncio.gather(*cleanups, return_exceptions=True)

    await cache.close()
    await db.close_pool()

    log("app.stopped")


# The contract is openapi.yaml of your repository, so the generated schema routes are off.
app = FastAPI(lifespan=lifespan, docs_url=None, redoc_url=None, openapi_url=None)
# Added later = runs earlier: request log -> CORS -> origin guard -> budget and errors -> routes.
app.add_middleware(resilience.Resilience)
origin_guard.install(app)
problems.install(app)
app.include_router(service.router)
app.include_router(metrics.router)
telemetry.install(app)
# The client page runs on CLIENT_ORIGIN (outside Compose): browser requests to nginx need CORS.
app.add_middleware(
    CORSMiddleware,
    allow_origins=[config.CLIENT_ORIGIN],
    allow_methods=["GET", "POST", "PATCH", "DELETE"],
    allow_headers=["Content-Type", "Authorization", "Idempotency-Key", "If-Match", "X-Request-ID"],
    expose_headers=["Location", "ETag", "Retry-After", "X-Request-ID", "X-Instance", "Idempotent-Replayed"],
)
middleware.install(app)  # outermost: preflight requests get X-Request-ID and a log line too
app.include_router(auth.router)  # login, registration, logout, me
app.include_router(clinic.router)  # C02, lab 1: catalog, main operation, list with a cursor
