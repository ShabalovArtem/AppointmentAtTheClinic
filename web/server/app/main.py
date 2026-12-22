"""The API process (app-a, app-b): `python -m app.serve` (uvicorn with the drain phase of O6.3).

Your work goes into new modules that you include below. Where each lab plugs in:
  TODO (O1.4, O1.5) routers of your topic: the main operation and the list with a cursor
  TODO (O2.1-O2.3)  invariant under concurrency, idempotency keys, fault("after_commit_before_response")
  done (O4.1-O4.4)  long operation (operations.py), outbox in the same transaction (outbox.py);
                    publisher and handler are separate processes: app/publisher.py, app/worker.py
  done (O5.1-O5.3)  POST /v1/ws-tickets (tickets.py), the feed (feed.py); the gateway is app/gateway.py
  done (O6.1)       visit types behind the flag visit-types (visit_types.py, flags.py, backfill.py)
  done (O6.3)       SIGTERM: serve.py - /ready 503, drain delay, close the listener, finish started requests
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
from . import client_config
from . import clinic
from . import config
from . import db
from . import delays
from . import expiry
from . import feed
from . import metrics
from . import middleware
from . import operations
from . import origin_guard
from . import presence
from . import problems
from . import resilience
from . import service
from . import telemetry
from . import tickets
from . import visit_types
from .jsonlog import log


@asynccontextmanager
async def lifespan(_: FastAPI) -> AsyncIterator[None]:
    await db.open_pool()
    cleanups = [
        asyncio.create_task(cleanup.loop("idempotency", "idempotency_key")),
        asyncio.create_task(cleanup.loop("session", "user_session")),
        asyncio.create_task(cleanup.loop("revoked_jwt", "revoked_jwt")),  # D3.1: jti after exp is not needed
        asyncio.create_task(expiry.loop()),  # ЛР4: held -> expired після expires_at
        asyncio.create_task(cleanup.loop("ws_ticket", "ws_ticket")),  # ЛР5: невикористані квитки
        asyncio.create_task(feed.trim_loop()),  # Д5.8: строк зберігання стрічки
    ]

    log("app.started", version=config.VERSION)
    yield

    for task in cleanups:
        task.cancel()
    await asyncio.gather(*cleanups, return_exceptions=True)

    await client_config.remote.close()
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
    allow_headers=["Content-Type", "Authorization", "Idempotency-Key", "If-Match", "If-None-Match", "X-Request-ID"],
    expose_headers=["Location", "ETag", "Retry-After", "X-Request-ID", "X-Instance", "Idempotent-Replayed"],
)
middleware.install(app)  # outermost: preflight requests get X-Request-ID and a log line too
app.include_router(auth.router)  # login, registration, logout, me
app.include_router(auth.oidc_router)  # D3.2: login through OpenID Connect (Keycloak)
app.include_router(clinic.router)  # C02, lab 1: catalog, main operation, list with a cursor
app.include_router(delays.router)  # C02: doctor.delayed
app.include_router(operations.router)  # C02, lab 4: coverage check (long operation) and its state
app.include_router(tickets.router)  # lab 5: one-time ticket for the WebSocket gateway
app.include_router(feed.router)  # lab 5: notification feed and its head
app.include_router(presence.router)  # D5.2: who has a live connection
app.include_router(client_config.router)  # D6.3: flags from flagd
app.include_router(visit_types.router)  # lab 6: visit types and the state of their flag
