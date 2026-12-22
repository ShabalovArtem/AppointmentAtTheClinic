"""The `api` process: `python -m app.serve` (uvicorn with the drain phase of D1.4).

Where each lab plugs in (item numbers of the guide):
  TODO (O1.1-O1.5, D1.4) the receiver route of your card (202), the bounded queue and
                    the worker pool started in `lifespan`, the shared resource and its lock, the
                    time log; metrics.gauge("queue_length", ...) for /metrics (O1.5)
  TODO (O2.1-O2.4, D2.5, D2.6)  POST /v1/compute and its state, the parallel computation, cancel
  TODO (O3.1-O3.4, D3.3, D3.4)  Ray tasks (this image also runs ray-head and ray-worker), the effect
                    table and fault("after_effect_before_ack")
  lab 4 (reports.py) POST /v1/reports/main/refresh calls the Spark runner (RUNNER_URL)
  lab 5 (panel.py)  GET /v1/panel, /v1/panel/batch: finalized windows of the stream job, batch comparison
  lab 6 (coordination.py, waitlist.py) GET /v1/coordinator, /v1/history, generation registration and the
                    fenced assignment of freed slots; coordinators are separate processes (../coordinator)
Protect your /v1 routers with `dependencies=[Depends(auth.require_token)]`.
"""

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware

from . import (booking, compute, config, coordination, db, middleware, panel, problems, receiver, reports, service,
               waitlist)
from .jsonlog import log


@asynccontextmanager
async def lifespan(_: FastAPI) -> AsyncIterator[None]:
    await db.open_pool()
    booking.start()  # O1.2, O1.3: bounded queue and exactly WORKERS workers
    log("api.started")

    yield

    await booking.stop()  # the queue is already drained by serve.py (D1.4); stops the workers
    await db.close_pool()
    log("api.stopped")


app = FastAPI(lifespan=lifespan, docs_url=None, redoc_url=None, openapi_url=None)
middleware.install(app)
app.add_middleware(
    CORSMiddleware,
    allow_origins=[config.CLIENT_ORIGIN],
    allow_methods=["*"],
    allow_headers=["Authorization", "Content-Type", "Idempotency-Key"],
    expose_headers=["Location", "Retry-After", "X-Request-ID"],
)
problems.install(app)
app.include_router(service.router)
app.include_router(booking.router)  # C02, lab 1
app.include_router(compute.router)  # lab 2: parallel integration, histogram, cancel
app.include_router(receiver.router)  # lab 3: effect receiver for Ray tasks
app.include_router(reports.router)  # lab 4: Spark report and its independent reference
app.include_router(panel.router)  # lab 5: stream results and the batch comparison
app.include_router(coordination.router)  # lab 6: role owner, generations, history
app.include_router(waitlist.router)  # lab 6: waitlist and the fenced assignment of freed slots
