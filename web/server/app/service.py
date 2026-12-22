"""Service routes that are the same for every topic: GET /health and GET /ready."""

import asyncio

from fastapi import APIRouter, Query
from fastapi.responses import JSONResponse

from . import lifecycle
from . import config
from . import db

router = APIRouter()


@router.get("/health")
async def health() -> dict[str, str]:
    """Liveness: the process answers. No database call, so it stays fast under load."""
    return {"status": "ok", "instance": config.INSTANCE, "version": config.VERSION, "build": config.BUILD}


@router.get("/ready")
async def ready() -> JSONResponse:
    """Readiness: this instance may receive requests (database reachable, not shutting down)."""
    if lifecycle.is_draining():
        return JSONResponse({"status": "draining"}, status_code=503, headers={"Retry-After": "1"})
    if not await db.ping():
        return JSONResponse({"status": "database unavailable"}, status_code=503, headers={"Retry-After": "1"})
    return JSONResponse({"status": "ready", "instance": config.INSTANCE})


if config.FAULTS:  # лише в режимі дослідів (FAULTS=on): довгий запит для перевірки коректного завершення (О6.3)

    @router.get("/debug/sleep")
    async def debug_sleep(seconds: float = Query(ge=0, le=30)) -> dict[str, object]:
        await asyncio.sleep(seconds)
        return {"slept_s": seconds, "instance": config.INSTANCE, "draining": lifecycle.is_draining()}
