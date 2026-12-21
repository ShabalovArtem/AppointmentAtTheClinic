"""Довга операція «перевірка поліса» (Web ЛР4, О4.1).

POST /v1/bookings/{id}/coverage-checks в ОДНІЙ транзакції: займає Idempotency-Key, перевіряє запис
(власний, held, утримання ще діє, живої перевірки немає), створює operation (pending) і подію
coverage.requested в outbox; відповідь 202 + Location + Retry-After зберігається в ключі, тож повтор
повертає ту саму операцію. Страхову викликає не запит, а обробник (app.worker) після публікації події.

GET /v1/operations/{op} — лише власнику (чужа й відсутня — однаковий 404): стан, версія, результат.
Незавершена операція має Retry-After; ETag = версія, If-None-Match з поточною версією — 304.
"""

import uuid
from typing import Annotated, Any

import psycopg
from fastapi import APIRouter, Body, Header, Response
from fastapi.responses import JSONResponse
from pydantic import BaseModel, ConfigDict

from . import config
from . import db
from . import idempotency
from . import outbox
from . import ratelimit
from . import visit_types
from .auth import User
from .jsonlog import log
from .problems import MEDIA_TYPE, Problem

router = APIRouter(prefix="/v1")

FINAL = ("succeeded", "failed")


class CoverageCheckCreate(BaseModel):
    model_config = ConfigDict(extra="forbid")  # тіло порожнє: усе потрібне сервер бере із запису


def operation_json(r: dict[str, Any]) -> dict[str, Any]:
    return {
        "id": r["id"],
        "kind": r["kind"],
        "status": r["status"],
        "version": r["version"],
        "booking_id": r["booking_id"],
        "result": r["result"],
        "error": r["error"],
        "attempts": r["attempts"],
        "created_at": r["created_at"].isoformat(),
        "updated_at": r["updated_at"].isoformat(),
    }


def _refusal(status: int, slug: str, title: str, detail: str, instance: str, **extra: Any) -> dict[str, Any]:
    return {"type": config.PROBLEM_BASE + slug, "title": title, "status": status, "detail": detail,
            "instance": instance, **extra}


@router.post("/bookings/{booking_id}/coverage-checks", status_code=202)
async def start_coverage_check(
    booking_id: str,
    user: User,
    body: Annotated[CoverageCheckCreate | None, Body()] = None,
    idempotency_key: Annotated[str | None, Header(alias="Idempotency-Key")] = None,
) -> JSONResponse:
    key = idempotency.require_key(idempotency_key)
    await ratelimit.check(user)
    # відбиток охоплює й запис зі шляху: той самий ключ для іншого запису — 422
    request_hash = idempotency.fingerprint({"booking_id": booking_id, **(body.model_dump() if body else {})})
    try:
        async with db.connection() as conn, conn.transaction():
            replay = await idempotency.claim(conn, user["id"], idempotency.COVERAGE_CHECK, key, request_hash)
            if replay is None:
                status, payload, headers = await _start(conn, booking_id, user["id"])
                await idempotency.finish(conn, user["id"], idempotency.COVERAGE_CHECK, key, status, payload, headers)
    except idempotency.LockTimeout:
        raise idempotency.in_progress() from None

    if replay is not None:
        status, payload = replay["response_status"], replay["response_body"]
        headers = {**replay["response_headers"], "Idempotent-Replayed": "true"}
    elif status == 202:
        log("operation.created", operation_id=payload["id"], booking_id=booking_id)
    return JSONResponse(payload, status_code=status, headers=headers,
                        media_type="application/json" if status < 400 else MEDIA_TYPE)


async def _start(conn: psycopg.AsyncConnection, booking_id: str,
                 user_id: str) -> tuple[int, dict[str, Any], dict[str, str]]:
    """Перевірки й створення операції. Відмови за станом запису (409) теж зберігаються в ключі."""
    # блокування запису впорядковує перевірку «живої операції немає» з іншими запитами й зі зміною стану
    booking = await (
        await conn.execute(
            f"""SELECT id, patient_id, doctor_day_id, slots, {visit_types.SQL_TYPE} AS visit_type, status, expires_at,
                      expires_at <= now() AS hold_over
               FROM booking b WHERE id = %s AND patient_id = %s FOR NO KEY UPDATE""",
            (booking_id, user_id),
        )
    ).fetchone()
    if booking is None:
        raise Problem(404, "not-found", "Booking not found")
    refusal = await _refusal_for(conn, booking, f"/v1/bookings/{booking_id}/coverage-checks")
    if refusal is not None:
        return 409, refusal, {}
    return await _create(conn, booking, user_id)


async def _refusal_for(conn: psycopg.AsyncConnection, booking: dict[str, Any], instance: str) -> dict[str, Any] | None:
    if booking["status"] != "held":
        return _refusal(409, "booking-not-held", "Coverage can be checked only for a held booking",
                        f"status={booking['status']}", instance)
    if booking["hold_over"]:
        return _refusal(409, "hold-expired", "Hold has expired",
                        f"expires_at={booking['expires_at'].isoformat()}", instance)
    live = await (
        await conn.execute("SELECT id FROM operation WHERE booking_id = %s AND status <> 'failed'", (booking["id"],))
    ).fetchone()
    if live is not None:
        return _refusal(409, "coverage-check-exists", "Coverage check for this booking already exists",
                        f"operation {live['id']}", instance, operation_id=live["id"],
                        operation_url=f"/v1/operations/{live['id']}")
    return None


async def _create(conn: psycopg.AsyncConnection, booking: dict[str, Any],
                  user_id: str) -> tuple[int, dict[str, Any], dict[str, str]]:
    """Операція й подія coverage.requested в одній транзакції (outbox)."""
    op_id = f"op-{uuid.uuid4().hex[:20]}"
    row = await (
        await conn.execute(
            """INSERT INTO operation (id, user_id, kind, booking_id, status)
               VALUES (%s, %s, 'coverage-check', %s, 'pending') RETURNING *""",
            (op_id, user_id, booking["id"]),
        )
    ).fetchone()
    # ЛР6: схема 2 додає visit_type; slots лишається, тож обробник N розбирає подію як раніше
    await outbox.add(conn, outbox.DOMAIN_EVENTS, "coverage.requested", subject=op_id, version=row["version"], schema=2,
                     data={"operation_id": op_id, "booking_id": booking["id"], "patient_id": user_id,
                           "doctor_day_id": booking["doctor_day_id"], "slots": booking["slots"],
                           "visit_type": booking["visit_type"]})
    headers = {"Location": f"/v1/operations/{op_id}", "Retry-After": str(config.OPERATION_RETRY_AFTER_S)}
    return 202, operation_json(row), headers


@router.get("/operations/{op_id}")
async def get_operation(
    op_id: str,
    user: User,
    if_none_match: Annotated[str | None, Header()] = None,
) -> Response:
    async with db.connection() as conn:
        row = await (
            await conn.execute("SELECT * FROM operation WHERE id = %s AND user_id = %s", (op_id, user["id"]))
        ).fetchone()
    if row is None:
        raise Problem(404, "not-found", "Operation not found")
    etag = f'"{row["version"]}"'
    headers = {"ETag": etag, "Cache-Control": "no-cache"}
    if row["status"] not in FINAL:
        headers["Retry-After"] = str(config.OPERATION_RETRY_AFTER_S)
    if if_none_match and etag in [v.strip().removeprefix("W/") for v in if_none_match.split(",")]:
        return Response(status_code=304, headers=headers)
    return JSONResponse(operation_json(row), headers=headers)
