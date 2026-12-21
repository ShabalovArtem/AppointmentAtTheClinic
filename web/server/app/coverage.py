"""Предметна частина обробника coverage.requested (О4.3): стан операції, запису й сповіщення.

begin()   — коротка транзакція до виклику страхової: pending -> running; чи є що робити.
finish()  — ОДНА транзакція після виклику: позначка (worker, event_id) у processed_event, кінцевий стан
            операції, стан запису (confirmed | cancelled | expired), повернення слотів, сповіщення
            й події coverage.approved / coverage.rejected. Повторна доставка тієї самої події не
            пройде вставку позначки й нічого не змінить.
park()    — Д4.4: подію відправлено в карантин; операція повертається в pending з причиною.

Порядок блокувань той самий, що в скасуванні й закритті дня: день -> запис -> (операція) -> користувач.
"""

import uuid
from dataclasses import dataclass
from typing import Any

from psycopg import AsyncConnection
from psycopg.types.json import Jsonb

from . import db
from . import notifications
from . import outbox
from .insurer import Outcome

CONSUMER = "worker"


@dataclass(frozen=True)
class Step:
    go: bool  # викликати страхову
    skip_reason: str | None = None  # нічого не робити (дублікат, операція вже завершена, невідома)
    stop_reason: str | None = None  # запис уже не утримується: завершити failed без виклику


async def begin(event_id: uuid.UUID, operation_id: str) -> Step:
    async with db.connection() as conn, conn.transaction():
        done = await (
            await conn.execute("SELECT 1 FROM processed_event WHERE consumer = %s AND event_id = %s",
                               (CONSUMER, event_id))
        ).fetchone()
        if done is not None:
            return Step(False, skip_reason="duplicate")
        await conn.execute(
            """UPDATE operation SET status = 'running', version = version + 1, updated_at = now()
               WHERE id = %s AND status = 'pending'""",
            (operation_id,),
        )
        row = await (
            await conn.execute(
                """SELECT o.status, b.status AS booking_status, b.expires_at <= now() AS hold_over
                   FROM operation o JOIN booking b ON b.id = o.booking_id WHERE o.id = %s""",
                (operation_id,),
            )
        ).fetchone()
    if row is None:
        return Step(False, skip_reason="unknown-operation")
    if row["status"] in ("succeeded", "failed"):
        return Step(False, skip_reason="operation-final")
    reason = _hold_problem(row["booking_status"], row["hold_over"])
    return Step(reason is None, stop_reason=reason)


def _hold_problem(status: str, hold_over: bool) -> str | None:
    if status != "held":
        return f"booking-{status}"
    return "hold-expired" if hold_over else None


async def finish(event_id: uuid.UUID, data: dict[str, Any], outcome: Outcome | None, attempts: int) -> str:
    """Кінцевий стан. outcome None — страхову не викликали (запис уже не утримується).
    Повертає підсумок для журналу: succeeded | failed | duplicate."""
    op_id = data["operation_id"]
    async with db.connection() as conn, conn.transaction():
        booking = await _claim(conn, event_id, data)
        if booking is None:
            return "duplicate"
        problem = _hold_problem(booking["status"], booking["hold_over"])
        if outcome is not None and outcome.kind == "accepted" and problem is None:
            result = await _confirm(conn, booking, outcome)
            return await _close(conn, op_id, booking, "succeeded", result, attempts, "coverage.approved")
        if outcome is not None and outcome.kind == "rejected":
            result = await _reject(conn, booking, outcome, problem)
        else:
            result = await _hold_ended(conn, booking, outcome, problem)
        return await _close(conn, op_id, booking, "failed", result, attempts, "coverage.rejected")


async def _claim(conn: AsyncConnection, event_id: uuid.UUID, data: dict[str, Any]) -> dict[str, Any] | None:
    """Позначка обробки й блокування день -> запис -> операція. None — подію вже оброблено."""
    fresh = await (
        await conn.execute(
            """INSERT INTO processed_event (consumer, event_id) VALUES (%s, %s)
               ON CONFLICT DO NOTHING RETURNING event_id""",
            (CONSUMER, event_id),
        )
    ).fetchone()
    if fresh is None:
        return None
    await conn.execute("SELECT 1 FROM doctor_day WHERE id = %s FOR NO KEY UPDATE", (data["doctor_day_id"],))
    booking = await (
        await conn.execute(
            """SELECT id, patient_id, doctor_day_id, slots, status, expires_at <= now() AS hold_over
               FROM booking WHERE id = %s FOR NO KEY UPDATE""",
            (data["booking_id"],),
        )
    ).fetchone()
    op = await (
        await conn.execute("SELECT status FROM operation WHERE id = %s FOR UPDATE", (data["operation_id"],))
    ).fetchone()
    if booking is None or op is None or op["status"] in ("succeeded", "failed"):
        return None
    return booking


async def _confirm(conn: AsyncConnection, booking: dict[str, Any], outcome: Outcome) -> dict[str, Any]:
    await conn.execute(
        "UPDATE booking SET status = 'confirmed', coverage_id = %s, version = version + 1 WHERE id = %s",
        (outcome.effect_id, booking["id"]),
    )
    return {"booking_id": booking["id"], "booking_status": "confirmed", "coverage_id": outcome.effect_id}


async def _reject(conn: AsyncConnection, booking: dict[str, Any], outcome: Outcome,
                  problem: str | None) -> dict[str, Any]:
    result = {"booking_id": booking["id"], "reason": "policy-rejected", "detail": outcome.reason}
    if problem is None:  # компенсація: утримання знімається дозволеним переходом, слоти повертаються
        await _release(conn, booking, "cancelled")
        result["booking_status"] = "cancelled"
    return result


async def _hold_ended(conn: AsyncConnection, booking: dict[str, Any], outcome: Outcome | None,
                      problem: str | None) -> dict[str, Any]:
    """Страхова погодила або її не викликали, але запис уже не утримується."""
    result = {"booking_id": booking["id"], "reason": problem,
              "detail": "the hold ended before the coverage was confirmed"}
    if outcome is not None:
        result["coverage_id"] = outcome.effect_id  # межа гарантії: резервування у страховій лишилось
    if problem == "hold-expired":
        await _release(conn, booking, "expired")
    result["booking_status"] = "expired" if problem == "hold-expired" else booking["status"]
    return result


async def _release(conn: AsyncConnection, booking: dict[str, Any], status: str) -> None:
    if status == "cancelled":
        await conn.execute(
            """UPDATE booking SET status = 'cancelled', cancelled_at = now(), cancel_reason = 'coverage-rejected',
                      version = version + 1 WHERE id = %s""",
            (booking["id"],),
        )
    else:
        await conn.execute("UPDATE booking SET status = 'expired', version = version + 1 WHERE id = %s",
                           (booking["id"],))
    await conn.execute("SELECT release_slots(%s, %s)", (booking["doctor_day_id"], booking["slots"]))


async def _close(conn: AsyncConnection, op_id: str, booking: dict[str, Any], status: str, result: dict[str, Any],
                 attempts: int, event_type: str) -> str:
    row = await (
        await conn.execute(
            """UPDATE operation SET status = %s, result = %s, error = NULL, attempts = attempts + %s,
                      version = version + 1, updated_at = now()
               WHERE id = %s RETURNING version""",
            (status, Jsonb(result), attempts, op_id),
        )
    ).fetchone()
    data = {"operation_id": op_id, "status": status, **result}
    await outbox.add(conn, outbox.DOMAIN_EVENTS, event_type, subject=op_id, version=row["version"], data=data)
    await notifications.add(conn, booking["patient_id"], event_type, data)
    return status


async def park(operation_id: str, reason: str, attempts: int) -> None:
    """Д4.4: після N невдалих спроб подія в карантині; операція чекає повторного оброблення."""
    async with db.connection() as conn, conn.transaction():
        await conn.execute(
            """UPDATE operation SET status = 'pending', attempts = attempts + %s, version = version + 1,
                      updated_at = now(), error = %s
               WHERE id = %s AND status IN ('pending', 'running')""",
            (attempts, Jsonb({"code": "quarantined", "reason": reason,
                              "detail": "the insurer is unavailable; the check will be retried from quarantine"}),
             operation_id),
        )
