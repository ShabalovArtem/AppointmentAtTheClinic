"""C02 «Запис до клініки», частина Web, ЛР1: каталог лікарів, головна операція (утримання слотів)
і список власних записів із курсором.

Користувач — токен входу (пакет auth). Для пацієнта його id — це й спільний з DPC patient_id.

Головна операція POST /v1/bookings в ОДНІЙ транзакції:
  take_slots(doctor_day_id, slots)  — спільне з кол-центром DPC правило: блокування рядка doctor_day,
                                      перевірка (день існує, не минув, не закритий, вистачає слотів) і зміна
                                      slots_taken;
  INSERT booking (held, expires_at)  — головна сутність; унікальний індекс не дає другого активного
                                      запису пацієнта до того самого лікаря на той самий день.
Відповідь 201 надсилається лише після виходу з `conn.transaction()`, тобто після COMMIT.
"""

import base64
import binascii
import json
import uuid
from datetime import datetime
from typing import Annotated, Any

import psycopg
import asyncio

from fastapi import APIRouter, Header, Query, Response
from fastapi.responses import JSONResponse
from pydantic import BaseModel, ConfigDict, Field

from . import ratelimit
from . import config
from . import db
from . import idempotency
from . import notifications
from . import outbox
from . import visit_types
from .auth import Staff, User
from .faults import fault
from .jsonlog import log
from .problems import Problem
from .validation import Text

router = APIRouter(prefix="/v1")

ID_PATTERN = r"^[A-Za-z0-9._:-]{1,128}$"


# catalog


@router.get("/doctors")
async def list_doctors() -> dict[str, Any]:
    async with db.connection() as conn:
        rows = await (
            await conn.execute("SELECT id, full_name, specialty FROM doctor ORDER BY full_name, id")
        ).fetchall()
    return {"items": rows}


@router.get("/doctors/{doctor_id}/days")
async def list_doctor_days(doctor_id: str) -> dict[str, Any]:
    """Дні прийому лікаря (відкриті, від сьогодні) з кількістю вільних слотів і ціною слоту."""
    async with db.connection() as conn:
        doctor = await (
            await conn.execute("SELECT id, full_name, specialty FROM doctor WHERE id = %s", (doctor_id,))
        ).fetchone()
        if doctor is None:
            raise Problem(404, "doctor-not-found", "Doctor not found", f"doctor_id={doctor_id}")
        rows = await (
            await conn.execute(
                """SELECT id, day, clinic_tz, slots_total, slots_taken, price_minor, currency
                   FROM doctor_day WHERE doctor_id = %s AND NOT closed AND NOT unprotected_test AND NOT experiment
                     AND NOT doctor_day_is_past(day, clinic_tz)
                   ORDER BY day, id""",
                (doctor_id,),
            )
        ).fetchall()
    return {
        "doctor": doctor,
        "items": [
            {
                "id": r["id"],
                "day": r["day"].isoformat(),
                "clinic_tz": r["clinic_tz"],
                "slots_total": r["slots_total"],
                "slots_free": max(0, r["slots_total"] - r["slots_taken"]),
                "slot_minutes": 15,
                "price": {"amount_minor": r["price_minor"], "currency": r["currency"].strip()},
            }
            for r in rows
        ],
    }


# bookings


class BookingCreate(BaseModel):
    model_config = ConfigDict(extra="forbid")  # невідомі поля (status, patient_id, ...) -> 422

    doctor_day_id: str = Field(pattern=ID_PATTERN)
    # ЛР6: тип прийому визначає тривалість; slots - поле клієнта N, лишається чинним (visit_types.py)
    visit_type: str | None = Field(default=None, pattern=ID_PATTERN)
    slots: int | None = Field(default=None, ge=1, le=2)
    visit_reason: Text | None = Field(default=None, max_length=500)

    def fingerprint_payload(self) -> dict[str, Any]:
        """Відбиток ключа ідемпотентності - як у версії N: тіло N не має visit_type. Інакше повтор із тим самим
        ключем, перша спроба якого потрапила на N, а друга на N+1, отримав би 422 «інше тіло»."""
        return {k: v for k, v in self.model_dump().items() if not (k in ("visit_type", "slots") and v is None)}


_BOOKING_SELECT = """
    SELECT b.id, b.channel, b.patient_id, b.doctor_day_id, b.slots, """ + visit_types.SQL_TYPE + """ AS visit_type,
           b.visit_reason, b.status, b.version,
           b.created_at, b.expires_at, b.cancelled_at, b.cancel_reason, b.cancel_fee_minor, b.coverage_id, d.day, d.clinic_tz, d.price_minor, d.currency,
           doc.id AS doctor_id, doc.full_name AS doctor_name, doc.specialty,
           t.starts_at, free_cancel_until(t.starts_at) AS free_cancel_until,
           late_cancel_fee(d.price_minor * b.slots) AS late_fee_minor
    FROM booking b
    JOIN doctor_day d ON d.id = b.doctor_day_id
    CROSS JOIN LATERAL (SELECT doctor_day_starts_at(d.day, d.opens_at, d.delay_min, d.clinic_tz) AS starts_at) t
    JOIN doctor doc ON doc.id = d.doctor_id
"""


def _booking_json(r: dict[str, Any]) -> dict[str, Any]:
    currency = r["currency"].strip()
    return {
        "id": r["id"],
        "status": r["status"],
        "channel": r["channel"],
        "patient_id": r["patient_id"],
        "doctor_day_id": r["doctor_day_id"],
        "doctor": {"id": r["doctor_id"], "full_name": r["doctor_name"], "specialty": r["specialty"]},
        "day": r["day"].isoformat(),
        "clinic_tz": r["clinic_tz"],
        "slots": r["slots"],
        "visit_type": r["visit_type"],  # ЛР6: нове поле; клієнт N його не читає
        "visit_reason": r["visit_reason"],
        # вартість: ціна слоту x кількість слотів, цілі копійки
        "price": {"amount_minor": r["price_minor"] * r["slots"], "currency": currency},
        "starts_at": r["starts_at"].isoformat(),  # початок прийому лікаря з урахуванням затримки
        # скасування підтвердженого запису після free_until - зі штрафом late_fee
        "cancel_policy": {"free_until": r["free_cancel_until"].isoformat(),
                          "late_fee": {"amount_minor": r["late_fee_minor"], "currency": currency}},
        "cancel_fee": ({"amount_minor": r["cancel_fee_minor"], "currency": currency}
                       if r["status"] == "cancelled" else None),
        "version": str(r["version"]),
        "created_at": r["created_at"].isoformat(),
        "expires_at": r["expires_at"].isoformat() if r["expires_at"] else None,
        "cancelled_at": r["cancelled_at"].isoformat() if r["cancelled_at"] else None,
        "cancel_reason": r["cancel_reason"],
        "coverage_id": r["coverage_id"],  # ЛР4: резервування покриття у страховій
    }


_REFUSALS = {
    "doctor-day-not-found": (404, "Doctor day not found"),
    "day-past": (409, "Doctor day is in the past"),
    "day-closed": (409, "Doctor day is closed for booking"),
    "no-free-slots": (409, "Not enough free slots"),
}


def _problem_body(status: int, slug: str, title: str, detail: str | None = None) -> dict[str, Any]:
    body: dict[str, Any] = {"type": config.PROBLEM_BASE + slug, "title": title, "status": status}
    if detail:
        body["detail"] = detail
    body["instance"] = "/v1/bookings"
    return body


async def _take_slots(conn: psycopg.AsyncConnection, day_id: str, slots: int) -> str | None:
    """Перевірка правила й зміна ресурсу; повертає причину відмови або None.

    INVARIANT_MODE (О2.1, Д2.2):
      protected   — функція бази take_slots(): блокування рядка doctor_day (SELECT ... FOR UPDATE),
                    перевірка й UPDATE під блокуванням (спільне правило з кол-центром DPC);
      conditional — атомарний умовний запис: один UPDATE ... WHERE slots_taken + n <= slots_total;
      unprotected — навмисно хибно: читання, пауза INVARIANT_GAP_MS, запис абсолютного значення.
                    Лише для тестових днів з unprotected_test; для інших — як protected.
    """
    mode = config.INVARIANT_MODE
    if mode == "conditional":
        hit = await (
            await conn.execute(
                """UPDATE doctor_day SET slots_taken = slots_taken + %s
                   WHERE id = %s AND NOT closed AND slots_taken + %s <= slots_total
                     AND NOT doctor_day_is_past(day, clinic_tz) RETURNING id""",
                (slots, day_id, slots),
            )
        ).fetchone()
        if hit is not None:
            return None
        day = await (await conn.execute(
            "SELECT closed, doctor_day_is_past(day, clinic_tz) AS past FROM doctor_day WHERE id = %s", (day_id,)
        )).fetchone()
        if day is None:
            return "doctor-day-not-found"
        return "day-past" if day["past"] else "day-closed" if day["closed"] else "no-free-slots"
    if mode == "unprotected":
        day = await (
            await conn.execute(
                """SELECT slots_total, slots_taken, closed, unprotected_test,
                          doctor_day_is_past(day, clinic_tz) AS past FROM doctor_day WHERE id = %s""",
                (day_id,),
            )
        ).fetchone()
        if day is not None and day["unprotected_test"]:
            if day["past"]:
                return "day-past"
            if day["closed"]:
                return "day-closed"
            if day["slots_taken"] + slots > day["slots_total"]:
                return "no-free-slots"
            if config.INVARIANT_GAP_MS:
                await asyncio.sleep(config.INVARIANT_GAP_MS / 1000)
            await conn.execute("UPDATE doctor_day SET slots_taken = %s WHERE id = %s",
                               (day["slots_taken"] + slots, day_id))
            return None
    row = await (await conn.execute("SELECT take_slots(%s, %s) AS reason", (day_id, slots))).fetchone()
    return row["reason"]


@router.post("/bookings", status_code=201)
async def create_booking(
    body: BookingCreate,
    user: User,
    idempotency_key: Annotated[str | None, Header(alias="Idempotency-Key")] = None,
) -> JSONResponse:
    """Головна операція. В ОДНІЙ транзакції: зайняти ключ ідемпотентності -> перевірити й змінити
    ресурс -> записати бронювання -> зберегти відповідь у ключі. 201 надсилається після COMMIT."""
    key = idempotency.require_key(idempotency_key)
    await ratelimit.check(user)
    request_hash = idempotency.fingerprint(body.fingerprint_payload())
    visit_type, slots = await visit_types.resolve(body.visit_type, body.slots)
    booking_id = f"bk-{uuid.uuid4().hex[:20]}"
    replay = None
    try:
        async with db.connection() as conn, conn.transaction():
            replay = await idempotency.claim(conn, user["id"], idempotency.CREATE_BOOKING, key, request_hash)
            if replay is None:
                status, payload, headers = await _create(conn, body, visit_type, slots, user, booking_id)
                await idempotency.finish(conn, user["id"], idempotency.CREATE_BOOKING, key, status, payload, headers)
        # тут транзакцію (ключ + запис пацієнта + збережена відповідь) уже зафіксовано
    except idempotency.LockTimeout:
        raise idempotency.in_progress() from None

    if replay is not None:
        log("booking.replayed", status=replay["response_status"])
        return JSONResponse(replay["response_body"], status_code=replay["response_status"],
                            headers={**replay["response_headers"], "Idempotent-Replayed": "true"},
                            media_type="application/json" if replay["response_status"] < 400 else "application/problem+json")

    fault("after_commit_before_response")  # О2.3: зміну зафіксовано, а відповідь клієнт не отримає
    if status == 201:
        log("booking.created", booking_id=booking_id, doctor_day_id=body.doctor_day_id, slots=slots, visit_type=visit_type)
    return JSONResponse(payload, status_code=status, headers=headers,
                        media_type="application/json" if status < 400 else "application/problem+json")


async def _create(conn: psycopg.AsyncConnection, body: BookingCreate, visit_type: str, slots: int,
                  user: dict[str, Any], booking_id: str) -> tuple[int, dict[str, Any], dict[str, str]]:
    """Предметна частина. Повертає (статус, тіло, заголовки) — і успіх, і відмову за правилом,
    щоб повтор із тим самим ключем отримав ту саму відповідь. Точка збереження відкочує зайняті
    слоти, якщо запис порушує інваріант 2 (один активний запис до лікаря на день)."""
    try:
        async with conn.transaction():  # SAVEPOINT
            reason = await _take_slots(conn, body.doctor_day_id, slots)
            if reason is not None:
                status, title = _REFUSALS[reason]
                return status, _problem_body(status, reason, title,
                                             f"doctor_day_id={body.doctor_day_id}, slots={slots}"), {}
            created = await (
                await conn.execute(
                    """INSERT INTO booking (id, channel, patient_id, doctor_day_id, slots, visit_type, visit_reason,
                                           status, expires_at)
                       VALUES (%s, 'web', %s, %s, %s, %s, %s, 'held', now() + make_interval(mins => %s))
                       RETURNING version, expires_at""",
                    (booking_id, user["id"], body.doctor_day_id, slots, visit_type, body.visit_reason,
                     config.HOLD_MINUTES),
                )
            ).fetchone()
            # О4.2: подія фіксується разом із записом; у брокер її передасть публікатор
            await outbox.add(conn, outbox.DOMAIN_EVENTS, "booking.created", subject=booking_id,
                             version=created["version"], schema=2,
                             data={"booking_id": booking_id, "patient_id": user["id"], "channel": "web",
                                   "doctor_day_id": body.doctor_day_id, "slots": slots, "visit_type": visit_type,
                                   "status": "held", "expires_at": created["expires_at"].isoformat()})
    except psycopg.errors.UniqueViolation:
        return 409, _problem_body(409, "already-booked",
                                  "Patient already has an active booking with this doctor on this day",
                                  f"doctor_day_id={body.doctor_day_id}"), {}
    row = await (await conn.execute(_BOOKING_SELECT + " WHERE b.id = %s", (booking_id,))).fetchone()
    return 201, _booking_json(row), {"Location": f"/v1/bookings/{booking_id}", "ETag": f'"{row["version"]}"'}


def _encode_cursor(created_at: datetime, booking_id: str) -> str:
    raw = json.dumps({"t": created_at.isoformat(), "id": booking_id}, separators=(",", ":")).encode()
    return base64.urlsafe_b64encode(raw).decode().rstrip("=")


def _decode_cursor(cursor: str) -> tuple[datetime, str]:
    try:
        raw = base64.urlsafe_b64decode(cursor + "=" * (-len(cursor) % 4))
        data = json.loads(raw)
        moment = datetime.fromisoformat(data["t"])
        booking_id = data["id"]
        if moment.tzinfo is None or not isinstance(booking_id, str):
            raise ValueError
        return moment, booking_id
    except (binascii.Error, ValueError, KeyError, TypeError, UnicodeDecodeError):
        raise Problem(400, "invalid-cursor", "Invalid cursor", "use next_cursor from the previous page") from None


@router.get("/bookings")
async def list_bookings(
    user: User,
    limit: Annotated[int, Query(ge=1, le=50)] = 20,
    cursor: Annotated[str | None, Query(max_length=512)] = None,
) -> dict[str, Any]:
    """Мої записи від найновіших; порядок і курсор — пара (created_at, id)."""
    params: list[Any] = [user["id"]]
    after = ""
    if cursor:
        moment, booking_id = _decode_cursor(cursor)
        after = " AND (b.created_at, b.id) < (%s, %s)"
        params += [moment, booking_id]
    params.append(limit + 1)
    async with db.connection() as conn:
        rows = await (
            await conn.execute(
                _BOOKING_SELECT + " WHERE b.patient_id = %s" + after + " ORDER BY b.created_at DESC, b.id DESC LIMIT %s",
                params,
            )
        ).fetchall()
    page, more = rows[:limit], len(rows) > limit
    return {
        "items": [_booking_json(r) for r in page],
        "next_cursor": _encode_cursor(page[-1]["created_at"], page[-1]["id"]) if more else None,
    }


@router.get("/bookings/{booking_id}")
async def get_booking(booking_id: str, user: User, response: Response) -> dict[str, Any]:
    """Лише власний запис; чужий або неіснуючий — однаково 404."""
    async with db.connection() as conn:
        row = await (
            await conn.execute(_BOOKING_SELECT + " WHERE b.id = %s AND b.patient_id = %s", (booking_id, user["id"]))
        ).fetchone()
    if row is None:
        raise Problem(404, "not-found", "Booking not found")
    response.headers["ETag"] = f'"{row["version"]}"'
    return _booking_json(row)


# change, cancel, close day


class BookingUpdate(BaseModel):
    model_config = ConfigDict(extra="forbid")  # власник, стан, версія, слоти — 422
    visit_reason: Text | None = Field(default=None, max_length=500)


def _etag_version(if_match: str | None) -> int:
    if not if_match:
        raise Problem(428, "precondition-required", "If-Match is required", "send the ETag of GET /v1/bookings/{id}")
    value = if_match.strip()
    if value.startswith("W/"):
        value = value[2:]
    try:
        return int(value.strip('"'))
    except ValueError:
        raise Problem(412, "precondition-failed", "If-Match does not match the current version") from None


@router.patch("/bookings/{booking_id}")
async def update_booking(
    booking_id: str,
    body: BookingUpdate,
    user: User,
    response: Response,
    if_match: Annotated[str | None, Header()] = None,
) -> dict[str, Any]:
    """Причина візиту з If-Match: умова версії й зміна — один UPDATE, тож дві зміни з тією самою
    версією не перезапишуть одна одну (друга отримає 412)."""
    await ratelimit.check(user)
    version = _etag_version(if_match)
    async with db.connection() as conn, conn.transaction():
        updated = await (
            await conn.execute(
                """UPDATE booking SET visit_reason = %s, version = version + 1
                   WHERE id = %s AND patient_id = %s AND version = %s AND status IN ('held', 'confirmed')
                   RETURNING id""",
                (body.visit_reason, booking_id, user["id"], version),
            )
        ).fetchone()
        row = await (
            await conn.execute(_BOOKING_SELECT + " WHERE b.id = %s AND b.patient_id = %s", (booking_id, user["id"]))
        ).fetchone()
    if row is None:
        raise Problem(404, "not-found", "Booking not found")
    etag = f'"{row["version"]}"'
    if updated is None:
        if row["status"] not in ("held", "confirmed"):
            raise Problem(409, "booking-closed", "Booking can no longer be changed", f"status={row['status']}")
        raise Problem(412, "precondition-failed", "Booking was changed by someone else",
                      f"current version {row['version']}", headers={"ETag": etag})
    response.headers["ETag"] = etag
    return _booking_json(row)


@router.post("/bookings/{booking_id}/cancel")
async def cancel_booking(booking_id: str, user: User) -> dict[str, Any]:
    """Скасування власного запису. Рядок блокується; слоти повертаються лише при переході
    held|confirmed -> cancelled, тому повторне скасування повертає той самий стан: слоти вдруге не віддає, штраф не перераховує.

    Штраф (cancel_fee() у базі) - лише за підтверджений запис: утримання held і так спливає без наслідків."""
    await ratelimit.check(user)
    async with db.connection() as conn, conn.transaction():
        # Порядок блокувань, спільний із закриттям дня: день -> запис. Навпаки - deadlock (cancel_close_race.py).
        await conn.execute(
            """SELECT 1 FROM doctor_day
               WHERE id = (SELECT doctor_day_id FROM booking WHERE id = %s AND patient_id = %s)
               FOR NO KEY UPDATE""",
            (booking_id, user["id"]),
        )
        current = await (
            await conn.execute(
                "SELECT status, slots, doctor_day_id FROM booking WHERE id = %s AND patient_id = %s FOR UPDATE",
                (booking_id, user["id"]),
            )
        ).fetchone()
        if current is None:
            raise Problem(404, "not-found", "Booking not found")
        if current["status"] in ("held", "confirmed"):
            await conn.execute(
                """UPDATE booking b SET status = 'cancelled', cancelled_at = now(), cancel_reason = 'patient',
                          version = b.version + 1,
                          cancel_fee_minor = CASE b.status WHEN 'confirmed' THEN cancel_fee(
                            d.price_minor * b.slots,
                            doctor_day_starts_at(d.day, d.opens_at, d.delay_min, d.clinic_tz), now()) ELSE 0 END
                   FROM doctor_day d WHERE b.id = %s AND d.id = b.doctor_day_id""",
                (booking_id,),
            )
            await conn.execute("SELECT release_slots(%s, %s)", (current["doctor_day_id"], current["slots"]))
            log("booking.cancelled", booking_id=booking_id)
        elif current["status"] != "cancelled":
            raise Problem(409, "booking-closed", "Booking cannot be cancelled", f"status={current['status']}")
        row = await (await conn.execute(_BOOKING_SELECT + " WHERE b.id = %s", (booking_id,))).fetchone()
    return _booking_json(row)


def _by_patient(rows: list[dict[str, Any]]) -> dict[str, list[str]]:
    out: dict[str, list[str]] = {}
    for r in rows:
        out.setdefault(r["patient_id"], []).append(r["id"])
    return out


def day_json(r: dict[str, Any]) -> dict[str, Any]:
    out = {
        "id": r["id"],
        "day": r["day"].isoformat(),
        "clinic_tz": r["clinic_tz"],
        "slots_total": r["slots_total"],
        "slots_free": max(0, r["slots_total"] - r["slots_taken"]),
        "slot_minutes": 15,
        "price": {"amount_minor": r["price_minor"], "currency": r["currency"].strip()},
        "closed": r["closed"],
        "past": r["past"],
        "starts_at": r["starts_at"].isoformat(),
        "delay_min": r["delay_min"],
    }
    if "doctor_id" in r:
        out["doctor"] = {"id": r["doctor_id"], "full_name": r["full_name"], "specialty": r["specialty"]}
    return out


DAY_SELECT = """SELECT d.id, d.day, d.clinic_tz, d.slots_total, d.slots_taken, d.price_minor, d.currency, d.closed,
                        d.delay_min, d.delay_version, doctor_day_is_past(d.day, d.clinic_tz) AS past,
                        doctor_day_starts_at(d.day, d.opens_at, d.delay_min, d.clinic_tz) AS starts_at,
                        doc.id AS doctor_id, doc.full_name, doc.specialty
                 FROM doctor_day d JOIN doctor doc ON doc.id = d.doctor_id"""


@router.post("/doctor-days/{doctor_day_id}/close")
async def close_doctor_day(doctor_day_id: str, staff: Staff) -> dict[str, Any]:
    """Реєстратор закриває день: нові записи обох каналів отримують відмову day-closed (take_slots),
    активні записи скасовуються (cancel_reason=day-closed), їхні слоти повертаються. Повтор — той самий стан."""
    await ratelimit.check(staff)
    async with db.connection() as conn, conn.transaction():
        day = await (
            await conn.execute("SELECT id FROM doctor_day WHERE id = %s FOR NO KEY UPDATE", (doctor_day_id,))
        ).fetchone()
        if day is None:
            raise Problem(404, "not-found", "Doctor day not found")
        cancelled = await (
            await conn.execute(
                """UPDATE booking SET status = 'cancelled', cancelled_at = now(), cancel_reason = 'day-closed',
                          version = version + 1
                   WHERE doctor_day_id = %s AND status IN ('held', 'confirmed') RETURNING id, slots, patient_id""",
                (doctor_day_id,),
            )
        ).fetchall()
        # картка: активні записи скасовуються з повідомленням; блокування користувачів — у сталому порядку
        for patient_id, booking_ids in sorted(_by_patient(cancelled).items()):
            await notifications.add(conn, patient_id, "booking.cancelled",
                                    {"booking_ids": booking_ids, "reason": "day-closed", "doctor_day_id": doctor_day_id})
        freed = sum(r["slots"] for r in cancelled)
        if freed:
            await conn.execute("SELECT release_slots(%s, %s)", (doctor_day_id, freed))
        await conn.execute("UPDATE doctor_day SET closed = true WHERE id = %s", (doctor_day_id,))
        row = await (await conn.execute(DAY_SELECT + " WHERE d.id = %s", (doctor_day_id,))).fetchone()
    log("doctor_day.closed", doctor_day_id=doctor_day_id, staff_id=staff["id"], cancelled=len(cancelled))
    return {**day_json(row), "cancelled_bookings": [r["id"] for r in cancelled]}


@router.get("/doctor-days")
async def list_all_doctor_days(staff: Staff) -> dict[str, Any]:
    """Розклад для реєстратури: усі дні, включно із закритими (крім тестових днів дослідів)."""
    async with db.connection() as conn:
        rows = await (
            await conn.execute(DAY_SELECT + " WHERE NOT d.unprotected_test AND NOT d.experiment ORDER BY d.day, doc.full_name, d.id")
        ).fetchall()
    return {"items": [day_json(r) for r in rows]}
