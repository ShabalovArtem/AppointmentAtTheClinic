"""Затримка лікаря (картка C02): подія doctor.delayed і сповіщення «лікар затримується на N хвилин».

Одна транзакція: рядок дня -> нова затримка -> подія в outbox -> сповіщення пацієнтам з активним записом.
Реєстратор передає повну затримку від розкладу, а не додаток, тож повтор запиту нічого не змінює й нікого
не сповіщає вдруге; minutes = 0 знімає затримку. Порядок блокувань - як у закритті дня: день -> користувачі.
"""

from typing import Any

from fastapi import APIRouter
from pydantic import BaseModel, ConfigDict, Field
from psycopg import AsyncConnection

from . import clinic
from . import db
from . import notifications
from . import outbox
from . import ratelimit
from .auth import Staff
from .jsonlog import log
from .problems import Problem

router = APIRouter(prefix="/v1")


class DelaySet(BaseModel):
    model_config = ConfigDict(extra="forbid")
    minutes: int = Field(ge=0, le=480)  # та сама межа, що в CHECK doctor_day.delay_min


@router.post("/doctor-days/{doctor_day_id}/delay")
async def set_delay(doctor_day_id: str, body: DelaySet, staff: Staff) -> dict[str, Any]:
    await ratelimit.check(staff)
    async with db.connection() as conn, conn.transaction():
        # блокування дня: між читанням списку записів і сповіщенням новий запис на цей день не з'явиться
        await conn.execute("SELECT 1 FROM doctor_day WHERE id = %s FOR NO KEY UPDATE", (doctor_day_id,))
        day = await _day(conn, doctor_day_id)
        if day is None:
            raise Problem(404, "not-found", "Doctor day not found")
        if day["past"] or day["closed"]:
            raise Problem(409, "day-past" if day["past"] else "day-closed", "Doctor day has no upcoming reception")
        notified = 0
        changed = day["delay_min"] != body.minutes
        if changed:
            await conn.execute(
                "UPDATE doctor_day SET delay_min = %s, delay_version = delay_version + 1 WHERE id = %s",
                (body.minutes, doctor_day_id),
            )
            day = await _day(conn, doctor_day_id)
            notified = await _announce(conn, day)
    if changed:
        log("doctor.delayed", doctor_day_id=doctor_day_id, staff_id=staff["id"], delay_min=body.minutes, notified=notified)
    return {**clinic.day_json(day), "notified_patients": notified}


async def _day(conn: AsyncConnection, doctor_day_id: str) -> dict[str, Any] | None:
    return await (await conn.execute(clinic.DAY_SELECT + " WHERE d.id = %s", (doctor_day_id,))).fetchone()


async def _announce(conn: AsyncConnection, day: dict[str, Any]) -> int:
    """Подія й сповіщення; повертає кількість сповіщених пацієнтів (лише ті, хто має обліковий запис)."""
    fact = {"doctor_day_id": day["id"], "doctor_id": day["doctor_id"], "delay_min": day["delay_min"],
            "starts_at": day["starts_at"].isoformat()}
    await outbox.add(conn, outbox.DOMAIN_EVENTS, "doctor.delayed", subject=day["id"], version=day["delay_version"], data=fact)
    patients = await (
        await conn.execute(
            """SELECT b.patient_id, array_agg(b.id ORDER BY b.id) AS booking_ids
               FROM booking b JOIN app_user u ON u.id = b.patient_id
               WHERE b.doctor_day_id = %s AND b.status IN ('held', 'confirmed')
               GROUP BY b.patient_id ORDER BY b.patient_id""",  # сталий порядок блокування користувачів
            (day["id"],),
        )
    ).fetchall()
    for p in patients:
        await notifications.add(conn, p["patient_id"], "doctor.delayed",
                                {**fact, "doctor_name": day["full_name"], "clinic_tz": day["clinic_tz"],
                                 "booking_ids": p["booking_ids"]})
    return len(patients)
