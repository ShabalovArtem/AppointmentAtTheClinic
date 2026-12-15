"""Типи прийому різної тривалості (Web ЛР6, О6.1; картка C02, розд. 6).

Консультація - 1 слот, огляд - 2. Тривалість задає довідник visit_type (міграція 011), а не клієнт.

Як сервер N+1 розуміє тіло POST /v1/bookings:

| Тіло                              | Прапорець visit-types вимкнено   | Прапорець увімкнено              |
|-----------------------------------|----------------------------------|----------------------------------|
| {slots} - клієнт N                | як N; тип за кількістю слотів    | так само (застаріле поле)        |
| {visit_type}                      | 422, як у N (поле невідоме)      | тривалість - з довідника         |
| {visit_type, slots} - не збігаються | 422                            | 422 slots-mismatch               |
| {} - ні типу, ні слотів            | 422, як у N (slots обов'язкове)  | консультація                     |

Поле slots клієнта N без типу - не «запит без типу»: клієнт N явно просить 1 або 2 слоти. slots = 2 означає огляд:
інакше сервер мовчки скоротив би старому клієнту прийом удвічі. Вимкнений прапорець - поведінка N для всіх
екземплярів, тож поки працює хоч один екземпляр N, відповіді не залежать від того, куди потрапив запит.

Сервер N+1 записує тип у кожен новий рядок незалежно від прапорця (подвійний запис), а читає з запасним
правилом за кількістю слотів (рядки версії N до заповнення). Запасне правило прибирає версія після кроку 013.
"""

from typing import Any

from fastapi import APIRouter

from . import db
from . import flags
from .problems import Problem

router = APIRouter(prefix="/v1")

DEFAULT = "consultation"
# SQL-вираз типу запису з запасним правилом для рядків без типу (версія N, до заповнення)
SQL_TYPE = "coalesce(b.visit_type, CASE b.slots WHEN 1 THEN 'consultation' ELSE 'examination' END)"

_types: dict[str, dict[str, Any]] = {}


async def catalog() -> dict[str, dict[str, Any]]:
    """Довідник змінюється лише міграцією, тож читається один раз на процес."""
    if not _types:
        async with db.connection() as conn:
            rows = await (await conn.execute("SELECT code, slots, title FROM visit_type ORDER BY slots, code")).fetchall()
        _types.update({r["code"]: r for r in rows})
    return _types


def legacy_type(slots: int) -> str:
    return DEFAULT if slots == 1 else "examination"


async def resolve(visit_type: str | None, slots: int | None) -> tuple[str, int]:
    """(тип, кількість слотів) для нового запису; невідповідне тіло - 422."""
    if not await flags.enabled(flags.VISIT_TYPES):
        errors = ([{"field": "body.slots", "message": "Field required"}] if slots is None else []) + (
            [{"field": "body.visit_type", "message": "Extra inputs are not permitted"}] if visit_type is not None else [])
        if errors:  # та сама відмова, що дала б валідація тіла у версії N
            raise Problem(422, "invalid-request", "Invalid request data", errors=errors)
        return legacy_type(slots), slots
    types = await catalog()
    if visit_type is None:
        return (legacy_type(slots), slots) if slots is not None else (DEFAULT, types[DEFAULT]["slots"])
    if visit_type not in types:
        raise Problem(422, "unknown-visit-type", "Unknown visit type", f"visit_type={visit_type}; known: {sorted(types)}")
    need = types[visit_type]["slots"]
    if slots is not None and slots != need:
        raise Problem(422, "slots-mismatch", "Slots do not match the visit type",
                      f"visit_type={visit_type} takes {need} slot(s), got slots={slots}")
    return visit_type, need


@router.get("/visit-types")
async def list_visit_types() -> dict[str, Any]:
    """Типи прийому й стан прапорця: клієнт N+1 показує вибір типу лише за enabled = true; сервер N відповідає 404,
    і клієнт N+1 лишається на виборі кількості слотів."""
    types = await catalog()
    return {
        "enabled": await flags.enabled(flags.VISIT_TYPES),
        "default": DEFAULT,
        "items": [{"code": t["code"], "slots": t["slots"], "slot_minutes": 15, "title": t["title"]} for t in types.values()],
    }
