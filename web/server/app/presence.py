"""Присутність користувачів у мережі (Д5.2): хто зараз має живе з'єднання зі шлюзом.

  GET /v1/presence             персонал: присутні користувачі; ?doctor_day_id= - пацієнти з активним записом на день,
                               разом із відсутніми (кого затримка лікаря застане наживо)
  GET /v1/presence/registry    будь-хто, хто увійшов: чи є в мережі реєстратура (без імен)

Окремого «онлайн»-прапорця немає: присутність виводиться з реєстру маршрутів (routes.py), тож зникає сама разом з
орендою. Після обриву без закриття користувач лишається «в мережі» до HEARTBEAT_TIMEOUT_S, після загибелі шлюзу -
до ROUTE_LEASE_S. Пацієнт не бачить інших пацієнтів: сам факт звернення до клініки - приватні дані.
"""

from datetime import UTC, datetime
from typing import Annotated, Any

from fastapi import APIRouter, Query, Response

from . import db
from . import routes
from .auth import Staff, User
from .clinic import ID_PATTERN
from .jsonlog import log
from .problems import Problem

router = APIRouter(prefix="/v1/presence")


async def _online() -> dict[str, list[routes.Route]]:
    try:
        found = await routes.online()
    except routes.ERRORS as exc:
        log("presence.unavailable", error=type(exc).__name__)
        raise Problem(503, "presence-unavailable", "Presence is unavailable", headers={"Retry-After": "5"}) from None
    by_user: dict[str, list[routes.Route]] = {}
    for r in found:
        by_user.setdefault(r.user_id, []).append(r)
    return by_user


@router.get("")
async def presence(
    _: Staff,
    response: Response,
    doctor_day_id: Annotated[str | None, Query(pattern=ID_PATTERN)] = None,
) -> dict[str, Any]:
    by_user = await _online()
    async with db.connection() as conn:
        if doctor_day_id is None:
            rows = await (await conn.execute(
                "SELECT id, name, role FROM app_user WHERE id = ANY(%s) ORDER BY role DESC, name, id LIMIT 200",
                (list(by_user),))).fetchall()
        else:
            rows = await (await conn.execute(
                """SELECT u.id, u.name, u.role FROM app_user u
                   WHERE EXISTS (SELECT 1 FROM booking b WHERE b.patient_id = u.id AND b.doctor_day_id = %s
                                 AND b.status IN ('held', 'confirmed'))
                   ORDER BY u.name, u.id LIMIT 200""", (doctor_day_id,))).fetchall()
    try:
        seen = await routes.last_seen([r["id"] for r in rows])
    except routes.ERRORS:
        seen = {}
    response.headers["Cache-Control"] = "no-store"
    items = [_item(r, by_user.get(r["id"], []), seen.get(r["id"])) for r in rows]
    return {"online": len(by_user), "items": items}


def _item(user: dict[str, Any], found: list[routes.Route], seen: float | None) -> dict[str, Any]:
    return {"user_id": user["id"], "name": user["name"], "role": user["role"], "online": bool(found),
            "connections": len(found), "gateways": sorted({r.gateway for r in found}),
            "last_seen_at": datetime.fromtimestamp(seen, UTC).isoformat(timespec="seconds") if seen else None}


@router.get("/registry")
async def registry(_: User, response: Response) -> dict[str, bool]:
    by_user = await _online()
    async with db.connection() as conn:
        row = await (await conn.execute("SELECT 1 FROM app_user WHERE role = 'staff' AND id = ANY(%s) LIMIT 1",
                                        (list(by_user),))).fetchone()
    response.headers["Cache-Control"] = "no-store"
    return {"online": row is not None}
