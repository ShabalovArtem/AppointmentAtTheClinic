"""ЛР6 (DPC): координована роль - власник, зареєстроване покоління, історія; перевірка покоління на ресурсі.

  GET  /v1/coordinator               власник ролі в etcd (create_revision ключа = покоління) і покоління,
                                     зареєстроване на ресурсі (О6.1)
  POST /v1/coordinator/generations   новий власник реєструє своє покоління (О6.2): приймається покоління,
                                     не менше за поточне; менше - STALE
  GET  /v1/history                   історія операцій ролі з результатами перевірки (О6.3)

check_generation() викликає транзакція захищеного запису (waitlist.py) - перевірка покоління, предметна зміна
й рядок історії фіксуються разом. Рядок ролі в coord_role - точка серіалізації: реєстрація бере його
FOR UPDATE, запис - FOR SHARE.
"""

import asyncio
import base64
import json
import urllib.request
from datetime import datetime
from typing import Annotated, Any

from fastapi import APIRouter, Depends, Query
from psycopg import AsyncConnection
from pydantic import BaseModel, Field

from . import arrivals_batch, config, db
from .auth import require_token
from .jsonlog import log
from .problems import Problem

ROLE_PATTERN = r"^[a-z0-9-]{1,64}$"
OWNER_PATTERN = r"^[A-Za-z0-9._-]{1,64}$"
RoleQuery = Annotated[str | None, Query(pattern=ROLE_PATTERN, description="роль; типово COORD_ROLE")]

router = APIRouter(prefix="/v1", dependencies=[Depends(require_token)])


class Establish(BaseModel):
    role: str = Field(pattern=ROLE_PATTERN)
    owner: str = Field(pattern=OWNER_PATTERN)
    generation: int = Field(gt=0, description="create_revision ключа ролі в etcd")


def iso(value: datetime | None) -> str | None:
    return arrivals_batch.iso(value) if value else None


def role_key(role: str) -> str:
    return f"/roles/{role}"


# перевірка покоління


async def check_generation(conn: AsyncConnection, role: str, generation: int, fenced: bool) -> tuple[str | None, int | None]:
    """У транзакції запису: (відмова або None, зареєстроване покоління). Блокує рядок ролі до кінця транзакції,
    тож реєстрація нового покоління чекає, доки цей запис зафіксується або відкотиться."""
    row = await (await conn.execute("SELECT generation FROM coord_role WHERE role = %s FOR SHARE", (role,))).fetchone()
    current = row["generation"] if row else None
    if not fenced:
        return None, current
    if current is None or generation > current:
        return "UNREGISTERED", current
    if generation < current:
        return "STALE", current
    return None, current


async def record(conn: AsyncConnection, **fields: Any) -> int:
    columns = ", ".join(fields)
    marks = ", ".join(["%s"] * len(fields))
    cur = await conn.execute(f"INSERT INTO coord_history ({columns}) VALUES ({marks}) RETURNING seq",
                             tuple(fields.values()))
    return (await cur.fetchone())["seq"]


# ------------------------------------------------------------------------------------------ маршрути


@router.post("/coordinator/generations")
async def establish(body: Establish) -> dict[str, Any]:
    async with db.connection() as conn, conn.transaction():
        prev = await (await conn.execute("SELECT generation FROM coord_role WHERE role = %s FOR UPDATE",
                                          (body.role,))).fetchone()
        # Перший реєстрант ролі не має рядка для блокування: умова в ON CONFLICT відкидає менше покоління,
        # навіть якщо два записи гонять одночасно.
        cur = await conn.execute(
            """INSERT INTO coord_role (role, generation, owner) VALUES (%s, %s, %s)
               ON CONFLICT (role) DO UPDATE SET generation = EXCLUDED.generation, owner = EXCLUDED.owner,
                                                registered_at = now()
               WHERE coord_role.generation <= EXCLUDED.generation
               RETURNING registered_at""",
            (body.role, body.generation, body.owner),
        )
        accepted = await cur.fetchone()
        if prev is None and accepted is None:
            prev = await (await conn.execute("SELECT generation FROM coord_role WHERE role = %s",
                                              (body.role,))).fetchone()
        current = prev["generation"] if prev else None
        result = "OK" if accepted else "STALE"
        seq = await record(conn, role=body.role, kind="establish", owner=body.owner, generation=body.generation,
                           current_generation=current, result=result, fenced=True)

    log("coord.establish", role=body.role, owner=body.owner, generation=body.generation, previous=current,
        result=result)
    if result == "STALE":
        raise Problem(409, "stale-generation", "A newer generation is already registered",
                      detail=f"generation {body.generation} < registered {current}", result=result,
                      current_generation=current, history_seq=seq)
    return {"result": result, "role": body.role, "owner": body.owner, "generation": body.generation,
            "previous_generation": current, "registered_at": iso(accepted["registered_at"]), "history_seq": seq}


@router.get("/coordinator")
async def coordinator(role: RoleQuery = None) -> dict[str, Any]:
    role = role or config.COORD_ROLE
    async with db.connection() as conn:
        registered = await (await conn.execute(
            "SELECT generation, owner, registered_at FROM coord_role WHERE role = %s", (role,))).fetchone()
    try:
        holder = await asyncio.to_thread(_etcd_owner, role_key(role))
    except OSError as exc:
        log("coord.etcd_unavailable", error=f"{type(exc).__name__}: {exc}")
        raise Problem(503, "etcd-unavailable", "etcd is unavailable", headers={"Retry-After": "2"}) from None

    return {
        "role": role,
        "key": role_key(role),
        "owner": holder and holder["owner"],
        "generation": holder and holder["generation"],
        "lease_ttl_s": holder and holder["ttl"],
        "registered": registered and {"generation": registered["generation"], "owner": registered["owner"],
                                      "registered_at": iso(registered["registered_at"])},
        # власник в etcd ще не зареєстрував покоління на ресурсі: його записи поки відхиляються (UNREGISTERED)
        "handover_complete": bool(holder and registered and holder["generation"] == registered["generation"]),
    }


@router.get("/history")
async def history(
    role: RoleQuery = None,
    after: Annotated[int, Query(ge=0, description="seq, після якого читати")] = 0,
    limit: Annotated[int, Query(ge=1, le=5000)] = 1000,
) -> dict[str, Any]:
    role = role or config.COORD_ROLE
    async with db.connection() as conn:
        rows = await (await conn.execute(
            """SELECT seq, kind, owner, generation, current_generation, operation_id, slot_id, waitlist_id, result,
                      fenced, at
               FROM coord_history WHERE role = %s AND seq > %s ORDER BY seq LIMIT %s""",
            (role, after, limit))).fetchall()
    items = [{**r, "at": iso(r["at"])} for r in rows]
    return {"role": role, "items": items, "next_after": items[-1]["seq"] if items else after}


# ------------------------------------------------------------------------------------------------ etcd


def _etcd(path: str, body: dict[str, Any]) -> dict[str, Any]:
    request = urllib.request.Request(config.ETCD_URL.rstrip("/") + path, data=json.dumps(body).encode(),
                                     headers={"Content-Type": "application/json"})
    with urllib.request.urlopen(request, timeout=2) as reply:
        return json.loads(reply.read() or b"{}")


def _etcd_owner(key: str) -> dict[str, Any] | None:
    """Лінеаризовне читання ключа ролі (типовий режим etcd) і залишок TTL його оренди."""
    kvs = _etcd("/v3/kv/range", {"key": base64.b64encode(key.encode()).decode()}).get("kvs", [])
    if not kvs:
        return None
    kv = kvs[0]
    lease = kv.get("lease", "0")
    ttl = int(_etcd("/v3/lease/timetolive", {"ID": lease}).get("TTL", -1)) if lease != "0" else None
    return {"owner": base64.b64decode(kv.get("value", "")).decode(), "generation": int(kv["create_revision"]),
            "ttl": ttl}
