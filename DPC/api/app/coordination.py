"""ЛР6 (DPC): координована роль - власник, зареєстроване покоління, історія; перевірка покоління на ресурсі.

  GET  /v1/coordinator               власник ролі в etcd (create_revision ключа = покоління) і покоління,
                                     зареєстроване на ресурсі (О6.1)
  POST /v1/coordinator/generations   новий власник реєструє своє покоління (О6.2): приймається покоління,
                                     не менше за поточне; менше - STALE
  GET  /v1/history                   історія операцій ролі з результатами перевірки (О6.3)
  GET  /v1/history/check             перевірка історії й інваріанта ресурсу (О6.3; те саме, що history_check.py)

Годинник Лемпорта (Д6.2): запит власника несе його час у заголовку Lamport-Time, ресурс ставить свій
max(власний, отриманий) + 1 у рядок історії й повертає його у відповіді - і в разі відмови теж.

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

from fastapi import APIRouter, Depends, Header, Query, Response
from psycopg import AsyncConnection
from pydantic import BaseModel, Field

from . import arrivals_batch, config, db
from .auth import require_token
from .jsonlog import log
from .problems import Problem

ROLE_PATTERN = r"^[a-z0-9-]{1,64}$"
OWNER_PATTERN = r"^[A-Za-z0-9._-]{1,64}$"
RoleQuery = Annotated[str | None, Query(pattern=ROLE_PATTERN, description="роль; типово COORD_ROLE")]
LAMPORT_HEADER = "Lamport-Time"
LAMPORT_JUMP = 10**9  # більший стрибок - помилка відправника: прийнятий, він назавжди зсунув би годинники всіх процесів
LamportTime = Annotated[int | None, Header(alias=LAMPORT_HEADER, ge=0, le=2**62, description="час Лемпорта відправника")]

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


async def record(conn: AsyncConnection, sent: int | None, **fields: Any) -> tuple[int, int]:
    """Рядок історії - подія ресурсу: (seq, час Лемпорта). Останній крок транзакції: рядок годинника блокується до COMMIT."""
    tick = await (await conn.execute(
        "UPDATE coord_clock SET value = greatest(value, %(sent)s) + 1 WHERE %(sent)s <= value + %(jump)s RETURNING value",
        {"sent": sent or 0, "jump": LAMPORT_JUMP})).fetchone()
    if tick is None:
        raise Problem(400, "lamport-time-too-far", "Lamport-Time is implausibly far ahead of the resource clock")
    lamport = tick["value"]
    fields |= {"lamport": lamport, "lamport_sent": sent}
    columns = ", ".join(fields)
    marks = ", ".join(["%s"] * len(fields))
    cur = await conn.execute(f"INSERT INTO coord_history ({columns}) VALUES ({marks}) RETURNING seq",
                             tuple(fields.values()))
    return (await cur.fetchone())["seq"], lamport


# ------------------------------------------------------------------------------------------ маршрути


@router.post("/coordinator/generations")
async def establish(body: Establish, response: Response, lamport_time: LamportTime = None) -> dict[str, Any]:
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
        seq, lamport = await record(conn, lamport_time, role=body.role, kind="establish", owner=body.owner, generation=body.generation,
                           current_generation=current, result=result, fenced=True)

    log("coord.establish", role=body.role, owner=body.owner, generation=body.generation, previous=current,
        result=result, lamport=lamport)
    if result == "STALE":
        raise Problem(409, "stale-generation", "A newer generation is already registered",
                      detail=f"generation {body.generation} < registered {current}", result=result,
                      headers={LAMPORT_HEADER: str(lamport)}, current_generation=current, history_seq=seq)
    response.headers[LAMPORT_HEADER] = str(lamport)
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
                      fenced, at, lamport, lamport_sent
               FROM coord_history WHERE role = %s AND seq > %s ORDER BY seq LIMIT %s""",
            (role, after, limit))).fetchall()
    items = [{**r, "at": iso(r["at"])} for r in rows]
    return {"role": role, "items": items, "next_after": items[-1]["seq"] if items else after}



@router.get("/history/check")
async def history_check(role: RoleQuery = None) -> dict[str, Any]:
    """Історія в порядку seq (реєстрація й запис серіалізовані рядком ролі) і стан черги кожного дня.

    Перевірки 1-2 - лише для записів із захистом (fenced): дні unprotected_test навмисно показують порушення.
    """
    role = role or config.COORD_ROLE
    async with db.connection() as conn, conn.transaction():  # один знімок для історії й стану днів
        items = await (await conn.execute(
            "SELECT seq, kind, generation, slot_id, waitlist_id, result, fenced FROM coord_history "
            "WHERE role = %s ORDER BY seq", (role,))).fetchall()
        days = await (await conn.execute(
            """SELECT d.id, d.unprotected_test,
                      (SELECT array_agg(f.offered_to) FROM freed_slot f
                        WHERE f.doctor_day_id = d.id AND f.offered_to IS NOT NULL) AS offered_slots,
                      (SELECT array_agg(w.id) FROM waitlist_entry w
                        WHERE w.doctor_day_id = d.id AND w.state = 'offered') AS offered_entries
               FROM doctor_day d
               WHERE EXISTS (SELECT 1 FROM waitlist_entry w WHERE w.doctor_day_id = d.id)
               ORDER BY d.id""")).fetchall()

    registered: int | None = None
    registrations: list[int] = []
    stale, unregistered = [], []
    offers: dict[int, set[str]] = {}
    results: dict[str, int] = {}
    for op in items:
        results[f"{op['kind']}:{op['result']}"] = results.get(f"{op['kind']}:{op['result']}", 0) + 1
        if op["kind"] == "establish" and op["result"] == "OK":
            registrations.append(op["generation"])
            registered = op["generation"]
        elif op["kind"] == "assign" and op["result"] == "OK":
            offers.setdefault(op["slot_id"], set()).add(op["waitlist_id"])
            if op["fenced"] and registered is not None and op["generation"] < registered:
                stale.append(op["seq"])
            elif op["fenced"] and (registered is None or op["generation"] > registered):
                unregistered.append(op["seq"])

    day_state = {}
    for d in days:
        slots, entries = d["offered_slots"] or [], set(d["offered_entries"] or [])
        day_state[d["id"]] = {"unprotected_test": d["unprotected_test"],
                              "invariant_ok": len(slots) == len(set(slots)) and set(slots) == entries}
    double = {slot: sorted(p) for slot, p in offers.items() if len(p) > 1}
    checks = {
        "no_stale_accepted_after_registration": not stale,
        "no_unregistered_accepted": not unregistered,
        "generations_increase": all(a < b for a, b in zip(registrations, registrations[1:], strict=False)),
        "invariant_ok_protected_days": all(s["invariant_ok"] for s in day_state.values() if not s["unprotected_test"]),
    }
    return {"role": role, "ok": all(checks.values()), "checks": checks, "operations": len(items),
            "results": results, "registrations": registrations, "stale_accepted_seq": stale[:10],
            "unregistered_accepted_seq": unregistered[:10],
            # за всією історією, разом із навмисно незахищеними днями (там подвійна пропозиція - очікуваний результат)
            "slots_with_two_patients": double, "days": day_state}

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
