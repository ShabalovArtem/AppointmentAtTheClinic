"""ЛР6 (DPC): черга очікування й звільнені слоти; захищений запис ролі «розподільник скасованих слотів».

  POST /v1/waitlist         поставити пацієнта в чергу очікування до дня лікаря (priority: urgent | normal)
  GET  /v1/waitlist         стан черги й звільнених слотів дня; invariant_ok - кожен слот запропоновано
                            не більше ніж одному пацієнтові
  GET  /v1/waitlist/work    вільні слоти й пацієнти, що чекають, у порядку обслуговування: це читає координатор
  POST /v1/assignments      пропозиція слоту пацієнтові - захищений запис (О6.2)

Транзакція запису: рядок ролі FOR SHARE (check_generation) -> слот і запис черги FOR UPDATE -> перевірка
покоління -> дедуплікація (покоління, operation_id) -> предметна зміна -> рядок історії. Порядок блокувань
однаковий в усіх транзакціях, тож взаємних блокувань немає. Відмову (STALE, UNREGISTERED, CONFLICT) теж
зафіксовано в історії, тому відповідь 409 повертається вже після COMMIT.
"""

import uuid
from typing import Annotated, Any, Literal

import psycopg
from fastapi import APIRouter, Depends, Query, Response
from pydantic import BaseModel, Field

from . import config, db
from .auth import require_token
from .booking import ID_PATTERN
from .coordination import LAMPORT_HEADER, OWNER_PATTERN, ROLE_PATTERN, LamportTime, check_generation, iso, record
from .jsonlog import log
from .problems import Problem

PRIORITY = {"urgent": 0, "normal": 1}
PRIORITY_NAME = {v: k for k, v in PRIORITY.items()}
REJECTED = {
    "STALE": "The generation is older than the registered one",
    "UNREGISTERED": "The generation is not registered on the resource",
    "CONFLICT": "The operation id was already used with another assignment",
}

router = APIRouter(prefix="/v1", dependencies=[Depends(require_token)])
DayIds = Annotated[list[str], Query(max_length=50, description="дні лікаря; типово всі, крім unprotected_test")]


class WaitlistCreate(BaseModel):
    doctor_day_id: str = Field(pattern=ID_PATTERN)
    patient_id: str = Field(pattern=ID_PATTERN)
    priority: Literal["urgent", "normal"] = "normal"


class Assignment(BaseModel):
    role: str = Field(pattern=ROLE_PATTERN)
    owner: str = Field(pattern=OWNER_PATTERN)
    generation: int = Field(gt=0)
    operation_id: str = Field(pattern=ID_PATTERN, description="стабільний id операції: повтор - той самий")
    slot_id: int = Field(gt=0)
    waitlist_id: str = Field(pattern=ID_PATTERN)


def _entry(r: dict[str, Any]) -> dict[str, Any]:
    return {"id": r["id"], "doctor_day_id": r["doctor_day_id"], "patient_id": r["patient_id"],
            "priority": PRIORITY_NAME[r["priority"]], "state": r["state"], "created_at": iso(r["created_at"]),
            "offered_at": iso(r["offered_at"])}


def _slot(r: dict[str, Any]) -> dict[str, Any]:
    return {"id": r["id"], "doctor_day_id": r["doctor_day_id"], "booking_id": r["booking_id"],
            "freed_at": iso(r["freed_at"]), "offered_to": r["offered_to"],
            "offered_generation": r["offered_generation"], "offered_at": iso(r["offered_at"])}


@router.post("/waitlist", status_code=201)
async def join(body: WaitlistCreate, response: Response) -> dict[str, Any]:
    entry_id = f"wl-{uuid.uuid4().hex[:16]}"
    try:
        async with db.connection() as conn:
            day = await (await conn.execute("SELECT doctor_day_is_past(day, clinic_tz) AS past FROM doctor_day WHERE id = %s",
                                             (body.doctor_day_id,))).fetchone()
            if day and day["past"]:
                raise Problem(409, "day-past", "Doctor day is in the past")
            row = await (await conn.execute(
                """INSERT INTO waitlist_entry (id, doctor_day_id, patient_id, priority) VALUES (%s, %s, %s, %s)
                   RETURNING *""",
                (entry_id, body.doctor_day_id, body.patient_id, PRIORITY[body.priority]))).fetchone()
    except psycopg.errors.ForeignKeyViolation:
        raise Problem(404, "not-found", "Doctor day not found") from None
    except psycopg.errors.UniqueViolation:
        raise Problem(409, "already-waiting", "The patient is already waiting for this doctor day") from None
    response.headers["Location"] = f"/v1/waitlist?doctor_day_id={body.doctor_day_id}"
    return _entry(row)


@router.get("/waitlist")
async def day_state(doctor_day_id: Annotated[str, Query(pattern=ID_PATTERN)]) -> dict[str, Any]:
    async with db.connection() as conn, conn.transaction():  # один знімок для черги й слотів
        day = await (await conn.execute("SELECT id, unprotected_test FROM doctor_day WHERE id = %s",
                                         (doctor_day_id,))).fetchone()
        if day is None:
            raise Problem(404, "not-found", "Doctor day not found")
        entries = await (await conn.execute(
            "SELECT * FROM waitlist_entry WHERE doctor_day_id = %s ORDER BY created_at, id", (doctor_day_id,))).fetchall()
        slots = await (await conn.execute(
            "SELECT * FROM freed_slot WHERE doctor_day_id = %s ORDER BY id", (doctor_day_id,))).fetchall()

    offered_entries = {e["id"] for e in entries if e["state"] == "offered"}
    offered_slots = [s["offered_to"] for s in slots if s["offered_to"]]
    # кожен пацієнт зі станом offered тримає рівно один слот, і жоден слот не має двох пацієнтів
    invariant_ok = len(offered_slots) == len(set(offered_slots)) and set(offered_slots) == offered_entries
    return {"doctor_day_id": doctor_day_id, "unprotected_test": day["unprotected_test"],
            "waiting": sum(e["state"] == "waiting" for e in entries), "offered_entries": len(offered_entries),
            "free_slots": sum(s["offered_to"] is None for s in slots), "offered_slots": len(offered_slots),
            "invariant_ok": invariant_ok, "entries": [_entry(e) for e in entries], "slots": [_slot(s) for s in slots]}


@router.get("/waitlist/work")
async def work(doctor_day_id: DayIds = [],  # noqa: B006 - FastAPI копіює типове значення
               limit: Annotated[int, Query(ge=1, le=500)] = 50) -> dict[str, Any]:
    # Лише дні, де є і вільний слот, і пацієнт у черзі: інакше старі непотрібні слоти (дні без черги) займали б
    # увесь LIMIT і закривали роботу інших днів. Слот пропонується, лише поки день має вільну місткість: інакше
    # його вже зайняв інший канал (пропозиція не резервує слот - запис потім іде через take_slots()).
    scope = """JOIN doctor_day d ON d.id = t.doctor_day_id
               WHERE (cardinality(%(days)s::text[]) = 0 AND NOT d.unprotected_test
                      OR t.doctor_day_id = ANY(%(days)s::text[]))
                 AND d.slots_taken < d.slots_total AND NOT doctor_day_is_past(d.day, d.clinic_tz)"""
    has_waiting = ("EXISTS (SELECT 1 FROM waitlist_entry w WHERE w.doctor_day_id = t.doctor_day_id "
                   "AND w.state = 'waiting')")
    has_slot = ("EXISTS (SELECT 1 FROM freed_slot s WHERE s.doctor_day_id = t.doctor_day_id "
                "AND s.offered_to IS NULL)")
    params = {"days": doctor_day_id, "limit": limit}
    async with db.connection() as conn, conn.transaction():
        slots = await (await conn.execute(
            f"SELECT t.id, t.doctor_day_id FROM freed_slot t {scope} AND t.offered_to IS NULL AND {has_waiting} "
            "ORDER BY t.freed_at, t.id LIMIT %(limit)s", params)).fetchall()
        waiting = await (await conn.execute(
            f"SELECT t.id, t.doctor_day_id, t.patient_id, t.priority FROM waitlist_entry t {scope} "
            f"AND t.state = 'waiting' AND {has_slot} ORDER BY t.priority, t.created_at, t.id LIMIT %(limit)s",
            params)).fetchall()
    return {"slots": slots,
            "waiting": [{**w, "priority": PRIORITY_NAME[w["priority"]]} for w in waiting]}


@router.post("/assignments")
async def assign(body: Assignment, response: Response, lamport_time: LamportTime = None) -> dict[str, Any]:
    async with db.connection() as conn, conn.transaction():
        result, current = await check_generation(conn, body.role, body.generation, fenced=True)
        slot = await _lock_targets(conn, body)
        # Режим без захисту - лише для тестових днів: інакше FENCING=off відкрив би й звичайні дані.
        fenced = config.FENCING or not slot["unprotected_test"]
        if not fenced:
            result = None
        if result is None:
            result = await _decide(conn, body)
        seq, lamport = await record(conn, lamport_time, role=body.role, kind="assign", owner=body.owner, generation=body.generation,
                           current_generation=current, operation_id=body.operation_id, slot_id=body.slot_id,
                           waitlist_id=body.waitlist_id, result=result, fenced=fenced)

    log("coord.assign", role=body.role, owner=body.owner, generation=body.generation, current=current,
        slot_id=body.slot_id, waitlist_id=body.waitlist_id, result=result, fenced=fenced, lamport=lamport)
    if result in REJECTED:
        raise Problem(409, f"{result.lower()}-generation" if result != "CONFLICT" else "operation-conflict",
                      REJECTED[result], headers={LAMPORT_HEADER: str(lamport)}, result=result, generation=body.generation, current_generation=current,
                      history_seq=seq)
    response.headers[LAMPORT_HEADER] = str(lamport)
    return {"result": result, "role": body.role, "generation": body.generation, "current_generation": current,
            "operation_id": body.operation_id, "slot_id": body.slot_id, "waitlist_id": body.waitlist_id,
            "history_seq": seq}


async def _lock_targets(conn: psycopg.AsyncConnection, body: Assignment) -> dict[str, Any]:
    """Слот і запис черги FOR UPDATE (після рядка ролі - порядок блокувань однаковий). Повертає слот."""
    slot = await (await conn.execute(
        """SELECT s.id, s.doctor_day_id, s.offered_to, d.unprotected_test FROM freed_slot s
           JOIN doctor_day d ON d.id = s.doctor_day_id WHERE s.id = %s FOR UPDATE OF s""",
        (body.slot_id,))).fetchone()
    entry = await (await conn.execute(
        "SELECT id, doctor_day_id FROM waitlist_entry WHERE id = %s FOR UPDATE", (body.waitlist_id,))).fetchone()
    if slot is None or entry is None:
        raise Problem(404, "not-found", "Freed slot or waitlist entry not found")
    if slot["doctor_day_id"] != entry["doctor_day_id"]:
        raise Problem(422, "wrong-doctor-day", "The slot and the waitlist entry belong to different doctor days")
    return slot


async def _decide(conn: psycopg.AsyncConnection, body: Assignment) -> str:
    """Покоління вже перевірено: дедуплікація (покоління, operation_id), потім предметна зміна."""
    prior = await (await conn.execute(
        """SELECT slot_id, waitlist_id FROM coord_history
           WHERE role = %s AND generation = %s AND operation_id = %s AND kind = 'assign' AND result = 'OK'""",
        (body.role, body.generation, body.operation_id))).fetchone()
    if prior:
        same = (prior["slot_id"], prior["waitlist_id"]) == (body.slot_id, body.waitlist_id)
        return "REPLAY" if same else "CONFLICT"
    await conn.execute(
        """UPDATE freed_slot SET offered_to = %s, offered_generation = %s, offered_at = now()
           WHERE id = %s""", (body.waitlist_id, body.generation, body.slot_id))
    await conn.execute(
        "UPDATE waitlist_entry SET state = 'offered', offered_at = coalesce(offered_at, now()) WHERE id = %s",
        (body.waitlist_id,))
    return "OK"
