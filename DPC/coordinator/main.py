"""Координатор ЛР6 - роль «розподільник скасованих слотів» (сервіси coordinator-a, coordinator-b): `python main.py`.

Цикл: без ролі - спроба захоплення (role.py), інакше спостереження за ключем до його видалення. З роллю -
реєстрація покоління на ресурсі (POST /v1/coordinator/generations), далі пропозиції звільнених слотів
пацієнтам черги в порядку пріоритету (POST /v1/assignments) з поколінням у кожному записі. Відповідь
STALE - роль уже має новий власник: запис припиняється негайно.

Параметри (змінні середовища):
  INSTANCE        ім'я екземпляра = значення ключа ролі
  ROLE            роль; ключ etcd /roles/<ROLE> (типово assigner)
  LEASE_TTL_S     строк оренди, ≤ 5 с (О6.1)
  WORK_DAYS       дні лікаря через кому; порожньо - усі, крім тестових unprotected_test
  POLL_S          пауза між читаннями роботи
  WRITE_DELAY_MS  пауза між локальною перевіркою права й записом: вікно досліду О6.3 (як CS_GAP_MS у О1.4)
"""

import os
import signal
import threading
import time
import uuid

from api_client import Resource
from etcd import Etcd
from log import INSTANCE, log
from role import Grant, Role

ROLE = os.environ.get("ROLE", "assigner")
ETCD_URL = os.environ.get("ETCD_URL", "http://localhost:2379")
API_URL = os.environ.get("API_URL", "http://localhost:8000")
API_TOKEN = os.environ.get("API_TOKEN", "dev-token")
LEASE_TTL_S = int(os.environ.get("LEASE_TTL_S", "5"))
WORK_DAYS = [d for d in os.environ.get("WORK_DAYS", "").split(",") if d]
POLL_S = float(os.environ.get("POLL_S", "0.5"))
WRITE_DELAY_MS = int(os.environ.get("WRITE_DELAY_MS", "0"))
WRITE_ATTEMPTS = 3

stop = threading.Event()


def pairs(work: dict) -> list[tuple[dict, dict]]:
    """Звільнені слоти дня - пацієнтам того самого дня: найстаріший слот першому в черзі (пріоритет, час)."""
    queue: dict[str, list[dict]] = {}
    for w in work["waiting"]:
        queue.setdefault(w["doctor_day_id"], []).append(w)
    out = []
    for slot in work["slots"]:
        if waiting := queue.get(slot["doctor_day_id"]):
            out.append((slot, waiting.pop(0)))
    return out


def register(role: Role, resource: Resource, grant: Grant) -> bool:
    """Передача ролі завершена лише після реєстрації покоління на ресурсі (лекція 14, розд. 5.3)."""
    while role.holding() is grant and not stop.is_set():
        try:
            status, data = resource.establish(ROLE, INSTANCE, grant.generation)
        except OSError as exc:
            log("generation.register_failed", generation=grant.generation, error=str(exc))
            stop.wait(0.5)
            continue
        if status == 200:
            log("generation.registered", generation=grant.generation, previous=data["previous_generation"])
            return True
        if status == 409 and data and data.get("result") == "STALE":  # ресурс уже знає новіше покоління
            role.lose("registration refused: STALE", revoke=True)
            return False
        log("generation.register_failed", generation=grant.generation, status=status)  # база недоступна тощо
        stop.wait(0.5)
    return False


def write(role: Role, resource: Resource, grant: Grant, slot: dict, entry: dict) -> str | None:
    """Один захищений запис. None - роль втрачено до запису."""
    if role.holding() is not grant:  # локальна перевірка: пауза може настати одразу після неї
        return None
    op = str(uuid.uuid4())
    log("assign.prepared", generation=grant.generation, slot_id=slot["id"], waitlist_id=entry["id"],
        patient_id=entry["patient_id"], operation_id=op)
    if WRITE_DELAY_MS:
        time.sleep(WRITE_DELAY_MS / 1000)  # не stop.wait: пауза процесу не має переривати запис

    body = {"role": ROLE, "owner": INSTANCE, "generation": grant.generation, "operation_id": op,
            "slot_id": slot["id"], "waitlist_id": entry["id"]}
    for attempt in range(1, WRITE_ATTEMPTS + 1):
        try:
            status, data = resource.assign(**body)
        except OSError as exc:  # відповідь могла загубитися: повтор з тим самим operation_id дасть REPLAY
            log("assign.retry", attempt=attempt, operation_id=op, error=str(exc))
            time.sleep(0.3)
            continue
        result = (data or {}).get("result", f"HTTP {status}")
        log("assign.result", generation=grant.generation, slot_id=slot["id"], waitlist_id=entry["id"],
            operation_id=op, result=result, current_generation=(data or {}).get("current_generation"))
        return result
    return "UNKNOWN"


def serve(role: Role, resource: Resource, grant: Grant) -> None:
    """Розподіл, доки роль у цього процесу."""
    while role.holding() is grant and not stop.is_set():
        try:
            work = resource.work(WORK_DAYS)
        except OSError as exc:
            log("work.unavailable", error=str(exc))
            stop.wait(POLL_S)
            continue
        for slot, entry in pairs(work):
            result = write(role, resource, grant, slot, entry)
            if result == "STALE":  # ресурс уже знає новіше покоління: цей процес більше не власник
                role.lose("resource reported a newer generation", revoke=True)
                return
            if result == "UNREGISTERED" and not register(role, resource, grant):
                return
            if result is None:
                return
        stop.wait(POLL_S)


def main() -> None:
    signal.signal(signal.SIGTERM, lambda *_: stop.set())
    client = Etcd(ETCD_URL)
    resource = Resource(API_URL, API_TOKEN)
    role = Role(client, f"/roles/{ROLE}", INSTANCE, LEASE_TTL_S, stop)
    log("coordinator.started", role=ROLE, lease_ttl_s=LEASE_TTL_S, work_days=WORK_DAYS or "all",
        write_delay_ms=WRITE_DELAY_MS)

    while not stop.is_set():
        started = time.monotonic()
        try:
            grant, since = role.try_acquire()
        except OSError as exc:
            log("etcd.unavailable", error=str(exc))
            stop.wait(1)
            continue
        if grant is None:
            role.wait_vacancy(since)
            continue

        log("role.acquired", generation=grant.generation, lease=grant.lease,
            attempt_ms=round((time.monotonic() - started) * 1000, 1))
        if register(role, resource, grant):
            serve(role, resource, grant)

    role.release()
    log("coordinator.stopped")


if __name__ == "__main__":
    main()
