"""Спільне для дослідів Web ЛР4: пацієнт із записом, запуск і опитування перевірки поліса, симулятор,
стан у базі, карантин. HTTP, docker compose і psql — з lab2common."""

import json
import sys
import time
import uuid
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "lab2"))
import lab2common as c  # noqa: E402

DAY = "web-coverage"
SIM = "http://localhost:8090"
FINAL = ("succeeded", "failed")
# типові значення симулятора картки C02 (web/.env.example)
SIM_DEFAULT = {"SIM_REJECT_SHARE": "0.15", "SIM_ERROR_SHARE": "0.05", "SIM_DELAY_MS": "1000-6000"}


def patient_with_booking(prefix: str) -> dict:
    """Новий пацієнт і його запис held на тестовому дні."""
    patient = c.register(1, prefix)[0]
    s, _, d, _ = c.call(c.NGINX, "POST", "/v1/bookings", {"doctor_day_id": DAY, "slots": 1}, token=patient["token"],
                        headers={"Idempotency-Key": uuid.uuid4().hex})
    if s != 201:
        raise SystemExit(f"booking failed: {s} {d}")
    patient["booking"] = d["id"]
    return patient


def start_check(patient: dict, key: str | None = None, base: str = c.NGINX) -> tuple[int, dict, dict]:
    s, h, d, _ = c.call(base, "POST", f"/v1/bookings/{patient['booking']}/coverage-checks", {},
                        token=patient["token"], headers={"Idempotency-Key": key or uuid.uuid4().hex})
    return s, h, d or {}


def wait_operation(patient: dict, op_id: str, timeout: float = 90) -> tuple[dict, int]:
    """Опитування з дотриманням Retry-After; -> (операція, кількість запитів)."""
    deadline, polls = time.monotonic() + timeout, 0
    while True:
        s, h, d, _ = c.call(c.NGINX, "GET", f"/v1/operations/{op_id}", token=patient["token"])
        polls += 1
        if s == 200 and d["status"] in FINAL:
            return d, polls
        if time.monotonic() > deadline:
            return d or {"status": f"http-{s}"}, polls
        time.sleep(max(0.5, float(h.get("retry-after", "1"))))


def booking(patient: dict) -> dict:
    return c.call(c.NGINX, "GET", f"/v1/bookings/{patient['booking']}", token=patient["token"])[2]


def effects(keys: list[str]) -> dict:
    query = "&".join(f"key={k}" for k in keys)
    return c.call(SIM, "GET", f"/effects?{query}")[2]["effects"]


def sim_reset() -> None:
    for _ in range(60):
        if c.call(SIM, "POST", "/admin/reset")[0] == 200:
            return
        time.sleep(1)
    raise SystemExit("simulator reset refused")


def sim_mode(**env: str) -> None:
    """Перезапуск симулятора з іншими частками результатів (решта — типові значення картки)."""
    c.compose("up", "-d", "--no-deps", "--force-recreate", "external-sim", env={**SIM_DEFAULT, **env})
    for _ in range(60):
        if c.call(SIM, "GET", "/health", timeout=2)[0] == 200:
            return
        time.sleep(1)
    raise SystemExit("simulator is not up")


def sim_down(seconds: float) -> None:
    c.call(SIM, "POST", f"/admin/unavailable?seconds={seconds}")


def db_rows(sql: str) -> list[dict]:
    """Рядки запиту як JSON (psql повертає один рядок json_agg)."""
    out = c.psql(f"SELECT coalesce(json_agg(t), '[]') FROM ({sql}) t")
    return json.loads(out)


def evidence(op_id: str, booking_id: str) -> dict:
    """Усе, що лишила операція в базі: події outbox, позначки обробника, сповіщення."""
    events = db_rows(f"""SELECT envelope->>'id' AS id, envelope->>'type' AS type, topic, message_key,
                                published_at IS NOT NULL AS published
                         FROM outbox WHERE envelope->'data'->>'operation_id' = '{op_id}'
                            OR (topic = 'domain-events' AND message_key = '{booking_id}') ORDER BY created_at""")
    requested = [e["id"] for e in events if e["type"] == "coverage.requested"]
    processed = db_rows(f"SELECT consumer, event_id FROM processed_event WHERE event_id::text = ANY(ARRAY{requested or ['']})")
    notes = db_rows(f"SELECT position, kind FROM notification WHERE payload->>'operation_id' = '{op_id}'")
    return {"events": events, "processed": processed, "notifications": notes}


def consistent(op: dict, bk: dict, eff: dict, ev: dict) -> tuple[bool, str]:
    """Узгодженість кінцевого стану: операція, запис, зовнішній ефект, сповіщення."""
    effect = eff.get(op["id"], {})
    one_note = len(ev["notifications"]) == 1
    one_mark = len(ev["processed"]) == 1
    if op["status"] == "succeeded":
        ok = (bk["status"] == "confirmed" and effect.get("effects") == 1
              and bk.get("coverage_id") == effect["ids"][0] == op["result"]["coverage_id"] and one_note and one_mark)
        return ok, f"confirmed, effect {effect.get('ids')}"
    if op["status"] == "failed" and op["result"]["reason"] == "policy-rejected":
        ok = (bk["status"] == "cancelled" and bk["cancel_reason"] == "coverage-rejected"
              and effect.get("effects", 0) == 0 and one_note and one_mark)
        return ok, f"cancelled: {op['result'].get('detail')}"
    return False, f"unexpected {op.get('status')} {op.get('result')}"


def logs(service: str, since: str = "10m") -> list[dict]:
    lines = []
    for line in c.compose("logs", service, "--since", since, "--no-log-prefix", check=False).splitlines():
        with_json = line[line.find("{"):] if "{" in line else ""
        try:
            lines.append(json.loads(with_json))
        except ValueError:
            pass
    return lines


def dlq(command: str) -> list[dict]:
    out = c.compose("exec", "-T", "worker", "python", "-m", "app.dlq", command)
    return [json.loads(line) for line in out.splitlines() if line.startswith("{")]


def day_state() -> dict:
    return db_rows(f"""SELECT d.slots_taken, (SELECT coalesce(sum(slots), 0) FROM booking
                         WHERE doctor_day_id = d.id AND status IN ('held', 'confirmed', 'visited', 'no_show')) AS active
                       FROM doctor_day d WHERE id = '{DAY}'""")[0]
