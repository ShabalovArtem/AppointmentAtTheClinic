"""Web ЛР6, О6.2: сумісність версій - збережені запити клієнта N до сервера N+1 і події старої схеми.

    python web/experiments/lab6/compat_check.py     # стенд: N+1 (v2) на всіх сервісах, міграції застосовано

1. web/docs/client-v1.json (формат web/docs/compat-table.md) - від імені patient1 через nginx за вимкненого
   й увімкненого прапорця visit-types, а також окремо на app-a й app-b.
2. Клієнт N+1 із сервером N: GET /v1/visit-types на v1 - 404, і клієнт лишається на виборі слотів.
3. Подія coverage.requested схеми 1 (як її пише N) - новий обробник: операцію завершено, страхова отримала тип
   за кількістю слотів. Подія схеми 2 - старий обробник (worker v1). Невідома схема 3 - карантин.
"""

import argparse
import json
import time
import uuid
from datetime import UTC, datetime

import lab6common as k
from lab6common import c

STEPS = json.loads((c.ROOT / "web/docs/client-v1.json").read_text(encoding="utf-8"))["steps"]


def _field(body, path: str) -> bool:
    node = body
    for part in path.split("."):
        if isinstance(node, list) and part.isdigit() and int(part) < len(node):
            node = node[int(part)]
        elif isinstance(node, dict) and part in node:
            node = node[part]
        else:
            return False
    return True


def replay(base: str, token: str) -> list[dict]:
    """Кроки client-v1.json; -> [{name, ok, status, problem}]."""
    saved: dict[str, str] = {}
    keys: dict[str, str] = {}
    etags: dict[str, str] = {}
    out = []
    for step in STEPS:
        path = step["path"].format(**saved)
        headers = {}
        if step.get("idempotent"):
            keys[step["name"]] = headers["Idempotency-Key"] = uuid.uuid4().hex
        if step.get("same_key_as"):
            keys[step["name"]] = headers["Idempotency-Key"] = keys[step["same_key_as"]]
        if step.get("if_match_from"):
            headers["If-Match"] = etags[step["if_match_from"]]
        s, h, d, _ = c.call(base, step["method"], path, step.get("body"), token=token, headers=headers)
        problems = []
        if s != step["status"]:
            problems.append(f"status {s} != {step['status']}: {json.dumps(d, ensure_ascii=False)[:200]}")
        missing = [f for f in step.get("fields", []) if not _field(d, f)]
        if missing:
            problems.append(f"missing {missing}")
        if step.get("save") and isinstance(d, dict) and "id" in d:
            saved[step["save"]] = d["id"]
        if step.get("same_id_as") and (d or {}).get("id") != saved.get(step["same_id_as"]):
            problems.append("another id")
        if "etag" in h:
            etags[step["name"]] = h["etag"]
        out.append({"name": step["name"], "ok": not problems, "status": s, "problem": "; ".join(problems) or None})
    return out


def login(name: str = "patient1", password: str = "patient-pass") -> str:
    s, _, d, _ = c.call(c.NGINX, "POST", "/v1/auth/login", {"login": name, "password": password})
    if s != 200:
        raise SystemExit(f"login {name}: {s} {d}")
    return d["access_token"]


def replay_check(name: str, base: str, token: str) -> None:
    steps = replay(base, token)
    bad = [s for s in steps if not s["ok"]]
    k.check(name, not bad, {"steps": len(steps), "failed": bad} if bad else f"{len(steps)}/{len(steps)} кроків")


# події


def inject(op_id: str, booking_id: str, patient: dict, schema: int | None, data_extra: dict | None = None) -> str:
    """Операція й подія coverage.requested в outbox однією транзакцією - так, як їх пише сервер версії N."""
    event_id = str(uuid.uuid4())
    env = {"specversion": "1.0", "id": event_id, "source": "/clinic/web", "type": "coverage.requested",
           "subject": op_id, "time": datetime.now(UTC).isoformat(), "datacontenttype": "application/json",
           "entityversion": 1,
           "data": {"operation_id": op_id, "booking_id": booking_id, "patient_id": patient["id"],
                    "doctor_day_id": k.DAY, "slots": 2, **(data_extra or {})}}
    if schema is not None:
        env["schemaversion"] = schema
    c.psql(f"""BEGIN;
INSERT INTO operation (id, user_id, kind, booking_id, status) VALUES ('{op_id}', '{patient['id']}', 'coverage-check',
  '{booking_id}', 'pending');
INSERT INTO outbox (id, topic, message_key, envelope) VALUES ('{event_id}', 'domain-events', '{op_id}',
  '{json.dumps(env, ensure_ascii=False)}'::jsonb);
COMMIT;""")
    return event_id


def wait_final(patient: dict, op_id: str, timeout: float = 90) -> dict:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        d = c.call(c.NGINX, "GET", f"/v1/operations/{op_id}", token=patient["token"])[2] or {}
        if d.get("status") in ("succeeded", "failed"):
            return d
        time.sleep(1)
    return d


def sim_request(op_id: str) -> dict | None:
    for line in c.compose("logs", "external-sim", "--since", "10m", "--no-log-prefix").splitlines():
        if op_id in line and '"final"' in line:
            return json.loads(line[line.find("{"):]).get("request")
    return None


def held_exam(prefix: str) -> tuple[dict, str]:
    p = k.patients(1, prefix)[0]
    s, b = k.book(c.NGINX, p["token"], {"slots": 2})
    if s != 201:
        raise SystemExit(f"booking: {s} {b}")
    return p, b["id"]


def main() -> int:
    c.utf8_stdout()
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", default="web/results/lab6/compat")
    a = ap.parse_args()
    k.ensure_images()
    services = ("app-a", "app-b", "api", "gateway-a", "gateway-b")
    if any(k.version(s) != "2" for s in services):
        k.deploy(k.V2, *services, "worker", "publisher")
    token = login()

    k.note("1. збережені запити клієнта N -> сервер N+1")
    flag_was_on = k.flags("status")[1].startswith("visit-types: on")
    k.set_flag_raw(False)
    time.sleep(2.5)
    replay_check("клієнт N, прапорець вимкнено (nginx)", c.NGINX, token)
    k.set_flag_raw(True)
    time.sleep(2.5)
    replay_check("клієнт N, прапорець увімкнено (nginx)", c.NGINX, token)
    replay_check("клієнт N, прапорець увімкнено (app-a напряму)", c.APP_A, token)
    replay_check("клієнт N, прапорець увімкнено (app-b напряму)", c.APP_B, token)
    k.set_flag_raw(flag_was_on)

    k.note("2. клієнт N+1 -> сервер N і N+1")
    k.deploy(k.V1, "app-a")
    s_old = c.call(c.APP_A, "GET", "/v1/visit-types")[0]
    k.deploy(k.V2, "app-a")
    d_new = c.call(c.APP_A, "GET", "/v1/visit-types")[2]
    k.check("GET /v1/visit-types: N - 404 (клієнт N+1 лишає вибір слотів), N+1 - перелік і стан прапорця",
            s_old == 404 and {t["code"] for t in d_new["items"]} == {"consultation", "examination"},
            {"N": s_old, "N+1": d_new})

    k.note("3. подія схеми 1 (N) -> обробник N+1")
    p, bid = held_exam("l6ev1")
    op = f"op-l6v1-{uuid.uuid4().hex[:10]}"
    ev = inject(op, bid, p, schema=None)
    result = wait_final(p, op)
    req = sim_request(op)
    k.check("обробник N+1 завершив операцію за подією схеми 1; страхова отримала тип за слотами",
            result.get("status") in ("succeeded", "failed") and (req or {}).get("visit_type") == "examination"
            and c.psql(f"SELECT count(*) FROM processed_event WHERE event_id = '{ev}'") == "1",
            {"operation": result.get("status"), "result": result.get("result"), "insurer_request": req})

    k.note("4. подія схеми 2 (N+1) -> обробник N")
    k.deploy(k.V1, "worker")
    p2, bid2 = held_exam("l6ev2")
    s, _, d, _ = c.call(c.NGINX, "POST", f"/v1/bookings/{bid2}/coverage-checks", {}, token=p2["token"],
                        headers={"Idempotency-Key": uuid.uuid4().hex})
    schema = c.psql(f"SELECT envelope->>'schemaversion' FROM outbox WHERE message_key = '{d['id']}'")
    result2 = wait_final(p2, d["id"])
    req2 = sim_request(d["id"])
    k.deploy(k.V2, "worker")
    k.check("обробник N завершив операцію за подією схеми 2 (нові поля пропущено)",
            s == 202 and schema == "2" and result2.get("status") in ("succeeded", "failed"),
            {"schemaversion": schema, "operation": result2.get("status"), "insurer_request": req2})

    k.note("5. невідома схема 3 -> карантин")
    since = datetime.now(UTC).isoformat()
    p3, bid3 = held_exam("l6ev3")
    op3 = f"op-l6v3-{uuid.uuid4().hex[:10]}"
    inject(op3, bid3, p3, schema=3, data_extra={"visit_type": "examination", "duration_minutes": 30})
    hit = None
    for _ in range(30):
        for line in c.compose("logs", "worker", "--since", since, "--no-log-prefix").splitlines():
            if '"event.quarantined"' in line and "unknown-schema:3" in line:
                hit = json.loads(line[line.find("{"):])
        if hit:
            break
        time.sleep(1)
    state = c.call(c.NGINX, "GET", f"/v1/operations/{op3}", token=p3["token"])[2] or {}
    k.check("невідома схема - карантин domain-events.dlq, операцію не змінено, страхову не викликано",
            hit is not None and state.get("status") == "pending" and sim_request(op3) is None,
            {"log": hit, "operation": state.get("status")})
    return k.finish(a.out)


if __name__ == "__main__":
    raise SystemExit(main())
