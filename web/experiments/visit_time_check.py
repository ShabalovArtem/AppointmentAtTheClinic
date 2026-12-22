"""Часові правила картки C02: запис на минулий день, штраф за пізнє скасування, затримка лікаря.

    python web/experiments/visit_time_check.py --out web/results/visit-time      # стек: nginx, api, publisher, worker

Створює власні тестові дні vt-* (поза каталогом) і прибирає їх після себе. Підтверджений стан запису
встановлюється в базі напряму: перевірка поліса випадково відмовляє (15 %), а тут вона не предмет досліду.
"""

import argparse
import json
import sys
import time
import uuid
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent / "lab2"))
import lab2common as c  # noqa: E402

DPC_AUTH = {"Authorization": "Bearer dev-token"}
DAYS = "('vt-past', 'vt-late', 'vt-early', 'vt-closed')"
results: list[dict] = []


def check(name: str, ok, evidence) -> None:
    results.append({"check": name, "ok": bool(ok), "evidence": evidence})
    print(f"{'OK  ' if ok else 'FAIL'} {name}: {json.dumps(evidence, ensure_ascii=False, default=str)[:300]}", flush=True)


CLEAN = f"""BEGIN;
DELETE FROM idempotency_key WHERE response_body->>'doctor_day_id' IN {DAYS};
DELETE FROM waitlist_entry WHERE doctor_day_id IN {DAYS};
DELETE FROM freed_slot WHERE doctor_day_id IN {DAYS};
DELETE FROM effect WHERE doctor_day_id IN {DAYS};
DELETE FROM booking WHERE doctor_day_id IN {DAYS};
DELETE FROM booking_request WHERE doctor_day_id IN {DAYS};
DELETE FROM doctor_day WHERE id IN {DAYS};
COMMIT;"""

# vt-late починається за годину; дати інших днів далекі від демоданих, тож UNIQUE (doctor_id, day) не заважає
SETUP = """INSERT INTO doctor (id, full_name, specialty) VALUES ('doc-vt', 'Тестовий Лікар', 'тест') ON CONFLICT DO NOTHING;
INSERT INTO doctor_day (id, doctor_id, day, opens_at, slots_total, price_minor, experiment)
SELECT v.id, 'doc-vt', (t.at + v.shift)::date, t.at::time, 10, 33333, true
FROM (SELECT now() AT TIME ZONE 'Europe/Kyiv' + interval '1 hour' AS at) t,
     (VALUES ('vt-past', interval '-2 days'), ('vt-late', interval '0'), ('vt-early', interval '3 days'),
             ('vt-closed', interval '4 days')) AS v (id, shift);"""


def book(token: str, day: str, slots: int = 1):
    return c.call(c.NGINX, "POST", "/v1/bookings", {"doctor_day_id": day, "slots": slots}, token,
                  {"Idempotency-Key": f"vt-{uuid.uuid4()}"})[:3]


def confirmed(token: str, day: str, slots: int = 1) -> str:
    s, _, d = book(token, day, slots)
    if s != 201:
        raise SystemExit(f"booking on {day}: {s} {d}")
    c.psql(f"UPDATE booking SET status = 'confirmed' WHERE id = '{d['id']}'")
    return d["id"]


def cancel(token: str, booking_id: str):
    return c.call(c.NGINX, "POST", f"/v1/bookings/{booking_id}/cancel", token=token)[:3]


def delay(token: str, day: str, minutes):
    return c.call(c.NGINX, "POST", f"/v1/doctor-days/{day}/delay", {"minutes": minutes}, token)[:3]


def past_day(token: str) -> None:
    s, _, d = book(token, "vt-past")
    check("сайт: запис на минулий день - 409 day-past", s == 409 and d["type"].endswith("day-past"), {"status": s, "body": d})
    rid = f"vt-{uuid.uuid4().hex[:8]}"
    c.call(c.DPC, "POST", "/v1/booking-requests",
           {"request_id": rid, "doctor_day_id": "vt-past", "patient_id": "p-vt", "slots": 1}, headers=DPC_AUTH)
    final = {}
    for _ in range(80):
        final = c.call(c.DPC, "GET", f"/v1/booking-requests/{rid}", headers=DPC_AUTH)[2] or {}
        if final.get("state") in ("done", "rejected", "failed"):
            break
        time.sleep(0.25)
    check("кол-центр: те саме правило - rejected/day-past",
          (final.get("state"), final.get("reason")) == ("rejected", "day-past"), final)
    s, _, d, _ = c.call(c.DPC, "POST", "/v1/waitlist", {"doctor_day_id": "vt-past", "patient_id": "p-vt"}, headers=DPC_AUTH)
    check("черга очікування на минулий день - 409", s == 409 and d["type"].endswith("day-past"), {"status": s})
    taken = c.psql("SELECT slots_taken FROM doctor_day WHERE id = 'vt-past'")
    check("слоти минулого дня не зайнято", taken == "0", {"slots_taken": taken})
    edge = c.psql("""SELECT string_agg(doctor_day_is_past((now() AT TIME ZONE 'Europe/Kyiv')::date + n, 'Europe/Kyiv')::text, ','
                     ORDER BY n) FROM generate_series(-1, 1) n""")
    check("вчора - минулий, сьогодні й завтра - ні", edge == "true,false,false", edge)


def fee(tokens: list[str]) -> None:
    # граничні приклади картки: рівно за 2 год, на секунду раніше й на секунду пізніше
    at = "timestamptz '2027-06-01 12:00+03'"
    edge = c.psql(f"""SELECT string_agg(cancel_fee(50000, {at}, {at} - interval '2 hours' + s * interval '1 second')::text, ','
                      ORDER BY s) FROM generate_series(-1, 1) s""")
    check("межа 2 год: на секунду раніше 0, рівно 0, на секунду пізніше 20 %", edge == "0,0,10000", edge)

    s, _, d = book(tokens[0], "vt-late")
    s, _, d = cancel(tokens[0], d["id"])
    check("утримання held менш ніж за 2 год - без штрафу", s == 200 and d["cancel_fee"]["amount_minor"] == 0, d.get("cancel_fee"))

    booking_id = confirmed(tokens[0], "vt-late", 2)
    seen = c.call(c.NGINX, "GET", f"/v1/bookings/{booking_id}", token=tokens[0])[2]
    s, _, d = cancel(tokens[0], booking_id)
    # 2 x 33333 = 66666; 20 % = 13333,2 -> 13333
    check("підтверджений менш ніж за 2 год - 20 %, цілі копійки", s == 200 and d["cancel_fee"]["amount_minor"] == 13333, d.get("cancel_fee"))
    check("умови скасування показано заздалегідь", seen["cancel_policy"]["late_fee"] == d["cancel_fee"]
          and seen["cancel_fee"] is None, seen["cancel_policy"])
    _, _, again = cancel(tokens[0], booking_id)
    check("повторне скасування - той самий штраф і версія", (again["cancel_fee"], again["version"]) == (d["cancel_fee"], d["version"]),
          again["cancel_fee"])

    s, _, d = cancel(tokens[0], confirmed(tokens[0], "vt-early"))
    check("підтверджений за 3 дні - без штрафу", s == 200 and d["cancel_fee"]["amount_minor"] == 0, d.get("cancel_fee"))


def delayed(tokens: list[str], staff: str) -> None:
    ids = [confirmed(tokens[0], "vt-late"), book(tokens[1], "vt-late")[2]["id"]]
    before = c.call(c.NGINX, "GET", f"/v1/bookings/{ids[0]}", token=tokens[0])[2]
    s, _, _ = delay(tokens[0], "vt-late", 90)
    check("пацієнт не може оголосити затримку - 403", s == 403, {"status": s})
    bad = [delay(staff, "vt-late", m)[0] for m in (-1, 481)]
    check("затримка поза межами 0-480 - 422", bad == [422, 422], bad)
    s, _, d = delay(staff, "vt-late", 90)
    check("реєстратор: затримка 90 хв, сповіщено двох пацієнтів", s == 200 and (d["delay_min"], d["notified_patients"]) == (90, 2), d)
    s, _, d = delay(staff, "vt-late", 90)
    check("повтор - нікого не сповіщено", s == 200 and d["notified_patients"] == 0, {"notified": d["notified_patients"]})

    events = """SELECT count(*) || ',' || max((envelope->>'entityversion')::int) || ',' || count(published_at)
                FROM outbox WHERE envelope->>'type' = 'doctor.delayed' AND topic = 'domain-events' AND message_key = 'vt-late'
                  AND created_at > now() - interval '1 minute'"""
    for _ in range(40):
        row = c.psql(events)
        if row.endswith(",1"):
            break
        time.sleep(0.25)
    check("одна подія doctor.delayed, опублікована в Kafka", row == "1,1,1", {"count,version,published": row})
    feeds = [c.call(c.NGINX, "GET", "/v1/me/notifications", token=t)[2]["items"] for t in tokens[:2]]
    notes = [[n for n in f if n["kind"] == "doctor.delayed"] for f in feeds]
    check("у стрічці кожного - одне сповіщення з власним записом",
          [[n["payload"]["booking_ids"] for n in f] for f in notes] == [[[ids[0]]], [[ids[1]]]], notes[0])

    after = c.call(c.NGINX, "GET", f"/v1/bookings/{ids[0]}", token=tokens[0])[2]
    s, _, d = cancel(tokens[0], ids[0])
    check("затримка зсуває прийом: до нього понад 2 год - скасування без штрафу",
          after["starts_at"] > before["starts_at"] and d["cancel_fee"]["amount_minor"] == 0,
          {"before": before["starts_at"], "after": after["starts_at"], "fee": d["cancel_fee"]})

    s, _, d = delay(staff, "vt-past", 10)
    check("затримка минулого дня - 409 day-past", s == 409 and d["type"].endswith("day-past"), {"status": s})
    booking_id = confirmed(tokens[0], "vt-closed")
    c.call(c.NGINX, "POST", "/v1/doctor-days/vt-closed/close", token=staff)
    d = c.call(c.NGINX, "GET", f"/v1/bookings/{booking_id}", token=tokens[0])[2]
    check("день закрила клініка - без штрафу", d["cancel_reason"] == "day-closed" and d["cancel_fee"]["amount_minor"] == 0, d["cancel_fee"])
    s, _, d = delay(staff, "vt-closed", 10)
    check("затримка закритого дня - 409 day-closed", s == 409 and d["type"].endswith("day-closed"), {"status": s})


def main() -> int:
    c.utf8_stdout()
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", default="web/results/visit-time")
    a = ap.parse_args()
    tokens = [p["token"] for p in c.register(2, "vt")]
    staff = c.call(c.NGINX, "POST", "/v1/auth/login", {"login": "registrar", "password": "registrar-pass"})[2]["access_token"]
    c.psql(CLEAN + SETUP)
    try:
        past_day(tokens[0])
        fee(tokens)
        delayed(tokens, staff)
        invariant = c.psql(f"""SELECT count(*) FROM doctor_day d WHERE id IN {DAYS} AND slots_taken <> (
            SELECT coalesce(sum(slots), 0) FROM booking b WHERE b.doctor_day_id = d.id
              AND b.status IN ('held', 'confirmed', 'visited', 'no_show'))""")
        check("інваріант місткості збережено на всіх днях", invariant == "0", {"violations": invariant})
    finally:
        c.psql(CLEAN + "DELETE FROM doctor WHERE id = 'doc-vt';")
    passed = sum(r["ok"] for r in results)
    path = c.save(a.out, "summary.json", {"passed": passed, "total": len(results), "checks": results})
    print(f"{passed}/{len(results)} -> {path}")
    return 0 if passed == len(results) else 1


if __name__ == "__main__":
    sys.exit(main())
