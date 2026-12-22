"""Додаткові пункти Web ЛР1: Д1.1 і Д1.5 (час і гроші), Д1.3 (правила RFC), Д1.4 (traceparent у журналі).

    python web/experiments/lab1_extras_check.py --out web/results/lab1-extras      # стек: nginx, app-a, app-b

Правила часу й грошей перевіряються викликом чистих функцій бази з явним «зараз», тож скрипт не чекає й не змінює
даних. Показ часу перевіряє справжній frontend/src/site/format.js у Node.js; без Node ця перевірка - SKIP.
"""

import argparse
import json
import os
import shutil
import subprocess
import sys
import time
import uuid
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent / "lab2"))
import lab2common as c  # noqa: E402

TZ = "Europe/Kyiv"
results: list[dict] = []


def check(name: str, ok, evidence) -> None:
    results.append({"check": name, "ok": bool(ok), "evidence": evidence})
    print(f"{'OK  ' if ok else 'FAIL'} {name}: {json.dumps(evidence, ensure_ascii=False, default=str)[:260]}", flush=True)


def row(sql: str, session_tz: str = "UTC") -> str:
    return c.psql(f"SET TimeZone = '{session_tz}'; {sql}")


def money() -> None:
    # 20 % цілого числа копійок має дробову частину 0, 2, 4, 6 або 8 десятих - рівно половини не буває
    fees = row("SELECT string_agg(late_cancel_fee(p)::text, ',' ORDER BY p) FROM unnest(ARRAY[0,1,2,3,4,5,33333,50000]::bigint[]) p")
    check("Д1.5 гроші: 20 % округлюється до найближчої копійки", fees == "0,0,0,1,1,1,6667,10000", fees)
    exact = row("SELECT late_cancel_fee(9007199254740993)")  # 2^53 + 1: float уже втратив би копійку
    check("Д1.5 точні величини: цілі числа, без похибки float", exact == "1801439850948199", exact)


def cancel_boundary(session_tz: str = "UTC") -> str:
    at = "doctor_day_starts_at('2027-06-01', '08:00', 0, 'Europe/Kyiv')"
    return row(f"""SELECT string_agg(cancel_fee(50000, {at}, {at} - interval '2 hours' + s * interval '1 second')::text,
                   ',' ORDER BY s) FROM generate_series(-1, 1) s""", session_tz)


def past(day: str, now: str, session_tz: str = "UTC") -> str:
    return row(f"SELECT doctor_day_is_past('{day}', '{TZ}', timestamptz '{now}')", session_tz)


def time_rules() -> None:
    edge = cancel_boundary()
    check("Д1.1 штраф: за 2 год 1 с - 0, рівно за 2 год - 0, за 1 год 59 хв 59 с - 20 %", edge == "0,0,10000", edge)
    seen = [past("2027-06-01", f"{d} {t}+03") for d, t in
            (("2027-06-01", "23:45"), ("2027-06-01", "23:59:59.999999"), ("2027-06-02", "00:00"))]
    check("Д1.1 межа доби: 23:45 належить своєму дню, 00:00 - наступному", seen == ["f", "f", "t"], seen)
    seen = [past("2027-06-01", "2027-06-01 20:59:59Z"), past("2027-06-01", "2027-06-01 21:00:00Z")]
    check("Д1.5 день минає за годинником клініки, а не за UTC (21:00Z = 00:00 у Києві)", seen == ["f", "t"], seen)
    same = [(cancel_boundary(z), past("2027-06-01", "2027-06-01 21:00:00Z", z)) for z in ("UTC", TZ, "America/New_York")]
    check("Д1.1 результат не залежить від зони сеансу бази", len(set(same)) == 1, same[0])
    gaps = row(f"""SELECT count(*) FROM generate_series(date '2026-01-01', date '2028-12-31', interval '1 day') g(d)
                   WHERE upper(doctor_day_range(d::date, '{TZ}')) <> lower(doctor_day_range(d::date + 1, '{TZ}'))""")
    check("Д1.5 інтервали [початок, кінець): сусідні доби без проміжків і перетинів", gaps == "0", {"days": 1096, "gaps": gaps})


def clock_changes() -> None:
    hours = row(f"""SELECT string_agg(extract(epoch FROM upper(r) - lower(r))::int / 3600 || '', ',' ORDER BY r)
                    FROM (SELECT doctor_day_range(d, '{TZ}') r
                          FROM unnest(ARRAY['2027-03-28', '2027-06-01', '2027-10-31']::date[]) d) t""")
    check("Д1.5 зміна зміщення: доба триває 23, 24 і 25 годин", hours == "23,24,25", hours)
    offsets = row(f"""SELECT string_agg(to_char(doctor_day_starts_at(d, '08:00', 0, '{TZ}') AT TIME ZONE 'UTC', 'HH24:MI'), ','
                      ORDER BY d) FROM unnest(ARRAY['2027-03-27', '2027-03-28', '2027-10-30', '2027-10-31']::date[]) d""")
    check("Д1.5 прийом о 08:00 за Києвом і до, і після переведення", offsets == "06:00,05:00,05:00,06:00", {"UTC": offsets})
    # 28.03.2027 о 03:00 годинник переходить на 04:00: до прийому о 04:30 безкоштовно - до 01:30, а не до 02:30
    free = row(f"""SELECT to_char(free_cancel_until(doctor_day_starts_at('2027-03-28', '04:30', 0, '{TZ}'))
                   AT TIME ZONE '{TZ}', 'HH24:MI')""")
    check("Д1.5 «2 години» - це фізичний час і через переведення годинника", free == "01:30", {"free_until": free})


SHOW = """import {momentText, dayText} from %s;
console.log(JSON.stringify([momentText("2027-06-01T05:00:00+00:00", "Europe/Kyiv"),
  momentText("2027-12-01T06:00:00+00:00", "Europe/Kyiv"), momentText("2027-06-01T20:45:00+00:00", "Europe/Kyiv"),
  dayText("2027-06-01")]));"""


def display() -> None:
    if shutil.which("node") is None:
        print("SKIP Д1.5 показ у зоні клініки: немає Node.js")
        return
    code = SHOW % json.dumps((c.ROOT / "frontend/src/site/format.js").as_uri())
    shown = []
    for zone in ("UTC", "America/New_York", "Asia/Tokyo"):
        run = subprocess.run(["node", "--input-type=module", "-e", code], capture_output=True, text=True, encoding="utf-8",
                             env={**os.environ, "TZ": zone})
        shown.append(json.loads(run.stdout) if run.returncode == 0 else run.stderr[-300:])
    ok = shown[0] == shown[1] == shown[2] and isinstance(shown[0], list) and all(
        part in text for part, text in zip(("08:00", "08:00", "23:45", "1 червня"), shown[0]))
    check("Д1.5 сайт показує час клініки незалежно від зони браузера", ok, shown[0] if ok else shown)


def rfc(token: str) -> None:
    allow = {}
    for method, path in (("DELETE", "/v1/bookings"), ("PUT", "/v1/bookings/bk-x"), ("GET", "/v1/auth/login"), ("POST", "/health")):
        s, h, _, _ = c.call(c.NGINX, method, path, token=token)
        allow[f"{method} {path}"] = [s, h.get("allow")]
    check("Д1.3 RFC 9110 §15.5.6: 405 має Allow з усіма методами ресурсу", allow == {
        "DELETE /v1/bookings": [405, "GET, POST"], "PUT /v1/bookings/bk-x": [405, "GET, PATCH"],
        "GET /v1/auth/login": [405, "POST"], "POST /health": [405, "GET"]}, allow)

    book = {"doctor_day_id": "no-such-day", "slots": 1}
    answers = {
        400: c.call(c.NGINX, "GET", "/v1/bookings?cursor=broken", token=token),
        401: c.call(c.NGINX, "GET", "/v1/bookings"),
        403: c.call(c.NGINX, "POST", "/v1/doctor-days/dd-main/close", token=token),
        404: c.call(c.NGINX, "POST", "/v1/bookings", book, token, {"Idempotency-Key": f"rfc-{uuid.uuid4()}"}),
        405: c.call(c.NGINX, "DELETE", "/v1/bookings", token=token),
        422: c.call(c.NGINX, "POST", "/v1/bookings", {"slots": 9}, token, {"Idempotency-Key": f"rfc-{uuid.uuid4()}"}),
    }
    seen = {want: [s, (d or {}).get("status"), h.get("content-type")] for want, (s, h, d, _) in answers.items()}
    check("Д1.3 RFC 9457 §3.1.2: status у тілі = код відповіді, тип application/problem+json",
          all(v == [want, want, "application/problem+json"] for want, v in seen.items()), seen)


TRACE, PARENT = "4bf92f3577b34da6a3ce929d0e0e4736", "00f067aa0ba902b7"
CASES = {  # traceparent -> trace_id у журналі
    "правильний": (f"00-{TRACE}-{PARENT}-01", TRACE),
    "майбутня версія з продовженням": (f"01-{TRACE}-{PARENT}-01-extra", TRACE),
    "версія 00 з продовженням": (f"00-{TRACE}-{PARENT}-01-extra", None),
    "заборонена версія ff": (f"ff-{TRACE}-{PARENT}-01", None),
    "великі літери": (f"00-{TRACE.upper()}-{PARENT}-01", None),
    "нульовий trace-id": (f"00-{'0' * 32}-{PARENT}-01", None),
    "нульовий parent-id": (f"00-{TRACE}-{'0' * 16}-01", None),
    "короткий trace-id": (f"00-{TRACE[:-1]}-{PARENT}-01", None),
    "довільний текст": ("hello", None),
    "без заголовка": (None, None),
}


def trace() -> None:
    tag = uuid.uuid4().hex[:8]
    ids = {f"trace-{tag}-{i}": name for i, name in enumerate(CASES)}
    statuses = [c.call(c.NGINX, "GET", "/v1/doctors", headers={
        "X-Request-ID": rid, **({"traceparent": CASES[name][0]} if CASES[name][0] else {})})[0] for rid, name in ids.items()]
    time.sleep(0.5)
    logged = {}
    for line in c.compose("logs", "app-a", "app-b", "app-canary", "--since", "1m", "--no-log-prefix").splitlines():
        if tag in line and line.startswith("{"):
            entry = json.loads(line)
            logged[ids[entry["request_id"]]] = entry.get("trace_id")
    check("Д1.4 у журналі trace_id лише з правильного traceparent; запит виконано завжди",
          logged == {name: want for name, (_, want) in CASES.items()} and set(statuses) == {200}, logged)


def main() -> int:
    c.utf8_stdout()
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", default="web/results/lab1-extras")
    a = ap.parse_args()
    token = c.call(c.NGINX, "POST", "/v1/auth/login", {"login": "patient1", "password": "patient-pass"})[2]["access_token"]
    money()
    time_rules()
    clock_changes()
    display()
    rfc(token)
    trace()
    passed = sum(r["ok"] for r in results)
    path = c.save(a.out, "summary.json", {"passed": passed, "total": len(results), "checks": results})
    print(f"{passed}/{len(results)} -> {path}")
    return 0 if passed == len(results) else 1


if __name__ == "__main__":
    sys.exit(main())
