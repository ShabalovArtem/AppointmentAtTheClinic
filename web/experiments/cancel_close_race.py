"""Скасування записів і закриття дня одночасно: порядок блокувань «день -> запис».

Пацієнти скасовують свої записи, а реєстратор у той самий момент закриває день (через обидва екземпляри).
Очікування: усі відповіді 200 (без 5xx), журнал PostgreSQL без deadlock detected, усі записи cancelled,
slots_taken = 0.

Із кореня проєкту:  python web/experiments/cancel_close_race.py   (день web-retry скидається)
"""

import argparse
import sys
import threading
import time
import uuid
from collections import Counter
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent / "lab2"))
import lab2common as c  # noqa: E402

DAY = "web-retry"


def deadlocks() -> int:
    """Лічильник бази; статистика з'єднань потрапляє до нього із затримкою до кількох секунд."""
    return int(c.psql("SELECT deadlocks FROM pg_stat_database WHERE datname = current_database()"))


def run_round(patients: list[dict], staff_token: str) -> tuple[Counter, dict]:
    c.reset_day(DAY)
    bookings = []
    for p in patients:
        status, _, data, _ = c.call(c.NGINX, "POST", "/v1/bookings", {"doctor_day_id": DAY, "slots": 1},
                                    token=p["token"], headers={"Idempotency-Key": f"cc-{uuid.uuid4()}"})
        if status != 201:
            raise SystemExit(f"booking failed: {status} {data}")
        bookings.append((data["id"], p["token"]))

    statuses: Counter = Counter()
    lock = threading.Lock()
    barrier = threading.Barrier(len(bookings) + 1)

    def post(base: str, kind: str, path: str, token: str) -> None:
        barrier.wait()
        status, _, _, _ = c.call(base, "POST", path, token=token)
        with lock:
            statuses[f"{kind}:{status}"] += 1

    threads = [threading.Thread(target=post, args=((c.APP_A, c.APP_B)[i % 2], "cancel", f"/v1/bookings/{bid}/cancel", tok))
               for i, (bid, tok) in enumerate(bookings)]
    threads.append(threading.Thread(target=post, args=(c.APP_A, "close", f"/v1/doctor-days/{DAY}/close", staff_token)))
    [t.start() for t in threads]
    [t.join() for t in threads]
    return statuses, c.resource(DAY)


def main() -> int:
    c.utf8_stdout()
    ap = argparse.ArgumentParser()
    ap.add_argument("--rounds", type=int, default=20)
    ap.add_argument("--patients", type=int, default=16)
    ap.add_argument("--out", default="web/results/cancel-close")
    a = ap.parse_args()

    patients = c.register(a.patients, "cc")
    status, _, staff, _ = c.call(c.NGINX, "POST", "/v1/auth/login",
                                 {"login": "registrar", "password": "registrar-pass"})
    if status != 200:
        raise SystemExit(f"staff login failed: {status} {staff}")

    before = deadlocks()
    total: Counter = Counter()
    inconsistent = 0
    for _ in range(a.rounds):
        statuses, day = run_round(patients, staff["access_token"])
        total += statuses
        inconsistent += not (day["invariant_ok"] and day["slots_taken"] == 0)
    time.sleep(12)  # простійні з'єднання скидають статистику із затримкою
    summary = {"rounds": a.rounds, "patients": a.patients, "statuses": dict(total),
               "deadlocks": deadlocks() - before, "inconsistent_rounds": inconsistent}
    summary["ok"] = set(total) == {"cancel:200", "close:200"} and not summary["deadlocks"] and not inconsistent
    c.reset_day(DAY)
    print(summary, "->", c.save(a.out, "summary.json", summary))
    return 0 if summary["ok"] else 1


if __name__ == "__main__":
    sys.exit(main())
