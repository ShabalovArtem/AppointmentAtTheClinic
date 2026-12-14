"""О6.3: перевірка історії ролі й інваріанта ресурсу однією командою (за GET /v1/history і GET /v1/waitlist).

  1. після реєстрації покоління g не прийнято (OK) жодного запису з поколінням, меншим за g;
  2. кожен прийнятий запис має покоління, зареєстроване на момент запису (у режимі із захистом);
  3. зареєстровані покоління строго зростають;
  4. жоден звільнений слот не запропоновано двом різним пацієнтам (за історією);
  5. стан дня (--day): invariant_ok - кожен пацієнт зі станом offered тримає рівно один слот.

Порядок - seq історії: реєстрація й запис серіалізовані блокуванням рядка ролі, тож seq відповідає порядку
фіксації. Код виходу 1 - порушення.

Із кореня проєкту:  python DPC/experiments/lab6/history_check.py --role assigner --day wl-fenced
"""

import argparse
import sys
from collections import defaultdict
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent))
import lab6common as c  # noqa: E402


def verify(role: str, days: list[str]) -> dict:
    items = c.history(role)
    registered: int | None = None
    registrations: list[int] = []
    stale_accepted, unregistered_accepted = [], []
    offers: dict[int, set[str]] = defaultdict(set)

    for op in items:
        if op["kind"] == "establish" and op["result"] == "OK":
            registrations.append(op["generation"])
            registered = op["generation"]
        elif op["kind"] == "assign" and op["result"] == "OK":
            offers[op["slot_id"]].add(op["waitlist_id"])
            if registered is not None and op["generation"] < registered:
                stale_accepted.append(op)
            elif registered is None or op["generation"] > registered:
                unregistered_accepted.append(op)

    double = {slot: sorted(p) for slot, p in offers.items() if len(p) > 1}
    states = {d: c.day_state(d) for d in days}
    checks = {
        "no_stale_accepted_after_registration": not stale_accepted,
        "no_unregistered_accepted": not unregistered_accepted,
        "generations_increase": all(a < b for a, b in zip(registrations, registrations[1:])),
        "one_patient_per_slot": not double,
        **{f"invariant_ok[{d}]": s["invariant_ok"] for d, s in states.items()},
    }
    results = defaultdict(int)
    for op in items:
        results[f"{op['kind']}:{op['result']}"] += 1
    return {
        "role": role,
        "ok": all(checks.values()),
        "checks": checks,
        "operations": len(items),
        "results": dict(results),
        "registrations": registrations,
        "stale_accepted": stale_accepted[:10],
        "unregistered_accepted": unregistered_accepted[:10],
        "slots_with_two_patients": double,
        "days": {d: {k: s[k] for k in ("waiting", "offered_entries", "free_slots", "offered_slots", "invariant_ok")}
                 for d, s in states.items()},
    }


def main() -> int:
    c.utf8_stdout()
    ap = argparse.ArgumentParser()
    ap.add_argument("--role", default="assigner")
    ap.add_argument("--day", action="append", default=[], help="день лікаря для перевірки стану (можна кілька)")
    ap.add_argument("--out", default="")
    args = ap.parse_args()

    report = verify(args.role, args.day)
    for name, ok in report["checks"].items():
        print(f"{'OK  ' if ok else 'FAIL'} {name}")
    print(f"операцій {report['operations']}: {report['results']}")
    if report["stale_accepted"]:
        print("прийнято записи старого покоління:", report["stale_accepted"][:3])
    if report["slots_with_two_patients"]:
        print("слоти з двома пацієнтами:", report["slots_with_two_patients"])
    if args.out:
        print("→", c.save(args.out, "history_check.json", report))
    return 0 if report["ok"] else 1


if __name__ == "__main__":
    sys.exit(main())
