"""Відновлення після керованих відмов (Web О4.4).

Із кореня проєкту (стек запущено):  python web/experiments/lab4/faults_check.py

Чотири прогони: відмова × результат страхової. Щоб результат був відомий наперед, симулятор
перезапускається з часткою відмов 0 (успіх) або 1 (відхилення) і без 503; наприкінці — типові частки.

  publisher_before_send          подію зафіксовано в outbox, публікатор падає до надсилання;
                                 очікується: fault.hit -> перезапуск процесу -> лише після нього
                                 published_at події coverage.requested; операцію оброблено.
  after_external_before_commit   обробник отримав відповідь страхової й падає до COMMIT; повторна доставка
                                 викликає страхову з тим самим ключем — симулятор повертає збережений
                                 результат («repeat»), другого резервування немає.

Для кожного прогону: fault.hit у журналі, для успіху — один ефект за GET /effects і одне сповіщення,
для відхилення — жодного ефекту, запис cancelled, одне сповіщення.
"""

import argparse
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent))
import lab4common as w  # noqa: E402
from lab4common import c  # noqa: E402

MODES = {"approved": {"SIM_REJECT_SHARE": "0", "SIM_ERROR_SHARE": "0"},
         "rejected": {"SIM_REJECT_SHARE": "1", "SIM_ERROR_SHARE": "0"}}
PLACES = {"publisher_before_send": "publisher", "after_external_before_commit": "worker"}


def run(place: str, outcome: str) -> dict:
    service = PLACES[place]
    patient = w.patient_with_booking("lab4f")
    c.compose("exec", "-T", service, "touch", f"/faults/{place}")
    s, _, op = w.start_check(patient)
    unpublished = w.db_rows(f"""SELECT envelope->>'id' AS id FROM outbox WHERE published_at IS NULL
                                AND envelope->'data'->>'operation_id' = '{op['id']}'""")
    final, _ = w.wait_operation(patient, op["id"], timeout=120)
    bk = w.booking(patient)
    eff = w.effects([op["id"]])
    ev = w.evidence(op["id"], bk["id"])
    ok_state, what = w.consistent(final, bk, eff, ev)
    service_log = w.logs(service, "3m")
    hits = [x for x in service_log if x.get("event") == "fault.hit" and x.get("place") == place]
    restarted = [x["time"] for x in service_log if x.get("event") == "process.started" and hits and x["time"] > hits[-1]["time"]]
    published = w.db_rows(f"""SELECT to_char(published_at AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS.MS') AS at
                              FROM outbox WHERE envelope->>'type' = 'coverage.requested'
                              AND envelope->'data'->>'operation_id' = '{op['id']}'""")[0]["at"]
    repeats = [x for x in w.logs("external-sim", "3m") if x.get("event") == "repeat" and x.get("key") == op["id"]]
    finals = [x for x in w.logs("external-sim", "3m") if x.get("event") == "final" and x.get("key") == op["id"]]
    expected = "succeeded" if outcome == "approved" else "failed"
    row = {
        "fault": place, "outcome": outcome, "start": s, "operation": op["id"], "final": final["status"],
        "booking": bk["status"], "state": what, "fault_hit": bool(hits),
        "unpublished_right_after_202": len(unpublished),
        "fault_hit_at": hits[-1]["time"] if hits else None, "restarted_at": restarted[0] if restarted else None,
        "requested_published_at": published, "insurer_final_calls": len(finals), "insurer_repeats": len(repeats),
        "effects": eff.get(op["id"], {}).get("effects", 0), "notifications": len(ev["notifications"]),
        "processed_marks": len(ev["processed"]),
    }
    ok = s == 202 and final["status"] == expected and ok_state and bool(hits) and len(finals) == 1
    if place == "publisher_before_send":
        # падіння до надсилання -> перезапуск -> лише тоді подію опубліковано
        ok = ok and bool(restarted) and published[:23] > restarted[0][:23]
    else:
        ok = ok and len(repeats) >= 1
    row["ok"] = ok
    print(f"{'OK  ' if ok else 'FAIL'} {place} / {outcome}: {row}")
    return row


def main() -> int:
    c.utf8_stdout()
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", default="web/results/lab4/faults")
    a = ap.parse_args()

    c.wait_ready()
    rows = []
    try:
        for outcome, env in MODES.items():
            w.sim_mode(**env)
            w.sim_reset()
            for place in PLACES:
                rows.append(run(place, outcome))
    finally:
        w.sim_mode()
    passed = sum(r["ok"] for r in rows)
    path = c.save(a.out, "summary.json", {"passed": passed, "total": len(rows), "runs": rows})
    print(f"{passed}/{len(rows)} -> {path}")
    return 0 if passed == len(rows) else 1


if __name__ == "__main__":
    sys.exit(main())
