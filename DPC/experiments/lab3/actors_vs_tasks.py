"""Д3.1: актори проти задач Ray на тому самому сценарії (обробка запитів кол-центру).

Для RAY_MODE=tasks і RAY_MODE=actors api перезапускається з однаковими умовами: EXECUTION=ray, IN_FLIGHT_LIMIT=8
(8 задач або пул із 8 акторів), QUEUE_CAPACITY=50, повільний виклик 200–800 мс, приймач без затримки.
Навантаження — те саме, що в backpressure.py: 12 клієнтів без пауз, прогрів 16 запитів.

Вимірюється: пропускна здатність, p50/p95 повного виконання, частка 429, максимум незавершених.
Відмова: керована after_effect_before_ack (виконавець гине після запису ефекту). Для задач Ray повторює задачу
(max_retries), для акторів — перезапускає актора (max_restarts) і повторює виклик (max_task_retries).
Перевіряється: ефект доставлено двічі, бронювання одне, слоти змінилися один раз.

Із кореня проєкту:  python DPC/experiments/lab3/actors_vs_tasks.py --seconds 20
"""

import argparse
import sys
import time
import uuid
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent))
import backpressure  # noqa: E402
import lab3common as c  # noqa: E402


def fault_run(mode: str) -> dict:
    """Після backpressure.run api вже працює в цьому режимі."""
    day = "dd-main"
    before = c.resource(day)
    rid = f"fa-{mode}-{uuid.uuid4().hex[:8]}"
    c.compose("exec", "-T", "api", "touch", "/faults/after_effect_before_ack")
    status = c.call("POST", "/v1/booking-requests", {"request_id": rid, "doctor_day_id": day,
                                                      "patient_id": f"cc-{rid}", "slots": 1})[0]
    final = c.wait_final(rid)
    done_line = None
    deadline = time.monotonic() + 120
    while time.monotonic() < deadline and done_line is None:  # результат повтору дійшов до диспетчера
        for line in c.compose("logs", "api", "--since", "3m", check=False).splitlines():
            if rid in line and "ray.task_" in line:
                done_line = line
        time.sleep(1)
    after = c.resource(day)
    deliveries = int(c.psql(f"SELECT deliveries FROM effect WHERE effect_key = '{rid}'") or 0)
    bookings = int(c.psql(f"SELECT count(*) FROM booking WHERE request_id = '{rid}'"))
    ok = (status == 202 and final is not None and final["state"] == "done" and deliveries == 2 and bookings == 1
          and after["slots_taken"] - before["slots_taken"] == 1 and after["invariant_ok"] and done_line is not None
          and "ray.task_done" in done_line)
    return {"request_id": rid, "final_state": final and final["state"], "deliveries": deliveries, "bookings": bookings,
            "slots_taken_delta": after["slots_taken"] - before["slots_taken"], "dispatcher_line": done_line, "ok": ok}


def main() -> int:
    c.utf8_stdout()
    ap = argparse.ArgumentParser()
    ap.add_argument("--clients", type=int, default=12)
    ap.add_argument("--seconds", type=float, default=20)
    a = ap.parse_args()
    out = {"runs": {}}
    for mode in ("tasks", "actors"):
        load = backpressure.run(0, a.clients, a.seconds, {"RAY_MODE": mode})
        load.pop("samples")
        out["runs"][mode] = {"load": load, "fault": fault_run(mode)}
        r = out["runs"][mode]
        print(f"{mode:>6}: throughput={load['throughput_per_s']:.2f}/s  p50={load['full_execution_ms']['p50']} ms  "
              f"p95={load['full_execution_ms']['p95']} ms  429={load['share_429']:.1%}  "
              f"max in-flight={load['max_in_flight_server']}  failed={load['failed']}  "
              f"fault: deliveries={r['fault']['deliveries']} bookings={r['fault']['bookings']} -> "
              f"{'OK' if r['fault']['ok'] else 'FAIL'}")
    c.restart_api({})  # типові значення з compose: RAY_MODE=tasks, IN_FLIGHT_LIMIT=4
    out["ok"] = all(r["fault"]["ok"] and r["load"]["failed"] == 0 and r["load"]["max_in_flight_server"] <= 8
                    for r in out["runs"].values())
    path = c.save("DPC/results/lab3/actors-vs-tasks", "summary.json", out)
    print(f"{'OK' if out['ok'] else 'FAIL'} -> {path}")
    return 0 if out["ok"] else 1


if __name__ == "__main__":
    sys.exit(main())
