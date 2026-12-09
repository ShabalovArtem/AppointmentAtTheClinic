"""Проблемні повідомлення й карантин (Web Д4.4).

Із кореня проєкту (стек запущено):  python web/experiments/lab4/quarantine_check.py

1. Страхова недоступна 120 с. Обробник робить WORKER_ATTEMPTS спроб із паузою, що зростає, тим самим
   ключем; далі подія йде в domain-events.dlq з причиною, операція повертається в pending з error.
2. Отруйне повідомлення (не JSON) у domain-events — одразу в карантин (malformed), читання не зупиняється.
3. Страхова знову доступна; нова операція проходить (обробник не застряг).
4. `python -m app.dlq replay` повертає подію з карантину з ТИМ САМИМ id: операція завершується,
   у processed_event — початковий id події, ефект у страховій один, сповіщення одне.
"""

import argparse
import subprocess
import sys
import time
import uuid
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent))
import lab4common as w  # noqa: E402
from lab4common import c  # noqa: E402

results: list[dict] = []


def check(name: str, ok, evidence) -> None:
    results.append({"check": name, "ok": bool(ok), "evidence": evidence})
    print(f"{'OK  ' if ok else 'FAIL'} {name}: {evidence}")


def wait_for(predicate, timeout: float):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        value = predicate()
        if value:
            return value
        time.sleep(1)
    return None


def operation(patient: dict, op_id: str) -> dict:
    return c.call(c.NGINX, "GET", f"/v1/operations/{op_id}", token=patient["token"])[2]


def produce_poison(key: str) -> None:
    subprocess.run(["docker", "compose", "exec", "-T", "broker", "/opt/kafka/bin/kafka-console-producer.sh",
                    "--bootstrap-server", "localhost:9092", "--topic", "domain-events",
                    "--property", "parse.key=true", "--property", "key.separator=|"],
                   cwd=c.ROOT, input=f"{key}|not a json event\n", text=True, capture_output=True, check=True)


def main() -> int:
    c.utf8_stdout()
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", default="web/results/lab4/quarantine")
    a = ap.parse_args()

    c.wait_ready()
    w.sim_mode(SIM_REJECT_SHARE="0", SIM_ERROR_SHARE="0")  # після повернення страхова погоджує
    w.sim_reset()
    try:
        patient = w.patient_with_booking("lab4q")
        w.sim_down(120)
        started = time.monotonic()
        _, _, op = w.start_check(patient)
        parked = wait_for(lambda: (o := operation(patient, op["id"])).get("error") and o, 90)
        took = time.monotonic() - started
        retries = [x for x in w.logs("worker", "3m") if x.get("event") == "insurer.retry" and x.get("operation_id") == op["id"]]
        check("недоступність: N спроб із паузою, далі операція pending з причиною",
              parked and parked["status"] == "pending" and parked["error"]["code"] == "quarantined"
              and parked["attempts"] == 5 and len(retries) == 4,
              {"operation": parked, "pauses_s": [r["pause_s"] for r in retries], "seconds": round(took, 1)})

        event_id = w.db_rows(f"""SELECT envelope->>'id' AS id FROM outbox WHERE envelope->>'type' = 'coverage.requested'
                                 AND envelope->'data'->>'operation_id' = '{op['id']}'""")[0]["id"]
        in_dlq = [m for m in w.dlq("list") if m.get("event_id") == event_id]
        check("подія в domain-events.dlq: той самий id, причина й кількість спроб",
              in_dlq and in_dlq[-1]["headers"]["dlq-reason"].startswith("insurer-unavailable")
              and in_dlq[-1]["headers"]["dlq-attempts"] == "5", in_dlq[-1:] or None)

        poison = f"poison-{uuid.uuid4().hex[:8]}"
        produce_poison(poison)
        found = wait_for(lambda: [m for m in w.dlq("list") if m.get("key") == poison], 30)
        check("отруйне повідомлення — одразу в карантин (malformed)",
              found and found[0]["headers"]["dlq-reason"] == "malformed" and found[0]["headers"]["dlq-attempts"] == "0",
              found)

        w.sim_down(0)
        fresh = w.patient_with_booking("lab4q")
        _, _, fresh_op = w.start_check(fresh)
        fresh_final, _ = w.wait_operation(fresh, fresh_op["id"])
        check("після отруйного повідомлення обробник працює далі", fresh_final["status"] == "succeeded",
              fresh_final["status"])

        before_replay = operation(patient, op["id"])
        replayed = w.dlq("replay")
        final, _ = w.wait_operation(patient, op["id"])
        bk = w.booking(patient)
        eff = w.effects([op["id"]])
        ev = w.evidence(op["id"], bk["id"])
        ok_state, what = w.consistent(final, bk, eff, ev)
        check("повторне оброблення з карантину зберігає id події; ефект один",
              before_replay["status"] == "pending" and final["status"] == "succeeded" and ok_state
              and [p["event_id"] for p in ev["processed"]] == [event_id],
              {"replayed": [r.get("replayed", r) for r in replayed], "final": final["status"], "state": what,
               "processed_event_id": [p["event_id"] for p in ev["processed"]], "original_event_id": event_id})
        again = wait_for(lambda: [m for m in w.dlq("list") if m.get("key") == poison and m["offset"] > found[0]["offset"]], 30)
        check("отруйне повідомлення після повтору знову в карантині (потрібен ручний розбір)", bool(again),
              [m["offset"] for m in (again or [])])
    finally:
        w.sim_down(0)
        w.sim_mode()

    passed = sum(r["ok"] for r in results)
    path = c.save(a.out, "summary.json", {"passed": passed, "total": len(results), "checks": results})
    print(f"{passed}/{len(results)} -> {path}")
    return 0 if passed == len(results) else 1


if __name__ == "__main__":
    sys.exit(main())
