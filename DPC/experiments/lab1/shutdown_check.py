"""Д1.4: коректне завершення api після SIGTERM - для обох моделей виконання (Д1.1).

40 прийнятих запитів чекають у черзі; `docker compose stop api` надсилає SIGTERM. Поки черга доробляється: нові запити -
503 з Retry-After, стан прийнятого запиту читається. Після зупинки: усі 40 у кінцевому стані, журнал дописано,
процес вийшов сам (код 0), а не примусово.

    python DPC/experiments/lab1/shutdown_check.py --out DPC/results/lab1/shutdown
"""

import argparse
import json
import sys
import threading
import time
import uuid
from collections import Counter
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent))
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "lab3"))
import lab3common as c  # noqa: E402
from common import Api, dump, out_dir  # noqa: E402

N = 40
results: list[dict] = []


def check(name: str, ok, evidence) -> None:
    results.append({"check": name, "ok": bool(ok), "evidence": evidence})
    print(f"{'OK  ' if ok else 'FAIL'} {name}: {json.dumps(evidence, ensure_ascii=False)[:300]}", flush=True)


def submit(api: Api, rid: str):
    return api.call("POST", "/v1/booking-requests", {"request_id": rid, "doctor_day_id": "dd-main", "patient_id": rid, "slots": 1})


def run(model: str) -> None:
    c.restart_api({"EXECUTION": "local", "WORKER_MODEL": model, "WORKERS": "4"})
    tag = f"sd-{uuid.uuid4().hex[:6]}"
    first = [submit(Api(c.API, c.TOKEN), f"{tag}-{i}")[0] for i in range(N)]
    stopped = threading.Thread(target=c.compose, args=("stop", "api"))
    begun = time.monotonic()
    stopped.start()

    answers, reads = [], []
    i = 0
    while stopped.is_alive():
        i += 1
        # нове з'єднання на кожен запит: саме новий клієнт раніше отримував обрив замість 503
        status, headers, _, _ = submit(Api(c.API, c.TOKEN, timeout=3), f"{tag}-new-{i}")
        answers.append((round(time.monotonic() - begun, 2), status, headers.get("retry-after")))
        if status == 503:
            reads.append(Api(c.API, c.TOKEN, timeout=3).call("GET", f"/v1/booking-requests/{tag}-0")[0])
        time.sleep(0.1)
    stopped.join()

    late = [rid for rid in c.psql(f"SELECT id FROM booking_request WHERE id LIKE '{tag}-new-%'").split()]
    states = c.psql(f"SELECT state || ':' || count(*) FROM booking_request WHERE id ~ '^{tag}-[0-9]+$' GROUP BY state").split()
    before = [i for i, x in enumerate(answers) if x[1] == 202]
    refused = [x for x in answers if x[1] == 503]
    first_503 = next((i for i, x in enumerate(answers) if x[1] == 503), len(answers))
    check(f"{model}: під час завершення нові запити отримують 503 з Retry-After",
          first == [202] * N and len(refused) >= 10 and all(x[2] for x in refused) and all(i < first_503 for i in before),
          {"statuses": dict(Counter(x[1] for x in answers)), "503_from_to_s": [refused[0][0], refused[-1][0]] if refused else None})
    check(f"{model}: стан прийнятого запиту читається до закриття слухача", reads and set(reads[:-1]) <= {200}, dict(Counter(reads)))
    check(f"{model}: усі {N} прийнятих запитів оброблено", states == [f"done:{N}"], states)
    unfinished = c.psql(f"SELECT count(*) FROM booking_request WHERE id LIKE '{tag}%' AND state IN ('queued', 'processing')")
    check(f"{model}: жодного запиту без кінцевого стану", unfinished == "0", {"unfinished": unfinished, "accepted_before_signal": len(late)})

    log = [json.loads(x) for x in c.compose("logs", "api", "--no-log-prefix").splitlines() if x.startswith("{")]
    events = [e["event"] for e in log if e["event"].split(".")[0] in ("process", "api") or e["event"].startswith("booking.drain")]
    finished = sum(e["event"] == "booking.finished" and e["request_id"].startswith(tag) for e in log)
    check(f"{model}: журнал записано до кінця", finished == N + len(late)
          and events[-4:] == ["process.draining", "booking.draining", "booking.drained", "api.stopped"],
          {"finished_lines": finished, "events": events[-4:]})
    code = c.compose("ps", "-a", "api", "--format", "{{.ExitCode}}").strip()
    check(f"{model}: процес завершився сам, код 0", code == "0", {"exit_code": code, "seconds": round(time.monotonic() - begun, 1)})


def main() -> int:
    c.utf8_stdout()
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", default="DPC/results/lab1/shutdown")
    a = ap.parse_args()
    try:
        for model in ("asyncio", "threads"):
            run(model)
    finally:
        c.restart_api({})  # типовий режим
    passed = sum(r["ok"] for r in results)
    dump(out_dir(a.out), "summary.json", {"passed": passed, "total": len(results), "checks": results})
    print(f"{passed}/{len(results)} -> {a.out}")
    return 0 if passed == len(results) else 1


if __name__ == "__main__":
    sys.exit(main())
