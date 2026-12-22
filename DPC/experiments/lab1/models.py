"""Д1.1: дві моделі виконання на тому самому навантаженні - корутини (asyncio) і потоки ОС (threads).

Для кожної пари (модель, WORKERS) api перезапускається, далі працює той самий queue_full.py: CLIENTS клієнтів без пауз
протягом SECONDS. Окремо знімаються пам'ять (VmRSS) і кількість потоків процесу api до й під час навантаження.

    python DPC/experiments/lab1/models.py --workers 4,64 --out DPC/results/lab1/models      # близько 3 хв
"""

import argparse
import json
import re
import subprocess
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent))
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "lab3"))
import lab3common as c  # noqa: E402
from common import dump, out_dir  # noqa: E402

MODELS = ("asyncio", "threads")


def process() -> dict:
    text = c.compose("exec", "-T", "api", "cat", "/proc/1/status")
    return {"rss_mb": round(int(re.search(r"VmRSS:\s+(\d+)", text)[1]) / 1024, 1),
            "threads": int(re.search(r"Threads:\s+(\d+)", text)[1])}


def measure(model: str, workers: int, clients: int, seconds: float, out: Path) -> dict:
    c.restart_api({"EXECUTION": "local", "WORKER_MODEL": model, "WORKERS": str(workers), "CS_GAP_MS": "0"})
    active = c.call("GET", "/metrics")[1]
    if (active["worker_model"], active["workers"]) != (model, workers):
        raise SystemExit(f"api runs {active['worker_model']}/{active['workers']}")
    idle = process()
    target = out / f"{model}-{workers}"
    load = subprocess.Popen([sys.executable, str(Path(__file__).with_name("queue_full.py")), "--clients", str(clients),
                             "--seconds", str(seconds), "--out", str(target)], stdout=subprocess.DEVNULL)
    time.sleep(seconds * 0.7)
    loaded = process()
    code = load.wait()
    s = json.loads((target / "summary.json").read_text(encoding="utf-8"))
    for bulky in ("requests.csv", "health.csv", "queue.csv", "timing.csv"):
        (target / bulky).unlink(missing_ok=True)
    timing, finals = s["timing_this_run_ms"], s["accepted_final_states"]
    return {
        "model": model, "workers": workers, "exit_code": code, "completed": sum(finals.values()), "finals": finals,
        # черга повна весь час, тож кількість прийнятих без залишку черги = пропускна здатність обробників
        "throughput_per_s": round((s["statuses"].get("202", 0) - s["max_queue_length"]) / s["load_seconds"], 1),
        "processing_p50_ms": timing["processing_ms"]["p50"], "processing_p95_ms": timing["processing_ms"]["p95"],
        "health_p95_ms": s["health"]["p95_ms"], "idle": idle, "under_load": loaded,
        "invariant_ok": s["resource_after"]["invariant_ok"],
        "order_violations": s["server_metrics_after"]["timing_order_violations"],
    }


def main() -> int:
    c.utf8_stdout()
    ap = argparse.ArgumentParser()
    ap.add_argument("--workers", default="4,64")
    ap.add_argument("--clients", type=int, default=16)
    ap.add_argument("--seconds", type=float, default=20)
    ap.add_argument("--out", default="DPC/results/lab1/models")
    a = ap.parse_args()
    out = out_dir(a.out)
    try:
        rows = [measure(m, int(w), a.clients, a.seconds, out) for w in a.workers.split(",") for m in MODELS]
    finally:
        c.restart_api({})  # типовий режим
    print(f"{'модель':8} {'обр.':>4} {'запитів/с':>9} {'оброб. p50/p95, мс':>19} {'/health p95':>11} {'RSS, МБ':>8} {'потоків':>7}")
    for r in rows:
        print(f"{r['model']:8} {r['workers']:4} {r['throughput_per_s']:9} {r['processing_p50_ms']:9.0f} /{r['processing_p95_ms']:8.0f} "
              f"{r['health_p95_ms']:11} {r['under_load']['rss_mb']:8} {r['under_load']['threads']:7}")
    ok = all(r["exit_code"] == 0 and r["invariant_ok"] and r["order_violations"] == 0 and set(r["finals"]) <= {"done"} for r in rows)
    dump(out, "summary.json", {"clients": a.clients, "seconds": a.seconds, "ok": ok, "runs": rows})
    print("OK" if ok else "FAIL", "->", a.out)
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
