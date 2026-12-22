"""Д1.2: закон Літтла L = λW на вимірах, окремо для черги, обробників і системи загалом.

Ліву й праву частини виміряно незалежно:
  L - середня за часом кількість запитів: /metrics (queue_length, processing) приблизно кожні 20 мс;
  λ - прийняті запити / тривалість; відхилені 429 у систему не входять;
  W - середній час із позначок монотонного годинника сервера (queue_wait_ms, processing_ms, total_ms).

Запити надходять за процесом Пуассона (пауза - експоненційна), незалежно від відповідей. Вікно - від порожньої системи
до порожньої: тоді рівність виконується точно, а розбіжність - це лише похибка вимірювання.

    python DPC/experiments/lab1/littles_law.py --rates 4,7,14 --out DPC/results/lab1/littles-law
api: EXECUTION=local, WORKERS=4 (повільний виклик у середньому 0,5 с, тож межа - близько 8 запитів/с)
"""

import argparse
import random
import sys
import threading
import time
import uuid
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent))
from common import Api, dump, out_dir  # noqa: E402

TOLERANCE = 0.05
PARTS = {"queue": "queue_wait_ms", "workers": "processing_ms", "system": "total_ms"}


def run(api: Api, rate: float, seconds: float, seed: int) -> dict:
    rng = random.Random(seed)
    samples: list[tuple[float, int, int]] = []
    stop = threading.Event()

    def sampler() -> None:
        while not stop.is_set():
            status, _, d, _ = api.call("GET", "/metrics")
            if status == 200:
                samples.append((time.monotonic(), d["queue_length"], d["processing"]))
            time.sleep(0.015)

    accepted, refused = [], 0
    begun = time.monotonic()
    thread = threading.Thread(target=sampler, daemon=True)
    thread.start()
    due = begun
    while (due := due + rng.expovariate(rate)) < begun + seconds:
        time.sleep(max(0.0, due - time.monotonic()))
        rid = f"ll-{uuid.uuid4().hex[:16]}"
        status, _, _, _ = api.call("POST", "/v1/booking-requests",
                                   {"request_id": rid, "doctor_day_id": "dd-main", "patient_id": rid, "slots": 1})
        if status == 202:
            accepted.append(rid)
        elif status == 429:
            refused += 1
        else:
            raise SystemExit(f"POST: {status}")
    while samples[-1][0] < due or samples[-1][1] or samples[-1][2]:  # до порожньої системи
        time.sleep(0.05)
    stop.set()
    thread.join()

    busy = [i for i, s in enumerate(samples) if s[1] or s[2]]
    window = samples[max(0, busy[0] - 1): busy[-1] + 2]
    span = window[-1][0] - window[0][0]

    def average(value) -> float:
        return sum((value(a) + value(b)) / 2 * (b[0] - a[0]) for a, b in zip(window, window[1:])) / span

    number = {"queue": average(lambda s: s[1]), "workers": average(lambda s: s[2]), "system": average(lambda s: s[1] + s[2])}
    timings = [api.call("GET", f"/v1/booking-requests/{rid}")[2]["timing"] for rid in accepted]
    lam = len(accepted) / span
    rows = {}
    for part, name in PARTS.items():
        wait = sum(t[name] for t in timings) / len(timings) / 1000
        rows[part] = {"L": round(number[part], 3), "W_s": round(wait, 3), "lambda_W": round(lam * wait, 3),
                      "error": round(abs(lam * wait - number[part]) / number[part], 4)}
    return {"offered_per_s": rate, "accepted": len(accepted), "refused_429": refused, "window_s": round(span, 1),
            "lambda_per_s": round(lam, 3), "samples": len(window), "utilization": round(number["workers"] / 4, 3), **rows}


def main() -> int:
    sys.stdout.reconfigure(encoding="utf-8", errors="replace")
    ap = argparse.ArgumentParser()
    ap.add_argument("--base", default="http://localhost:8000")
    ap.add_argument("--token", default="dev-token")
    ap.add_argument("--rates", default="4,7,14")
    ap.add_argument("--seconds", type=float, default=25)
    ap.add_argument("--seed", type=int, default=1)
    ap.add_argument("--out", default="DPC/results/lab1/littles-law")
    a = ap.parse_args()
    api = Api(a.base, a.token)
    mode = api.call("GET", "/metrics")[2]
    if (mode["execution"], mode["workers"]) != ("local", 4):
        raise SystemExit("start api with EXECUTION=local WORKERS=4")
    runs = [run(api, float(r), a.seconds, a.seed) for r in a.rates.split(",")]
    print(f"{'надх./с':>7} {'λ':>6} {'429':>4}  {'частина':8} {'L':>7} {'W, с':>7} {'λW':>7} {'розб.':>7}")
    for r in runs:
        for part in PARTS:
            p = r[part]
            print(f"{r['offered_per_s']:7} {r['lambda_per_s']:6.2f} {r['refused_429']:4}  {part:8} {p['L']:7.3f} {p['W_s']:7.3f} "
                  f"{p['lambda_W']:7.3f} {p['error']:7.1%}")
    # для майже порожньої черги (L < 0,5) відносна похибка не показова: порівнюємо абсолютну
    ok = all(r[p]["error"] <= TOLERANCE or abs(r[p]["L"] - r[p]["lambda_W"]) <= 0.05 for r in runs for p in PARTS)
    dump(out_dir(a.out), "summary.json", {"tolerance": TOLERANCE, "ok": ok, "runs": runs})
    print("OK" if ok else "FAIL", "->", a.out)
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
