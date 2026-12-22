"""Д3.2: розрахунок ЛР2 через Ray на кількох вузлах.

Той самий інтеграл Q(t), n = 4·10^7, серединні прямокутники, mode=local. Частини — задачі Ray зі стратегією
SPREAD; кластер: ray-head (1 CPU), ray-worker ×2 (по 2 CPU), ray-worker-extra (2 CPU) — 4 вузли, 7 CPU.
Для p = 1, 2, 4, 6 частин: час (медіана 3 повторів), прискорення відносно p = 1 на Ray, кількість різних вузлів,
на яких виконувалися частини, накладні витрати (час виклику мінус найдовша частина: серіалізація, планування,
передача результату). Для порівняння — ті самі p на процесах одного контейнера (backend=processes).
Результат кожного запуску — у межах допуску від еталону.

Із кореня проєкту:  python DPC/experiments/lab3/ray_compute.py
"""

import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "DPC" / "experiments" / "lab2"))
import lab2common as c  # noqa: E402

N, REPEATS = 40_000_000, 3


def point(backend: str, p: int) -> dict:
    runs = [c.compute(n=N, workers=p, backend=backend, chunk=200_000) for _ in range(REPEATS)]
    best = min(runs, key=lambda r: r["wall_s"])
    row = {"backend": backend, "parts": p, "wall_s": c.stats([r["wall_s"] for r in runs]),
           "within_tolerance": all(r["within_tolerance"] for r in runs), "relative_error": best["relative_error"]}
    if backend == "ray":
        row["nodes"] = best["timing"]["nodes"]
        row["overhead_s"] = best["timing"]["overhead_s"]
        row["placement"] = [{"k": x["k"], "host": x["host"], "node": x["node"], "compute_s": x["compute_s"]}
                            for x in best["timing"]["parts"]]
    return row


def main() -> int:
    c.utf8_stdout()
    rows = [point(b, p) for b in ("ray", "processes") for p in (1, 2, 4, 6)]
    for b in ("ray", "processes"):
        t1 = next(r for r in rows if r["backend"] == b and r["parts"] == 1)["wall_s"]["median"]
        for r in rows:
            if r["backend"] == b:
                r["speedup"] = t1 / r["wall_s"]["median"]
    for r in rows:
        extra = f"  вузлів {r['nodes']}, накладні {r['overhead_s']:.2f} с" if r["backend"] == "ray" else ""
        print(f"{r['backend']:>9} p={r['parts']}: {r['wall_s']['median']:.2f} с  S={r['speedup']:.2f}{extra}")
    ray4 = next(r for r in rows if r["backend"] == "ray" and r["parts"] == 4)
    ok = all(r["within_tolerance"] for r in rows) and ray4["nodes"] >= 3 and ray4["speedup"] > 2
    path = c.save("DPC/results/lab3/ray-compute", "summary.json", {"n": N, "rows": rows, "ok": ok})
    print(f"{'OK' if ok else 'FAIL'} -> {path}")
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
