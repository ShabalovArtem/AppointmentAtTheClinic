"""Д2.3: динамічний проти статичного розподілу частин.

Static — кожен із p процесів отримує один суцільний діапазон (О2.1). Dynamic — процеси беруть порції по chunk
одиниць зі спільного лічильника (Value під блокуванням), доки порції не скінчаться.
Два навантаження за однакових n = 2·10^7, p = 4:
  skew = 1  — вартість одиниці однакова: виграшу немає, динамічний платить лише за взяття порцій;
  skew = 8  — порції першої чверті проміжку в 8 разів дорожчі (той самий результат): статичний розподіл
              віддає всю дорогу чверть першому процесу, решта простоюють.
Для dynamic перебирається розмір порції (chunk): малі порції — більше звернень до лічильника, великі —
гірший баланс у кінці. Кожна точка — медіана 3 повторів; результат має бути в межах допуску.

Із кореня проєкту:  python DPC/experiments/lab2/schedule.py
"""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent))
import lab2common as c  # noqa: E402

N, P, REPEATS = 20_000_000, 4, 3


def point(schedule: str, skew: int, chunk: int) -> dict:
    runs = [c.compute(n=N, workers=P, schedule=schedule, skew=skew, chunk=chunk) for _ in range(REPEATS)]
    walls = [r["wall_s"] for r in runs]
    best = min(runs, key=lambda r: r["wall_s"])
    parts = best["timing"]["parts"]
    busy = [p["compute_s"] for p in parts]
    return {"schedule": schedule, "skew": skew, "chunk": chunk, "wall_s": c.stats(walls),
            "within_tolerance": all(r["within_tolerance"] for r in runs), "relative_error": best["relative_error"],
            "parts": [{"units": p["units"], "portions": p["portions"], "compute_s": p["compute_s"]} for p in parts],
            "imbalance": max(busy) / (sum(busy) / len(busy))}  # найдовша частина / середня


def main() -> int:
    c.utf8_stdout()
    rows = []
    for skew in (1, 8):
        rows.append(point("static", skew, 200_000))
        for chunk in (2_000, 50_000, 200_000, 1_000_000):
            rows.append(point("dynamic", skew, chunk))
    for r in rows:
        print(f"skew={r['skew']} {r['schedule']:>7} chunk={r['chunk']:>9}: медіана {r['wall_s']['median']:.2f} с "
              f"(розкид {r['wall_s']['spread']:.2f}), дисбаланс {r['imbalance']:.2f}, "
              f"одиниць за частинами {[p['units'] for p in r['parts']]}")
    static8 = next(r for r in rows if r["skew"] == 8 and r["schedule"] == "static")
    dyn8 = next(r for r in rows if r["skew"] == 8 and r["chunk"] == 200_000 and r["schedule"] == "dynamic")
    static1 = next(r for r in rows if r["skew"] == 1 and r["schedule"] == "static")
    dyn1 = next(r for r in rows if r["skew"] == 1 and r["chunk"] == 200_000 and r["schedule"] == "dynamic")
    summary = {"speedup_dynamic_over_static_skew8": static8["wall_s"]["median"] / dyn8["wall_s"]["median"],
               "dynamic_vs_static_skew1": dyn1["wall_s"]["median"] / static1["wall_s"]["median"]}
    print(f"skew=8: динамічний швидший у {summary['speedup_dynamic_over_static_skew8']:.2f} раза; "
          f"skew=1: динамічний / статичний = {summary['dynamic_vs_static_skew1']:.2f}")
    ok = all(r["within_tolerance"] for r in rows) and summary["speedup_dynamic_over_static_skew8"] > 1.3
    path = c.save("DPC/results/lab2/schedule", "summary.json", {"n": N, "workers": P, "rows": rows,
                                                               "summary": summary, "ok": ok})
    print(f"{'OK' if ok else 'FAIL'} -> {path}")
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
