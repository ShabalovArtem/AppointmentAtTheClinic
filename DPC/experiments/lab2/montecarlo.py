"""Д2.1: Монте-Карло неявок для вибору овербукінгу проти інтегрування (О2.1).

1. Правильність: для n = 2·10^5 оцінки P(S_k > місткості) збігаються з біноміальною формулою в межах 4σ для
   кожного k; результат однаковий для 1, 2 і 4 процесів (зерно блоку не залежить від номера процесу).
2. Збіжність: похибка Монте-Карло для k = місткість + 2 за n, 4n, 16n, 64n спадає як 1/√n (у 4 рази більше
   вибірок — похибка ~ удвічі менша); для інтегрування серединних прямокутників за n, 4n, 16n похибка спадає
   як 1/n² (у 16 разів). Порівнюється й час, потрібний для відносної похибки 10⁻³.

Із кореня проєкту:  python DPC/experiments/lab2/montecarlo.py
"""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent))
import lab2common as c  # noqa: E402


def overbooking(**body) -> dict:
    status, data, _ = c.call("POST", "/v1/overbooking", body)
    if status != 200:
        raise SystemExit(f"overbooking failed: {status} {data}")
    return data


def main() -> int:
    c.utf8_stdout()
    out: dict = {}
    base = {w: overbooking(n=200_000, workers=w) for w in (1, 2, 4)}
    counts = {w: [lvl["monte_carlo"]["p_overflow"] for lvl in r["levels"]] for w, r in base.items()}
    r4 = base[4]
    out["correctness"] = {
        "capacity": r4["capacity"], "no_show": r4["no_show"], "risk": r4["risk"], "n": r4["n"],
        "recommended_bookings": r4["recommended_bookings"], "all_within_4_sigma": r4["all_within_4_sigma"],
        "same_for_1_2_4_workers": counts[1] == counts[2] == counts[4],
        "wall_s": {w: r["wall_s"] for w, r in base.items()},
        "levels": [{"booked": lvl["booked"], "mc": lvl["monte_carlo"]["p_overflow"], "exact": lvl["exact"]["p_overflow"],
                    "sigma": lvl["sigma"], "expected_bumped_mc": lvl["monte_carlo"]["expected_bumped"],
                    "expected_bumped_exact": lvl["exact"]["expected_bumped"],
                    "expected_idle_exact": lvl["exact"]["expected_idle"]} for lvl in r4["levels"]],
    }
    print(f"місткість {r4['capacity']}, неявки {r4['no_show']:.0%}: рекомендовано {r4['recommended_bookings']} записів "
          f"(ризик ≤ {r4['risk']:.0%}); у межах 4σ: {r4['all_within_4_sigma']}; "
          f"1/2/4 процеси дають однакові оцінки: {out['correctness']['same_for_1_2_4_workers']}")
    for lvl in out["correctness"]["levels"]:
        print(f"  k={lvl['booked']:>2}  MC={lvl['mc']:.5f}  формула={lvl['exact']:.5f}  σ={lvl['sigma']:.5f}")

    conv = []
    for n in (20_000, 80_000, 320_000, 1_280_000):
        rel_errs, walls = [], []
        for seed in range(1, 6):  # середня похибка за 5 зерен: одна вибірка надто шумна для порядку збіжності
            r = overbooking(n=n, workers=4, seed=seed, max_extra=2)
            lvl = r["levels"][2]
            rel_errs.append(abs(lvl["monte_carlo"]["p_overflow"] - lvl["exact"]["p_overflow"]) / lvl["exact"]["p_overflow"])
            walls.append(r["wall_s"])
        conv.append({"n": n, "mean_rel_error": sum(rel_errs) / len(rel_errs), "wall_s": c.stats(walls)["median"]})
    integ = []
    for n in (1_000, 4_000, 16_000):
        r = c.compute(n=n, workers=1)
        integ.append({"n": n, "rel_error": r["relative_error"], "wall_s": r["wall_s"]})
    for prev, cur in zip(conv, conv[1:]):
        cur["ratio_vs_prev"] = prev["mean_rel_error"] / cur["mean_rel_error"]
    for prev, cur in zip(integ, integ[1:]):
        cur["ratio_vs_prev"] = prev["rel_error"] / cur["rel_error"]
    out["convergence"] = {"monte_carlo_k_plus_2": conv, "midpoint_integration": integ,
                          "expected_ratio": {"monte_carlo": 2.0, "midpoint": 16.0}}
    print("Монте-Карло, k = місткість + 2 (×4 вибірок):")
    for row in conv:
        print(f"  n={row['n']:>9}  відн. похибка={row['mean_rel_error']:.2e}  ×{row.get('ratio_vs_prev', 0):.2f}  "
              f"час={row['wall_s']:.2f} с")
    print("Інтегрування (серединні прямокутники, ×4 вузлів):")
    for row in integ:
        print(f"  n={row['n']:>9}  відн. похибка={row['rel_error']:.2e}  ×{row.get('ratio_vs_prev', 0):.1f}")
    ratios = [row["ratio_vs_prev"] for row in conv[1:]]
    out["ok"] = (r4["all_within_4_sigma"] and out["correctness"]["same_for_1_2_4_workers"]
                 and 1.4 < sum(ratios) / len(ratios) < 2.8 and all(10 < row["ratio_vs_prev"] < 20 for row in integ[1:]))
    path = c.save("DPC/results/lab2/montecarlo", "summary.json", out)
    print(f"{'OK' if out['ok'] else 'FAIL'} -> {path}")
    return 0 if out["ok"] else 1


if __name__ == "__main__":
    sys.exit(main())
