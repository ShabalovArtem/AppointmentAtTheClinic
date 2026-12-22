"""Вплив одного фактора: кількість частин даних (DPC Д4.4).

Набір big (10^7 рядків, doc-1 - 35 %), shuffle join без усунення перекосу; решта параметрів незмінна.
Змінюється лише spark.sql.shuffle.partitions: 4, 16, 64, 256, 1024. На кластері 4 ядра, ключів лікарів - 200.

Передбачення (до запуску):
  1. Найбільша частина майже не зменшується: усі рядки doc-1 (≈ 3,5 млн) в одній частині за будь-якої їх кількості.
     Від 4 до 1024 частин максимум падає лише з ≈ 5 млн до ≈ 3,5 млн.
  2. Більше частин не прискорює: найдовша задача задає межу. Час має форму «U» з пологим дном 16-64.
  3. Після 200 частин більшість порожня (ключів лише 200), але кожна - окрема задача з накладними витратами
     5-10 мс: 1024 частини помітно повільніші за 64.
  4. Результат від кількості частин не залежить: завжди дорівнює еталону.

Об'єднання малих частин (AQE coalescePartitions) вимкнено: інакше Spark зводить і 64, і 1024 частини до 10-12 задач,
і змінюється вже не один фактор. Такий прогін збережено для порівняння: with-coalesce.json (--coalesce).
Різницю в часі визнано лише тоді, коли діапазони вимірів не перекриваються.

Варіанти чергуються в --rounds проходах, у підсумку медіани; перший прохід - прогрів, до медіан не входить.
Із кореня проєкту:  python DPC/experiments/lab4/partitions.py
"""

import argparse
import json
import statistics
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent))
import lab4common as c  # noqa: E402

PARTITIONS = (4, 16, 64, 256, 1024)


def measure(dataset: str, partitions: int, coalesce: bool, reference_rows: list[dict]) -> dict:
    started = c.refresh({"dataset": dataset, "join": "shuffle", "skew": "none", "partitions": partitions,
                         "coalesce": coalesce})
    report = c.wait_report(started["run"])
    metrics = json.loads(c.run_file(report["published"]["run"], "metrics.json"))
    stage = c.skew_stage(metrics)
    return {"partitions": partitions, "state": report["state"], "seconds": report["published"]["seconds"],
            "equals_reference": c.compare(report["rows"], reference_rows)["ok"], "tasks": stage["tasks"],
            "stage_ms": stage["duration_ms"], "task_ms_max": stage["task_run_ms_max"],
            "records_max": stage["records_max"], "records_median": stage["records_median"],
            "tasks_total": sum(s["tasks"] for s in metrics["stages"])}


def main() -> int:
    c.utf8_stdout()
    ap = argparse.ArgumentParser()
    ap.add_argument("--dataset", default="big")
    ap.add_argument("--coalesce", action="store_true", help="лишити об'єднання частин AQE")
    ap.add_argument("--rounds", type=int, default=4)
    ap.add_argument("--out", default="DPC/results/lab4/partitions")
    args = ap.parse_args()
    ref = c.reference(args.dataset)
    runs: list[dict] = []
    for rnd in range(args.rounds):
        for n in PARTITIONS if rnd % 2 == 0 else reversed(PARTITIONS):  # дрейф машини не збігається з фактором
            item = {"round": rnd, **measure(args.dataset, n, args.coalesce, ref["rows"])}
            runs.append(item)
            print(json.dumps(item), flush=True)

    fields = ("seconds", "stage_ms", "task_ms_max", "records_max", "records_median", "tasks", "tasks_total")
    summary = {}
    for n in PARTITIONS:
        mine = [r for r in runs if r["partitions"] == n and r["round"] > 0]
        summary[n] = {f: statistics.median(r[f] for r in mine) for f in fields}
        summary[n]["seconds_range"] = [min(r["seconds"] for r in mine), max(r["seconds"] for r in mine)]
    best = min(PARTITIONS, key=lambda n: summary[n]["seconds"])

    def slower(a: int, b: int) -> bool:
        return summary[a]["seconds_range"][0] > summary[b]["seconds_range"][1]

    predictions = {
        "largest_partition_keeps_hot_key": summary[1024]["records_max"] >= 0.95 * ref["stats"]["hot_share"] * ref["stats"]["rows"],
        "4_and_1024_slower_than_best_of_16_64": best in (16, 64) and slower(4, best) and slower(1024, best),
        "1024_slower_than_64": slower(1024, 64),
        "most_of_1024_are_empty": summary[1024]["records_median"] == 0,
        "equals_reference": all(r["equals_reference"] for r in runs),
    }
    path = c.save(args.out, "summary.json", {"dataset": args.dataset, "rows": ref["stats"]["rows"],
                                             "hot_share": ref["stats"]["hot_share"], "rounds": args.rounds,
                                             "coalesce": args.coalesce, "best": best,
                                             "predictions": predictions, "summary": summary, "runs": runs})
    print(json.dumps({"summary": summary, "predictions": predictions}, ensure_ascii=False, indent=1))
    print(f"\n→ {path}")
    return 0 if predictions["equals_reference"] else 1  # хибне передбачення - результат досліду, а не помилка


if __name__ == "__main__":
    sys.exit(main())
