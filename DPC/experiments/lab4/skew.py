"""О4.4, Д4.1, Д4.2: план виконання, перекіс гарячого ключа й способи його зменшити.

Набір big (10^7 рядків, лікар doc-1 - 35 % рядків), однакові параметри (64 частини, розмір частини 8m);
змінюється лише спосіб з'єднання й усунення перекосу:
  base      shuffle + none   SortMergeJoin за doctor_id: усі рядки doc-1 в одній частині
  aqe       shuffle + aqe    AQE ділить перекошену частину на кілька задач (skewJoin, О4.4/Д4.1)
  salt      shuffle + salt   ключ (doctor_id, salt), сіль 0..7; рядок довідника повторено 8 разів (Д4.1)
  broadcast broadcast        довідник (200 рядків) розсилається, перетасування історії немає (Д4.2)

Очікування (сформульовано до запуску):
  base: на стадії з'єднання найбільша задача читає ≈ 0,35·10^7 + частка звичайних ключів ≈ 3,6 млн записів,
        медіана ≈ 0,6 млн - відношення max/median ≈ 6; найдовша задача визначає тривалість стадії.
  aqe:  перекошена частина ділиться на частини ≈ 8m - max/median записів ≈ 1-2, стадія коротша.
  salt: гарячий ключ розходиться на 8 частин по ≈ 0,44 млн - max/median ≈ 2; додається Exchange після
        часткової агрегації (сіль не входить у ключ групування), але туди йде вже ≈ 1 400·8 рядків.
  broadcast: стадії з'єднання з перетасуванням немає; найшвидший варіант, перекосу на з'єднанні немає.
  Усі варіанти дорівнюють еталону. На 4 ядрах виграш обмежений: перекошена задача ≈ 2-3 с.

Кожен варіант виконується --rounds разів; у підсумку медіани. Плани зберігаються поруч із summary.json.
Із кореня проєкту:  python DPC/experiments/lab4/skew.py --rounds 3
"""

import argparse
import json
import statistics
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent))
import lab4common as c  # noqa: E402

VARIANTS = {
    "base": {"join": "shuffle", "skew": "none"},
    "aqe": {"join": "shuffle", "skew": "aqe"},
    "salt": {"join": "shuffle", "skew": "salt"},
    "broadcast": {"join": "broadcast", "skew": "none"},
}


def main() -> int:
    c.utf8_stdout()
    ap = argparse.ArgumentParser()
    ap.add_argument("--dataset", default="big")
    ap.add_argument("--rounds", type=int, default=3)
    ap.add_argument("--out", default="DPC/results/lab4/skew")
    args = ap.parse_args()

    ref = c.reference(args.dataset)
    runs: dict[str, list[dict]] = {name: [] for name in VARIANTS}
    plans: dict[str, str] = {}
    for rnd in range(args.rounds):
        for name, params in VARIANTS.items():  # чергування варіантів: фонові зміни діють на всі однаково
            started = c.refresh({"dataset": args.dataset, **params})
            report = c.wait_report(started["run"])
            run = report["published"]["run"]
            metrics = json.loads(c.run_file(run, "metrics.json"))
            cmp = c.compare(report["rows"], ref["rows"])
            plans[name] = c.run_file(run, "plan-final.txt")
            item = {"round": rnd + 1, "run": run, "state": report["state"], "seconds": report["published"]["seconds"],
                    "equals_reference": cmp["ok"], "skew_stage": c.skew_stage(metrics),
                    "stages": len(metrics["stages"])}
            runs[name].append(item)
            print(f"{rnd + 1} {name:9} {item['seconds']:6.2f} s  ref={cmp['ok']}  {item['skew_stage']}")

    summary = {}
    for name, items in runs.items():
        stages = [i["skew_stage"] for i in items if i["skew_stage"]]
        med = lambda key: statistics.median(s[key] for s in stages) if stages else None  # noqa: E731
        plan = plans[name]
        summary[name] = {
            **VARIANTS[name],
            "seconds_median": statistics.median(i["seconds"] for i in items),
            "all_equal_reference": all(i["equals_reference"] for i in items),
            "join_stage_ms_median": med("duration_ms"),
            "task_ms_median": med("task_run_ms_median"), "task_ms_max": med("task_run_ms_max"),
            "records_median": med("records_median"), "records_max": med("records_max"),
            "records_max_to_median": med("records_max_to_median"),
            "plan": {"exchanges": plan.count("Exchange ("), "join": next(
                (op for op in ("SortMergeJoin(skew=true)", "SortMergeJoin", "BroadcastHashJoin") if op in plan), None),
                "partial_aggregate": "HashAggregate" in plan, "skewed_read": "skewed" in plan},
        }
        c.save_text(args.out, f"plan-{name}.txt", plan)

    ok = all(v["all_equal_reference"] for v in summary.values())
    path = c.save(args.out, "summary.json", {"dataset": args.dataset, "rows": ref["stats"]["rows"],
                                             "hot_share": ref["stats"]["hot_share"], "rounds": args.rounds,
                                             "ok": ok, "summary": summary, "runs": runs})
    print(json.dumps(summary, ensure_ascii=False, indent=1))
    print(f"\n→ {path}")
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
