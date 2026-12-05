"""Незалежний еталон звіту (О4.3): той самий набір, без Spark - pyarrow лише читає Parquet, рахує Python.

Запускається через spark-runner як звичайний процес Python (engine "python"):
    python /jobs/reference.py --dataset /data/clinic/small --out /data/reports/reference

Звіт і еталон мають спільними лише вхідні файли й означення полів, а не код: з'єднання - словник
doctor_id → specialty, групування - словник за (doctor_id, weekday), день тижня - date.isoweekday().
Лічильники й суми - цілі числа Python (без округлення); частки й середні - одне ділення наприкінці,
загальна сума на загальну кількість. Також вимірюється частка гарячого ключа (О4.1).
"""

import argparse
import json
import time
from collections import Counter
from datetime import UTC, datetime
from pathlib import Path

import pyarrow.parquet as pq

COLUMNS = ["doctor_id", "day", "came", "late_min"]


def compute(dataset: Path) -> tuple[list[dict], dict]:
    specialty: dict[str, str] = {}
    for path in sorted((dataset / "doctors").glob("*.parquet")):
        table = pq.read_table(path, columns=["doctor_id", "specialty"]).to_pydict()
        specialty.update(zip(table["doctor_id"], table["specialty"], strict=True))

    groups: dict[tuple[str, int], list[int]] = {}  # (doctor_id, weekday) -> [visits, no_shows, attended, late_sum]
    per_doctor: Counter[str] = Counter()
    rows = unmatched = 0
    for path in sorted((dataset / "visits").glob("*.parquet")):
        for batch in pq.ParquetFile(path).iter_batches(batch_size=65536, columns=COLUMNS):
            data = batch.to_pydict()
            for doctor, day, came, late in zip(data["doctor_id"], data["day"], data["came"], data["late_min"],
                                               strict=True):
                rows += 1
                per_doctor[doctor] += 1
                if doctor not in specialty:  # внутрішнє з'єднання: без пари в довіднику рядок не входить
                    unmatched += 1
                    continue
                g = groups.setdefault((doctor, day.isoweekday()), [0, 0, 0, 0])
                g[0] += 1
                if came:
                    g[2] += 1
                    g[3] += late or 0
                else:
                    g[1] += 1

    result = [
        {
            "doctor_id": doctor, "specialty": specialty[doctor], "weekday": weekday,
            "visits": visits, "no_shows": no_shows, "attended": attended, "late_sum": late_sum,
            "no_show_share": no_shows / visits,
            "avg_late_min": late_sum / attended if attended else None,
        }
        for (doctor, weekday), (visits, no_shows, attended, late_sum) in sorted(groups.items())
    ]
    hot, hot_rows = per_doctor.most_common(1)[0]
    stats = {"rows": rows, "unmatched_rows": unmatched, "doctors": len(per_doctor),
             "hot_key": hot, "hot_rows": hot_rows, "hot_share": round(hot_rows / rows, 6)}
    return result, stats


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--dataset", required=True)
    parser.add_argument("--out", required=True)
    args = parser.parse_args()

    dataset, out = Path(args.dataset), Path(args.out)
    manifest = json.loads((dataset / "manifest.json").read_text(encoding="utf-8"))
    started = time.monotonic()
    rows, stats = compute(dataset)
    body = {
        "dataset": manifest["name"],
        "dataset_id": manifest["id"],
        "engine": "python + pyarrow (без Spark)",
        "seconds": round(time.monotonic() - started, 2),
        "computed_at": datetime.now(UTC).isoformat(timespec="milliseconds").replace("+00:00", "Z"),
        "stats": stats,
        "rows": rows,
    }
    out.mkdir(parents=True, exist_ok=True)
    tmp = out / f".{manifest['name']}.json.tmp"
    tmp.write_text(json.dumps(body, ensure_ascii=False), encoding="utf-8")
    tmp.replace(out / f"{manifest['name']}.json")
    print(f"reference {manifest['name']}: {len(rows)} groups, {stats['rows']} rows, {body['seconds']} s")


if __name__ == "__main__":
    main()
