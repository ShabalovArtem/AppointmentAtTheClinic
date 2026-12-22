"""Пакетний звіт C02 (О4.2): частка неявок за лікарями й днями тижня.

visits (історія, Parquet) ⋈ doctors (довідник) за doctor_id → groupBy(doctor_id, specialty, weekday):
    visits, no_shows, attended, late_sum            - цілі, збігаються з еталоном точно;
    no_show_share = no_shows / visits                - з допуском;
    avg_late_min  = late_sum / attended              - через загальну суму й кількість (О4.3).
weekday - ISO: 1 - понеділок … 7 - неділя. Гарячий ключ - лікар doc-1 (35 % рядків).

api запускає задачу через spark-runner (POST /v1/reports/main/refresh):
    report.py --dataset /data/clinic/small --out /data/reports/main --run {run}
              [--join auto|broadcast|shuffle] [--skew none|aqe|salt] [--salt-buckets 8]
              [--partitions 64] [--no-coalesce] [--split-size 8m]

Публікація (Д4.3): результат пишеться в новий каталог runs/<run>/, і лише потім файл-вказівник
CURRENT атомарно (os.replace) замінюється на <run>. Читач бачить або старий, або новий звіт цілком.
У каталозі запуску: rows/ (JSON Lines від виконавців), plan-initial.txt і plan-final.txt (О4.4),
metrics.json (стадії й задачі з REST API координатора), meta.json.
"""

import argparse
import json
import shutil
import time
import urllib.request
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

KEEP_RUNS = 30


def session(args: argparse.Namespace) -> SparkSession:
    builder = (
        SparkSession.builder.appName(f"report {Path(args.dataset).name} join={args.join} skew={args.skew}")
        .config("spark.sql.adaptive.enabled", "true")
        .config("spark.sql.shuffle.partitions", str(args.partitions))
        .config("spark.sql.adaptive.coalescePartitions.enabled", str(args.coalesce).lower())
        # однаковий розмір частини для всіх варіантів: від нього залежать і злиття, і поділ частин AQE
        .config("spark.sql.adaptive.advisoryPartitionSizeInBytes", args.split_size)
        .config("spark.sql.adaptive.skewJoin.skewedPartitionThresholdInBytes", args.split_size)
        .config("spark.sql.adaptive.skewJoin.enabled", str(args.skew == "aqe").lower())
        # агрегування за (doctor_id, …) спирається на розподіл з'єднання за doctor_id; поділ перекошеної
        # частини цей розподіл ламає, і без примусу AQE відмовляється від поділу, щоб не додавати Exchange
        .config("spark.sql.adaptive.forceOptimizeSkewedJoin", str(args.skew == "aqe").lower())
    )
    if args.join == "shuffle":  # Д4.2: заборонити розсилання й статичне, й адаптивне
        builder = builder.config("spark.sql.autoBroadcastJoinThreshold", "-1").config(
            "spark.sql.adaptive.autoBroadcastJoinThreshold", "-1"
        )
    return builder.getOrCreate()


def build(visits: DataFrame, doctors: DataFrame, join: str, skew: str, salt_buckets: int) -> DataFrame:
    facts = visits.select(
        "visit_id", "doctor_id", (F.weekday("day") + 1).alias("weekday"), "came", "late_min"
    )
    dim = doctors.select("doctor_id", "specialty")
    keys = ["doctor_id"]

    if skew == "salt":
        # сіль - детермінована частина ключа; кожен рядок довідника повторено для КОЖНОГО значення солі,
        # інакше рядки історії з сіллю k не знайдуть пари
        facts = facts.withColumn("salt", F.pmod(F.xxhash64("visit_id"), F.lit(salt_buckets)).cast("int"))
        dim = dim.withColumn("salt", F.explode(F.sequence(F.lit(0), F.lit(salt_buckets - 1))))
        keys.append("salt")

    if join == "broadcast":
        dim = F.broadcast(dim)
    elif join == "shuffle":
        dim = dim.hint("shuffle_merge")

    joined = facts.join(dim, keys, "inner")
    grouped = joined.groupBy("doctor_id", "specialty", "weekday").agg(
        F.count(F.lit(1)).alias("visits"),
        F.count(F.when(~F.col("came"), 1)).alias("no_shows"),
        F.count(F.when(F.col("came"), 1)).alias("attended"),
        F.coalesce(F.sum("late_min"), F.lit(0)).cast("long").alias("late_sum"),
    )
    return grouped.select(
        "doctor_id", "specialty", "weekday", "visits", "no_shows", "attended", "late_sum",
        (F.col("no_shows") / F.col("visits")).alias("no_show_share"),
        F.when(F.col("attended") > 0, F.col("late_sum") / F.col("attended")).alias("avg_late_min"),
    )


# ----------------------------------------------------------------------- метрики з REST API координатора


def _get(url: str) -> Any:
    with urllib.request.urlopen(url, timeout=10) as response:
        return json.loads(response.read())


def _ms(stamp: str | None) -> float | None:
    if not stamp:
        return None
    return datetime.strptime(stamp.replace("GMT", "+0000"), "%Y-%m-%dT%H:%M:%S.%f%z").timestamp() * 1000


def _quantiles(dist: dict[str, Any], *path: str) -> list[float] | None:
    value: Any = dist
    for key in path:
        value = value.get(key) if isinstance(value, dict) else None
    return [round(v, 1) for v in value] if isinstance(value, list) else None


def collect_metrics(spark: SparkSession) -> dict[str, Any]:
    """Стадії (тривалість, задачі, квантилі часу й прочитаних записів), виконавці й фінальний план."""
    base = f"{spark.sparkContext.uiWebUrl}/api/v1/applications/{spark.sparkContext.applicationId}"
    quantiles = "0.0,0.25,0.5,0.75,1.0"
    stages = []
    for stage in _get(f"{base}/stages?withSummaries=true&quantiles={quantiles}"):
        dist = stage.get("taskMetricsDistributions") or {}
        started, finished = _ms(stage.get("submissionTime")), _ms(stage.get("completionTime"))
        stages.append({
            "stage": stage["stageId"],
            "attempt": stage["attemptId"],
            "status": stage["status"],
            "name": stage["name"].split(" at ")[0],
            "tasks": stage["numTasks"],
            "failed_tasks": stage.get("numFailedTasks", 0),
            "killed_tasks": stage.get("numKilledTasks", 0),
            "duration_ms": round(finished - started) if started and finished else None,
            "input_records": stage.get("inputRecords", 0),
            "shuffle_read_records": stage.get("shuffleReadRecords", 0),
            "shuffle_write_records": stage.get("shuffleWriteRecords", 0),
            "quantiles": [0.0, 0.25, 0.5, 0.75, 1.0],
            "task_run_ms": _quantiles(dist, "executorRunTime"),
            "task_shuffle_read_records": _quantiles(dist, "shuffleReadMetrics", "readRecords"),
            "failure": stage.get("failureReason"),
        })
    stages.sort(key=lambda s: (s["stage"], s["attempt"]))

    executors = [
        {"id": e["id"], "host": e["hostPort"], "active": e["isActive"], "tasks": e["totalTasks"],
         "failed_tasks": e["failedTasks"], "removed_reason": e.get("removeReason")}
        for e in _get(f"{base}/allexecutors") if e["id"] != "driver"
    ]
    sql = _get(f"{base}/sql?details=true&planDescription=true&offset=0&length=1000")
    final_plan = max(sql, key=lambda e: e["id"])["planDescription"] if sql else ""
    return {"stages": stages, "executors": executors, "final_plan": final_plan}


# ------------------------------------------------------------------------------------------- запуск


def publish(out: Path, run: str) -> None:
    """Д4.3: вказівник CURRENT замінюється атомарно; старі запуски понад KEEP_RUNS видаляються."""
    tmp = out / f".CURRENT-{run}"
    tmp.write_text(run, encoding="utf-8")
    tmp.replace(out / "CURRENT")
    runs = sorted((p for p in (out / "runs").iterdir() if p.is_dir()), key=lambda p: p.name)
    for old in runs[:-KEEP_RUNS]:
        shutil.rmtree(old, ignore_errors=True)


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser()
    parser.add_argument("--dataset", required=True, help="каталог набору з visits/, doctors/, manifest.json")
    parser.add_argument("--out", required=True, help="корінь звіту: runs/<run>/ і вказівник CURRENT")
    parser.add_argument("--run", required=True)
    parser.add_argument("--join", choices=["auto", "broadcast", "shuffle"], default="auto")
    parser.add_argument("--skew", choices=["none", "aqe", "salt"], default="none")
    parser.add_argument("--salt-buckets", type=int, default=8)
    parser.add_argument("--partitions", type=int, default=64)
    parser.add_argument("--no-coalesce", dest="coalesce", action="store_false")  # Д4.4: AQE не об'єднує малі частини
    parser.add_argument("--split-size", default="8m")
    return parser.parse_args()


def _write_json(path: Path, value: dict) -> None:
    path.write_text(json.dumps(value, ensure_ascii=False, indent=2), encoding="utf-8")


def _initial_plan(spark: SparkSession, report: DataFrame) -> str:
    return report._jdf.queryExecution().explainString(  # noqa: SLF001 - формат «formatted» без друку в stdout
        spark._jvm.org.apache.spark.sql.execution.ExplainMode.fromString("formatted")  # noqa: SLF001
    )


def _meta(args: argparse.Namespace, spark: SparkSession, manifest: dict, seconds: float) -> dict:
    return {
        "run": args.run,
        "app_id": spark.sparkContext.applicationId,
        "dataset": manifest["name"],
        "dataset_id": manifest["id"],
        "params": {"join": args.join, "skew": args.skew, "salt_buckets": args.salt_buckets,
                   "partitions": args.partitions, "coalesce": args.coalesce, "split_size": args.split_size},
        "seconds": seconds,
        "generated_at": datetime.now(UTC).isoformat(timespec="milliseconds").replace("+00:00", "Z"),
    }


def main() -> None:
    args = parse_args()
    dataset, out = Path(args.dataset), Path(args.out)
    manifest = json.loads((dataset / "manifest.json").read_text(encoding="utf-8"))
    run_dir = out / "runs" / args.run
    run_dir.mkdir(parents=True)

    spark = session(args)
    report = build(
        spark.read.parquet(str(dataset / "visits")), spark.read.parquet(str(dataset / "doctors")),
        args.join, args.skew, args.salt_buckets,
    )
    (run_dir / "plan-initial.txt").write_text(_initial_plan(spark, report), encoding="utf-8")

    started = time.monotonic()
    report.write.mode("error").json(str(run_dir / "rows"))  # пишуть виконавці; координатор нічого не збирає
    seconds = round(time.monotonic() - started, 2)

    metrics = collect_metrics(spark)
    (run_dir / "plan-final.txt").write_text(metrics.pop("final_plan"), encoding="utf-8")
    _write_json(run_dir / "metrics.json", metrics)
    _write_json(run_dir / "meta.json", _meta(args, spark, manifest, seconds))
    spark.stop()

    publish(out, args.run)
    print(f"report {args.run} published: {seconds} s")


if __name__ == "__main__":
    main()
