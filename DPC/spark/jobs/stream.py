"""ЛР5 (DPC): потік arrivals → фіксовані вікна 30 хв за часом події → фіналізовані вікна в PostgreSQL.

Картка C02: ключ - doctor_id; показник - кількість прибуттів із late_min > 0; понад 3 таких прибуття за вікно -
сигнал затримок прийому. Вікна [початок, кінець): подія точно на межі належить наступному вікну.

  Kafka (arrivals) → from_json → withWatermark(event_time, WATERMARK_MINUTES)
      → dropDuplicatesWithinWatermark(event_id)        О5.1, вимикається DEDUP=off
      → groupBy(window 30 хв, doctor_id): arrivals, late_arrivals
      → append: лише вікна, кінець яких ≤ watermark       О5.2
      → foreachBatch: облік batch_id + upsert вікон в одній транзакції   О5.4

Службова подія tick (doctor_id = "tick") нічого не означає предметно: вона лише просуває watermark, щоб
закрити останні вікна скінченного набору. Її вікно приймач не записує (і воно ніколи не закривається).

Параметри (змінні середовища): STREAM_QUERY (main) - ім'я запиту й каталог checkpoint; EVENTS_TOPIC;
WINDOW_MINUTES (30); WATERMARK_MINUTES (10); DEDUP (on); SINK (idempotent | naive - лише для досліду О5.4);
MAX_OFFSETS_PER_TRIGGER (0 - без межі); STATE_PARTITIONS (4). Той самий STREAM_QUERY з іншими параметрами не запускається:
стан у checkpoint належить старому запиту.

Відновлення (О5.4): docker compose kill stream && docker compose up -d stream - той самий checkpoint.
"""

import json
import os
from pathlib import Path

import psycopg
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.streaming import StreamingQueryListener
from pyspark.sql.types import IntegerType, StringType, StructField, StructType

QUERY = os.environ.get("STREAM_QUERY", "main")
TOPIC = os.environ.get("EVENTS_TOPIC", "arrivals")
WINDOW_MINUTES = int(os.environ.get("WINDOW_MINUTES", "30"))
WATERMARK_MINUTES = int(os.environ.get("WATERMARK_MINUTES", "10"))
DEDUP = os.environ.get("DEDUP", "on") == "on"
SINK = os.environ.get("SINK", "idempotent")
MAX_OFFSETS = int(os.environ.get("MAX_OFFSETS_PER_TRIGGER", "0"))
# Частини стану (spark.sql.shuffle.partitions): типові 200 дають ~11 с на пакет для десятків ключів.
# Число фіксується в checkpoint - змінювати лише разом із новим STREAM_QUERY.
STATE_PARTITIONS = int(os.environ.get("STATE_PARTITIONS", "4"))
SIGNAL_THRESHOLD = 3  # картка: «понад три такі прибуття»
TICK = "tick"
CHECKPOINT = f"/data/checkpoints/{QUERY}"
DATABASE_URL = os.environ["DATABASE_URL"]

SCHEMA = StructType(
    [
        StructField("event_id", StringType()),
        StructField("visit_id", StringType()),
        StructField("doctor_id", StringType()),
        StructField("late_min", IntegerType()),
        StructField("event_time", StringType()),  # ISO 8601 UTC з мілісекундами й Z
    ]
)


def log(event: str, **fields) -> None:
    print(json.dumps({"event": event, "query": QUERY, **fields}, default=str), flush=True)


def fault(place: str) -> None:
    """Протокол керованих відмов комплекту: FAULTS=on і файл /faults/<place> - процес забирає файл і падає."""
    if os.environ.get("FAULTS") != "on":
        return
    try:
        (Path("/faults") / place).unlink()
    except FileNotFoundError:
        return
    log("fault.hit", place=place)
    os._exit(1)


# ------------------------------------------------------------------------------------- обчислення


def arrivals_windows(raw: DataFrame) -> DataFrame:
    events = (
        raw.select(F.from_json(F.col("value").cast("string"), SCHEMA).alias("e"))
        .select("e.*")
        .withColumn("event_time", F.to_timestamp("event_time"))
        .where(F.col("event_id").isNotNull() & F.col("doctor_id").isNotNull() & F.col("event_time").isNotNull())
        .withWatermark("event_time", f"{WATERMARK_MINUTES} minutes")
    )
    if DEDUP:
        # Ідентифікатор пам'ятається, доки watermark не пройде event_time + затримку: стан обмежений,
        # але дублікат, що прийшов пізніше за цей горизонт, пройде як нова подія.
        events = events.dropDuplicatesWithinWatermark(["event_id"])

    return (
        events.groupBy(F.window("event_time", f"{WINDOW_MINUTES} minutes").alias("w"), "doctor_id")
        .agg(
            F.count("*").alias("arrivals"),
            F.count(F.when(F.col("late_min") > 0, True)).alias("late_arrivals"),
        )
        .select("doctor_id", F.col("w.start").alias("window_start"), F.col("w.end").alias("window_end"),
                "arrivals", "late_arrivals")
    )


# ------------------------------------------------------------------------------------------ приймач

UPSERT = {
    # Повтор пакета записує ті самі значення за тим самим ключем - результат не змінюється.
    "idempotent": """
        INSERT INTO arrival_window (query, doctor_id, window_start, window_end, arrivals, late_arrivals, batch_id)
        VALUES (%s, %s, %s, %s, %s, %s, %s)
        ON CONFLICT (query, doctor_id, window_start) DO UPDATE
          SET arrivals = EXCLUDED.arrivals, late_arrivals = EXCLUDED.late_arrivals""",
    # Типова помилка для порівняння (О5.4): «додати до підсумку» - повтор пакета подвоює вікна.
    "naive": """
        INSERT INTO arrival_window (query, doctor_id, window_start, window_end, arrivals, late_arrivals, batch_id)
        VALUES (%s, %s, %s, %s, %s, %s, %s)
        ON CONFLICT (query, doctor_id, window_start) DO UPDATE
          SET arrivals = arrival_window.arrivals + EXCLUDED.arrivals,
              late_arrivals = arrival_window.late_arrivals + EXCLUDED.late_arrivals""",
}


def write_batch(batch: DataFrame, batch_id: int) -> None:
    """foreachBatch: у режимі append сюди приходять лише фіналізовані вікна - десятки рядків, тому collect.

    Spark фіксує пакет у commits/<batch_id> лише ПІСЛЯ повернення з цієї функції. Відмова між COMMIT бази й
    цим записом означає повторне виконання пакета з тим самим batch_id і тими самими offsets. Облік
    stream_batch розпізнає повтор у тій самій транзакції, що й запис вікон.
    """
    rows = [r for r in batch.collect() if r.doctor_id != TICK]
    with psycopg.connect(DATABASE_URL) as conn, conn.transaction():
        first = conn.execute(
            "INSERT INTO stream_batch (query, batch_id, rows) VALUES (%s, %s, %s) "
            "ON CONFLICT DO NOTHING RETURNING batch_id",
            (QUERY, batch_id, len(rows)),
        ).fetchone()
        if first is None:
            conn.execute(
                "UPDATE stream_batch SET replays = replays + 1, replayed_at = now() WHERE query = %s AND batch_id = %s",
                (QUERY, batch_id),
            )
            log("batch.replayed", batch_id=batch_id, rows=len(rows), sink=SINK)
            if SINK == "idempotent":
                return  # уже записано тією самою транзакцією, що й облік

        with conn.cursor() as cur:
            cur.executemany(
                UPSERT[SINK],
                [(QUERY, r.doctor_id, r.window_start, r.window_end, r.arrivals, r.late_arrivals, batch_id)
                 for r in rows],
            )

    if rows:
        log("batch.written", batch_id=batch_id, windows=len(rows))
        fault("stream_after_sink_before_commit")  # О5.4: запис у базі є, commits/<batch_id> - ще ні


# ------------------------------------------------------------------------------- облік і прогрес


def register(conn: psycopg.Connection) -> None:
    """Запит із тим самим ім'ям мусить мати ті самі параметри: інакше стан checkpoint означає інше."""
    params = (TOPIC, WINDOW_MINUTES, WATERMARK_MINUTES, DEDUP, SINK, SIGNAL_THRESHOLD)
    row = conn.execute(
        "SELECT topic, window_minutes, watermark_minutes, dedup, sink, signal_threshold FROM stream_query "
        "WHERE name = %s",
        (QUERY,),
    ).fetchone()
    if row is None:
        conn.execute(
            "INSERT INTO stream_query (name, topic, window_minutes, watermark_minutes, dedup, sink, signal_threshold) "
            "VALUES (%s, %s, %s, %s, %s, %s, %s)",
            (QUERY, *params),
        )
    elif tuple(row) != params:
        raise SystemExit(f"query {QUERY!r} was started with {row}, now {params}: choose a new STREAM_QUERY")
    elif not (Path(CHECKPOINT) / "metadata").exists() and conn.execute(
            "SELECT 1 FROM stream_batch WHERE query = %s LIMIT 1", (QUERY,)).fetchone():
        # Новий checkpoint почне batch_id з 0, і облік прийняв би нові пакети за «повтори» старих.
        raise SystemExit(f"query {QUERY!r} has written batches but its checkpoint {CHECKPOINT} is gone: "
                         "this is a new pass, not a recovery - choose a new STREAM_QUERY")
    else:
        conn.execute("UPDATE stream_query SET starts = starts + 1, started_at = now() WHERE name = %s", (QUERY,))


class Progress(StreamingQueryListener):
    """Прогрес кожного мікропакета, зокрема порожніх (no-data), що закривають вікна за новим watermark."""

    def __init__(self) -> None:
        self.conn = psycopg.connect(DATABASE_URL, autocommit=True)

    def onQueryStarted(self, event) -> None:
        log("stream.started", run_id=str(event.runId), topic=TOPIC, watermark_minutes=WATERMARK_MINUTES,
            dedup=DEDUP, sink=SINK)

    def onQueryProgress(self, event) -> None:
        p = event.progress
        event_time = p.eventTime or {}
        watermark = event_time.get("watermark")
        operators = p.stateOperators or []
        self.conn.execute(
            "INSERT INTO stream_progress (query, run_id, batch_id, input_rows, watermark, max_event_time, "
            "dropped_by_watermark, state_rows, duration_ms) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s) "
            "ON CONFLICT DO NOTHING",
            (QUERY, str(p.runId), p.batchId, p.numInputRows,
             None if watermark in (None, "1970-01-01T00:00:00.000Z") else watermark,
             event_time.get("max"),
             sum(op.numRowsDroppedByWatermark for op in operators),
             json.dumps({op.operatorName: op.numRowsTotal for op in operators}),
             (p.durationMs or {}).get("triggerExecution")),
        )

    def onQueryIdle(self, event) -> None:
        pass

    def onQueryTerminated(self, event) -> None:
        log("stream.terminated", exception=event.exception)


def main() -> None:
    with psycopg.connect(DATABASE_URL) as conn:
        register(conn)

    spark = (
        SparkSession.builder.appName(f"stream-{QUERY}")
        .config("spark.sql.shuffle.partitions", STATE_PARTITIONS)
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")  # прогрес пише Progress у stream_progress
    spark.streams.addListener(Progress())

    reader = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", os.environ.get("KAFKA_BOOTSTRAP", "kafka:9092"))
        .option("subscribe", TOPIC)
        .option("startingOffsets", "earliest")  # лише для нового checkpoint; далі - offsets із checkpoint
        .option("failOnDataLoss", "true")
    )
    if MAX_OFFSETS:
        reader = reader.option("maxOffsetsPerTrigger", MAX_OFFSETS)

    query = (
        arrivals_windows(reader.load())
        .writeStream.outputMode("append")
        .option("checkpointLocation", CHECKPOINT)
        .foreachBatch(write_batch)
        .start()
    )
    query.awaitTermination()


if __name__ == "__main__":
    main()
