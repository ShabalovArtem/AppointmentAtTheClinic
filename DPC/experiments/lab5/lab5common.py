"""Спільне для дослідів DPC ЛР5: топіки, подавання подій, запуск потокової задачі, прогрес, панель.

Кожен дослід створює власний топік і запит (STREAM_QUERY = ім'я топіка), тож має свій checkpoint і свої рядки
в базі й не залежить від попередніх запусків. Наприкінці відновлюється типовий запит main (restore_main).
Події подаються з хоста в localhost:9095 (confluent-kafka); ключ повідомлення - doctor_id.
"""

import json
import sys
import time
from collections.abc import Callable, Iterable
from pathlib import Path
from typing import Any

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "lab3"))
from lab3common import ROOT, call, compose, psql, save, utf8_stdout  # noqa: E402, F401

GENERATOR = ROOT / "DPC" / "tools" / "generator"
SPEC = GENERATOR / "arrivals.spec.json"
KAFKA = "localhost:9095"
Cell = tuple[str, str]  # (doctor_id, window_start)


# ------------------------------------------------------------------------------------- події


def generate(scenario: str) -> list[dict]:
    """Події сценарію генератора комплекту (tools/generator/generate_events.py) зі специфікації C02."""
    sys.path.insert(0, str(GENERATOR))
    from columns import load_extensions
    from generate_events import generate as make

    spec = json.loads(SPEC.read_text(encoding="utf-8"))
    events, _stats = make(spec, scenario, load_extensions(GENERATOR / "arrivals_columns.py"))
    return events


def new_name(prefix: str) -> str:
    return f"{prefix}-{time.strftime('%m%d-%H%M%S')}"


def create_topic(name: str, partitions: int = 1) -> None:
    compose("exec", "-T", "kafka", "/opt/kafka/bin/kafka-topics.sh", "--bootstrap-server", "localhost:9092",
            "--create", "--if-not-exists", "--topic", name, "--partitions", str(partitions), "--replication-factor", "1")


class Feed:
    """Продюсер з підтвердженням кожного повідомлення: send() повертається, коли брокер прийняв усе."""

    def __init__(self, topic: str) -> None:
        from confluent_kafka import Producer

        self.topic = topic
        self.producer = Producer({"bootstrap.servers": KAFKA, "acks": "all", "enable.idempotence": True})
        self.sent = 0

    def send(self, events: Iterable[dict]) -> float:
        errors: list[str] = []
        for e in events:
            self.producer.produce(self.topic, key=e["doctor_id"], value=json.dumps(e),
                                  on_delivery=lambda err, _m: err and errors.append(str(err)))
            self.sent += 1
        if self.producer.flush(30) or errors:
            raise SystemExit(f"kafka: not delivered: {errors[:3]}")
        return time.monotonic()


# ------------------------------------------------------------------------------- потокова задача


def stream_env(query: str, topic: str, watermark: int = 10, dedup: bool = True, sink: str = "idempotent",
               max_offsets: int = 0, **profile: str) -> dict[str, str]:
    """profile - STREAM_PROFILE і параметри профілю (Д5.1, Д5.2); типово фіксоване вікно."""
    return {"STREAM_QUERY": query, "EVENTS_TOPIC": topic, "WATERMARK_MINUTES": str(watermark),
            "DEDUP": "on" if dedup else "off", "SINK": sink, "MAX_OFFSETS_PER_TRIGGER": str(max_offsets), **profile}


def start_stream(env: dict[str, str], recreate: bool = True, timeout: float = 180) -> None:
    """Запускає (або перезапускає з тим самим checkpoint) задачу й чекає першого мікропакета нового процесу."""
    compose("up", "-d", "--no-deps", *(["--force-recreate"] if recreate else []), "stream", env=env)
    wait_new_run(env["STREAM_QUERY"], len(runs(env["STREAM_QUERY"])), timeout)


def wait_new_run(name: str, known: int, timeout: float = 180) -> dict:
    """Новий процес задачі виконав перший мікропакет (після запуску чи перезапуску з checkpoint)."""
    return wait_until(lambda: len(r := runs(name)) > known and r[-1], timeout, f"new run of {name}", every=1)


def restore_main() -> None:
    """Типовий запит main на топіку arrivals (параметри з DPC/.env)."""
    compose("up", "-d", "--no-deps", "--force-recreate", "stream")


def wait_until(check: Callable[[], Any], timeout: float, what: str, every: float = 0.5) -> Any:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if result := check():
            return result
        time.sleep(every)
    raise SystemExit(f"timeout: {what}")


# ---------------------------------------------------------------------------------- база й API


def sql_json(sql: str) -> Any:
    out = psql(f"SELECT coalesce(json_agg(t), '[]') FROM ({sql}) t")
    return json.loads(out)


def query_row(name: str) -> dict | None:
    rows = sql_json(f"SELECT name, starts, watermark_minutes, dedup, sink FROM stream_query WHERE name = '{name}'")
    return rows[0] if rows else None


def progress(name: str) -> list[dict]:
    return sql_json(
        "SELECT run_id, batch_id, input_rows, to_char(watermark AT TIME ZONE 'UTC', "
        "'YYYY-MM-DD\"T\"HH24:MI:SS.MS\"Z\"') AS watermark, dropped_by_watermark, state_rows, duration_ms, "
        f"recorded_at FROM stream_progress WHERE query = '{name}' ORDER BY recorded_at, batch_id")


def runs(name: str) -> list[dict]:
    """Процеси задачі (run_id) у порядку запуску: перший і останній мікропакет кожного."""
    return sql_json(
        "SELECT run_id, min(batch_id) AS first_batch, max(batch_id) AS last_batch, count(*) AS batches, "
        f"min(recorded_at) AS started FROM stream_progress WHERE query = '{name}' GROUP BY run_id ORDER BY started")


def ledger(name: str) -> list[dict]:
    return sql_json(f"SELECT batch_id, rows, replays FROM stream_batch WHERE query = '{name}' ORDER BY batch_id")


def watermark(name: str) -> str | None:
    marks = [p["watermark"] for p in progress(name) if p["watermark"]]
    return max(marks) if marks else None


def wait_watermark(name: str, at_least: str, timeout: float = 120) -> str:
    return wait_until(lambda: (w := watermark(name)) and w >= at_least and w, timeout,
                      f"watermark {at_least} of {name}", every=0.3)


def panel(name: str) -> dict:
    status, data = call("GET", f"/v1/panel?query={name}")
    if status != 200:
        raise SystemExit(f"panel {name}: {status} {data}")
    return data


def batch(name: str) -> dict:
    status, data = call("GET", f"/v1/panel/batch?query={name}")
    if status != 200:
        raise SystemExit(f"panel/batch {name}: {status} {data}")
    return data


def sessions(name: str, source: str = "") -> dict:
    """source = "/batch" - розрахунок без Spark."""
    status, data = call("GET", f"/v1/panel/sessions{source}?query={name}")
    if status != 200:
        raise SystemExit(f"panel/sessions{source} {name}: {status} {data}")
    return data


def cells(windows: list[dict]) -> dict[Cell, tuple[int, int]]:
    return {(w["doctor_id"], w["window_start"]): (w["arrivals"], w["late_arrivals"]) for w in windows}


def diff(a: dict[Cell, Any], b: dict[Cell, Any]) -> dict:
    """Порівняння за ключем (лікар, вікно), а не за порядком рядків."""
    differ = sorted(k for k in a.keys() & b.keys() if a[k] != b[k])
    return {"equal": a == b, "cells_a": len(a), "cells_b": len(b), "only_a": sorted(a.keys() - b.keys())[:5],
            "only_b": sorted(b.keys() - a.keys())[:5], "different": len(differ),
            "examples": [{"cell": k, "a": a[k], "b": b[k]} for k in differ[:5]]}


def max_time(events: list[dict]) -> str:
    return max(e["event_time"] for e in events)


def minus_minutes(iso: str, minutes: int) -> str:
    from datetime import datetime, timedelta

    moment = datetime.fromisoformat(iso) - timedelta(minutes=minutes)
    return moment.isoformat(timespec="milliseconds").replace("+00:00", "Z")


class Checks:
    def __init__(self) -> None:
        self.results: list[dict] = []

    def __call__(self, name: str, ok: bool, evidence: Any) -> bool:
        self.results.append({"check": name, "ok": bool(ok), "evidence": evidence})
        print(f"{'OK  ' if ok else 'FAIL'} {name}", flush=True)
        return bool(ok)

    def finish(self, out: str, **extra: Any) -> int:
        passed = sum(r["ok"] for r in self.results)
        path = save(out, "summary.json", {"passed": passed, "total": len(self.results), **extra,
                                          "checks": self.results})
        print(f"\n{passed}/{len(self.results)} → {path}")
        return 0 if passed == len(self.results) else 1
