"""Спільне для дослідів DPC ЛР4: запуск звіту через API, очікування, еталон, порівняння за ключами."""

import json
import os
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "lab3"))
from lab3common import API, ROOT, call, compose, save, utf8_stdout  # noqa: E402, F401

KEY = ("doctor_id", "weekday")
EXACT = ("specialty", "visits", "no_shows", "attended", "late_sum")
TOLERANCE = {"no_show_share": 1e-9, "avg_late_min": 1e-9}  # абсолютний допуск часток і середніх (О4.3)


def ensure_dataset(name: str, rows: int | None = None, jobs: int = 6) -> dict:
    cmd = ["exec", "-T", "spark-runner", "python", "/generator/dataset.py", name, "--jobs", str(jobs)]
    compose(*cmd, *(["--rows", str(rows)] if rows else []))
    return json.loads(compose("exec", "-T", "spark-runner", "cat", f"/data/clinic/{name}/manifest.json"))


def refresh(body: dict | None = None, attempts: int = 60) -> dict:
    """Запускає звіт; якщо попередній ще виконується (409) - чекає й повторює."""
    for _ in range(attempts):
        status, data = call("POST", "/v1/reports/main/refresh", body)
        if status == 202:
            return data
        if status != 409:
            raise SystemExit(f"refresh: {status} {data}")
        time.sleep(3)
    raise SystemExit("refresh: the previous report does not finish")


def wait_report(run: str, timeout: float = 900.0) -> dict:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        status, data = call("GET", "/v1/reports/main")
        if status == 200 and data["job"] and data["job"]["run"] == run and data["state"] != "running":
            return data
        time.sleep(2)
    raise SystemExit(f"report {run} did not finish in {timeout} s")


def reference(dataset: str, timeout: float = 600.0) -> dict:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        status, data = call("GET", f"/v1/reports/main/reference?dataset={dataset}")
        if status == 200:
            return data
        if status != 503:
            raise SystemExit(f"reference: {status} {data}")
        time.sleep(3)
    raise SystemExit("reference did not finish")


def compare(report_rows: list[dict], reference_rows: list[dict]) -> dict:
    """Порівняння за ключем (doctor_id, weekday), а не за порядком рядків."""
    rep = {tuple(r[k] for k in KEY): r for r in report_rows}
    ref = {tuple(r[k] for k in KEY): r for r in reference_rows}
    exact_bad, tol_bad, max_diff = [], [], dict.fromkeys(TOLERANCE, 0.0)
    for key in rep.keys() & ref.keys():
        a, b = rep[key], ref[key]
        if any(a[f] != b[f] for f in EXACT):
            exact_bad.append({"key": key, "report": a, "reference": b})
        for field, tol in TOLERANCE.items():
            x, y = a[field], b[field]
            diff = 0.0 if x is None and y is None else abs(x - y) if None not in (x, y) else float("inf")
            max_diff[field] = max(max_diff[field], diff)
            if diff > tol:
                tol_bad.append({"key": key, "field": field, "report": x, "reference": y})
    missing, extra = sorted(ref.keys() - rep.keys()), sorted(rep.keys() - ref.keys())
    return {
        "ok": not (exact_bad or tol_bad or missing or extra) and len(report_rows) == len(rep),
        "groups_report": len(report_rows), "groups_reference": len(reference_rows),
        "missing_in_report": missing[:10], "extra_in_report": extra[:10],
        "exact_mismatches": len(exact_bad), "tolerance_mismatches": len(tol_bad),
        "max_abs_diff": max_diff, "examples": (exact_bad + tol_bad)[:3],
        "visits_total": sum(r["visits"] for r in report_rows),
    }


def run_file(run: str, name: str) -> str:
    return compose("exec", "-T", "spark-runner", "cat", f"/data/reports/main/runs/{run}/{name}")


def skew_stage(metrics: dict) -> dict | None:
    """Стадія з найдовшою задачею серед тих, що читають перетасовані дані (з'єднання / агрегування)."""
    stages = [s for s in metrics["stages"] if s["shuffle_read_records"] and s["task_run_ms"]]
    if not stages:
        return None
    stage = max(stages, key=lambda s: s["task_run_ms"][-1])
    run_ms, records = stage["task_run_ms"], stage["task_shuffle_read_records"] or [0] * 5
    return {
        "stage": stage["stage"], "attempt": stage["attempt"], "tasks": stage["tasks"],
        "duration_ms": stage["duration_ms"],
        "task_run_ms_median": run_ms[2], "task_run_ms_max": run_ms[-1],
        "run_max_to_median": round(run_ms[-1] / run_ms[2], 1) if run_ms[2] else None,
        "records_median": records[2], "records_max": records[-1],
        "records_max_to_median": round(records[-1] / records[2], 1) if records[2] else None,
        "shuffle_read_records": stage["shuffle_read_records"],
    }


def save_text(out: str, name: str, text: str) -> Path:
    target = ROOT / os.environ.get("RESULTS_ROOT", "") / out
    target.mkdir(parents=True, exist_ok=True)
    (target / name).write_text(text, encoding="utf-8")
    return target / name
