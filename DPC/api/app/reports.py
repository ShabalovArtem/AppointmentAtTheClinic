"""ЛР4 (DPC): пакетний звіт Spark (О4.2) і незалежний еталон (О4.3).

  POST /v1/reports/main/refresh   запускає spark/jobs/report.py через spark-runner → 202
  GET  /v1/reports/main           стан останнього запуску й опублікований звіт (rows)
  GET  /v1/reports/main/reference еталон без Spark для того самого набору (spark/jobs/reference.py)

api нічого не обчислює: задачі виконуються в контейнерах Spark, а результати лежать у спільному томі /data.
Опублікований звіт - каталог, на який указує /data/reports/main/CURRENT (Д4.3). Еталон дійсний, лише
якщо його dataset_id збігається з manifest.json набору; інакше його перераховано (503 + Retry-After).
"""

import asyncio
import json
from pathlib import Path
from typing import Annotated, Any, Literal

import httpx
from fastapi import APIRouter, Body, Depends, Query, Response
from pydantic import BaseModel, ConfigDict, Field

from . import config
from .auth import require_token
from .jsonlog import log
from .problems import Problem

router = APIRouter(prefix="/v1/reports/main", dependencies=[Depends(require_token)])

REPORT_DIR = Path(config.DATA_DIR) / "reports" / "main"
REFERENCE_DIR = Path(config.DATA_DIR) / "reports" / "reference"
DATASETS_DIR = Path(config.DATA_DIR) / "clinic"


class RefreshRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    dataset: str = Field("small", pattern=r"^[a-z0-9-]{1,32}$")
    join: Literal["auto", "broadcast", "shuffle"] = "auto"  # Д4.2
    skew: Literal["none", "aqe", "salt"] = "none"  # О4.4, Д4.1
    salt_buckets: int = Field(8, ge=2, le=64)
    partitions: int = Field(64, ge=1, le=2000)
    coalesce: bool = True  # Д4.4: False - AQE не об'єднує малі частини, їх рівно partitions
    split_size: str = Field("8m", pattern=r"^[1-9][0-9]{0,4}[kmg]$")


# ---------------------------------------------------------------------------------- spark-runner


async def _runner(method: str, path: str, body: dict | None = None) -> httpx.Response:
    try:
        async with httpx.AsyncClient(base_url=config.RUNNER_URL, timeout=10) as client:
            return await client.request(method, path, json=body)
    except httpx.HTTPError as exc:
        log("reports.runner_unavailable", error=type(exc).__name__)
        raise Problem(503, "runner-unavailable", "Spark job runner is unavailable",
                      headers={"Retry-After": "5"}) from None


async def _start(script: str, args: list[str], engine: str = "spark") -> dict | None:
    """202 → опис задачі; 409 (та сама задача вже виконується) → None."""
    answer = await _runner("POST", "/jobs", {"script": script, "args": args, "engine": engine})
    if answer.status_code == 409:
        return None
    if answer.status_code != 202:
        raise Problem(502, "runner-error", "Spark job runner refused the job", detail=answer.text[:300])
    return answer.json()


async def _latest(script: str) -> dict | None:
    answer = await _runner("GET", "/jobs")
    return next((job for job in answer.json()["jobs"] if job["script"] == script), None)


# ------------------------------------------------------------------------------- файли в /data


def _manifest(dataset: str) -> dict[str, Any]:
    path = DATASETS_DIR / dataset / "manifest.json"
    if not path.is_file():
        raise Problem(404, "dataset-not-found", "No such dataset",
                      detail=f"create it: docker compose exec spark-runner python /generator/dataset.py {dataset}")
    return json.loads(path.read_text(encoding="utf-8"))


def _published() -> tuple[dict[str, Any], list[dict[str, Any]]] | None:
    pointer = REPORT_DIR / "CURRENT"
    if not pointer.is_file():
        return None
    run_dir = REPORT_DIR / "runs" / pointer.read_text(encoding="utf-8").strip()
    meta = json.loads((run_dir / "meta.json").read_text(encoding="utf-8"))
    rows = [json.loads(line) for part in sorted((run_dir / "rows").glob("part-*.json"))
            for line in part.read_text(encoding="utf-8").splitlines() if line]
    rows.sort(key=lambda r: (r["doctor_id"], r["weekday"]))
    meta["groups"] = len(rows)
    return meta, rows


def _reference(dataset: str) -> dict[str, Any] | None:
    path = REFERENCE_DIR / f"{dataset}.json"
    return json.loads(path.read_text(encoding="utf-8")) if path.is_file() else None


async def _ensure_reference(dataset: str, manifest: dict[str, Any]) -> dict[str, Any] | None:
    """Еталон поточного набору або None, якщо його щойно запущено (чи вже рахується)."""
    reference = await asyncio.to_thread(_reference, dataset)
    if reference and reference["dataset_id"] == manifest["id"]:
        return reference
    await _start("reference.py", ["--dataset", str(DATASETS_DIR / dataset), "--out", str(REFERENCE_DIR)], "python")
    return None


def _job(job: dict | None) -> dict | None:
    if job is None:
        return None
    keep = ("run", "state", "args", "exit_code", "seconds", "started")
    return {k: job[k] for k in keep if k in job} | ({"log": job["log"][-15:]} if job["state"] == "failed" else {})


# ----------------------------------------------------------------------------------- маршрути


@router.post("/refresh", status_code=202)
async def refresh(response: Response, body: Annotated[RefreshRequest | None, Body()] = None) -> dict:
    req = body or RefreshRequest()
    manifest = await asyncio.to_thread(_manifest, req.dataset)
    args = ["--dataset", str(DATASETS_DIR / req.dataset), "--out", str(REPORT_DIR), "--run", "{run}",
            "--join", req.join, "--skew", req.skew, "--salt-buckets", str(req.salt_buckets),
            "--partitions", str(req.partitions), *([] if req.coalesce else ["--no-coalesce"]), "--split-size", req.split_size]
    job = await _start("report.py", args)
    if job is None:
        raise Problem(409, "report-running", "The report is already being refreshed", headers={"Retry-After": "5"})

    await _ensure_reference(req.dataset, manifest)  # еталон того самого набору рахується паралельно
    log("reports.refresh", run=job["run"], dataset=req.dataset, join=req.join, skew=req.skew)
    response.headers["Location"] = "/v1/reports/main"
    return {"run": job["run"], "state": job["state"], "dataset": req.dataset, "dataset_id": manifest["id"],
            "params": req.model_dump(exclude={"dataset"})}


@router.get("")
async def get_report() -> dict:
    job = await _latest("report.py")
    published = await asyncio.to_thread(_published)
    if job is None and published is None:
        raise Problem(404, "report-not-found", "The report has not been computed yet",
                      detail="POST /v1/reports/main/refresh")

    meta, rows = published or (None, [])
    # state - стан останнього запуску; rows - останній ОПУБЛІКОВАНИЙ звіт (під час оновлення - попередній)
    state = job["state"] if job else "done"
    return {"state": state, "job": _job(job), "published": meta, "rows": rows}


@router.get("/reference")
async def get_reference(
    response: Response, dataset: Annotated[str | None, Query(pattern=r"^[a-z0-9-]{1,32}$")] = None
) -> dict:
    if dataset is None:  # типово - набір опублікованого звіту
        published = await asyncio.to_thread(_published)
        dataset = published[0]["dataset"] if published else "small"
    manifest = await asyncio.to_thread(_manifest, dataset)
    reference = await _ensure_reference(dataset, manifest)
    if reference is None:
        raise Problem(503, "reference-computing", "The reference is being computed", headers={"Retry-After": "3"},
                      job=_job(await _latest("reference.py")))
    response.headers["Cache-Control"] = "no-store"
    return reference
