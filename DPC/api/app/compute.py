"""ЛР2 (DPC): паралельне інтегрування Q(t) = amp·t²·(T − t) — людей у черзі реєстратури.

Інтеграл на [0; T] — сумарне очікування за день у людино-годинах; за формулою Літтла інтеграл,
поділений на кількість пацієнтів за день, дає середній час у черзі.

Схема (О2.1):  батьківський процес (потік uvicorn) ділить одиниці сітки на `workers` суцільних
діапазонів → запускає стільки ж процесів (multiprocessing, start_method) → кожен рахує локальну суму
свого діапазону порціями → батьківський процес збирає результати з черги й об'єднує їх.
Послідовна частина: перевірка параметрів, створення процесів, збирання й об'єднання сум, еталон.

Маршрути: POST /v1/compute (синхронно 200 або асинхронно 202), GET і DELETE /v1/compute/{id} (Д2.6),
GET /v1/histogram (Д2.5), POST /v1/overbooking (Д2.1, Монте-Карло неявок).
Параметри: schedule=static|dynamic і skew (Д2.3), backend=processes|ray (Д3.2, частини на вузлах Ray).
"""

import asyncio
import math
import multiprocessing as mp
import queue
import threading
import time
import uuid
from typing import Any, Literal

from fastapi import APIRouter, Depends, Query, Response
from pydantic import BaseModel, ConfigDict, Field, model_validator

from . import config, integrate
from .auth import require_token
from .jsonlog import log
from .problems import Problem

router = APIRouter(prefix="/v1", dependencies=[Depends(require_token)])

_run_lock = threading.Lock()  # одночасно виконується один розрахунок: виміри не заважають один одному
_jobs: dict[str, dict[str, Any]] = {}
_JOBS_MAX = 200


class ComputeRequest(BaseModel):
    model_config = ConfigDict(extra="forbid", populate_by_name=True)

    a: float = 0.0
    b: float = 12.0
    n: int = Field(1_000_000, ge=2, le=500_000_000)
    workers: int = Field(1, ge=1, le=16)
    method: Literal["midpoint", "trapezoid", "simpson"] = "midpoint"
    order: Literal["naive", "kahan", "pairwise"] = "naive"  # порядок/спосіб сумування (Д2.4)
    mode: Literal["local", "lock", "none"] = "local"  # спільна сума (О2.4)
    chunk: int = Field(10_000, ge=1, le=10_000_000)  # одиниць у порції: між порціями — спільна сума й скасування
    start_method: Literal["forkserver", "fork", "spawn"] = Field(default_factory=lambda: config.COMPUTE_START_METHOD)
    affinity: Literal["none", "spread"] = "none"  # прив'язка частин до окремих фізичних ядер (О2.3)
    function: Literal["queue", "sin", "exp"] = "queue"
    amp: float = 0.1  # людей / год³: пік черги amp·4T³/27 ≈ 25,6 особи при T = 12
    T: float = 12.0  # тривалість робочого дня реєстратури, год
    patients: int = Field(400, ge=1)  # пацієнтів за день — для середнього часу в черзі (формула Літтла)
    richardson: bool = False  # Д2.2: додатково розрахунок із 2n і екстраполяція Річардсона
    # Д2.3: static — один суцільний діапазон на частину; dynamic — частини беруть порції по chunk зі спільного
    # лічильника. skew > 1 — порції першої чверті проміжку в skew разів дорожчі (нерівномірне навантаження)
    schedule: Literal["static", "dynamic"] = "static"
    skew: int = Field(1, ge=1, le=50)
    backend: Literal["processes", "ray"] = "processes"  # Д3.2: частини — задачі Ray на кількох вузлах
    run_async: bool = Field(False, alias="async")

    @model_validator(mode="after")
    def _check(self) -> "ComputeRequest":
        if not self.b > self.a:
            raise ValueError("b must be greater than a")
        if self.method == "simpson" and self.n % 2:
            raise ValueError("simpson needs an even n")
        if (self.schedule == "dynamic" or self.backend == "ray") and self.mode != "local":
            raise ValueError("schedule=dynamic and backend=ray need mode=local: parts share no memory")
        if self.backend == "ray" and self.schedule != "static":
            raise ValueError("backend=ray supports schedule=static only")
        return self


# --------------------------------------------------------------- розрахунок (блокувальний, у потоці)


def _max_abs_f(req: ComputeRequest) -> float:
    f = integrate.make_f(req.function, req.amp, req.T)
    points = [req.a, req.b] + [req.a + (req.b - req.a) * i / 64 for i in range(1, 64)]
    if req.function == "queue" and req.a < 2 * req.T / 3 < req.b:
        points.append(2 * req.T / 3)  # максимум Q
    return max(abs(f(x)) for x in points)


def _bounds(req: ComputeRequest) -> dict[str, float]:
    """Межа похибки методу й оцінка похибки округлення (О2.2)."""
    h = (req.b - req.a) / req.n
    width = req.b - req.a
    if req.method == "midpoint":
        method = width * h ** 2 / 24 * integrate.derivative_bound(req.function, req.amp, req.T, req.a, req.b, 2)
    elif req.method == "trapezoid":
        method = width * h ** 2 / 12 * integrate.derivative_bound(req.function, req.amp, req.T, req.a, req.b, 2)
    else:
        method = width * h ** 4 / 180 * integrate.derivative_bound(req.function, req.amp, req.T, req.a, req.b, 4)
    terms = integrate.units(req.method, req.n)
    scale = width * _max_abs_f(req)  # оцінка Σ|доданків|·h
    # послідовне сумування m доданків: |похибка| ≤ (m − 1)·ε·Σ|x_i| (+ похибки обчислення самих доданків);
    # попарне — ~ log2(m)·ε·Σ|x_i|; компенсоване — ~ 2ε·Σ|x_i|
    factor = {"naive": terms, "pairwise": req.chunk + math.log2(max(terms, 2)), "kahan": 2}[req.order]
    rounding = factor * integrate.EPS * scale
    return {"method_error_bound": method, "rounding_error_bound": rounding}


def _params(req: ComputeRequest, n: int) -> dict[str, Any]:
    total_units = integrate.units(req.method, n)
    return {"function": req.function, "amp": req.amp, "T": req.T, "method": req.method, "a": req.a,
            "h": (req.b - req.a) / n, "mode": req.mode, "order": req.order, "chunk": req.chunk,
            "affinity": req.affinity, "skew": req.skew, "heavy_end": total_units // 4}


def _run(req: ComputeRequest, n: int, job: dict[str, Any] | None) -> dict[str, Any]:
    if req.backend == "ray":
        return _run_ray(req, n, job)
    ctx = mp.get_context(req.start_method)
    total_units = integrate.units(req.method, n)
    workers = min(req.workers, total_units)
    params = _params(req, n)
    h = params["h"]
    shared = ctx.Value("d", 0.0) if req.mode == "lock" else ctx.RawValue("d", 0.0)  # none: БЕЗ блокування
    active = ctx.Value("i", workers)
    cancel = ctx.Event()
    out = ctx.Queue()
    if job is not None:
        job["active"], job["cancel"], job["parts"] = active, cancel, workers
        if job.get("cancel_requested"):
            cancel.set()

    t0 = time.perf_counter()
    if req.schedule == "dynamic":  # Д2.3: спільний лічильник порцій
        counter = ctx.Value("q", 0)
        procs = [ctx.Process(target=integrate.run_part_dynamic, args=(params, k, total_units, counter, out, active,
                                                                     cancel), daemon=True) for k in range(workers)]
    else:
        procs = [ctx.Process(target=integrate.run_part, args=(params, k, lo, hi, out, shared, active, cancel),
                             daemon=True) for k, (lo, hi) in enumerate(integrate.split(total_units, workers))]
    for p in procs:
        p.start()
    t_started = time.perf_counter()
    parts = sorted((out.get() for _ in procs), key=lambda r: r["k"])
    for p in procs:
        p.join()
    t_joined = time.perf_counter()

    s, lost = _merge(req, parts, shared.value, h)
    timing = _timing(parts, t0, t_started, time.perf_counter())
    return {"value": s * h, "cancelled": any(r["cancelled"] for r in parts), "workers": workers,
            "lost_update": lost, "timing": timing, "joined_s": round(t_joined - t0, 6)}


def _run_ray(req: ComputeRequest, n: int, job: dict[str, Any] | None) -> dict[str, Any]:
    """Д3.2: частини — задачі Ray (SPREAD по вузлах); локальні суми об'єднуються в порядку номерів частин."""
    import ray

    from . import ray_compute, ray_tasks

    ray_tasks.connect()
    total_units = integrate.units(req.method, n)
    workers = min(req.workers, total_units)
    params = _params(req, n)
    t0 = time.perf_counter()
    refs = [ray_compute.integrate_part.remote(params, k, lo, hi)
            for k, (lo, hi) in enumerate(integrate.split(total_units, workers))]
    if job is not None:
        job["parts"] = workers
    pending, cancelled = list(refs), False
    while pending:
        _, pending = ray.wait(pending, num_returns=len(pending), timeout=0.2)
        if job is not None and job.get("cancel_requested") and pending:
            for ref in pending:
                ray.cancel(ref, force=True)
            cancelled = True
            break
    if cancelled:
        return {"value": 0.0, "cancelled": True, "workers": workers, "lost_update": None, "timing": {}}
    parts = sorted(ray.get(refs), key=lambda r: r["k"])
    s, _ = _merge(req, parts, 0.0, params["h"])
    wall = time.perf_counter() - t0
    timing = {"wall_s": round(wall, 6), "compute_s": round(max(r["compute_s"] for r in parts), 6),
              "overhead_s": round(wall - max(r["compute_s"] for r in parts), 6),
              "nodes": len({r["node"] for r in parts}),
              "parts": [{"k": r["k"], "units": r["hi"] - r["lo"], "node": r["node"], "host": r["host"],
                         "compute_s": round(r["compute_s"], 6)} for r in parts]}
    return {"value": s * params["h"], "cancelled": False, "workers": workers, "lost_update": None, "timing": timing}


def _merge(req: ComputeRequest, parts: list[dict[str, Any]], shared: float,
           h: float) -> tuple[float, dict[str, float] | None]:
    """Сума без множника h і, для спільної суми, облік втрачених оновлень (О2.4)."""
    if req.schedule == "dynamic":  # порції в порядку номерів, хоч би яка частина їх узяла
        taken = [s for _, s in sorted(x for r in parts for x in r["taken"])]
        if req.order == "kahan":
            return integrate.kahan_sum(taken), None
        if req.order == "pairwise":
            return integrate.pairwise(taken), None
        s = 0.0
        for x in taken:
            s += x
        return s, None
    if req.mode == "local":
        if req.order == "naive":
            s = 0.0
            for r in parts:  # послідовне додавання — саме його похибку порівнює Д2.4
                s += r["local"]
            return s, None
        all_sums = [x for r in parts for x in r["sums"]]
        return (integrate.kahan_sum(all_sums) if req.order == "kahan" else integrate.pairwise(all_sums)), None
    expected = 0.0
    for r in parts:
        expected += r["contributed"]
    return shared, {"expected": expected * h, "shared": shared * h, "lost_value": (expected - shared) * h,
                    "lost_share": (expected - shared) / expected if expected else 0.0}


def _timing(parts: list[dict[str, Any]], t0: float, t_started: float, t_end: float) -> dict[str, Any]:
    last_ready = max(r["t_ready"] for r in parts)
    last_done = max(r["t_done"] for r in parts)
    return {
        "wall_s": round(t_end - t0, 6),
        "spawn_s": round(t_started - t0, 6),  # створення процесів (Process.start)
        "start_s": round(last_ready - t0, 6),  # до моменту, коли ОСТАННЯ частина почала рахувати
        "compute_s": round(max(r["t_done"] - r["t_ready"] for r in parts), 6),  # найдовша частина
        "collect_merge_s": round(t_end - last_done, 6),  # передача результатів, join, об'єднання
        "parts": [{"k": r["k"], "units": r["hi"] - r["lo"], "portions": r["portions"],
                   "start_s": round(r["t_ready"] - t0, 6), "compute_s": round(r["t_done"] - r["t_ready"], 6)}
                  for r in parts],
    }


def compute(req: ComputeRequest, job: dict[str, Any] | None = None) -> dict[str, Any] | None:
    with _run_lock:
        if job is not None:
            if job.get("cancel_requested"):
                return None
            job["state"] = "running"
        run = _run(req, req.n, job)
        if run["cancelled"]:
            return None
        F = integrate.antiderivative(req.function, req.amp, req.T)
        reference = F(req.b) - F(req.a)
        error = run["value"] - reference
        rel = abs(error) / abs(reference) if reference else abs(error)
        result: dict[str, Any] = {
            "value": run["value"], "reference": reference, "error": error, "relative_error": rel,
            "tolerance": config.COMPUTE_TOLERANCE, "within_tolerance": rel <= config.COMPUTE_TOLERANCE,
            **_bounds(req),
            "wall_s": run["timing"]["wall_s"], "workers": run["workers"], "timing": run["timing"],
            "params": {k: v for k, v in req.model_dump(by_alias=True).items()},
        }
        if run["lost_update"] is not None:
            result["lost_update"] = run["lost_update"]
        if req.function == "queue" and req.a == 0 and req.b == req.T:
            # формула Літтла: середній час у черзі = людино-години / пацієнтів
            result["avg_wait_min"] = run["value"] / req.patients * 60
        if req.richardson:
            p = 4 if req.method == "simpson" else 2
            run2 = _run(req, req.n * 2, job)
            if run2["cancelled"]:
                return None
            rich = (2 ** p * run2["value"] - run["value"]) / (2 ** p - 1)
            result["richardson"] = {"order": p, "value_2n": run2["value"], "error_2n": run2["value"] - reference,
                                    "value": rich, "error": rich - reference}
        log("compute.done", method=req.method, n=req.n, workers=run["workers"], mode=req.mode, order=req.order,
            start_method=req.start_method, wall_s=result["wall_s"], rel_error=rel)
        return result


# --------------------------------------------------------------- маршрути


def _job_view(job: dict[str, Any]) -> dict[str, Any]:
    active = job.get("active")
    if job["state"] in ("done", "cancelled", "failed"):
        parts_active = active.value if active is not None else 0
    else:
        parts_active = active.value if active is not None else job.get("parts", 0)
    return {"id": job["id"], "state": job["state"], "active_parts": max(0, parts_active),
            "result": job.get("result"), "error": job.get("error"), "created_at": job["created_at"],
            "finished_at": job.get("finished_at")}


def _remember(job: dict[str, Any]) -> None:
    _jobs[job["id"]] = job
    while len(_jobs) > _JOBS_MAX:
        _jobs.pop(next(iter(_jobs)))


async def _run_job(req: ComputeRequest, job: dict[str, Any]) -> None:
    try:
        result = await asyncio.to_thread(compute, req, job)
        job["result"] = result
        job["state"] = "done" if result is not None else "cancelled"
    except Exception as exc:  # noqa: BLE001
        job["state"], job["error"] = "failed", type(exc).__name__
        log("compute.failed", error=type(exc).__name__)
    job["finished_at"] = time.time()


@router.post("/compute")
async def start_compute(req: ComputeRequest, response: Response) -> dict[str, Any]:
    job = {"id": f"cmp-{uuid.uuid4().hex[:12]}", "state": "queued", "created_at": time.time(), "parts": req.workers}
    _remember(job)
    response.headers["Location"] = f"/v1/compute/{job['id']}"
    if req.run_async:
        job["task"] = asyncio.create_task(_run_job(req, job))
        response.status_code = 202
        return _job_view(job)
    await _run_job(req, job)
    if job["state"] == "failed":
        raise Problem(500, "compute-failed", "Computation failed", job.get("error"))
    return _job_view(job)


@router.get("/compute/{job_id}")
async def get_compute(job_id: str) -> dict[str, Any]:
    job = _jobs.get(job_id)
    if job is None:
        raise Problem(404, "not-found", "Computation not found")
    return _job_view(job)


@router.delete("/compute/{job_id}", status_code=202)
async def cancel_compute(job_id: str) -> dict[str, Any]:
    """Д2.6: сигнал скасування; частини перевіряють його між порціями й завершуються, результату немає."""
    job = _jobs.get(job_id)
    if job is None:
        raise Problem(404, "not-found", "Computation not found")
    if job["state"] in ("queued", "running"):
        job["cancel_requested"] = True
        job["cancel_requested_at"] = time.time()
        if job.get("cancel") is not None:
            job["cancel"].set()
        if job["state"] == "queued":
            job["state"] = "cancelled"
        log("compute.cancel", id=job_id)
    return _job_view(job)


# Межі гістограми: ~1,3 мкс на пацієнта, тож n = 5·10^6 в одному процесі - близько 7 с. Більші n тримали б
# _run_lock десятки секунд, і решта запитів лишалася б без відповіді.
HISTOGRAM_MAX_N = 5_000_000
HISTOGRAM_WAIT_S = 10  # скільки чекати на зайнятий _run_lock, далі - 503 з Retry-After
HISTOGRAM_PART_S = 60  # частина, що не відповіла за цей час, вважається втраченою


def _busy() -> Problem:
    return Problem(503, "compute-busy", "Another computation is running", headers={"Retry-After": "5"})


def _histogram(n: int, workers: int, seed: int, start_method: str) -> dict[str, Any]:
    if not _run_lock.acquire(timeout=HISTOGRAM_WAIT_S):
        raise _busy()
    try:
        ctx = mp.get_context(start_method)
        workers = min(workers, n)
        out = ctx.Queue()
        t0 = time.perf_counter()
        procs = [ctx.Process(target=integrate.histogram_part, args=(seed, lo, hi, out), daemon=True)
                 for lo, hi in integrate.split(n, workers)]
        for p in procs:
            p.start()
        try:
            parts = [out.get(timeout=HISTOGRAM_PART_S) for _ in procs]
        except queue.Empty:
            for p in procs:
                p.terminate()
            log("histogram.part_lost", n=n, workers=workers)
            raise _busy() from None
        for p in procs:
            p.join()
        merged = {b: 0 for b in integrate.LATE_BINS}  # об'єднання локальних словників наприкінці
        for r in parts:
            for b, c in r["counts"].items():
                merged[b] += c
        return {"histogram": merged, "n": n, "workers": workers, "seed": seed,
                "wall_s": round(time.perf_counter() - t0, 6), "total": sum(merged.values())}
    finally:
        _run_lock.release()


class OverbookingRequest(BaseModel):
    """Д2.1: Монте-Карло неявок; еталон — біноміальна формула (montecarlo.exact)."""
    model_config = ConfigDict(extra="forbid")

    capacity: int = Field(24, ge=1, le=64)  # слотів у дні лікаря
    no_show: float = Field(0.15, ge=0.0, lt=1.0)  # частка неявок (звіт ЛР4 дає її за лікарями)
    max_extra: int = Field(8, ge=0, le=32)  # скільки записів понад місткість розглянути
    risk: float = Field(0.05, gt=0.0, lt=1.0)  # допустима ймовірність, що слоту не вистачить
    n: int = Field(200_000, ge=1_000, le=5_000_000)  # кількість змодельованих днів
    workers: int = Field(4, ge=1, le=16)
    seed: int = Field(7, ge=0, le=2 ** 31)
    start_method: Literal["forkserver", "fork", "spawn"] = Field(default_factory=lambda: config.COMPUTE_START_METHOD)


def _overbooking(req: OverbookingRequest) -> dict[str, Any]:
    from . import montecarlo

    if not _run_lock.acquire(timeout=HISTOGRAM_WAIT_S):
        raise _busy()
    try:
        ctx = mp.get_context(req.start_method)
        blocks = -(-req.n // montecarlo.BLOCK)
        workers = min(req.workers, blocks)
        p = 1.0 - req.no_show
        out = ctx.Queue()
        t0 = time.perf_counter()
        procs = [ctx.Process(target=montecarlo.simulate_blocks,
                             args=(req.capacity, req.max_extra, p, req.n, req.seed, lo, hi, out), daemon=True)
                 for lo, hi in integrate.split(blocks, workers)]
        for proc in procs:
            proc.start()
        try:
            parts = [out.get(timeout=HISTOGRAM_PART_S) for _ in procs]
        except queue.Empty:
            for proc in procs:
                proc.terminate()
            raise _busy() from None
        for proc in procs:
            proc.join()
        wall = time.perf_counter() - t0
    finally:
        _run_lock.release()

    rows, recommended, all_within = [], req.capacity, True
    for e in range(req.max_extra + 1):
        k = req.capacity + e
        over = sum(r["over"][e] for r in parts)
        mc = {"p_overflow": over / req.n, "expected_bumped": sum(r["bumped"][e] for r in parts) / req.n,
              "expected_idle": sum(r["idle"][e] for r in parts) / req.n}
        ref = montecarlo.exact(req.capacity, k, p)
        # стандартна похибка частки: sqrt(p(1 − p)/n); розбіжність понад 4σ — підозра на помилку
        sigma = math.sqrt(ref["p_overflow"] * (1 - ref["p_overflow"]) / req.n)
        within = abs(mc["p_overflow"] - ref["p_overflow"]) <= 4 * sigma + 1e-12
        all_within &= within
        if ref["p_overflow"] <= req.risk:
            recommended = k
        rows.append({"booked": k, "monte_carlo": mc, "exact": ref, "sigma": sigma,
                     "abs_error": abs(mc["p_overflow"] - ref["p_overflow"]), "within_4_sigma": within})
    log("overbooking.done", n=req.n, workers=workers, wall_s=round(wall, 6), recommended=recommended)
    return {"capacity": req.capacity, "no_show": req.no_show, "risk": req.risk, "n": req.n, "workers": workers,
            "seed": req.seed, "recommended_bookings": recommended, "all_within_4_sigma": all_within,
            "wall_s": round(wall, 6), "parts": [{"blocks": r["b_hi"] - r["b_lo"], "samples": r["samples"],
                                                 "compute_s": round(r["t_done"] - r["t_ready"], 6)} for r in parts],
            "levels": rows}


@router.post("/overbooking")
async def overbooking(req: OverbookingRequest) -> dict[str, Any]:
    """Д2.1: скільки записів приймати на день, щоб ризик нестачі слотів не перевищив risk."""
    return await asyncio.to_thread(_overbooking, req)


@router.get("/histogram")
async def histogram(
    n: int = Query(1_000_000, ge=1, le=HISTOGRAM_MAX_N),
    workers: int = Query(4, ge=1, le=16),
    seed: int = Query(42, ge=0, le=2 ** 31),
    start_method: Literal["forkserver", "fork", "spawn"] = Query(None),
) -> dict[str, Any]:
    """Д2.5: гістограма запізнень пацієнтів (хв) — локальні словники частин об'єднуються наприкінці."""
    return await asyncio.to_thread(_histogram, n, workers, seed, start_method or config.COMPUTE_START_METHOD)
