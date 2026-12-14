"""ЛР5 (DPC): результати потокової задачі та пакетний розрахунок для порівняння.

  GET /v1/panel         фіналізовані вікна запиту (О5.2): таблицю arrival_window пише лише приймач потоку,
                        а в режимі append він отримує вікно один раз - коли watermark пройшов його кінець
  GET /v1/panel/batch   ті самі вікна, пораховані без Spark з усього топіка запиту (О5.5)

Запит - ім'я STREAM_QUERY потокової задачі; типово PANEL_QUERY (main). Досліди запускають власні запити зі
своїми топіками й читають їх параметром ?query=.
"""

import asyncio
from datetime import datetime
from typing import Annotated, Any

from fastapi import APIRouter, Depends, Query, Response

from . import arrivals_batch, config, db
from .auth import require_token
from .jsonlog import log
from .problems import Problem

router = APIRouter(prefix="/v1/panel", dependencies=[Depends(require_token)])

QueryName = Annotated[str | None, Query(pattern=r"^[A-Za-z0-9_.-]{1,64}$", description="запит; типово PANEL_QUERY")]


def _iso(value: datetime | None) -> str | None:
    return arrivals_batch.iso(value) if value else None


async def _query(name: str) -> dict[str, Any]:
    async with db.connection() as conn:
        cur = await conn.execute(
            """SELECT q.name, q.topic, q.window_minutes, q.watermark_minutes, q.dedup, q.sink, q.signal_threshold,
                      q.starts, q.started_at,
                      (SELECT max(watermark) FROM stream_progress p WHERE p.query = q.name) AS watermark,
                      (SELECT max(batch_id) FROM stream_progress p WHERE p.query = q.name) AS last_batch
               FROM stream_query q WHERE q.name = %s""",
            (name,),
        )
        row = await cur.fetchone()
    if row is None:
        raise Problem(404, "stream-query-not-found", "No such stream query",
                      detail=f"query {name!r} has not been started; see STREAM_QUERY of the stream service")
    return row


def _describe(q: dict[str, Any]) -> dict[str, Any]:
    return {"query": q["name"], "topic": q["topic"], "window_minutes": q["window_minutes"],
            "watermark_minutes": q["watermark_minutes"], "dedup": q["dedup"], "sink": q["sink"],
            "signal_threshold": q["signal_threshold"]}


def _window(row: dict[str, Any], threshold: int) -> dict[str, Any]:
    return {"doctor_id": row["doctor_id"], "window_start": _iso(row["window_start"]),
            "window_end": _iso(row["window_end"]), "arrivals": row["arrivals"],
            "late_arrivals": row["late_arrivals"], "delay_signal": row["late_arrivals"] > threshold,
            **({"batch_id": row["batch_id"], "finalized_at": _iso(row["finalized_at"])} if "batch_id" in row else {})}


@router.get("")
async def panel(
    response: Response,
    query: QueryName = None,
    doctor_id: Annotated[str | None, Query(max_length=64)] = None,
    signal: Annotated[bool | None, Query(description="лише вікна із сигналом затримок")] = None,
) -> dict:
    q = await _query(query or config.PANEL_QUERY)
    async with db.connection() as conn:
        cur = await conn.execute(
            """SELECT doctor_id, window_start, window_end, arrivals, late_arrivals, batch_id, finalized_at
               FROM arrival_window
               WHERE query = %s AND (%s::text IS NULL OR doctor_id = %s)
                 AND (%s::boolean IS NULL OR (late_arrivals > %s) = %s)
               ORDER BY window_start, doctor_id""",
            (q["name"], doctor_id, doctor_id, signal, q["signal_threshold"], signal),
        )
        rows = await cur.fetchall()
    response.headers["Cache-Control"] = "no-store"
    return {**_describe(q), "watermark": _iso(q["watermark"]), "last_batch": q["last_batch"],
            "starts": q["starts"], "windows": [_window(r, q["signal_threshold"]) for r in rows]}


@router.get("/batch")
async def panel_batch(response: Response, query: QueryName = None) -> dict:
    q = await _query(query or config.PANEL_QUERY)
    try:
        events, skipped = await asyncio.to_thread(arrivals_batch.read_topic, q["topic"])
    except LookupError:
        raise Problem(404, "topic-not-found", "The topic of the query does not exist", detail=q["topic"]) from None
    except TimeoutError as exc:  # брокер відповідає, але топік не дочитано за відведений час
        raise Problem(504, "batch-timeout", "The topic was not read in time", detail=str(exc)) from None
    except OverflowError as exc:
        raise Problem(422, "topic-too-large", "The topic is too large for the batch computation",
                      detail=str(exc)) from None
    except Exception as exc:  # broker unavailable, timeout: the batch can be retried later
        log("panel.batch_failed", topic=q["topic"], error=f"{type(exc).__name__}: {exc}")
        raise Problem(503, "kafka-unavailable", "Kafka is unavailable", headers={"Retry-After": "5"}) from None

    result = arrivals_batch.aggregate(events, q["window_minutes"], q["watermark_minutes"], q["dedup"])
    result["stats"]["skipped_invalid"] = skipped
    threshold = q["signal_threshold"]
    for w in result["windows"]:
        w["delay_signal"] = w["late_arrivals"] > threshold
    response.headers["Cache-Control"] = "no-store"
    return {**_describe(q), **result}
