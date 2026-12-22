"""Обробник подій (О4.3, Д4.4), окремий процес: `python -m app.worker` (сервіс worker, GROUP_ID=worker).

Читає domain-events; реагує на coverage.requested:
  1. begin(): pending -> running; дублікат або завершена операція — пропуск;
  2. страхова з ключем = id операції й обмеженим часом очікування; тимчасова недоступність —
     до WORKER_ATTEMPTS спроб із експоненційною паузою, розсіюванням і не менше Retry-After;
  3. fault("after_external_before_commit") — зовнішній ефект є, локальної фіксації ще немає;
  4. finish(): одна транзакція (позначка, операція, запис, сповіщення, події результату);
  5. позиція в Kafka фіксується лише після COMMIT (broker.consume).
Не вдалося за N спроб або повідомлення пошкоджене — карантин domain-events.dlq з причиною (той самий
ключ і ті самі байти, тож id події зберігається), операція повертається в pending, читання йде далі.

ЛР6. Схеми coverage.requested (розширення schemaversion конверта): 1 — подія версії N (без visit_type) —
адаптер виводить тип із кількості слотів, id події не змінюється; 2 — з visit_type; інша — карантин
unknown-schema (не вгадувати зміст). Розбір схеми 1 не видаляти, доки події версії N можуть лежати в брокері
(строк зберігання топіка) і в карантині (replay).
Коректне завершення (О6.3): SIGTERM — нових повідомлень не брати; подія в обробці завершується й підтверджується
протягом WORKER_DRAIN_S, інакше скасовується без підтвердження й прийде знову (ключ страхової той самий).
"""

import asyncio
import json
import random
import time
import uuid
from datetime import UTC, datetime
from typing import Any

import httpx
from aiokafka import AIOKafkaProducer
from aiokafka.structs import ConsumerRecord

from . import background
from . import broker
from . import config
from . import coverage
from . import db
from . import insurer
from . import telemetry
from . import visit_types
from .faults import fault
from .jsonlog import log

TOPIC = "domain-events"
DLQ = "domain-events.dlq"
SCHEMAS = (1, 2)  # версії data coverage.requested, які цей обробник розуміє


class Worker:
    def __init__(self, producer: AIOKafkaProducer, http: httpx.AsyncClient) -> None:
        self.producer = producer
        self.http = http

    async def handle(self, record: ConsumerRecord) -> None:
        event = _parse(record.value)
        if event is None:
            await self.quarantine(record, "malformed", 0)
            return
        if event["type"] != "coverage.requested":
            return  # інші події домену цьому обробнику не потрібні
        if event.get("schemaversion", 1) not in SCHEMAS:
            await self.quarantine(record, f"unknown-schema:{event.get('schemaversion')}", 0)
            return
        parent = broker.header(record, telemetry.TRACEPARENT) or event.get(telemetry.TRACEPARENT)
        with telemetry.span(f"process {record.topic}", "CONSUMER", parent=parent,
                            **{"messaging.system": "kafka", "messaging.destination.name": record.topic,
                               "messaging.message.id": event["id"], "messaging.kafka.offset": record.offset}):
            await self.coverage_requested(record, upgrade(event))

    async def coverage_requested(self, record: ConsumerRecord, event: dict[str, Any]) -> None:
        event_id, data = uuid.UUID(event["id"]), event["data"]
        op_id = data["operation_id"]
        step = await coverage.begin(event_id, op_id)
        if step.skip_reason == "unknown-operation":
            await self.quarantine(record, "unknown-operation", 0)
            return
        if step.skip_reason:
            log("coverage.skipped", operation_id=op_id, event_id=str(event_id), reason=step.skip_reason)
            return

        outcome, attempts = None, 0
        if step.go:
            outcome, attempts = await self.call_insurer(op_id, data)
            if outcome.kind == "unavailable":
                await self.quarantine(record, f"insurer-unavailable:{outcome.reason}", attempts)
                await coverage.park(op_id, outcome.reason or "unavailable", attempts)
                return
            fault("after_external_before_commit")  # О4.4: ефект у страховій є, локально ще не зафіксовано
        status = await coverage.finish(event_id, data, outcome, attempts)
        log("coverage.finished", operation_id=op_id, event_id=str(event_id), status=status,
            outcome=outcome.kind if outcome else step.stop_reason, attempts=attempts, **telemetry.trace_field())

    async def call_insurer(self, op_id: str, data: dict[str, Any]) -> tuple[insurer.Outcome, int]:
        payload = {k: data[k] for k in ("booking_id", "patient_id", "doctor_day_id", "slots", "visit_type")}
        outcome = insurer.Outcome("unavailable")
        for attempt in range(1, config.WORKER_ATTEMPTS + 1):
            with telemetry.span("POST insurer", "CLIENT", **{"peer.service": "external-sim", "attempt": attempt}):
                outcome = await insurer.reserve_coverage(self.http, op_id, payload)
            if outcome.kind != "unavailable":
                return outcome, attempt
            if attempt == config.WORKER_ATTEMPTS:
                break
            backoff = random.uniform(0, min(config.WORKER_BACKOFF_CAP_S, config.WORKER_BACKOFF_S * 2 ** (attempt - 1)))
            pause = max(backoff, outcome.retry_after_s)
            log("insurer.retry", operation_id=op_id, attempt=attempt, reason=outcome.reason, pause_s=round(pause, 2))
            await asyncio.sleep(pause)
        return outcome, config.WORKER_ATTEMPTS

    async def quarantine(self, record: ConsumerRecord, reason: str, attempts: int) -> None:
        """Д4.4: ті самі ключ і значення (id події не змінюється), причина — у заголовках."""
        headers = {
            "dlq-reason": reason,
            "dlq-attempts": str(attempts),
            "dlq-source": f"{record.topic}/{record.partition}/{record.offset}",
            "dlq-time": datetime.now(UTC).isoformat(),
        }
        await self.producer.send_and_wait(
            DLQ, key=record.key, value=record.value,
            headers=[(k, v.encode()) for k, v in headers.items()],
        )
        log("event.quarantined", reason=reason, attempts=attempts, source=headers["dlq-source"])


def upgrade(event: dict[str, Any]) -> dict[str, Any]:
    """Адаптер схеми 1 (версія N) до внутрішньої моделі: той самий конверт і id, тип — за кількістю слотів,
    як у запасному правилі сервера. Відсутнього змісту не вигадує: slots в обох схемах обов'язкове."""
    if event.get("schemaversion", 1) == 1:
        data = {**event["data"], "visit_type": visit_types.legacy_type(int(event["data"]["slots"]))}
        return {**event, "data": data}
    return event


def _parse(raw: bytes | None) -> dict[str, Any] | None:
    """Конверт CloudEvents; None — повідомлення неможливо обробити (отруйне)."""
    try:
        event = json.loads(raw or b"")
        uuid.UUID(event["id"])
        if not isinstance(event["type"], str) or not isinstance(event.get("data", {}), dict):
            return None
        schema = event.get("schemaversion", 1)
        if event["type"] == "coverage.requested" and schema in SCHEMAS:  # невідому схему не розбирати: карантин
            data = event["data"]
            for field in ("operation_id", "booking_id", "patient_id", "doctor_day_id", "slots"):
                data[field]  # noqa: B018 - наявність полів
            if schema == 2:
                data["visit_type"]  # noqa: B018
        return event
    except (ValueError, KeyError, TypeError):
        return None


async def main(stop: asyncio.Event) -> None:
    telemetry.install()
    await db.open_pool(size=2)
    reader = asyncio.create_task(_read_forever(stop))
    await stop.wait()
    started = time.monotonic()
    log("worker.draining", limit_s=config.WORKER_DRAIN_S)
    done, _ = await asyncio.wait({reader}, timeout=config.WORKER_DRAIN_S)
    if not done:  # подія в обробці не встигла: без підтвердження, прийде знову
        log("worker.drain_timeout", limit_s=config.WORKER_DRAIN_S)
        reader.cancel()
    await asyncio.gather(reader, return_exceptions=True)
    log("worker.drained", seconds=round(time.monotonic() - started, 2), timed_out=not done)
    await db.close_pool()


async def _read_forever(stop: asyncio.Event) -> None:
    """Збій бази чи брокера не є проблемою повідомлення: процес перепідключається й читає з останньої
    зафіксованої позиції, тож незавершена подія прийде знову."""
    while not stop.is_set():
        try:
            producer = await broker.start_producer()
            try:
                async with httpx.AsyncClient() as http:
                    await broker.consume(TOPIC, config.GROUP_ID, Worker(producer, http).handle, stop)
            finally:
                await producer.stop()
        except asyncio.CancelledError:
            raise
        except Exception as exc:  # noqa: BLE001 - обробник має пережити будь-яку помилку інфраструктури
            log("worker.reader_error", error=type(exc).__name__, detail=str(exc)[:200])
            await asyncio.sleep(2)


if __name__ == "__main__":
    background.run(main)
