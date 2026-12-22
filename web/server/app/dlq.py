"""Карантин domain-events.dlq (Д4.4): перегляд і повторне оброблення.

    docker compose exec worker python -m app.dlq list     # усі повідомлення карантину (JSON-рядки)
    docker compose exec worker python -m app.dlq replay   # нові з часу попереднього replay -> domain-events

replay повертає ТЕ САМЕ значення з тим самим ключем: id події не змінюється, тож дедуплікація
processed_event і ключ страхової (= id операції) не дадуть другого ефекту. Позицію групи dlq-replay
фіксується після підтвердження брокера, тож кожне повідомлення карантину повертається один раз.
"""

import asyncio
import json
import sys
import time

from aiokafka import AIOKafkaConsumer, TopicPartition

from . import broker
from . import config

DLQ = "domain-events.dlq"
TARGET = "domain-events"


async def _drain(consumer: AIOKafkaConsumer, on_record) -> int:
    """Читає до кінця карантину на момент старту (після призначення розділів).

    Зіпсоване повідомлення після replay одразу знову потрапляє в карантин: без цієї межі replay
    читав би його по колу нескінченно.
    """
    deadline = time.monotonic() + 15
    while not consumer.assignment() and time.monotonic() < deadline:
        await consumer.getmany(timeout_ms=200)  # поштовх до приєднання до групи
    if not consumer.assignment():
        raise SystemExit("no partitions assigned")
    ends = await consumer.end_offsets(consumer.assignment())
    count = 0
    while any([await consumer.position(tp) < end for tp, end in ends.items()]):
        batch = await consumer.getmany(timeout_ms=1000)
        for tp, records in batch.items():
            for record in records:
                if record.offset < ends[tp]:
                    await on_record(record)
                    count += 1
    return count


def _describe(record) -> dict:
    try:
        event = json.loads(record.value)
        event_id, event_type = event.get("id"), event.get("type")
    except ValueError:
        event_id = event_type = None
    return {"offset": record.offset, "partition": record.partition,
            "key": record.key.decode() if record.key else None, "event_id": event_id, "type": event_type,
            "headers": {k: v.decode() for k, v in record.headers}}


async def list_all() -> int:
    consumer = AIOKafkaConsumer(DLQ, bootstrap_servers=config.KAFKA_BOOTSTRAP, group_id=None,
                                auto_offset_reset="earliest", enable_auto_commit=False)
    await consumer.start()
    try:
        async def show(record) -> None:
            print(json.dumps(_describe(record), ensure_ascii=False), flush=True)

        return await _drain(consumer, show)
    finally:
        await consumer.stop()


async def replay() -> int:
    consumer = AIOKafkaConsumer(DLQ, bootstrap_servers=config.KAFKA_BOOTSTRAP, group_id="dlq-replay",
                                auto_offset_reset="earliest", enable_auto_commit=False)
    producer = await broker.start_producer()
    await consumer.start()
    try:
        async def resend(record) -> None:
            headers = [(k, v) for k, v in record.headers if not k.startswith("dlq-")]
            headers.append(("replayed-from", f"{DLQ}/{record.partition}/{record.offset}".encode()))
            await producer.send_and_wait(TARGET, key=record.key, value=record.value, headers=headers)
            await consumer.commit({TopicPartition(record.topic, record.partition): record.offset + 1})
            print(json.dumps({"replayed": _describe(record)}, ensure_ascii=False), flush=True)

        return await _drain(consumer, resend)
    finally:
        await consumer.stop()
        await producer.stop()


def main() -> None:
    command = sys.argv[1] if len(sys.argv) > 1 else "list"
    if command not in ("list", "replay"):
        raise SystemExit("usage: python -m app.dlq list|replay")
    count = asyncio.run(list_all() if command == "list" else replay())
    print(json.dumps({"command": command, "count": count}), flush=True)


if __name__ == "__main__":
    main()
