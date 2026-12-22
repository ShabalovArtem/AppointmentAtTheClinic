"""Thin helpers over Kafka (aiokafka) for the publisher, the handler and the gateways.

They only connect, send and read. What is sent, when a message counts as processed, which
consumer group a process uses (one per handler, one per gateway or one shared) are the
decisions of labs 4 and 5. With RabbitMQ instead of Kafka write the same two helpers for it.
"""

import asyncio
import json
from collections.abc import Awaitable, Callable

from aiokafka import AIOKafkaConsumer, AIOKafkaProducer
from aiokafka.structs import ConsumerRecord, OffsetAndMetadata, TopicPartition

from . import config


async def start_producer() -> AIOKafkaProducer:
    """acks="all": send() returns after the broker stored the message (O4.2 relies on this)."""
    producer = AIOKafkaProducer(bootstrap_servers=config.KAFKA_BOOTSTRAP, acks="all", enable_idempotence=True)
    await producer.start()
    return producer


async def send(
    producer: AIOKafkaProducer, topic: str, key: str, value: dict, headers: dict[str, str] | None = None
) -> None:
    await producer.send_and_wait(
        topic,
        key=key.encode(),
        value=json.dumps(value, ensure_ascii=False).encode(),
        headers=[(name, data.encode()) for name, data in (headers or {}).items()],
    )


def header(record: ConsumerRecord, name: str) -> str | None:
    return next((value.decode(errors="replace") for key, value in record.headers if key == name), None)


async def consume(topic: str, group_id: str, handle: Callable[[ConsumerRecord], Awaitable[None]],
                  stop: asyncio.Event | None = None, offset_reset: str = "earliest") -> None:
    """Read `topic` in `group_id`; the offset of a record is committed only after `handle` returned.

    If `handle` raises, the offset is not committed and the process stops: after a restart the
    message comes again. O6.3: once `stop` is set, no new record is taken - the one in hand is
    finished and committed, the rest of the fetched batch stays uncommitted and comes again.
    """
    stop = stop or asyncio.Event()
    consumer = AIOKafkaConsumer(
        topic,
        bootstrap_servers=config.KAFKA_BOOTSTRAP,
        group_id=group_id,
        enable_auto_commit=False,
        auto_offset_reset=offset_reset,  # only for a group without a committed offset
    )
    await consumer.start()
    try:
        while not stop.is_set():
            batch = await consumer.getmany(timeout_ms=500)
            for tp, records in batch.items():
                for record in records:
                    if stop.is_set():
                        return
                    await handle(record)
                    # exactly this record: commit() without arguments would also confirm the unhandled rest of the batch
                    await consumer.commit({TopicPartition(tp.topic, tp.partition): OffsetAndMetadata(record.offset + 1, "")})
    finally:
        await consumer.stop()
