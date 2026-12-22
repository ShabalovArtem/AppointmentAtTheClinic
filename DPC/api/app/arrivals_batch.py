"""ЛР5 (О5.5): пакетний розрахунок вікон arrivals без Spark - для порівняння з потоковою задачею.

Ті самі правила, що в spark/jobs/stream.py, записані незалежно звичайним Python:
  - вікно [початок, кінець) довжини W, вирівняне від 1970-01-01T00:00Z; подія на межі - у наступному вікні;
  - усунення дублів за event_id (якщо його ввімкнено в запиті): лишається перша копія в порядку топіка;
  - службова подія tick не рахується, але, як і в потоці, входить у максимальний час події;
  - видаються лише вікна, які потік фіналізував би після всього топіка: кінець ≤ max(event_time) − затримка.

Запізнення тут не застосовується: пакет рахує всі події. Тому рівність із потоком очікується для сценарію,
у якому всі події надходять у межах допустимого запізнення (О5.5).
"""

import json
import uuid
from collections import Counter
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta

from . import config

TICK = "tick"
EPOCH = datetime(1970, 1, 1, tzinfo=UTC)


@dataclass(frozen=True)
class Event:
    event_id: str
    doctor_id: str
    late_min: int
    event_time: datetime


def iso(moment: datetime) -> str:
    return moment.astimezone(UTC).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def parse(value: bytes | None) -> Event | None:
    """Подія з повідомлення Kafka; неповну чи пошкоджену подію потік теж пропускає (from_json → null)."""
    try:
        e = json.loads(value or b"")
        moment = datetime.fromisoformat(e["event_time"])
        if not (e.get("event_id") and e.get("doctor_id")) or moment.tzinfo is None:
            return None
        return Event(e["event_id"], e["doctor_id"], int(e.get("late_min") or 0), moment.astimezone(UTC))
    except (ValueError, TypeError, KeyError):
        return None


@dataclass(frozen=True)
class Counted:
    """Події, що рахуються, у порядку топіка, і час, до якого потік фіналізував би результат."""
    events: list[Event]
    duplicates: int
    ticks: int
    max_time: datetime | None
    watermark: datetime | None

    def stats(self, messages: int, still_open: int) -> dict:
        return {"messages": messages, "duplicates_removed": self.duplicates, "ticks": self.ticks,
                "counted": len(self.events), "windows_open": still_open,
                "max_event_time": iso(self.max_time) if self.max_time else None,
                "final_watermark": iso(self.watermark) if self.watermark else None}


def _select(events: list[Event], watermark_minutes: int, dedup: bool) -> Counted:
    seen: set[str] = set()
    counted: list[Event] = []
    duplicates = ticks = 0
    for e in events:
        if dedup and e.event_id in seen:
            duplicates += 1
            continue
        seen.add(e.event_id)
        if e.doctor_id == TICK:
            ticks += 1
            continue
        counted.append(e)

    max_time = max((e.event_time for e in events), default=None)
    watermark = max_time - timedelta(minutes=watermark_minutes) if max_time else None
    return Counted(counted, duplicates, ticks, max_time, watermark)


def aggregate(events: list[Event], window_minutes: int, watermark_minutes: int, dedup: bool,
              slide_minutes: int | None = None) -> dict:
    """Фіксовані вікна; зі slide_minutes - ковзні (Д5.1): подія входить у кожне вікно, що її містить."""
    width, step = timedelta(minutes=window_minutes), timedelta(minutes=slide_minutes or window_minutes)
    chosen = _select(events, watermark_minutes, dedup)
    watermark = chosen.watermark
    arrivals: Counter[tuple[str, datetime]] = Counter()
    late: Counter[tuple[str, datetime]] = Counter()
    for e in chosen.events:
        start = EPOCH + (e.event_time - EPOCH) // step * step
        while start > e.event_time - width:
            arrivals[e.doctor_id, start] += 1
            late[e.doctor_id, start] += e.late_min > 0
            start -= step
    windows = [
        {"doctor_id": doctor, "window_start": iso(start), "window_end": iso(start + width),
         "arrivals": count, "late_arrivals": late[doctor, start]}
        for (doctor, start), count in arrivals.items()
        if watermark is not None and start + width <= watermark
    ]
    windows.sort(key=lambda w: (w["window_start"], w["doctor_id"]))
    return {
        "stats": chosen.stats(len(events), len(arrivals) - len(windows)),
        "windows": windows,
    }


def sessions(events: list[Event], gap_minutes: int, watermark_minutes: int, dedup: bool) -> dict:
    """Сеанси (Д5.2): усі події лікаря за часом; пауза ≥ gap починає новий сеанс."""
    gap = timedelta(minutes=gap_minutes)
    chosen = _select(events, watermark_minutes, dedup)
    by_doctor: dict[str, list[list[Event]]] = {}
    for e in sorted(chosen.events, key=lambda e: e.event_time):
        found = by_doctor.setdefault(e.doctor_id, [])
        if found and e.event_time - found[-1][-1].event_time < gap:
            found[-1].append(e)
        else:
            found.append([e])
    everything = [(doctor, s) for doctor, found in by_doctor.items() for s in found]
    done = [{"doctor_id": doctor, "session_start": iso(s[0].event_time), "session_end": iso(s[-1].event_time),
             "arrivals": len(s), "late_arrivals": sum(e.late_min > 0 for e in s)}
            for doctor, s in everything if chosen.watermark and s[-1].event_time + gap <= chosen.watermark]
    done.sort(key=lambda s: (s["session_start"], s["doctor_id"]))
    return {"stats": chosen.stats(len(events), len(everything) - len(done)), "sessions": done}


def read_topic(topic: str, timeout_s: float = 30.0) -> tuple[list[Event], int]:
    """Усі повідомлення топіка від початку до поточного кінця кожної партиції (виконується в потоці)."""
    from confluent_kafka import OFFSET_BEGINNING, Consumer, KafkaException, TopicPartition

    consumer = Consumer({"bootstrap.servers": config.KAFKA_BOOTSTRAP, "group.id": f"panel-batch-{uuid.uuid4()}",
                         "enable.auto.commit": False, "auto.offset.reset": "earliest"})
    try:
        meta = consumer.list_topics(topic, timeout=10).topics.get(topic)
        if meta is None or meta.error is not None or not meta.partitions:
            raise LookupError(topic)
        # (low, high): після видалення за строком зберігання low = high - партиція порожня, чекати нічого
        offsets = {p: consumer.get_watermark_offsets(TopicPartition(topic, p), timeout=10) for p in meta.partitions}
        ends = {p: high for p, (_low, high) in offsets.items()}
        pending = {p for p, (low, high) in offsets.items() if high > low}
        consumer.assign([TopicPartition(topic, p, OFFSET_BEGINNING) for p in pending])

        events, skipped, read = [], 0, 0
        deadline = datetime.now(UTC) + timedelta(seconds=timeout_s)
        while pending:
            if datetime.now(UTC) > deadline:
                raise TimeoutError(f"topic {topic}: partitions {sorted(pending)} not read to the end")
            msg = consumer.poll(1.0)
            if msg is None:
                continue
            if msg.error():
                raise KafkaException(msg.error())
            read += 1
            if read > config.PANEL_BATCH_MAX:
                raise OverflowError(f"topic {topic} has more than {config.PANEL_BATCH_MAX} messages")
            event = parse(msg.value())
            if event is None:
                skipped += 1
            else:
                events.append(event)
            if msg.offset() >= ends[msg.partition()] - 1:
                pending.discard(msg.partition())
        return events, skipped
    finally:
        consumer.close()
