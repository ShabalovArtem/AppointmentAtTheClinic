"""Адресна маршрутизація сповіщень (Д5.1), окремий процес: `python -m app.router` (сервіс router).

DELIVERY_MODE=broadcast (типово): кожен шлюз читає весь топік notifications; цей процес лише чекає.
DELIVERY_MODE=routed: топік читає router (група router), знаходить у реєстрі (routes.py) шлюзи з живими з'єднаннями
адресата й публікує подію лише в їхні канали Redis. Користувач не в мережі - подію не надсилають нікуди.

PUBLISH повертає кількість підписників. Нуль означає, що шлюзу вже немає, а його оренда ще не сплила: router прибирає
такі маршрути точково, перечитує реєстр (клієнт міг перейти до іншого шлюзу) і повторює один раз.
Позиція Kafka фіксується після публікації: доставка «не менше одного разу», повтор клієнт відкидає за позицією.
"""

import asyncio
import json

from aiokafka.structs import ConsumerRecord

from . import background
from . import broker
from . import cache
from . import config
from . import routes
from . import telemetry
from .jsonlog import log

TOPIC = "notifications"


async def handle(record: ConsumerRecord) -> None:
    with telemetry.span(f"route {TOPIC}", "CONSUMER", parent=broker.header(record, telemetry.TRACEPARENT)):
        await route(record)


async def route(record: ConsumerRecord) -> None:
    try:
        user_id = json.loads(record.value)["data"]["user_id"]
    except (ValueError, KeyError, TypeError):
        log("router.malformed", partition=record.partition, offset=record.offset)
        return
    delivered: set[str] = set()
    for _ in range(2):
        found = await routes.lookup(user_id)
        dead = []
        for gateway in {r.gateway for r in found} - delivered:
            if await cache.client().publish(routes.channel(gateway), record.value):
                delivered.add(gateway)
            else:
                dead += [r for r in found if r.gateway == gateway]
        if not dead:
            break
        log("router.dead_route", user_id=user_id, routes=[r.member for r in dead])
        for r in dead:
            await routes.remove(r)
    log("router.routed", user_id=user_id, gateways=sorted(delivered), offset=record.offset)


async def main(stop: asyncio.Event) -> None:
    telemetry.install()
    if config.DELIVERY_MODE != "routed":
        log("router.idle", delivery_mode=config.DELIVERY_MODE)
        await stop.wait()
        return
    while not stop.is_set():
        try:
            await broker.consume(TOPIC, config.GROUP_ID, handle, stop, offset_reset="latest")
        except Exception as exc:  # noqa: BLE001 - Redis чи брокер недоступні: подія прийде знову
            log("router.error", error=type(exc).__name__, detail=str(exc)[:200])
            await asyncio.sleep(1)
    await cache.close()


if __name__ == "__main__":
    background.run(main)
