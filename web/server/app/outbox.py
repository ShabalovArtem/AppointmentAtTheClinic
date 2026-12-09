"""Transactional Outbox (О4.2) і конверт подій CloudEvents 1.0 (Д4.1).

`add()` викликається В ТІЙ САМІЙ транзакції, що змінює предметний стан: подія й зміна фіксуються
разом або не фіксуються взагалі. Запит ніколи не надсилає подію в брокер сам — це робить окремий
процес app.publisher. Конверт будується тут один раз і зберігається цілком, тому повторна
публікація надсилає ту саму подію з тим самим id.
"""

import uuid
from datetime import UTC, datetime
from typing import Any

from psycopg import AsyncConnection
from psycopg.types.json import Jsonb

DOMAIN_EVENTS = "domain-events"
NOTIFICATIONS = "notifications"
SOURCE = "/clinic/web"


def envelope(event_id: uuid.UUID, event_type: str, subject: str, version: int, data: dict[str, Any],
             time: datetime) -> dict[str, Any]:
    """CloudEvents 1.0, структурний режим. subject — ідентифікатор сутності, entityversion — її версія."""
    return {
        "specversion": "1.0",
        "id": str(event_id),
        "source": SOURCE,
        "type": event_type,
        "subject": subject,
        "time": time.isoformat(),
        "datacontenttype": "application/json",
        "entityversion": version,
        "data": data,
    }


async def add(conn: AsyncConnection, topic: str, event_type: str, subject: str, version: int,
              data: dict[str, Any], key: str | None = None) -> uuid.UUID:
    """Записує подію в outbox поточної транзакції. Ключ повідомлення — ідентифікатор сутності."""
    event_id = uuid.uuid7()  # зростає в часі: індекс outbox_unpublished лишається компактним
    body = envelope(event_id, event_type, subject, version, data, datetime.now(UTC))
    await conn.execute(
        "INSERT INTO outbox (id, topic, message_key, envelope) VALUES (%s, %s, %s, %s)",
        (event_id, topic, key or subject, Jsonb(body)),
    )
    return event_id
