"""Клієнт страхової компанії — зовнішньої системи картки C02 (симулятор external-sim, POST /coverage).

Ключ ідемпотентності постачальника — ідентифікатор операції: повтор із тим самим ключем повертає
збережений результат без другого резервування покриття. Час очікування обмежений EXTERNAL_TIMEOUT_S.
Три класи відповіді обробник розрізняє так:
  accepted     — покриття зарезервовано (effect_id);
  rejected     — відмова за предметним правилом («поліс не покриває»), остаточна;
  unavailable  — 503, тайм-аут або немає з'єднання: тимчасово, можна повторити тим самим ключем.
"""

from dataclasses import dataclass
from typing import Any

import httpx

from . import config
from . import telemetry


@dataclass(frozen=True)
class Outcome:
    kind: str  # accepted | rejected | unavailable
    effect_id: str | None = None
    reason: str | None = None
    retry_after_s: float = 0.0


async def reserve_coverage(client: httpx.AsyncClient, operation_id: str, payload: dict[str, Any]) -> Outcome:
    try:
        reply = await client.post(
            config.EXTERNAL_URL + config.EXTERNAL_ROUTE,
            json=payload,
            headers={"Idempotency-Key": operation_id, **telemetry.carrier()},
            timeout=config.EXTERNAL_TIMEOUT_S,
        )
    except httpx.TimeoutException:
        return Outcome("unavailable", reason="timeout")
    except httpx.TransportError as exc:
        return Outcome("unavailable", reason=type(exc).__name__)

    if reply.status_code == 200:
        body = reply.json()
        if body.get("status") == "accepted":
            return Outcome("accepted", effect_id=body.get("effect_id"))
        if body.get("status") == "rejected":
            return Outcome("rejected", reason=body.get("reason") or "rejected")
    retry_after = reply.headers.get("retry-after", "")
    return Outcome("unavailable", reason=f"http-{reply.status_code}",
                   retry_after_s=float(retry_after) if retry_after.isdigit() else 0.0)
