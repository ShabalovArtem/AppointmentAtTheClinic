"""Клієнт ресурсу (сервіс api): реєстрація покоління, читання роботи, захищений запис."""

import http.client
import json
import urllib.error
import urllib.parse
import urllib.request
from typing import Any

from clock import CLOCK, HEADER


class Resource:
    def __init__(self, url: str, token: str, timeout_s: float = 5.0) -> None:
        self.url = url.rstrip("/")
        self.token = token
        self.timeout_s = timeout_s

    def call(self, method: str, path: str, body: dict | None = None) -> tuple[int, Any]:
        """(статус, JSON або None). Мережеву помилку й обірвану відповідь піднімає як OSError: запис тоді
        повторюють з тим самим operation_id. Тіло не JSON (проксі, перезапуск api) - (статус, None)."""
        request = urllib.request.Request(self.url + path, method=method,
                                         data=json.dumps(body).encode() if body is not None else None,
                                         headers={"Authorization": f"Bearer {self.token}",
                                                  "Content-Type": "application/json", HEADER: str(CLOCK.tick())})
        try:
            with urllib.request.urlopen(request, timeout=self.timeout_s) as reply:
                _merge_clock(reply.headers)
                return reply.status, _json(reply.read())
        except urllib.error.HTTPError as exc:
            _merge_clock(exc.headers)
            return exc.code, _json(exc.read())
        except http.client.HTTPException as exc:
            raise OSError(f"{type(exc).__name__}: {exc}") from exc

    def establish(self, role: str, owner: str, generation: int) -> tuple[int, Any]:
        return self.call("POST", "/v1/coordinator/generations",
                         {"role": role, "owner": owner, "generation": generation})

    def work(self, days: list[str]) -> dict[str, Any]:
        query = urllib.parse.urlencode([("doctor_day_id", d) for d in days])
        status, data = self.call("GET", "/v1/waitlist/work" + (f"?{query}" if query else ""))
        if status != 200:
            raise OSError(f"work: HTTP {status}")
        return data

    def assign(self, **body: Any) -> tuple[int, Any]:
        return self.call("POST", "/v1/assignments", body)


def _merge_clock(headers: Any) -> None:
    if (sent := headers.get(HEADER, "")).isdigit():
        CLOCK.receive(int(sent))


def _json(raw: bytes) -> Any:
    try:
        return json.loads(raw or b"null")
    except ValueError:
        return None
