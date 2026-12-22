"""Мінімальний клієнт Server-Sent Events на stdlib (Д5.3): видно статус відмови й кожне поле події."""

import http.client
import json
import time
from urllib.parse import urlsplit

ORIGIN = "http://localhost:8081"


class SSE:
    def __init__(self, url: str, origin: str | None = ORIGIN, last_event_id: int | None = None,
                 timeout: float = 10.0) -> None:
        parts = urlsplit(url)
        self.conn = http.client.HTTPConnection(parts.hostname, parts.port or 80, timeout=timeout)
        headers = {"Accept": "text/event-stream"}
        if origin:
            headers["Origin"] = origin
        if last_event_id is not None:
            headers["Last-Event-ID"] = str(last_event_id)
        self.conn.request("GET", f"{parts.path}?{parts.query}", headers=headers)
        self.sock = self.conn.sock  # http.client відпускає сокет, коли довжина відповіді невідома
        self.response = self.conn.getresponse()
        self.status = self.response.status
        self.headers = {k.lower(): v for k, v in self.response.getheaders()}

    def recv(self, timeout: float = 10.0) -> dict | None:
        """Наступна подія {event, id, data}; None - потік завершено; TimeoutError - тиша."""
        self.sock.settimeout(timeout)
        event: dict = {}
        while True:
            line = self.response.readline().decode().rstrip("\r\n")
            if not line:
                if event:
                    return event
                if self.response.isclosed() or not self.response.length and self.response.length is not None:
                    return None
                if not self.response.chunked:
                    return None
                continue
            if line.startswith(":"):
                continue
            field, _, value = line.partition(": ")
            event[field] = json.loads(value) if field == "data" else value

    def until(self, stop, timeout: float = 15.0) -> list[dict]:
        """Події до виконання stop(events), кінця потоку або тайм-ауту."""
        events: list[dict] = []
        deadline = time.monotonic() + timeout
        while not stop(events) and (left := deadline - time.monotonic()) > 0:
            try:
                e = self.recv(left)
            except TimeoutError:
                break
            if e is None:
                break
            events.append(e)
        return events

    def close(self) -> None:
        self.response.close()
        self.sock.close()
        self.conn.close()


def positions(events: list[dict]) -> list[int]:
    return [int(e["id"]) for e in events if e.get("event") == "notification"]
