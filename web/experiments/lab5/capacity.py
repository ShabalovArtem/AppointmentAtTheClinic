"""100 з'єднань: розподіл між шлюзами й пам'ять (Web Д5.4).

Із кореня проєкту (стек запущено):  python web/experiments/lab5/capacity.py   (~1,5 хв)

Для кожного каналу шлюзи перезапускаються (пам'ять не повертається системі після закриття), потім 100 з'єднань
відкриваються через nginx порціями по 20: 10 користувачів по 10 вкладок. WebSocket - зі стисненням
permessage-deflate, як у браузері, і без нього. Пам'ять - VmRSS процесу (GET /v1/connections шлюзу).
Нахил прямої RSS(кількість з'єднань) - ціна одного з'єднання; він не містить пам'яті порожнього процесу.
Наприкінці кожному користувачеві - 5 сповіщень: усі 100 з'єднань мають отримати їх наживо.
"""

import argparse
import sys
import time
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent))
import lab5common as w  # noqa: E402
from lab5common import SSE, c, check  # noqa: E402
from sseclient import positions  # noqa: E402

TOTAL, STEP, USERS, NOTES = 100, 20, 10, 5


class SseClient:
    def __init__(self, token: str) -> None:
        self.stream = SSE(f"{w.WS_NGINX}/v1/sse?ticket={w.ticket(token)['ticket']}")
        self.instance = self.stream.recv()["data"]["instance"]
        self.close = self.stream.close

    def received(self) -> list[int]:
        return positions(self.stream.until(lambda ev: NOTES in positions(ev), 10))


class WsClient:
    def __init__(self, token: str, deflate: bool) -> None:
        self.ws, ready = w.connect(token, deflate=deflate)
        self.instance = ready["instance"]
        self.close = self.ws.close

    def received(self) -> list[int]:
        got: list[int] = []
        deadline = time.monotonic() + 10
        while NOTES not in got and time.monotonic() < deadline:
            got += [m["position"] for m in self.ws.drain(0.3) if m["type"] == "notification"]
        return got


KINDS = {"ws": lambda t: WsClient(t, False), "ws-deflate": lambda t: WsClient(t, True), "sse": SseClient}


def state() -> dict[str, dict]:
    return {name: c.call(url, "GET", "/v1/connections")[2] for name, url in w.GATEWAYS.items()}


def slope(points: list[tuple[int, float]]) -> float:
    """КБ на з'єднання: нахил за методом найменших квадратів."""
    n = len(points)
    mx, my = sum(x for x, _ in points) / n, sum(y for _, y in points) / n
    return round(1024 * sum((x - mx) * (y - my) for x, y in points) / sum((x - mx) ** 2 for x, _ in points), 1)


def run(kind: str) -> dict:
    w.recreate(("gateway-a", "gateway-b"))
    users = [w.patient("l5cap") for _ in range(USERS)]
    clients: list = []
    points = {name: [(0, s["rss_mb"])] for name, s in state().items()}
    with ThreadPoolExecutor(10) as pool:
        while len(clients) < TOTAL:
            batch = [users[(len(clients) + i) % USERS]["token"] for i in range(STEP)]
            clients += pool.map(KINDS[kind], batch)
            time.sleep(1.5)
            for name, s in state().items():
                points[name].append((s["connections"], s["rss_mb"]))
        for u in users:
            w.send(u["id"], NOTES)
        complete = sum(got == list(range(1, NOTES + 1)) for got in pool.map(lambda x: x.received(), clients))
    after = {name: s["rss_mb"] for name, s in state().items()}
    for x in clients:
        x.close()
    return {"kind": kind, "distribution": dict(Counter(x.instance for x in clients)), "complete": complete,
            "rss_mb_by_connections": points, "kb_per_connection": {n: slope(p) for n, p in points.items()},
            "rss_after_notifications_mb": after}


def main() -> int:
    c.utf8_stdout()
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", default="web/results/lab5/capacity")
    a = ap.parse_args()
    for kind in KINDS:
        r = run(kind)
        d = r["distribution"]
        check(f"{kind}: 100 з'єднань поділено порівну (least_conn), кожне отримало всі сповіщення",
              sum(d.values()) == TOTAL and len(d) == 2 and max(d.values()) - min(d.values()) <= 10 and r["complete"] == TOTAL, r)
    return w.finish(a.out)


if __name__ == "__main__":
    raise SystemExit(main())
