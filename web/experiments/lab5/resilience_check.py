"""Контроль з'єднання, повільний клієнт, балансування з'єднань (Web Д5.5, Д5.6, Д5.7).

Із кореня проєкту (стек запущено):  python web/experiments/lab5/resilience_check.py   (~2,5 хв)

Д5.5  Через nginx (proxy_read_timeout 60 с) два з'єднання на 75 с без сповіщень: живе відповідає pong на
      ping (кожні 20 с) і лишається відкритим довше за 60 с; «мертве» мовчить (не читає й не відповідає) —
      шлюз закриває його кодом 4000 через HEARTBEAT_TIMEOUT_S (45 с) після останнього pong.
Д5.6  Клієнт у мережі Docker із буфером прийому 4 КБ 20 с не читає сокет, поки для нього формується 400 сповіщень по 4 КБ:
      черга з'єднання не перевищує SEND_BUFFER (64), шлюз закриває з'єднання кодом 1013; після нового
      підключення клієнт дочитує всі 400 позицій з історії.
Д5.7  20 з'єднань через nginx (least_conn) до й після перезапуску шлюзу: наявні з'єднання не переносяться,
      розподіл змінюють лише нові підключення.
"""

import argparse
import json
import subprocess
import sys
import threading
import time
from collections import Counter
from datetime import UTC, datetime
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent))
import lab5common as w  # noqa: E402
from lab5common import Closed, Feed, WS, c, check  # noqa: E402

SEND_BUFFER = 64


def heartbeat() -> None:
    u = w.patient("l5h")
    since = datetime.now(UTC).isoformat()
    live, _ = w.connect(u["token"])
    dead = WS(f"{w.WS_NGINX}/v1/ws?ticket={w.ticket(u['token'])['ticket']}", auto_pong=False)
    pings, started = [], time.monotonic()

    def listen() -> None:
        while time.monotonic() - started < 75:
            try:
                m = live.recv(timeout=80 - (time.monotonic() - started))
            except (TimeoutError, Closed):
                return
            if m.get("type") == "ping":
                pings.append(round(time.monotonic() - started, 1))

    t = threading.Thread(target=listen)
    t.start()
    t.join()
    open_s = round(time.monotonic() - started, 1)
    alive = live.closed is None
    closed = [e for e in w.gateway_log("gateway-a", since, "ws.closed") + w.gateway_log("gateway-b", since, "ws.closed")
              if e.get("user_id") == u["id"]]
    dead_close = [e for e in closed if e.get("reason") == "heartbeat-timeout"]
    check("живе з'єднання через nginx відкрите довше за proxy_read_timeout (60 с) завдяки ping/pong",
          alive and open_s >= 70 and len(pings) >= 3, {"open_s": open_s, "pings_at_s": pings})
    check("мовчазне з'єднання шлюз закриває кодом 4000 (немає pong 45 с)",
          len(dead_close) == 1 and dead_close[0]["code"] == 4000 and 44 <= dead_close[0]["seconds"] <= 66,
          {"closed": dead_close})
    live.close()
    dead.close()


def slow_client() -> None:
    """Клієнт у мережі Docker (slow_reader.py) підключається до шлюзу з буфером прийому 4 КБ і 20 с не читає."""
    u = w.patient("l5w")
    since = datetime.now(UTC).isoformat()
    here = Path(__file__).parent
    code = (here / "wsclient.py").read_text(encoding="utf-8") + (here / "slow_reader.py").read_text(encoding="utf-8")
    url = f"http://gateway-a:8000/v1/ws?ticket={w.ticket(u['token'])['ticket']}"
    proc = subprocess.Popen(["docker", "compose", "exec", "-T", "app-a", "python", "-", url, "20"], cwd=c.ROOT,
                            stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True, encoding="utf-8")
    proc.stdin.write(code)
    proc.stdin.close()
    ready = json.loads(proc.stdout.readline())
    w.send(u["id"], 400, size=4096)
    done = json.loads(proc.stdout.readline())
    proc.wait(timeout=60)
    overflow = [e for e in w.gateway_log("gateway-a", since, "ws.overflow") if e.get("user_id") == u["id"]]
    closed = [e for e in w.gateway_log("gateway-a", since, "ws.closed") if e.get("user_id") == u["id"]]
    check("черга не перевищує межу; переповнення — закриття 1013",
          ready.get("phase") == "ready" and len(overflow) == 1 and overflow[0]["queued"] == SEND_BUFFER
          and closed and closed[0]["code"] == 1013 and closed[0]["peak_queue"] <= SEND_BUFFER,
          {"overflow": overflow, "closed": closed, "client": done})

    feed = Feed(u["token"])
    feed.open()
    check("після нового підключення клієнт дочитав усі 400 сповіщень з історії", feed.contiguous(1, 400),
          {"count": len(feed.applied), "last": feed.cursor})
    feed.close()


class Clients:
    """n клієнтів, які, як справжні, постійно читають сокет (pong на ping) і після закриття одразу
    підключаються знову (через nginx). moved — скільки разів довелося перепідключатися."""

    def __init__(self, token: str, n: int) -> None:
        self.token = token
        self.slots = [w.connect(token) for _ in range(n)]
        self.moved: list[int | None] = []
        self._stop = threading.Event()
        self._thread = threading.Thread(target=self._serve, daemon=True)
        self._thread.start()

    def _serve(self) -> None:
        while not self._stop.is_set():
            for i, (ws, _) in enumerate(self.slots):
                try:
                    ws.drain(0.02)
                except Closed as exc:
                    self.moved.append(exc.code)
                    self.slots[i] = w.connect(self.token)

    def wait_moved(self, n: int, timeout: float = 30) -> None:
        deadline = time.monotonic() + timeout
        while len(self.moved) < n and time.monotonic() < deadline:
            time.sleep(0.2)

    def distribution(self) -> dict:
        return dict(Counter(r["instance"] for _, r in self.slots))

    def close(self) -> None:
        self._stop.set()
        self._thread.join()
        for ws, _ in self.slots:
            ws.close()


def gateway_counts() -> dict:
    return {name: (c.call(url, "GET", "/v1/connections")[2] or {}).get("connections") for name, url in w.GATEWAYS.items()}


def balancing() -> None:
    u = w.patient("l5b")
    first = Clients(u["token"], 20)
    before = first.distribution()
    check("20 з'єднань через least_conn розподілено між шлюзами", len(before) == 2 and min(before.values()) >= 8,
          {"by_ready": before, "by_gateway": gateway_counts()})

    # перезапуск gateway-b: зупинка (його клієнти отримують 1012 і підключаються знову — nginx веде на
    # gateway-a), потім запуск; наявні з'єднання назад не переносяться
    kept = {r["connection"] for _, r in first.slots if r["instance"] == "gateway-a"}
    c.compose("stop", "gateway-b")
    first.wait_moved(before.get("gateway-b", 0))
    c.compose("start", "gateway-b")
    w.wait_gateways()
    after_restart = first.distribution()
    still = kept <= {r["connection"] for _, r in first.slots}
    # клієнт, чия спроба потрапила на шлюз, що вже завершувався, повторює її з паузою й може застати gateway-b
    # після запуску; головне — жодне з'єднання gateway-a не перемістилось, і перекіс лишився
    check("після перезапуску gateway-b його клієнти перейшли на gateway-a; з'єднання gateway-a не переносяться",
          len(first.moved) == before.get("gateway-b") and still and after_restart.get("gateway-a", 0) >= 15,
          {"reconnected": len(first.moved), "close_codes": sorted(set(first.moved), key=str),
           "gateway_a_kept": still, "by_ready": after_restart, "by_gateway": gateway_counts()})

    second = Clients(u["token"], 20)
    new = second.distribution()
    total = gateway_counts()
    check("нові 20 з'єднань least_conn спрямовує на gateway-b, доки розподіл не вирівняється",
          new.get("gateway-b", 0) > new.get("gateway-a", 0) and max(total.values()) - min(total.values()) <= 4,
          {"new_by_ready": new, "by_gateway": total})
    first.close()
    second.close()


def main() -> int:
    c.utf8_stdout()
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", default="web/results/lab5/resilience")
    a = ap.parse_args()
    c.wait_ready()
    w.wait_gateways()
    slow_client()
    balancing()
    heartbeat()
    return w.finish(a.out)


if __name__ == "__main__":
    sys.exit(main())
