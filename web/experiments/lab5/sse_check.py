"""Server-Sent Events - другий канал сповіщень (Web Д5.3).

Із кореня проєкту (стек запущено):  python web/experiments/lab5/sse_check.py   (~40 с)

1. Вхід: без квитка, з погашеним квитком, із чужим Origin - 403; у відповіді text/event-stream.
2. Історія й живе одним потоком: курсор 0 -> позиції 1..3 зі стрічки, далі 4..5 наживо, без повторів.
3. Обрив: 4 сповіщення без з'єднання, нове підключення з Last-Event-ID - рівно пропущені позиції.
4. Гонка історії й живого: сповіщення створюються, поки шлюз читає історію - 1..N без пропусків.
5. Застарілий курсор (Д5.8): подія stale-cursor, далі позиції після межі видалення.
6. Вихід закриває потік подією close 1008.
7. Обидва канали одного користувача отримують те саме сповіщення.
8. Клієнт, що не читає: шлюз розриває з'єднання, решта клієнтів отримує своє.
"""

import argparse
import sys
import threading
import time
from datetime import UTC, datetime
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent))
import lab5common as w  # noqa: E402
from lab5common import SSE, c, check  # noqa: E402
from sseclient import positions  # noqa: E402


def open_sse(token: str, after: int | None = None, base: str = w.WS_NGINX, **kw) -> SSE:
    query = f"ticket={w.ticket(token)['ticket']}" + (f"&after={after}" if after is not None else "")
    return SSE(f"{base}/v1/sse?{query}", **kw)


def reached(position: int):
    return lambda events: position in positions(events)


def admission(u: dict) -> None:
    used = w.ticket(u["token"])["ticket"]
    url = f"{w.WS_NGINX}/v1/sse?ticket={used}"
    foreign = SSE(url, origin="http://evil.example").status  # чужий Origin відхилено до погашення квитка
    first = SSE(url)
    ready = first.recv()
    repeat, nothing = SSE(url).status, SSE(f"{w.WS_NGINX}/v1/sse").status
    check("вхід: чужий Origin, повторний і відсутній квиток - 403; чинний - потік подій",
          (foreign, repeat, nothing, first.status) == (403, 403, 403, 200)
          and first.headers["content-type"].startswith("text/event-stream") and ready["event"] == "ready",
          {"foreign_origin": foreign, "used_ticket": repeat, "no_ticket": nothing, "ready": ready["data"]})
    first.close()


def history_live_resume(u: dict) -> None:
    w.send(u["id"], 3)
    s = open_sse(u["token"], after=0)
    events = s.until(reached(3))
    w.send(u["id"], 2)
    events += s.until(reached(5))
    check("історія після курсора й живі сповіщення одним потоком, без повторів", positions(events) == [1, 2, 3, 4, 5],
          {"events": [e["event"] for e in events], "positions": positions(events)})
    s.close()
    w.send(u["id"], 4)
    s = SSE(f"{w.WS_NGINX}/v1/sse?ticket={w.ticket(u['token'])['ticket']}", last_event_id=5)
    resumed = positions(s.until(reached(9)))
    check("після обриву Last-Event-ID повертає рівно пропущене", resumed == [6, 7, 8, 9], {"positions": resumed})
    s.close()


def race(u: dict) -> None:
    w.send(u["id"], 300)
    sender = threading.Thread(target=w.send, args=(u["id"], 60))
    sender.start()
    time.sleep(0.8)  # відправник стартує в контейнері: живі сповіщення перетинаються з читанням історії
    s = open_sse(u["token"], after=0)
    got = positions(s.until(reached(360), 30))
    sender.join()
    check("сповіщення під час читання історії: 1..360 без пропусків і повторів", got == list(range(1, 361)),
          {"count": len(got), "last": got[-1] if got else None})
    s.close()


def stale(u: dict) -> None:
    w.send(u["id"], 5)
    c.psql(f"UPDATE notification SET created_at = now() - interval '900 hours' WHERE user_id = '{u['id']}' AND position <= 3")
    c.compose("exec", "-T", "app-a", "python", "-m", "app.feedtool", "trim")
    s = open_sse(u["token"], after=1)
    events = s.until(reached(5))
    names = [e["event"] for e in events]
    check("застарілий курсор: stale-cursor, далі позиції після межі видалення",
          names[:2] == ["ready", "stale-cursor"] and positions(events) == [4, 5],
          {"events": names, "positions": positions(events), "stale": next((e["data"] for e in events if e["event"] == "stale-cursor"), None)})
    s.close()


def logout(u: dict) -> None:
    s = open_sse(u["token"])
    s.recv()
    c.call(c.NGINX, "POST", "/v1/auth/logout", {}, token=u["token"])
    events = s.until(lambda ev: any(e["event"] == "close" for e in ev))
    check("вихід закриває потік подією close 1008", events and events[-1]["data"] == {"code": 1008, "reason": "session-ended"},
          {"last": events[-1] if events else None})
    s.close()


def both_channels(u: dict) -> None:
    ws, _ = w.connect(u["token"])
    s = open_sse(u["token"])
    s.recv()
    w.send(u["id"], 2)
    by_sse = positions(s.until(reached(2)))
    by_ws = [m["position"] for m in ws.drain(2) if m["type"] == "notification"]
    check("WebSocket і SSE одного користувача отримали ті самі позиції", by_sse == by_ws == [1, 2], {"sse": by_sse, "ws": by_ws})
    ws.close()
    s.close()


STUCK = """import socket, sys, time
s = socket.socket(); s.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 4096); s.connect(("gateway-a", 8000))
s.sendall(f"GET /v1/sse?ticket={sys.argv[1]} HTTP/1.1\\r\\nHost: gateway-a\\r\\nOrigin: http://localhost:8081\\r\\n\\r\\n".encode())
s.recv(200); print("ready", flush=True); time.sleep(25)
"""


def stuck_reader(u: dict, other: dict) -> None:
    import subprocess

    since = datetime.now(UTC).isoformat()
    proc = subprocess.Popen(["docker", "compose", "exec", "-T", "app-a", "python", "-c", STUCK, w.ticket(u["token"])["ticket"]],
                            cwd=c.ROOT, stdout=subprocess.PIPE, text=True)
    proc.stdout.readline()
    neighbour = open_sse(other["token"], base=w.GATEWAYS["gateway-a"])
    neighbour.recv()
    w.send(u["id"], 1500, size=8192)
    w.send(other["id"], 1)
    got = positions(neighbour.until(reached(1)))
    deadline = time.monotonic() + 25
    closed: list = []
    while not closed and time.monotonic() < deadline:
        time.sleep(1)
        closed = [e for e in w.gateway_log("gateway-a", since, "sse.closed") if e["user_id"] == u["id"]]
    stuck = w.gateway_log("gateway-a", since, "sse.stuck")
    check("клієнт, що не читає: запис обірвано за SSE_SEND_TIMEOUT_S, черга в межах SEND_BUFFER, сусід отримав своє",
          len(closed) == 1 and closed[0]["peak_queue"] <= 64 and len(stuck) == 1 and got == [1],
          {"closed": closed, "stuck": stuck, "neighbour": got})
    neighbour.close()
    proc.kill()


def main() -> int:
    c.utf8_stdout()
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", default="web/results/lab5/sse")
    a = ap.parse_args()
    users = [w.patient("l5sse") for _ in range(8)]
    parts = [(admission, users[:1]), (history_live_resume, users[1:2]), (race, users[2:3]), (stale, users[3:4]),
             (logout, users[4:5]), (both_channels, users[5:6])]
    threads = [threading.Thread(target=f, args=args) for f, args in parts]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    stuck_reader(users[6], users[7])
    ok = len(w.results) == len(parts) + 2  # частина, що впала з винятком, не лишає перевірки
    check("усі частини досліду виконано", ok, {"checks": len(w.results)})
    return w.finish(a.out)


if __name__ == "__main__":
    raise SystemExit(main())
