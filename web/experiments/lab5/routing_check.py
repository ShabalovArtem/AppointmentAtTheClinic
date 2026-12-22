"""Адресна маршрутизація з реєстром «користувач - шлюз» і орендою (Web Д5.1).

Із кореня проєкту (стек запущено):  python web/experiments/lab5/routing_check.py   (~2 хв: чотири режими шлюзів)

1. broadcast і routed на однакових сповіщеннях: скільки подій обробив кожен шлюз. Користувачі доступні лише
   через свій шлюз; у routed подія йде тільки туди, де є з'єднання, а для відсутнього - нікуди.
2. Загибель шлюзу (SIGKILL): маршрут живе до кінця оренди, далі зникає сам. Сповіщення в цей проміжок router
   визнає недоставленим (PUBLISH = 0), прибирає мертвий маршрут; після перепідключення клієнт дочитує пропущене.
3. Вихід, поки підписка шлюзу на Redis розірвана: Pub/Sub подію не зберігає, але після підписки шлюз звіряє сесії
   своїх з'єднань з базою й закриває відкликану; сусіднє з'єднання лишається.
4. Запізніле видалення маршруту: клієнт переходить з gateway-a на gateway-b, а gateway-a обробляє закриття через
   3 с. ROUTE_REMOVE=owned - новий маршрут лишається; blind («видалити всі маршрути користувача») - стертий, і
   сповіщення наживо губиться, хоча з'єднання відкрите.
   Оренда тут 120 с, щоб подовження (кожну її третину) не повернуло стертий маршрут посеред досліду.
"""

import argparse
import sys
import time
from datetime import UTC, datetime
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent))
import lab5common as w  # noqa: E402
from lab5common import Closed, c, check  # noqa: E402

SERVICES = ("gateway-a", "gateway-b", "router")
A, B = w.GATEWAYS["gateway-a"], w.GATEWAYS["gateway-b"]
PER_USER = 10
MOVES = 5


def routes(user_id: str) -> list[str]:
    return w.redis("ZRANGE", f"ws:route:{user_id}", "0", "-1").split()


def mode(delivery: str, **env: str) -> None:
    w.recreate(SERVICES, DELIVERY_MODE=delivery, **env)
    if delivery == "routed":
        time.sleep(4)  # router: приєднання до групи споживачів


def live(ws, seconds: float) -> list[int]:
    return [m["position"] for m in ws.drain(seconds) if m["type"] == "notification"]


def fan_out(delivery: str) -> dict:
    """Два користувачі, кожен на своєму шлюзі, і один не в мережі."""
    ua, ub, off = (w.patient("l5rt") for _ in range(3))
    wa, wb = w.connect(ua["token"], A)[0], w.connect(ub["token"], B)[0]
    since = datetime.now(UTC).isoformat()
    for u in (ua, ub, off):
        w.send(u["id"], PER_USER)
    got = {"a": live(wa, 3), "b": live(wb, 1)}
    ids = {ua["id"], ub["id"], off["id"]}
    handled = {g: sum(e["user_id"] in ids for e in w.gateway_log(g, since, "gateway.delivered")) for g in w.GATEWAYS}
    wa.close()
    wb.close()
    return {"mode": delivery, "live": {k: len(v) for k, v in got.items()}, "events_handled": handled,
            "complete": all(v == list(range(1, PER_USER + 1)) for v in got.values())}


def gateway_death() -> None:
    u = w.patient("l5rk")
    ws, ready = w.connect(u["token"], B)
    other = w.patient("l5rk")
    other_ws, _ = w.connect(other["token"], B)
    since = datetime.now(UTC).isoformat()
    c.compose("kill", "gateway-b")
    killed = time.monotonic()
    after_kill = routes(u["id"])
    w.send(u["id"], 1)
    time.sleep(1)
    dead = [e for e in w.gateway_log("router", since, "router.dead_route") if e["user_id"] == u["id"]]
    cleaned = routes(u["id"])
    leased = bool(routes(other["id"]))  # другому нічого не надсилали: його маршрут прибере лише оренда
    while routes(other["id"]) and time.monotonic() - killed < 30:
        time.sleep(0.3)
    expired_s = round(time.monotonic() - killed, 1)
    feed = w.Feed(u["token"], base=A)
    feed.cursor = 0
    feed.open()
    check("загибель шлюзу: router виявив мертвий маршрут і прибрав його; клієнт дочитав пропущене на іншому шлюзі",
          len(after_kill) == 1 and len(dead) == 1 and not cleaned and feed.contiguous(1, 1),
          {"route_after_kill": after_kill, "dead_route": dead, "after_send": cleaned, "applied": feed.applied})
    check("маршрут загиблого шлюзу зникає сам із кінцем оренди (15 с)", leased and expired_s <= 16,
          {"expired_after_s": expired_s})
    feed.close()
    for s in (ws, other_ws):
        s.sock.close()
    c.compose("start", "gateway-b")


def lost_revocation() -> None:
    gone, stays = w.patient("l5rs"), w.patient("l5rs")
    ws, other = w.connect(gone["token"], A)[0], w.connect(stays["token"], A)[0]
    since = datetime.now(UTC).isoformat()
    w.redis("CLIENT", "KILL", "TYPE", "pubsub")
    status = c.call(c.NGINX, "POST", "/v1/auth/logout", token=gone["token"])[0]
    code = None
    try:
        ws.drain(8)
    except Closed as exc:
        code = exc.code
    w.send(stays["id"], 1)
    got = live(other, 2)
    resynced = w.gateway_log("gateway-a", since, "gateway.resynced")
    seen = w.gateway_log("gateway-a", since, "gateway.session_revoked")
    check("вихід під час розриву з Redis: подію втрачено, але відкликане з'єднання закрито (1008), сусіднє живе",
          status == 204 and code == 1008 and not seen and got == [1] and resynced,
          {"logout": status, "close_code": code, "revoked_event_seen": len(seen), "resynced": resynced, "neighbour": got})
    other.close()


def late_removal(remove: str) -> dict:
    """MOVES користувачів переходять з A на B; закриття на A оброблено через 3 с після нового підключення."""
    mode("routed", ROUTE_REMOVE=remove, ROUTE_REMOVE_DELAY_MS="3000", ROUTE_LEASE_S="120")
    users = [w.patient("l5rm") for _ in range(MOVES)]
    moved = []
    for u in users:
        old, _ = w.connect(u["token"], A)
        old.close()
        moved.append(w.connect(u["token"], B)[0])
    before = [len(routes(u["id"])) for u in users]  # старий і новий маршрути
    time.sleep(4.5)
    after = [len(routes(u["id"])) for u in users]
    for u in users:
        w.send(u["id"], 1)
    got = [live(ws, 2 if i == 0 else 0.3) for i, ws in enumerate(moved)]
    still_open = 0
    for ws in moved:
        try:
            ws.drain(0.05)
            still_open += 1
        except Closed:
            pass
        ws.close()
    return {"remove": remove, "routes_before": before, "routes_after": after, "delivered_live": sum(g == [1] for g in got),
            "of": MOVES, "connections_open": still_open}


def main() -> int:
    c.utf8_stdout()
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", default="web/results/lab5/routing")
    a = ap.parse_args()
    try:
        broadcast = fan_out("broadcast")
        mode("routed")
        routed = fan_out("routed")
        check("broadcast: кожен шлюз обробив усі події; routed: лише події своїх користувачів, доставлено те саме",
              broadcast["complete"] and routed["complete"]
              and set(broadcast["events_handled"].values()) == {3 * PER_USER}
              and set(routed["events_handled"].values()) == {PER_USER}, {"broadcast": broadcast, "routed": routed})
        lost_revocation()
        gateway_death()
        owned, blind = late_removal("owned"), late_removal("blind")
        check("запізніле видалення, owned: стерто лише старий маршрут, усі сповіщення дійшли наживо",
              owned["routes_after"] == [1] * MOVES and owned["delivered_live"] == MOVES, owned)
        check("запізніле видалення, blind: стерто й новий маршрут, сповіщення губляться за відкритого з'єднання",
              blind["routes_after"] == [0] * MOVES and blind["delivered_live"] == 0 and blind["connections_open"] == MOVES, blind)
    finally:
        w.recreate(SERVICES)
    return w.finish(a.out)


if __name__ == "__main__":
    raise SystemExit(main())
