"""Підключення, доставка через два шлюзи, стрічка й відновлення (Web О5.1-О5.3, Д5.8).

Із кореня проєкту (стек запущено):  python web/experiments/lab5/ws_check.py

О5.1  без квитка, чужий Origin, повторний і прострочений квиток — 403 на рукостисканні; квиток живе 30 с;
      користувач отримує лише власні сповіщення; вихід закриває кодом 1008 з'єднання ЛИШЕ своєї сесії
      (обидва шлюзи), невикористаний квиток цієї сесії більше не діє, інша сесія працює далі.
О5.2  один користувач на gateway-a і gateway-b: обидва з'єднання отримують те саме сповіщення; повторна
      публікація тієї самої події доходить удруге й відкидається клієнтом за позицією.
О5.3  сповіщення між підпискою й читанням межі та під час читання історії — без пропусків і повторів;
      розрив і пропущені сповіщення; зупинка шлюзу, до якого підключено клієнта (керована відмова ЛР5).
Д5.8  історія старша за строк зберігання видалена: застарілий курсор — 410 з межею; клієнт продовжує.
"""

import argparse
import sys
import threading
import time
from datetime import UTC, datetime
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent))
import lab5common as w  # noqa: E402
from lab5common import Closed, Feed, Rejected, WS, c, check  # noqa: E402


def rejected(url: str, origin: str | None = w.ORIGIN) -> int | None:
    try:
        WS(url, origin=origin).close()
    except Rejected as exc:
        return exc.status
    return None


def connection() -> None:
    u = w.patient("l5a")
    url = f"{w.WS_NGINX}/v1/ws?ticket="
    check("без квитка — 403 на рукостисканні", rejected(url) == 403, {"status": rejected(url)})

    t = w.ticket(u["token"])
    left = (datetime.fromisoformat(t["expires_at"]) - datetime.now(UTC)).total_seconds()
    check("квиток діє 30 с", 25 <= left <= 31, {"expires_in_s": round(left, 1)})
    evil = rejected(url + t["ticket"], origin="http://evil.example")
    absent = rejected(url + t["ticket"], origin=None)
    ws = WS(url + t["ticket"])
    ready = ws.recv(5)
    check("чужий Origin і без Origin — 403; Origin перевіряється до погашення квитка",
          evil == 403 and absent == 403 and ready["type"] == "ready", {"evil": evil, "no_origin": absent, "then": ready})
    ws.close()
    check("повторне використання квитка — 403", rejected(url + t["ticket"]) == 403, {"ticket": "used"})

    t = w.ticket(u["token"])
    c.psql(f"""UPDATE ws_ticket SET created_at = now() - interval '40 s', expires_at = now() - interval '10 s'
               WHERE session_hash = '{w.session_hash(u["token"])}'""")
    check("прострочений квиток — 403", rejected(url + t["ticket"]) == 403, {"ticket": "expired 10 s ago"})

    # лише власні сповіщення
    other = w.patient("l5b")
    ws_u, _ = w.connect(u["token"])
    ws_o, _ = w.connect(other["token"])
    w.send(other["id"], 2)
    got_o = [m["position"] for m in ws_o.drain(3) if m["type"] == "notification"]
    got_u = [m for m in ws_u.drain(1) if m["type"] == "notification"]
    check("сповіщення іншого користувача не доходять", got_o == [1, 2] and not got_u,
          {"owner_got": got_o, "other_got": len(got_u)})
    ws_u.close()
    ws_o.close()

    # вихід: з'єднання сесії на обох шлюзах — 1008; друга сесія живе
    second = w.login(u)
    a, ra = w.connect(u["token"], w.GATEWAYS["gateway-a"])
    b, rb = w.connect(u["token"], w.GATEWAYS["gateway-b"])
    keep, _ = w.connect(second)
    spare = w.ticket(u["token"])["ticket"]
    s = c.call(c.NGINX, "POST", "/v1/auth/logout", token=u["token"])[0]
    codes = {}
    for name, sock in (("gateway-a", a), ("gateway-b", b)):
        try:
            sock.drain(5)
        except Closed as exc:
            codes[name] = (exc.code, exc.reason)
        codes.setdefault(name, sock.closed and (sock.closed.code, sock.closed.reason))
    w.send(u["id"], 1)
    alive = [m for m in keep.drain(3) if m["type"] == "notification"]
    check("вихід закриває з'єднання цієї сесії кодом 1008 на обох шлюзах",
          s == 204 and (codes.get("gateway-a") or (0,))[0] == 1008 and (codes.get("gateway-b") or (0,))[0] == 1008,
          {"logout": s, "closed": codes, "instances": [ra["instance"], rb["instance"]]})
    check("інша сесія того самого користувача працює далі", len(alive) == 1, {"other_session_got": len(alive)})
    check("невикористаний квиток завершеної сесії — 403", rejected(url + spare) == 403, {"ticket": "session ended"})
    keep.close()


def two_gateways() -> None:
    u = w.patient("l5g")
    a, ra = w.connect(u["token"], w.GATEWAYS["gateway-a"])
    feed = Feed(u["token"], base=w.GATEWAYS["gateway-b"])
    feed.open()
    w.send(u["id"], 1)
    got_a = [m for m in a.drain(3) if m["type"] == "notification"]
    feed.pump(1)
    check("одне сповіщення доходить на обидва шлюзи", len(got_a) == 1 and feed.applied == [1]
          and got_a[0]["id"] in feed.ids, {"gateway-a": [m["position"] for m in got_a], "gateway-b": feed.applied,
                                           "instances": [ra["instance"], feed.instance]})

    # та сама подія публікується вдруге (outbox: published_at = NULL) — той самий id, клієнт не застосовує вдруге
    c.psql(f"""UPDATE outbox SET published_at = NULL
               WHERE topic = 'notifications' AND envelope->'data'->>'notification_id' = '{got_a[0]['id']}'""")
    again = [m for m in a.drain(4) if m["type"] == "notification"]
    feed.pump(1)
    check("повторна доставка не застосовується вдруге", len(again) == 1 and again[0]["id"] == got_a[0]["id"]
          and feed.applied == [1] and feed.duplicates == 1,
          {"redelivered": len(again), "applied": feed.applied, "duplicates": feed.duplicates})
    a.close()
    feed.close()


def recovery() -> None:
    u = w.patient("l5r")
    w.send(u["id"], 3)

    # сповіщення між установленням підписки й читанням межі
    feed = Feed(u["token"])
    feed.open(between=lambda: (w.send(u["id"], 1), time.sleep(0.5)))
    feed.pump(1)
    check("сповіщення між підпискою й межею: застосовано один раз", feed.contiguous(1, 4),
          {"applied": feed.applied, "duplicates": feed.duplicates})

    # сповіщення під час читання історії (сторінки по 2)
    feed.close()
    w.send(u["id"], 10)
    slow = Feed(u["token"], page=2)
    sender = threading.Thread(target=w.send, args=(u["id"], 10))
    slow.open(between=sender.start)
    sender.join()
    slow.pump(3)
    check("сповіщення під час читання історії: без пропусків і повторів", slow.contiguous(1, 24),
          {"applied_first_last": [slow.applied[:1], slow.applied[-1:]], "count": len(slow.applied),
           "duplicates": slow.duplicates, "gaps": slow.gaps})

    # розрив: пропущені сповіщення дочитуються від курсора
    slow.close()
    w.send(u["id"], 5)
    slow.open()
    slow.pump(1)
    check("після розриву дочитано пропущене від курсора", slow.contiguous(1, 29) and slow.reconnects == 1,
          {"cursor": slow.cursor, "count": len(slow.applied), "duplicates": slow.duplicates})

    # керована відмова: зупинка шлюзу, до якого підключено клієнта
    victim = slow.instance
    since = datetime.now(UTC).isoformat()
    c.compose("stop", victim)
    try:
        slow.pump(3)
    except Closed as exc:
        lost = (exc.code, exc.reason)
    else:
        lost = slow.ws.closed and (slow.ws.closed.code, slow.ws.closed.reason)
    w.send(u["id"], 5)
    slow.open()
    w.send(u["id"], 2)
    slow.pump(2)
    c.compose("start", victim)
    check(f"зупинка шлюзу {victim}: клієнт перейшов на інший і дочитав без пропусків і повторів",
          lost and slow.instance != victim and slow.contiguous(1, 36),
          {"closed": lost, "now_on": slow.instance, "cursor": slow.cursor, "count": len(slow.applied),
           "duplicates": slow.duplicates, "since": since})
    slow.close()
    w.wait_gateways()


def stale_cursor() -> None:
    u = w.patient("l5s")
    w.send(u["id"], 10)
    feed = Feed(u["token"])
    feed.open()
    feed.close()  # курсор 10
    c.psql(f"""UPDATE notification SET created_at = now() - interval '31 days'
               WHERE user_id = '{u['id']}' AND position <= 6""")
    c.compose("exec", "-T", "app-a", "python", "-m", "app.feedtool", "trim")
    h = w.head(u["token"])
    s, _, d, _ = c.call(c.NGINX, "GET", "/v1/me/notifications?after=3", token=u["token"])
    s2, _, d2, _ = c.call(c.NGINX, "GET", "/v1/me/notifications?after=6", token=u["token"])
    check("курсор до межі видалення — 410 з межею; від межі — 200",
          h["trimmed"] == 6 and s == 410 and d.get("trimmed") == 6 and s2 == 200
          and [i["position"] for i in d2["items"]] == [7, 8, 9, 10],
          {"head": h, "stale": {"status": s, "type": (d or {}).get("type"), "trimmed": (d or {}).get("trimmed")},
           "fresh": [i["position"] for i in d2["items"]]})

    old = Feed(u["token"])
    old.cursor = 3  # клієнт, що довго був офлайн
    old.open()
    w.send(u["id"], 1)
    old.pump(2)
    check("клієнт із застарілим курсором отримує 410, бере стан заново й отримує нові сповіщення",
          len(old.stale) == 1 and old.applied == [7, 8, 9, 10, 11],
          {"410": len(old.stale), "applied": old.applied})
    old.close()


def main() -> int:
    c.utf8_stdout()
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", default="web/results/lab5/ws")
    a = ap.parse_args()
    c.wait_ready()
    w.wait_gateways()
    connection()
    two_gateways()
    recovery()
    stale_cursor()
    return w.finish(a.out)


if __name__ == "__main__":
    sys.exit(main())
