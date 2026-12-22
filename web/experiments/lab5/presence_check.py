"""Присутність користувачів у мережі (Web Д5.2).

Із кореня проєкту (стек запущено):  python web/experiments/lab5/presence_check.py   (~30 с)

1. Пацієнт із записом на день: «не в мережі» -> WebSocket і SSE -> «в мережі», 2 з'єднання -> закриття обох -> «не в
   мережі» з часом last_seen_at.
2. Дві вкладки: закриття однієї не робить користувача відсутнім.
3. Доступ: пацієнт не бачить присутності інших (403), але бачить, чи є в мережі реєстратура - без імен.
4. Redis недоступний: присутність - 503, а сповіщення доходять далі (режим broadcast від реєстру не залежить).
"""

import argparse
import sys
import time
import uuid
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent))
import lab5common as w  # noqa: E402
from lab5common import SSE, c, check  # noqa: E402

DAY = "web-coverage"


def seen(staff: str, user_id: str) -> dict:
    _, _, d, _ = c.call(c.NGINX, "GET", f"/v1/presence?doctor_day_id={DAY}", token=staff)
    return next((i for i in (d or {}).get("items", []) if i["user_id"] == user_id), {})


def wait_seen(staff: str, user_id: str, online: bool, connections: int) -> tuple[dict, float]:
    started = time.monotonic()
    while True:
        item = seen(staff, user_id)
        took = round(time.monotonic() - started, 2)
        if (item.get("online"), item.get("connections")) == (online, connections) or took > 5:
            return item, took
        time.sleep(0.1)


def main() -> int:
    c.utf8_stdout()
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", default="web/results/lab5/presence")
    a = ap.parse_args()
    staff, u = w.staff_token(), w.patient("l5p")
    s, _, d, _ = c.call(c.NGINX, "POST", "/v1/bookings", {"doctor_day_id": DAY, "slots": 1}, token=u["token"],
                        headers={"Idempotency-Key": uuid.uuid4().hex})
    if s != 201:
        raise SystemExit(f"booking failed: {s} {d}")

    before = seen(staff, u["id"])
    ws, _ = w.connect(u["token"])
    sse = SSE(f"{w.WS_NGINX}/v1/sse?ticket={w.ticket(u['token'])['ticket']}")
    sse.recv()
    both, up_s = wait_seen(staff, u["id"], True, 2)
    ws.close()
    one, _ = wait_seen(staff, u["id"], True, 1)
    sse.close()
    after, down_s = wait_seen(staff, u["id"], False, 0)
    check("пацієнт дня: не в мережі -> 2 з'єднання -> 1 -> не в мережі з часом останнього виходу",
          before.get("online") is False and both.get("connections") == 2 and one.get("online") is True
          and after.get("online") is False and after.get("last_seen_at"),
          {"before": before, "both": both, "one": one, "after": after, "up_s": up_s, "down_s": down_s})

    refused = c.call(c.NGINX, "GET", "/v1/presence", token=u["token"])[0]
    anonymous = c.call(c.NGINX, "GET", "/v1/presence/registry")[0]
    off = c.call(c.NGINX, "GET", "/v1/presence/registry", token=u["token"])[2]
    staff_ws, _ = w.connect(staff)
    on = c.call(c.NGINX, "GET", "/v1/presence/registry", token=u["token"])[2]
    staff_ws.close()
    check("доступ: перелік - лише персоналу; пацієнт бачить тільки, чи є в мережі реєстратура",
          (refused, anonymous) == (403, 401) and on == {"online": True} and set(off) == {"online"},
          {"patient": refused, "anonymous": anonymous, "registry_before": off, "registry_after": on})

    ws, _ = w.connect(u["token"])
    c.compose("pause", "redis")
    try:
        status, headers, _, took = c.call(c.NGINX, "GET", "/v1/presence", token=staff)
        w.send(u["id"], 1)
        got = [m["position"] for m in ws.drain(3) if m["type"] == "notification"]
    finally:
        c.compose("unpause", "redis")
    check("Redis недоступний: присутність 503 з Retry-After, сповіщення дійшло", status == 503 and got == [1],
          {"status": status, "retry_after": headers.get("retry-after"), "seconds": round(took, 2), "delivered": got})
    ws.close()
    return w.finish(a.out)


if __name__ == "__main__":
    raise SystemExit(main())
