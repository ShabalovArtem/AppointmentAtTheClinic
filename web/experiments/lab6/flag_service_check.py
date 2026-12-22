"""Прапорці функцій як окремий сервіс конфігурації (Web Д6.3): flagd, прапорець notification-channel.

Із кореня проєкту (стек запущено):  python web/experiments/lab6/flag_service_check.py   (~45 с)

Дослід змінює web/configs/flags/flags.json і в кінці повертає його початковий вміст.
1. 0 % -> усі отримують ws; 30 % sse -> частка близька до 30 %, відповіді app-a й app-b однакові; процеси не
   перезапускались; 100 % -> усі sse. Ті, хто був у 30 %, лишаються в sse за 60 %: збільшення частки нікого не вертає.
2. flagd зупинено: діє останнє відоме значення, нові користувачі отримують типове ws, відповіді не довші за бюджет.
3. Помилка в файлі: flagd лишає попередню конфігурацію.
"""

import argparse
import json
import time

import lab6common as k
from lab6common import c

FILE = c.ROOT / "web/configs/flags/flags.json"
USERS = 60


def write(sse_percent: int) -> None:
    body = json.loads(ORIGINAL)
    body["flags"]["notification-channel"]["targeting"]["fractional"] = [["ws", 100 - sse_percent], ["sse", sse_percent]]
    FILE.write_text(json.dumps(body, indent=2) + "\n", encoding="utf-8", newline="\n")


def channels(users: list[dict], base: str) -> tuple[list[str], float]:
    out, slowest = [], 0.0
    for u in users:
        s, _, d, took = c.call(base, "GET", "/v1/client-config", token=u["token"])
        out.append(d["notification_channel"] if s == 200 else f"http-{s}")
        slowest = max(slowest, took)
    return out, slowest


def settle(users: list[dict], sse_percent: int, before: list[str]) -> tuple[list[str], float]:
    """Чекає, поки зміна файлу дійде до app-a (опитування flagd + кеш застосунку)."""
    write(sse_percent)
    started = time.monotonic()
    while time.monotonic() - started < 20:
        now, _ = channels(users[:25], c.APP_A)
        if now != before[:25]:
            break
        time.sleep(0.5)
    took = round(time.monotonic() - started, 1)
    time.sleep(3)  # кеш app-b (FLAG_CACHE_S = 2 с)
    return channels(users, c.APP_A)[0], took


def started_at() -> str:
    return c.compose("ps", "--format", "{{.Name}} {{.CreatedAt}}", "app-a", "app-b", "flags")


def main() -> int:
    c.utf8_stdout()
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", default="web/results/lab6/flag-service")
    a = ap.parse_args()
    users = k.patients(USERS, "l6fs")
    containers = started_at()
    write(0)
    time.sleep(6)
    zero, _ = channels(users, c.APP_A)
    third, took = settle(users, 30, zero)
    third_b, _ = channels(users, c.APP_B)
    more, _ = settle(users, 60, third)
    full, _ = settle(users, 100, more)
    share = third.count("sse")
    k.check("0 % - усі ws; 100 % - усі sse; без перезапуску процесів",
            set(zero) == {"ws"} and set(full) == {"sse"} and started_at() == containers,
            {"zero": zero.count("sse"), "full": full.count("sse"), "users": USERS, "applied_after_s": took})
    k.check("30 % користувачів: частка в межах вибірки, app-a й app-b відповідають однаково",
            8 <= share <= 29 and third == third_b, {"sse": share, "of": USERS, "same_on_both": third == third_b})
    k.check("збільшення частки до 60 % нікого не повернуло на ws",
            all(m == "sse" for t, m in zip(third, more) if t == "sse"), {"sse_30": share, "sse_60": more.count("sse")})

    FILE.write_text("{ not json", encoding="utf-8")
    time.sleep(8)
    broken, _ = channels(users[:10], c.APP_A)
    write(100)
    k.check("пошкоджений файл: діє попередня конфігурація", set(broken) == {"sse"}, {"channels": sorted(set(broken))})

    time.sleep(3)
    channels(users[:10], c.APP_A)
    c.compose("stop", "flags")
    try:
        time.sleep(3)
        known, slow_known = channels(users[:10], c.APP_A)
        fresh, slow_fresh = channels(k.patients(3, "l6fn"), c.APP_A)
    finally:
        c.compose("start", "flags")
    k.check("flagd зупинено: відомі користувачі - останнє значення, нові - типове; відповідь у межах бюджету",
            set(known) == {"sse"} and set(fresh) == {"ws"} and max(slow_known, slow_fresh) < 2,
            {"known": sorted(set(known)), "new": sorted(set(fresh)), "slowest_s": round(max(slow_known, slow_fresh), 2)})
    return k.finish(a.out)


if __name__ == "__main__":
    ORIGINAL = FILE.read_text(encoding="utf-8")
    try:
        code = main()
    finally:
        FILE.write_text(ORIGINAL, encoding="utf-8", newline="\n")
    raise SystemExit(code)
