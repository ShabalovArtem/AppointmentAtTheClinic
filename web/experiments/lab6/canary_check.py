"""Канаркове оновлення з частиною трафіку на новій версії (Web Д6.2), web/tools/canary.py.

Із кореня проєкту (стек запущено):  python web/experiments/lab6/canary_check.py   (~1,5 хв)

Навантаження - 40 пацієнтів: читання каталогу й створення та скасування запису через nginx. Стабільна версія - поточні app-a,
app-b; канарка - образ тієї самої схеми бази з іншим тегом.
1. Справна версія: кроки 10 і 50 %; частка трафіку відповідає вазі, користувач не «стрибає» між версіями, відкритий
   WebSocket переживає зміни ваги, рішення - прийняти.
2. Несправна версія (образ canary-bad: 30 % запитів каталогу - 500): на першому ж кроці частка повертається до 0 %,
   помилки бачила лише частина користувачів, далі - жодної.
"""

import argparse
import random
import subprocess
import sys
import threading
import time
import uuid
from collections import Counter, defaultdict

import lab6common as k
from lab6common import c

sys.path.insert(0, str(c.ROOT / "web/tools"))
sys.path.insert(0, str(c.ROOT / "web/experiments/lab5"))
import canary  # noqa: E402
import lab5common as w  # noqa: E402

THREADS, PATIENTS = 8, 40
GOOD, BAD = "canary-good", "canary-bad"
# несправність - у самому образі, як у справжньому випуску, а не перемикач у коді застосунку
BAD_IMAGE = """FROM project-web:dev
RUN printf '%s\\n' '' 'import random' 'from .problems import Problem' '@app.middleware("http")' \\
    'async def regression(request, call_next):' \\
    '    if request.url.path.startswith("/v1/doctors") and random.random() < 0.3:' \\
    '        return Problem(500, "internal-error", "Internal server error").response(request.url.path)' \\
    '    return await call_next(request)' >> app/main.py
"""


class Load:
    def __init__(self, patients: list[dict]) -> None:
        self.patients = patients
        self.stop = threading.Event()
        self.lock = threading.Lock()
        self.seen: list[tuple[float, str, str, int]] = []  # (час, користувач, версія, статус)

    def _call(self, p: dict, method: str, path: str, body=None, headers=None) -> tuple[int, dict]:
        s, h, d, _ = c.call(c.NGINX, method, path, body, token=p["token"], headers=headers)
        with self.lock:
            self.seen.append((time.monotonic(), p["id"], h.get("x-pool", "none"), s))
        return s, d or {}

    def run(self) -> None:
        while not self.stop.is_set():
            p = random.choice(self.patients)
            self._call(p, "GET", "/v1/doctors/doc-1/days")
            self._call(p, "GET", "/v1/doctors")
            s, b = self._call(p, "POST", "/v1/bookings", {"doctor_day_id": k.DAY, "slots": 1}, {"Idempotency-Key": uuid.uuid4().hex})
            if s == 201:
                self._call(p, "POST", f"/v1/bookings/{b['id']}/cancel", {})
            time.sleep(0.15)

    def __enter__(self) -> "Load":
        self.threads = [threading.Thread(target=self.run) for _ in range(THREADS)]
        for t in self.threads:
            t.start()
        return self

    def __exit__(self, *_: object) -> None:
        self.stop.set()
        for t in self.threads:
            t.join()


class Listener:
    """WebSocket, відкритий до канарки: читає весь час, бо без pong шлюз закрив би його за 45 с."""

    def __init__(self, token: str) -> None:
        self.ws, _ = w.connect(token)
        self.received = 0
        self.closed: str | None = None
        self.stop = threading.Event()
        self.thread = threading.Thread(target=self._read)
        self.thread.start()

    def _read(self) -> None:
        try:
            while not self.stop.is_set():
                self.received += sum(m["type"] == "notification" for m in self.ws.drain(0.5))
        except w.Closed as exc:
            self.closed = str(exc)

    def finish(self) -> None:
        self.stop.set()
        self.thread.join()
        self.ws.close()


def moves(seen: list[tuple[float, str, str, int]]) -> dict[str, list[str]]:
    """Користувач -> послідовність версій без сусідніх повторів."""
    out: dict[str, list[str]] = defaultdict(list)
    for _, user, pool, _ in sorted(seen):
        if not out[user] or out[user][-1] != pool:
            out[user].append(pool)
    return out


def main() -> int:
    c.utf8_stdout()
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", default="web/results/lab6/canary")
    a = ap.parse_args()
    subprocess.run(["docker", "tag", "project-web:dev", f"project-web:{GOOD}"], check=True)
    subprocess.run(["docker", "build", "-q", "-t", f"project-web:{BAD}", "-"], input=BAD_IMAGE.encode(), check=True, capture_output=True)
    patients = k.patients(PATIENTS, "l6cn")
    listener = Listener(patients[0]["token"])
    try:
        with Load(patients) as load:
            good = canary.release(GOOD, [10, 50], hold_s=12, min_requests=20)
            canary.set_weight(0)
        shares = [round(100 * s["canary"]["requests"] / (s["canary"]["requests"] + s["app"]["requests"]), 1) for s in good["steps"]]
        k.check("справна версія прийнята; частка запитів зростає за вагою", good["accepted"] and 0 < shares[0] < 35 and 25 < shares[1] < 75,
                {"weights_pct": [10, 50], "requests_pct": shares, "steps": good["steps"]})
        paths = moves(load.seen)
        k.check("користувач не «стрибає» між версіями: 0 % -> канарка -> 0 % щонайбільше один раз",
                all(m in (["app"], ["app", "canary"], ["app", "canary", "app"]) for m in paths.values()),
                Counter(" -> ".join(m) for m in paths.values()))
        errors = Counter(s for *_, s in load.seen if s == 0 or s >= 500)
        k.check("під час змін ваги жодної технічної помилки", not errors, {"requests": len(load.seen), "errors": errors})

        with Load(patients) as load:
            bad = canary.release(BAD, [25, 50], hold_s=12, min_requests=20)
            back = time.monotonic() + 1  # розпочаті запити
            time.sleep(6)
        hit = {u for _, u, _, s in load.seen if s >= 500}
        late = sum(s >= 500 for t, _, _, s in load.seen if t > back)
        k.check("несправну версію відхилено на першому кроці, частка повернулась до 0 %",
                not bad["accepted"] and len(bad["steps"]) == 1 and late == 0, {"report": bad, "errors_after_rollback": late})
        k.check("помилки бачила лише частина користувачів", 0 < len(hit) < PATIENTS * 0.6,
                {"users_with_errors": len(hit), "of": PATIENTS, "errors_by_version": Counter(p for *_, p, s in load.seen if s >= 500)})
        w.send(patients[0]["id"], 1)
        time.sleep(3)
        k.check("WebSocket, відкритий до канарки, пережив усі зміни ваги", listener.received == 1 and not listener.closed,
                {"received": listener.received, "closed": listener.closed})
    finally:
        listener.finish()
        canary.set_weight(0)
        c.compose("up", "-d", "--no-deps", "--force-recreate", "app-canary")
    return k.finish(a.out)


if __name__ == "__main__":
    raise SystemExit(main())
