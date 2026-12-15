"""Web ЛР6, О6.4: поступове оновлення під навантаженням і відновлення сповіщень.

    python web/experiments/lab6/rolling_check.py                  # прохід 1: N -> N+1, прохід 2: N+1 -> N+1
    python web/experiments/lab6/rolling_check.py --passes upgrade

Порядок заміни (по одному, наступний - лише після /ready нового): app-a, app-b, worker, publisher, gateway-a,
gateway-b. Перед оновленням - перевірка сумісності (compat_check.py, О6.2).

Навантаження - клієнт версії N через nginx ({slots}: чинне для обох версій): LOAD_THREADS потоків, кожен по колу
з 10 пацієнтами: дні лікаря -> створення запису -> читання -> скасування (ліміт частоти 120/хв на пацієнта не
досягається). Окремий потік раз на 3 с запускає перевірку поліса (worker під заміною).
Сповіщення: FEED_USERS клієнтів за протоколом О5.3 через nginx; генератор створює їм сповіщення весь час.

Правило підрахунку: кожен HTTP-запит один раз, без повторів клієнта. Технічна помилка - немає відповіді
(обрив, тайм-аут 10 с) або 5xx. Відхилення за предметним правилом (409, 422) і ліміт частоти (429) - окремо.
Межа: технічних помилок <= 0,5 %.

Прохід 1 потребує схеми до кроку 013 (N не пише записів після нього): скрипт виконує down 013 і в кінці повертає
013 (після заповнення). Прапорець visit-types на час проходу вимкнено, потім відновлено.
"""

import argparse
import itertools
import random
import subprocess
import threading
import time
import uuid
from collections import Counter

import lab6common as k
from lab6common import c

sys_path = __import__("sys").path
sys_path.insert(0, str(c.ROOT / "web/experiments/lab5"))
import lab5common as w  # noqa: E402

ORDER = ["app-a", "app-b", "worker", "publisher", "gateway-a", "gateway-b"]
LOAD_THREADS = 8
FEED_USERS = 4
ACTIVE = "('held', 'confirmed', 'visited', 'no_show')"


class Load:
    def __init__(self, patients: list[dict]) -> None:
        self.patients = patients
        self.records: list[tuple[float, str, int]] = []  # (час, маршрут, статус)
        self.instances: Counter = Counter()
        self.stop = threading.Event()
        self.lock = threading.Lock()
        self.ops: list[tuple[dict, str]] = []

    def _call(self, route: str, method: str, path: str, body=None, token=None, headers=None) -> tuple[int, dict]:
        s, h, d, _ = c.call(c.NGINX, method, path, body, token=token, headers=headers, timeout=10)
        with self.lock:
            self.records.append((time.monotonic(), route, s))
            if s and "x-instance" in h:
                self.instances[h["x-instance"]] += 1
        return s, d or {}

    def worker(self, mine: list[dict]) -> None:
        for p in itertools.cycle(mine):
            if self.stop.is_set():
                return
            self._call("GET days", "GET", "/v1/doctors/doc-1/days")
            s, b = self._call("POST bookings", "POST", "/v1/bookings", {"doctor_day_id": k.DAY, "slots": 1},
                              token=p["token"], headers={"Idempotency-Key": uuid.uuid4().hex})
            if s == 201:
                self._call("GET booking", "GET", f"/v1/bookings/{b['id']}", token=p["token"])
                self._call("POST cancel", "POST", f"/v1/bookings/{b['id']}/cancel", {}, token=p["token"])
            time.sleep(0.1)

    def coverage(self, mine: list[dict]) -> None:
        for p in itertools.cycle(mine):
            if self.stop.wait(3):
                return
            s, b = self._call("POST bookings", "POST", "/v1/bookings", {"doctor_day_id": k.DAY, "slots": 2},
                              token=p["token"], headers={"Idempotency-Key": uuid.uuid4().hex})
            if s != 201:
                continue
            s, op = self._call("POST coverage", "POST", f"/v1/bookings/{b['id']}/coverage-checks", {},
                               token=p["token"], headers={"Idempotency-Key": uuid.uuid4().hex})
            if s == 202:
                self.ops.append((p, op["id"]))

    def start(self) -> list[threading.Thread]:
        groups = [self.patients[i::LOAD_THREADS + 1] for i in range(LOAD_THREADS + 1)]
        threads = [threading.Thread(target=self.worker, args=(g,), daemon=True) for g in groups[:-1]]
        threads.append(threading.Thread(target=self.coverage, args=(groups[-1],), daemon=True))
        for t in threads:
            t.start()
        return threads


class Feeds:
    """Клієнти стрічки О5.3 і генератор сповіщень для них."""

    def __init__(self, users: list[dict]) -> None:
        self.users = users
        self.feeds = [w.Feed(u["token"]) for u in users]
        self.stop = threading.Event()
        self.sent = 0
        self.closes: Counter = Counter()

    def _pump(self, feed: w.Feed) -> None:
        reconnect = False
        while not self.stop.is_set():
            try:
                if reconnect:
                    time.sleep(0.2 + 0.8 * random.random())  # розсіювання, як у клієнті
                    feed.open()
                    reconnect = False
                feed.pump(1)
            except w.Closed as exc:
                self.closes[exc.code] += 1
                reconnect = True
            except (SystemExit, OSError, TypeError, KeyError):  # nginx/app під заміною: спробувати знову
                reconnect = True

    def _generate(self) -> None:
        while not self.stop.wait(1):
            for u in self.users:
                for svc in ("app-a", "app-b"):  # одна з копій під час заміни недоступна
                    res = subprocess.run(["docker", "compose", "exec", "-T", svc, "python", "-m", "app.feedtool",
                                          "send", u["id"], "1"], cwd=c.ROOT, capture_output=True)
                    if res.returncode == 0:
                        self.sent += 1
                        break

    def start(self) -> list[threading.Thread]:
        for f in self.feeds:
            f.open()
        threads = [threading.Thread(target=self._pump, args=(f,), daemon=True) for f in self.feeds]
        threads.append(threading.Thread(target=self._generate, daemon=True))
        for t in threads:
            t.start()
        return threads

    def settle(self) -> list[dict]:
        """Після зупинки генератора: дочитати до межи й перевірити, що позиції 1..head без пропусків."""
        time.sleep(3)
        out = []
        for u, f in zip(self.users, self.feeds):
            try:
                f.pump(1)
            except w.Closed:
                f.open()
            head = w.head(u["token"])["position"]
            f.history(head)
            out.append({"user": u["id"], "head": head, "applied": len(f.applied), "contiguous": f.contiguous(1, head),
                        "duplicates_dropped": f.duplicates, "gaps_filled": f.gaps, "reconnects": f.reconnects,
                        "instance_now": f.instance})
            f.close()
        return out


def roll(tag: str, timeline: list) -> None:
    for svc in ORDER:
        t = time.monotonic()
        c.compose("up", "-d", "--no-deps", "--force-recreate", svc, env={"APP_TAG": tag})
        if svc in k.DIRECT:
            k.wait_up(svc)
        if svc.startswith("gateway"):
            c.compose("exec", "-T", "nginx", "nginx", "-s", "reload")
        timeline.append({"service": svc, "tag": tag, "started_s": t, "seconds": round(time.monotonic() - t, 1),
                         "version": k.version(svc) if svc in k.DIRECT else tag})
        time.sleep(3)


def run_pass(name: str, tag: str, start_tag: str, target_tag: str) -> dict:
    k.note(f"{name}: {start_tag} -> {target_tag}")
    k.deploy(start_tag, *ORDER)
    w.wait_gateways()
    load = Load(k.patients(10 * (LOAD_THREADS + 1), f"l6r{tag}"))
    feeds = Feeds([w.patient(f"l6f{tag}") for _ in range(FEED_USERS)])
    feed_threads = feeds.start()
    t0 = time.monotonic()
    load_threads = load.start()
    time.sleep(5)
    timeline: list = []
    roll(target_tag, timeline)
    time.sleep(5)
    load.stop.set()
    for t in load_threads:
        t.join(30)
    duration = time.monotonic() - t0
    feeds.stop.set()
    for t in feed_threads:
        t.join(30)
    feed_report = feeds.settle()

    # операції перевірки поліса мають завершитися (обробник замінено посеред роботи)
    deadline = time.monotonic() + 120
    states = {}
    while time.monotonic() < deadline:
        states = {op: (c.call(c.NGINX, "GET", f"/v1/operations/{op}", token=p["token"])[2] or {}).get("status")
                  for p, op in load.ops}
        if all(s in ("succeeded", "failed") for s in states.values()):
            break
        time.sleep(2)
    eff = (c.call("http://localhost:8090", "GET", "/effects?" + "&".join(f"key={op}" for _, op in load.ops))[2]
           or {}).get("effects", {})

    statuses = Counter(s for _, _, s in load.records)
    total = len(load.records)
    tech = sum(n for s, n in statuses.items() if s == 0 or s >= 500)
    domain = sum(n for s, n in statuses.items() if s in (409, 422, 429))
    by_route = {}
    for _, route, s in load.records:
        by_route.setdefault(route, Counter())[s] += 1
    errors_at = [round(t - t0, 1) for t, _, s in load.records if s == 0 or s >= 500]
    report = {"requests": total, "duration_s": round(duration, 1), "rps": round(total / duration, 1),
              "statuses": dict(statuses), "technical_errors": tech, "technical_share_pct": round(100 * tech / total, 3),
              "domain_rejections": domain, "by_route": {r: dict(v) for r, v in by_route.items()},
              "errors_at_s": errors_at, "instances": dict(load.instances),
              "timeline": [{**x, "started_s": round(x["started_s"] - t0, 1)} for x in timeline],
              "coverage_ops": {"total": len(load.ops), "final": Counter(states.values()),
                               "keys_with_more_than_one_effect": [op for op, e in eff.items() if e["effects"] > 1]},
              "feeds": feed_report, "feed_notifications_sent": feeds.sent, "ws_closes": dict(feeds.closes)}
    k.check(f"{name}: технічних помилок <= 0,5 %", total > 500 and 100 * tech / total <= 0.5,
            {k_: report[k_] for k_ in ("requests", "duration_s", "technical_errors", "technical_share_pct",
                                       "domain_rejections", "statuses")})
    k.check(f"{name}: усі сервіси замінено по черзі", [x["service"] for x in timeline] == ORDER
            and all(x["version"] == ("2" if target_tag == k.V2 else "1") for x in timeline if x["service"] in k.DIRECT),
            report["timeline"])
    k.check(f"{name}: перевірки поліса завершено, ефект на ключ не більше одного",
            all(s in ("succeeded", "failed") for s in states.values()) and not report["coverage_ops"][
                "keys_with_more_than_one_effect"], report["coverage_ops"])
    k.check(f"{name}: стрічка сповіщень без пропусків і повторів після заміни шлюзів",
            all(f["contiguous"] for f in feed_report) and all(f["reconnects"] >= 1 for f in feed_report),
            {"feeds": feed_report, "ws_closes": report["ws_closes"]})
    return report


def invariant_ok() -> bool:
    return c.psql(f"""SELECT d.slots_taken = coalesce(sum(b.slots), 0) FROM doctor_day d
                      LEFT JOIN booking b ON b.doctor_day_id = d.id AND b.status IN {ACTIVE}
                      WHERE d.id = '{k.DAY}' GROUP BY d.slots_taken""") == "t"


def main() -> int:
    c.utf8_stdout()
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", default="web/results/lab6/rolling")
    ap.add_argument("--passes", choices=["both", "upgrade", "redeploy"], default="both")
    a = ap.parse_args()
    k.ensure_images()
    reports = {}
    flag_on = k.flags("status")[1].startswith("visit-types: on")
    if a.passes in ("both", "upgrade"):
        if "013" in k.schema_versions():
            k.contract_down()  # N не пише після 013: для проходу N -> N+1 потрібен перехідний стан схеми
        k.set_flag_raw(False)
        reports["upgrade"] = run_pass("прохід 1 (оновлення)", "up", k.V1, k.V2)
        k.backfill()
        k.migrate()
        k.set_flag_raw(flag_on)
        k.check("після проходу 1: дозаповнено, 013 знову застосовано", k.missing_types() == 0
                and "013" in k.schema_versions() and not k.column_nullable(), k.schema_versions())
    if a.passes in ("both", "redeploy"):
        reports["redeploy"] = run_pass("прохід 2 (повторне розгортання N+1)", "re", k.V2, k.V2)
    k.check("інваріант 1 дня dd-main після навантаження", invariant_ok(), k.slots_taken())
    return k.finish(a.out, {"reports": reports})


if __name__ == "__main__":
    raise SystemExit(main())
