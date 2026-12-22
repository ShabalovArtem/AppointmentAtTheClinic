"""Кілька вузлів і поступове оновлення засобами оркестратора (Web Д6.4), стек web/configs/swarm/stack.yaml.

Три вузли Docker Swarm (experiments/swarm/cluster.py), окрема порожня база; стек проєкту не зачіпається.
Навантаження - 12 клієнтів через nginx вузла lab-1: каталог, створення й скасування запису. Без відповіді або з 5xx клієнт повторює
запис із тим самим Idempotency-Key.

1. Оновлення dev -> v2 (`docker stack deploy` з новим тегом): по одному завданню, без жодної помилки.
2. Несправна версія (/ready завжди 503): оркестратор сам повертає попередню; друге завдання не зачеплено.
3. Відмова цілого вузла (docker kill): завдання переїжджають; кожен підтверджений запис - у базі рівно один раз.

Із кореня проєкту:  python web/experiments/lab6/swarm_update.py   (~4-5 хв: кластер створюється з нуля)
"""

import argparse
import sys
import threading
import time
import uuid
from collections import Counter

import lab6common as k
from lab6common import c

sys.path.insert(0, str(c.ROOT / "experiments/swarm"))
import cluster  # noqa: E402

STACK, FILE = "web", "web/configs/swarm/stack.yaml"
APP = f"{STACK}_app"
BROKEN_IMAGE = """FROM project-web:dev
RUN sed -i 's/if lifecycle.is_draining():/if True:/' app/service.py && grep -q 'if True:' app/service.py
"""


class Load:
    def __init__(self, patients: list[dict]) -> None:
        self.patients = patients
        self.stop = threading.Event()
        self.lock = threading.Lock()
        self.calls: list[dict] = []
        self.bookings: dict[str, str] = {}  # ключ ідемпотентності -> id запису

    def _call(self, kind: str, method: str, path: str, **kw) -> tuple[int, dict]:
        started = time.monotonic()
        s, h, d, took = c.call(c.NGINX, method, path, timeout=5, **kw)
        with self.lock:
            self.calls.append({"at": started, "kind": kind, "status": s, "s": took, "instance": h.get("x-instance"),
                               "build": (d or {}).get("build") if kind == "health" else None})
        return s, d or {}

    def _run(self, patient: dict) -> None:
        while not self.stop.is_set():
            self._call("health", "GET", "/health")
            self._call("read", "GET", "/v1/doctors/doc-1/days")
            key = uuid.uuid4().hex
            body = self._until(201, patient, "/v1/bookings", {"doctor_day_id": k.DAY, "slots": 1}, {"Idempotency-Key": key})
            if body:
                self.bookings[key] = body["id"]
                self._until(200, patient, f"/v1/bookings/{body['id']}/cancel", {})  # один активний запис на день
            time.sleep(1.2)  # до 100 змін на хвилину на користувача: ліміт - 120

    def _until(self, expected: int, patient: dict, path: str, body: dict, headers: dict | None = None) -> dict | None:
        """Та сама зміна, доки не прийде очікувана відповідь."""
        for _ in range(20):
            s, reply = self._call("write", "POST", path, body=body, token=patient["token"], headers=headers)
            if s == expected:
                return reply
            time.sleep(0.5)
        return None

    def __enter__(self) -> "Load":
        self.threads = [threading.Thread(target=self._run, args=(p,)) for p in self.patients]
        for t in self.threads:
            t.start()
        return self

    def __exit__(self, *_: object) -> None:
        self.stop.set()
        for t in self.threads:
            t.join()

    def report(self) -> dict:
        bad = [x for x in self.calls if x["status"] == 0 or x["status"] >= 400]
        return {"requests": len(self.calls), "errors": Counter(f"{x['kind']}:{x['status']}" for x in bad),
                "slowest_s": round(max(x["s"] for x in self.calls), 2), "bookings": len(self.bookings),
                "builds": Counter(x["build"] for x in self.calls if x["build"])}


def placed(service: str) -> dict[str, str]:
    return {t["name"]: t["node"] for t in cluster.tasks(service) if t["state"].startswith("Running")}


def update(tag: str, until: tuple[str, ...], timeout: float) -> tuple[str, float, int]:
    """(кінцевий стан оновлення app, тривалість, найменша кількість працюючих завдань)."""
    started, least = time.monotonic(), 2
    cluster.deploy(STACK, FILE, APP_TAG=tag)

    def state() -> str | None:
        nonlocal least
        least = min(least, len(placed(APP)))
        now = cluster.on(cluster.MANAGER, "service", "inspect", "--format", "{{.UpdateStatus.State}}", APP, check=False)
        return now if now in until else None
    return cluster.wait(state, timeout, f"update to {tag}"), round(time.monotonic() - started, 1), least


def in_database(load: Load) -> int:
    """Скільки записів створили пацієнти цього навантаження."""
    ids = ",".join(f"'{p['id']}'" for p in load.patients)
    return int(cluster.psql(STACK, f"SELECT count(*) FROM booking WHERE patient_id IN ({ids})"))


def main() -> int:
    c.utf8_stdout()
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", default="web/results/lab6/swarm")
    ap.add_argument("--keep", action="store_true", help="не прибирати кластер наприкінці")
    a = ap.parse_args()
    c.NGINX = "http://localhost:28080"

    cluster.build("project-web:dev", "web/server")
    cluster.docker("tag", "project-web:dev", "project-web:v2-swarm")
    images = ["project-web:dev", "project-web:v2-swarm", cluster.build_from("project-web:broken", BROKEN_IMAGE),
              cluster.build("project-external-sim:dev", "web/tools/external-sim"),
              cluster.build("project-migrate:dev", ".", "web/configs/swarm/Dockerfile.migrate")]
    for tag in ("v2-swarm", "broken"):  # решта образів стека від версії не залежить
        for name in ("project-external-sim", "project-migrate"):
            cluster.docker("tag", f"{name}:dev", f"{name}:{tag}")
            images.append(f"{name}:{tag}")
    try:
        cluster.up([*images, "postgres:17.11", "redis:8.10.2", "nginx:1.31.7", "apache/kafka:4.3.1",
                    "ghcr.io/open-feature/flagd:v0.18.0"])
        cluster.deploy(STACK, FILE)
        cluster.wait_migrated(STACK)
        cluster.wait_replicas(STACK, skip=("migrate",))
        cluster.wait(lambda: c.call(c.NGINX, "GET", "/ready", timeout=2)[0] == 200, 60, "site")
        nodes = {s: placed(f"{STACK}_{s}") for s in ("app", "gateway")}
        k.check("app і gateway - по два завдання на різних вузлах", all(len(set(n.values())) == 2 for n in nodes.values()), nodes)

        patients = k.patients(12, "l6sw")
        with Load(patients) as load:
            time.sleep(3)
            state, took, least = update("v2-swarm", ("completed",), 180)
            time.sleep(3)
        r = load.report()
        last = {x["build"] for x in load.calls[-60:] if x["build"]}
        k.check("поступове оновлення: обидві версії працювали поруч, жодної помилки",
                state == "completed" and least >= 1 and set(r["builds"]) == {"dev", "v2-swarm"} and last == {"v2-swarm"}
                and not r["errors"], {"update_s": took, "least_running": least, **r})
        confirmed = len(load.bookings)

        with Load(patients) as load:
            state, took, least = update("broken", ("rollback_completed", "rollback_paused", "paused"), 240)
            time.sleep(3)
        r = load.report()
        k.check("несправна версія: автоматичний відкат, клієнти отримували відповіді лише справної",
                state == "rollback_completed" and set(r["builds"]) == {"v2-swarm"} and not r["errors"],
                {"state": state, "until_rolled_back_s": took, "least_running": least, **r})
        confirmed += len(load.bookings)

        # стек повертається до справного тега цілком: gateway, publisher і worker теж отримали broken
        cluster.deploy(STACK, FILE, APP_TAG="v2-swarm")
        cluster.wait_replicas(STACK, skip=("migrate",))
        victim = cluster.wait(lambda: next((n for n in placed(APP).values() if n != cluster.MANAGER), None), 60, "app on a worker")
        lost = {s: sorted(t for t, n in placed(f"{STACK}_{s}").items() if n == victim) for s in ("app", "gateway", "publisher", "worker")}
        with Load(patients) as load:
            time.sleep(3)
            cluster.kill_node(victim)
            killed = time.monotonic()
            cluster.wait(lambda: cluster.node_state(victim) == "down", 60, "node is down")
            detected = round(time.monotonic() - killed, 1)
            cluster.wait_replicas(STACK, skip=("migrate", "nginx"))
            cluster.wait(lambda: len(set(placed(APP).values()) - {victim}) == 2, 90, "app moved")
            moved = round(time.monotonic() - killed, 1)
            time.sleep(5)
        r = load.report()
        late = [x for x in load.calls if x["at"] > killed + moved and x["status"] not in (200, 201)]
        k.check("відмова вузла: завдання перенесено на живі вузли, після цього помилок немає",
                not late and victim not in placed(APP).values(),
                {"killed": victim, "tasks_lost": lost, "node_down_seen_s": detected, "replicas_restored_s": moved, **r,
                 "app_now": placed(APP)})
        confirmed += len(load.bookings)
        in_db = in_database(load)
        k.check("кожен підтверджений запис - у базі рівно один раз, попри повтори", in_db == confirmed,
                {"confirmed": confirmed, "in_database": in_db})
        pending = "SELECT count(*) FROM outbox WHERE published_at IS NULL"
        cluster.wait(lambda: cluster.psql(STACK, pending) == "0", 60, "outbox is empty")
        k.check("події всіх записів опубліковано: publisher пережив відмову", True, {"outbox_pending": 0})
    finally:
        if not a.keep:
            cluster.down()
    return k.finish(a.out)


if __name__ == "__main__":
    raise SystemExit(main())
