"""ЛР3 і ЛР6 з відмовою цілого вузла (DPC Д6.4), стек DPC/configs/swarm/stack.yaml.

Три вузли Docker Swarm (experiments/swarm/cluster.py), окрема порожня база; стек проєкту не зачіпається.
lab-1 тримає базу, etcd, api і ray-head (без обчислень); lab-2 і lab-3 - по одному ray-worker і координатору.
`docker kill` вузла забирає разом демон, контейнери й мережу: ніхто не відкликає оренду й не закриває з'єднання.

ЛР3. 8 запитів, приймач зволікає 4 с із записом ефекту (RECEIVER_DELAY_MS). Вузол гине, коли його задачі вже надіслали
   ефект, але відповіді не отримали. Очікувано: ефект цих задач доставлено двічі, застосовано один раз; усі запити done.
ЛР6. Гине вузол власника ролі. Очікувано: роль переходить не раніше ніж через 2/3 TTL (оренда спливає сама) і до
   TTL + 3 с, покоління зростає, слот черги отримує рівно один пацієнт.

Із кореня проєкту:  python DPC/experiments/lab6/node_failure.py   (~4 хв: кластер створюється з нуля)
"""

import argparse
import sys
import time
import uuid
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent))
sys.path.insert(0, str(Path(__file__).resolve().parents[3] / "experiments/swarm"))
import cluster  # noqa: E402
import lab6common as c  # noqa: E402  (додає шлях до lab3)
import lab3common  # noqa: E402

STACK, FILE = "dpc", "DPC/configs/swarm/stack.yaml"
ROLE, TTL_S, REQUESTS = "assigner", 5, 8


def ray_nodes() -> dict[str, str]:
    """hostname контейнера ray-worker -> вузол."""
    return {cluster.container("dpc_ray-worker", n)[:12]: n for n in cluster.WORKERS}


def alive_ray_workers() -> int:
    out = cluster.exec_in("dpc_ray-head", cluster.MANAGER, "python", "-c",
                          "import os, ray; os.environ.pop('RAY_ADDRESS'); ray.init(address='auto', logging_level='ERROR'); "
                          "print(sum(n['Alive'] and n['Resources'].get('CPU', 0) > 0 for n in ray.nodes()))")
    return int(out.splitlines()[-1])


def effects(tag: str) -> list[dict]:
    rows = cluster.psql(STACK, "SELECT effect_key, deliveries, first_worker, last_worker, "
                               "(SELECT count(*) FROM booking b WHERE b.request_id = e.effect_key) "
                               f"FROM effect e WHERE effect_key LIKE '{tag}-%' ORDER BY 1")
    return [dict(zip(("key", "deliveries", "first", "last", "bookings"), line.split("|"))) for line in rows.splitlines()]


def lab3(check) -> str:
    hosts = ray_nodes()
    victim = next(n for n in cluster.WORKERS if n != owner_node())  # роль лишається на місці: один чинник
    day, tag = "dd-main", f"node-{uuid.uuid4().hex[:6]}"
    before = c.call("GET", f"/v1/doctor-day/{day}")[1]
    for i in range(REQUESTS):
        status, _ = c.call("POST", "/v1/booking-requests",
                           {"request_id": f"{tag}-{i}", "doctor_day_id": day, "patient_id": f"cc-{tag}-{i}", "slots": 1})
        if status != 202:
            raise SystemExit(f"booking request: {status}")
    time.sleep(2.5)  # перевірка поліса - до 0,8 с, далі 4 с чекання відповіді приймача
    cluster.kill_node(victim)
    killed = time.monotonic()
    finals = [lab3common.wait_final(f"{tag}-{i}", 180) for i in range(REQUESTS)]
    lost_first = lambda: [e for e in effects(tag) if hosts.get(e["first"].split(":")[0]) == victim]  # noqa: E731
    cluster.wait(lambda: lost_first() and all(int(e["deliveries"]) >= 2 for e in lost_first()), 150, "retry of the lost tasks")
    recovered = round(time.monotonic() - killed, 1)
    after, rows = c.call("GET", f"/v1/doctor-day/{day}")[1], effects(tag)
    lost = lost_first()
    check("ЛР3: усі запити завершено, хоча вузол із виконавцями зник", all(f and f["state"] == "done" for f in finals),
          {"killed": victim, "states": [f and f["state"] for f in finals]})
    check("ЛР3: ефект втраченого вузла повторено на іншому вузлі",
          bool(lost) and all(hosts.get(e["last"].split(":")[0]) not in (None, victim) for e in lost),
          {"lost_tasks": lost, "retries_delivered_s": recovered})
    check("ЛР3: кожен запит має рівно один запис, інваріант дня виконано",
          len(rows) == REQUESTS and all(e["bookings"] == "1" for e in rows) and after["invariant_ok"]
          and after["slots_taken"] - before["slots_taken"] == REQUESTS,
          {"slots_taken_delta": after["slots_taken"] - before["slots_taken"], "deliveries": [int(e["deliveries"]) for e in rows]})
    return victim


def owner_node() -> str:
    owner = c.coordinator(ROLE)["owner"]
    slot = owner.rsplit("-", 1)[1]
    return next(t["node"] for t in cluster.tasks("dpc_coordinator") if t["name"].endswith(f".{slot}"))


def lab6(check) -> None:
    before = c.wait_owner(ROLE, lambda s: s["owner"] and s["handover_complete"], 60)
    victim = owner_node()
    cluster.kill_node(victim)
    t0 = time.monotonic()
    urgent = c.join_waitlist("wl-fenced", "urgent")
    slot = int(cluster.psql(STACK, "INSERT INTO freed_slot (doctor_day_id) VALUES ('wl-fenced') RETURNING id"))
    after = c.wait_owner(ROLE, lambda s: s["generation"] and s["generation"] > before["generation"] and s["handover_complete"], 60)
    took = round(time.monotonic() - t0, 2)
    check("ЛР6: роль перейшла до координатора іншого вузла після спливу оренди",
          after["owner"] != before["owner"] and TTL_S * 2 / 3 - 0.5 <= took <= TTL_S + 3,
          {"killed": victim, "owner": [before["owner"], after["owner"]], "generation": [before["generation"], after["generation"]],
           "to_registered_s": took, "lease_ttl_s": TTL_S})
    offers = c.wait_until(lambda: c.ops(c.history(ROLE), kind="assign", result="OK", slot_id=slot), 20, "offer")
    items = c.history(ROLE)
    generations = [i["generation"] for i in c.ops(items, kind="establish", result="OK")]
    check("ЛР6: слот, звільнений без власника ролі, отримав рівно один пацієнт; покоління зростають",
          len(offers) == 1 and offers[0]["owner"] == after["owner"] and c.day_state("wl-fenced")["invariant_ok"]
          and generations == sorted(set(generations)),
          {"offers": offers, "patient": urgent["patient_id"], "generations": generations})
    down = cluster.wait(lambda: cluster.node_state(victim) == "down" and round(time.monotonic() - t0, 1), 60, "node is down")
    check("роль перейшла раніше, ніж оркестратор помітив відмову вузла", took < down, {"to_registered_s": took, "swarm_down_s": down})


def main() -> int:
    c.utf8_stdout()
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", default="DPC/results/lab6/node-failure")
    ap.add_argument("--keep", action="store_true", help="не прибирати кластер наприкінці")
    args = ap.parse_args()
    lab3common.API = "http://localhost:28000"
    check = c.Checks()
    images = [cluster.build("project-dpc-api:dev", "DPC/api"), cluster.build("project-dpc-coordinator:dev", "DPC/coordinator"),
              cluster.build("project-dpc-migrate:dev", ".", "DPC/configs/swarm/Dockerfile.migrate")]
    try:
        cluster.up([*images, "postgres:17.11", "quay.io/coreos/etcd:v3.7.2"])
        cluster.deploy(STACK, FILE, RECEIVER_DELAY_MS="4000", WORK_DAYS="wl-fenced")
        cluster.wait_migrated(STACK)
        cluster.wait_replicas(STACK, skip=("migrate",))
        ready(check)
        victim = lab3(check)
        cluster.start_node(victim)
        cluster.wait_replicas(STACK, skip=("migrate",))
        ready(check)
        lab6(check)
    finally:
        if not args.keep:
            cluster.down()
    return check.finish(args.out)


def ready(check) -> None:
    cluster.wait(lambda: alive_ray_workers() == 2, 120, "two Ray workers", every=2)
    c.wait_until(lambda: c.call("GET", "/metrics", timeout=3)[0] == 200, 60, "api", every=1)
    c.wait_owner(ROLE, lambda s: s["owner"] and s["handover_complete"], 60)


if __name__ == "__main__":
    sys.exit(main())
