"""О6.1: перехід ролі після зупинки власника (оренда etcd, TTL = LEASE_TTL_S = 5 с).

Для кожного раунду: поточний власник X зупиняється однією з дій, резерв перебирає роль. Час - за годинником
хоста, від однієї події до іншої:
  t0           - перед командою зупинки X (docker compose stop | kill);
  t_owner      - GET /v1/coordinator уперше показує іншого власника з більшим поколінням (ключ у etcd);
  t_registered - нове покоління зареєстроване на ресурсі (handover_complete): лише з цієї миті ресурс
                 приймає записи нового власника, а записи X відхиляє.
Опитування - кожні 50 мс у фоновому потоці від t0, тож похибка ≈ 50 мс + час відповіді api.

  stop - SIGTERM: координатор відкликає оренду, ключ зникає одразу; очікується < 1 с;
  kill - SIGKILL: оренда спливає сама через TTL після останнього продовження (продовження кожні TTL/3),
         очікується від 2/3 TTL до TTL, тобто 3,3-5 с, плюс захоплення й реєстрація.

Із кореня проєкту:  python DPC/experiments/lab6/takeover.py --rounds 5
"""

import argparse
import statistics
import sys
import threading
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent))
import lab6common as c  # noqa: E402

ROLE = "assigner"


def observe(old_generation: int, t0: float, until: float) -> dict:
    """Фонове опитування GET /v1/coordinator: перші моменти появи нового власника й реєстрації."""
    seen: dict = {}
    while time.perf_counter() < until and "registered" not in seen:
        try:
            s = c.coordinator(ROLE)
        except SystemExit:
            s = None
        now = time.perf_counter() - t0
        if s and s["generation"] and s["generation"] > old_generation:
            seen.setdefault("owner", (now, s["owner"], s["generation"]))
            if s["handover_complete"]:
                seen["registered"] = (now, s["owner"], s["generation"])
        elif s and s["owner"] is None:
            seen.setdefault("vacant", now)
        time.sleep(0.05)
    return seen


def round_(action: str) -> dict:
    before = c.wait_owner(ROLE, lambda s: s["owner"] and s["handover_complete"], 30)
    victim = before["owner"]
    standby = next(x for x in c.COORDINATORS if x != victim)
    result: dict = {}
    t0 = time.perf_counter()
    watcher = threading.Thread(target=lambda: result.update(observe(before["generation"], t0, t0 + 30)))
    watcher.start()
    c.compose(action, victim)
    command_s = time.perf_counter() - t0
    watcher.join()
    c.compose("up", "-d", "--no-deps", victim)  # повертається резервом
    c.wait_logged(victim, "coordinator.started", since=time.time() - 5, timeout=30)

    owner = result.get("owner")
    registered = result.get("registered")
    return {"action": action, "stopped": victim, "expected_new_owner": standby,
            "old_generation": before["generation"], "new_owner": owner and owner[1],
            "new_generation": owner and owner[2], "command_s": round(command_s, 3),
            "vacant_seen_s": result.get("vacant") and round(result["vacant"], 3),
            "to_new_owner_s": owner and round(owner[0], 3), "to_registered_s": registered and round(registered[0], 3)}


def summary(rows: list[dict]) -> dict:
    out = {}
    for field in ("to_new_owner_s", "to_registered_s"):
        values = [r[field] for r in rows if r[field] is not None]
        out[field] = {"min": min(values), "median": round(statistics.median(values), 3), "max": max(values)} \
            if values else None
    return out


def main() -> int:
    c.utf8_stdout()
    ap = argparse.ArgumentParser()
    ap.add_argument("--rounds", type=int, default=5)
    ap.add_argument("--out", default="DPC/results/lab6/takeover")
    args = ap.parse_args()
    check = c.Checks()

    c.restore()
    rows = {action: [round_(action) for _ in range(args.rounds)] for action in ("stop", "kill")}
    stats = {action: summary(r) for action, r in rows.items()}
    for action, r in rows.items():
        for x in r:
            print(f"{action:4}  {x['stopped']} -> {x['new_owner']}  gen {x['old_generation']} -> "
                  f"{x['new_generation']}  owner {x['to_new_owner_s']} s  registered {x['to_registered_s']} s")

    every = [x for r in rows.values() for x in r]
    check("роль щоразу переходить до резерву з більшим поколінням (create_revision)",
          all(x["new_owner"] == x["expected_new_owner"] and x["new_generation"] and
              x["new_generation"] > x["old_generation"] and x["to_registered_s"] for x in every), rows)
    check("stop (відкликання оренди): перехід швидший за TTL",
          stats["stop"]["to_registered_s"] and stats["stop"]["to_registered_s"]["max"] < 5, stats["stop"])
    check("kill (сплив оренди): перехід не раніше 2/3 TTL і не пізніше TTL + 2 с",
          stats["kill"]["to_new_owner_s"] and stats["kill"]["to_new_owner_s"]["min"] >= 5 * 2 / 3 - 0.2
          and stats["kill"]["to_registered_s"]["max"] < 7, stats["kill"])
    return check.finish(args.out, role=ROLE, lease_ttl_s=5, rounds=args.rounds, stats=stats)


if __name__ == "__main__":
    sys.exit(main())
