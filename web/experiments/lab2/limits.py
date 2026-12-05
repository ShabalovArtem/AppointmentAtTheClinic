"""Д2.6: межі ресурсів. Вичерпання з'єднань і довга інструкція дають 503 з Retry-After, а не 500.

Таблицю doctor на 8 с блокує інша транзакція, тож каталог чекає на базу. 40 одночасних запитів на app-a
займають увесь пул (POOL_SIZE); решта не дочікується з'єднання. Дані не змінюються.

Із кореня проєкту:  python web/experiments/lab2/limits.py
"""

import argparse
import subprocess
import sys
import threading
import time
from collections import Counter
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent))
import frontend.web.experiments.lab2.lab2common as c  # noqa: E402

CLIENTS = 40
LOCK_S = 8
CATALOG = "/v1/doctors"


def hold_lock() -> subprocess.Popen:
    sql = f"BEGIN; LOCK TABLE doctor IN ACCESS EXCLUSIVE MODE; SELECT pg_sleep({LOCK_S}); COMMIT;"
    return subprocess.Popen(["docker", "compose", "exec", "-T", "postgres", "psql", "-U", "app", "-d", "app", "-qc", sql],
                            cwd=c.ROOT, stdout=subprocess.DEVNULL)


def main() -> int:
    c.utf8_stdout()
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", default="web/results/lab2/limits")
    a = ap.parse_args()
    c.wait_ready()
    locker = hold_lock()
    while c.psql("SELECT count(*) FROM pg_locks WHERE mode = 'AccessExclusiveLock' AND relation = 'doctor'::regclass") == "0":
        time.sleep(0.1)

    replies: list[dict] = []
    barrier = threading.Barrier(CLIENTS)

    def go() -> None:
        barrier.wait()
        s, h, d, seconds = c.call(c.APP_A, "GET", CATALOG)
        replies.append({"status": s, "retry_after": h.get("retry-after"), "title": (d or {}).get("title"), "s": round(seconds, 2)})

    threads = [threading.Thread(target=go) for _ in range(CLIENTS)]
    [t.start() for t in threads]
    time.sleep(1)
    health = c.call(c.APP_A, "GET", "/health")
    [t.join() for t in threads]
    locker.wait()
    after = c.call(c.APP_A, "GET", CATALOG)[0]

    per_instance = int(c.compose("exec", "-T", "app-a", "printenv", "POOL_SIZE").strip())
    max_connections = int(c.psql("SHOW max_connections"))
    summary = {
        "clients": CLIENTS,
        "statuses": dict(Counter(r["status"] for r in replies)),
        "titles": dict(Counter(r["title"] for r in replies)),
        "all_with_retry_after": all(r["retry_after"] for r in replies),
        "slowest_s": max(r["s"] for r in replies),
        "health_under_load": {"status": health[0], "ms": round(health[3] * 1000, 1)},
        "after_release": after,
        "pool_size": per_instance,
        "max_connections": max_connections,
        "connections_now": int(c.psql("SELECT count(*) FROM pg_stat_activity WHERE datname = 'app'")),
    }
    summary["ok"] = (summary["statuses"] == {503: CLIENTS} and summary["all_with_retry_after"] and health[0] == 200
                     and summary["slowest_s"] < 6 and after == 200)
    print(summary, c.save(a.out, "summary.json", summary))
    return 0 if summary["ok"] else 1


if __name__ == "__main__":
    sys.exit(main())
