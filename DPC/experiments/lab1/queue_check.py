"""Д1.3: перевірка власної черги (DPC/api/app/boundedqueue.py) без Docker і бази, кілька секунд.

    python DPC/experiments/lab1/queue_check.py --out DPC/results/lab1/own-queue
"""

import argparse
import sys
import threading
import time
from asyncio import QueueFull
from collections import Counter
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
sys.path[:0] = [str(ROOT / "DPC" / "api" / "app"), str(Path(__file__).parent)]
from boundedqueue import BoundedQueue, QueueClosed  # noqa: E402
from common import dump, out_dir  # noqa: E402

results: list[dict] = []


def check(name: str, ok, evidence) -> None:
    results.append({"check": name, "ok": bool(ok), "evidence": evidence})
    print(f"{'OK  ' if ok else 'FAIL'} {name}: {evidence}")


def started(target, n: int) -> list[threading.Thread]:
    threads = [threading.Thread(target=target, args=(i,), daemon=True) for i in range(n)]
    [t.start() for t in threads]
    return threads


def full_queue() -> None:
    q = BoundedQueue(3)
    for i in range(3):
        q.put_nowait(i)
    begun = time.perf_counter()
    try:
        q.put_nowait(3)
        refused = False
    except QueueFull:
        refused = True
    ms = (time.perf_counter() - begun) * 1000
    check("повна черга: одразу QueueFull, без очікування", refused and ms < 50 and q.qsize() == 3, {"ms": round(ms, 3)})
    check("порядок FIFO", [q.get() for _ in range(3)] == [0, 1, 2], "0, 1, 2")


def stress(producers: int = 8, consumers: int = 8, each: int = 20_000, capacity: int = 50) -> None:
    """Багато виробників і споживачів на малій черзі: кожен елемент - рівно один раз, місткість не перевищено."""
    q = BoundedQueue(capacity)
    got: list[list[tuple[int, int]]] = [[] for _ in range(consumers)]
    refused, longest = [0] * producers, [0] * producers

    def produce(p: int) -> None:
        for i in range(each):
            while True:
                try:
                    q.put_nowait((p, i))
                    break
                except QueueFull:
                    refused[p] += 1
                    time.sleep(0)
            longest[p] = max(longest[p], q.qsize())

    def consume(n: int) -> None:
        while True:
            try:
                got[n].append(q.get())
            except QueueClosed:
                return
            q.task_done()

    workers = started(consume, consumers)
    [t.join() for t in started(produce, producers)]
    q.join(timeout=30)
    q.close()
    [t.join(timeout=5) for t in workers]
    counts = Counter(item for part in got for item in part)
    check(f"{producers}x{consumers} потоків: кожен елемент оброблено рівно один раз",
          len(counts) == producers * each and set(counts.values()) == {1},
          {"items": producers * each, "lost": producers * each - len(counts), "duplicated": sum(v > 1 for v in counts.values())})
    check("довжина не перевищує місткість, відмови були", max(longest) <= capacity and sum(refused) > 0,
          {"capacity": capacity, "max": max(longest), "refused": sum(refused)})
    in_order = all(ids == sorted(ids) for part in got for p in range(producers) for ids in [[i for pr, i in part if pr == p]])
    check("кожен споживач бачить елементи одного виробника в порядку подання", in_order, in_order)
    check("усі споживачі завершилися після close()", not any(t.is_alive() for t in workers), {"alive": sum(t.is_alive() for t in workers)})


def waiting() -> None:
    q = BoundedQueue(10)
    woke: list[float] = []

    def consume(_: int) -> None:
        try:
            q.get()
            woke.append(time.perf_counter())
        except QueueClosed:
            pass

    threads = started(consume, 8)
    time.sleep(0.2)
    cpu = time.process_time()
    time.sleep(1)
    cpu = time.process_time() - cpu
    check("8 обробників чекають на порожній черзі 1 с без витрат процесора", cpu < 0.05, {"cpu_s": round(cpu, 3)})
    put = time.perf_counter()
    q.put_nowait(1)
    time.sleep(0.2)
    check("одна робота будить одного обробника", len(woke) == 1 and woke[0] - put < 0.1,
          {"woken": len(woke), "ms": round((woke[0] - put) * 1000, 2) if woke else None})
    try:
        q.join(timeout=0.2)
        early = True
    except TimeoutError:
        early = False
    q.task_done()
    q.join(timeout=1)
    check("join() чекає завершення оброблення, а не спорожнення черги", not early, {"returned_before_task_done": early})
    q.close()
    [t.join(timeout=2) for t in threads]
    check("close() будить усіх, хто чекає", not any(t.is_alive() for t in threads), {"alive": sum(t.is_alive() for t in threads)})


def main() -> int:
    sys.stdout.reconfigure(encoding="utf-8", errors="replace")
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", default="DPC/results/lab1/own-queue")
    a = ap.parse_args()
    full_queue()
    stress()
    waiting()
    passed = sum(r["ok"] for r in results)
    dump(out_dir(a.out), "summary.json", {"passed": passed, "total": len(results), "checks": results})
    print(f"{passed}/{len(results)} -> {a.out}")
    return 0 if passed == len(results) else 1


if __name__ == "__main__":
    sys.exit(main())
