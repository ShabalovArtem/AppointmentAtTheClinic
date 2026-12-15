"""Web ЛР6, О6.3: готовність і коректне завершення app, worker, publisher і шлюзу під SIGTERM.

    python web/experiments/lab6/shutdown_check.py      # стенд: v2 на всіх сервісах

A. app-a: довгий запит (GET /debug/sleep, 4,5 с; бюджет запиту 5 с) напряму, `docker compose stop app-a` (SIGTERM). /ready = 503 одразу,
   ще DRAIN_DELAY_S запити обслуговуються, далі слухача закрито (з'єднання відхиляється), а розпочатий запит
   завершується 200; через nginx за весь час - жодної помилки.
B. worker: перевірка поліса в обробці, SIGTERM - подію доведено й підтверджено, потім вихід; повторної обробки
   немає. З WORKER_DRAIN_S = 0,2 с - подію скасовано без підтвердження, після запуску оброблено знову тим самим
   ключем страхової: ефект один.
C. gateway-a: 10 з'єднань, SIGTERM - /ready = 503, нове рукостискання напряму - 503, через nginx - на gateway-b;
   наявні з'єднання закрито кодом 1012 порціями протягом GATEWAY_DRAIN_S.
D. publisher: SIGTERM під час потоку подій - вихід між порціями (publisher.drained).
"""

import argparse
import threading
import time
import uuid
from datetime import UTC, datetime

import lab6common as k
from lab6common import c

sys_path = __import__("sys").path
sys_path.insert(0, str(c.ROOT / "web/experiments/lab5"))
import lab5common as w  # noqa: E402

GATEWAY_A = "http://localhost:8091"


class Background(threading.Thread):
    def __init__(self, fn, *args) -> None:
        super().__init__(daemon=True)
        self.fn, self.args, self.result, self.done_at = fn, args, None, None
        self.start()

    def run(self) -> None:
        self.result = self.fn(*self.args)
        self.done_at = time.monotonic()


def logs(service: str, since: str, *events: str) -> list[dict]:
    import json
    out = []
    for line in c.compose("logs", service, "--since", since, "--no-log-prefix").splitlines():
        if line.startswith("{") and any(f'"{e}"' in line for e in events):
            out.append(json.loads(line))
    return out


def stop(service: str) -> float:
    started = time.monotonic()
    c.compose("stop", "-t", "40", service)
    return time.monotonic() - started


def part_app() -> None:
    k.note("A. app-a: SIGTERM під час довгого запиту")
    since = datetime.now(UTC).isoformat()
    errors, served, run = [], {"app-a": 0, "app-b": 0}, threading.Event()

    def load() -> None:
        while not run.is_set():
            s, h, _, _ = c.call(c.NGINX, "GET", "/v1/doctors", timeout=10)
            if s == 200:
                served[h.get("x-instance", "?")] = served.get(h.get("x-instance", "?"), 0) + 1
            else:
                errors.append(s)
            time.sleep(0.02)

    loader = threading.Thread(target=load, daemon=True)
    loader.start()
    slow = Background(c.call, c.APP_A, "GET", "/debug/sleep?seconds=4.5", None, None, None, 30)
    time.sleep(0.5)
    t0 = time.monotonic()
    stopper = Background(stop, "app-a")
    ready, during, after = None, None, None
    while time.monotonic() - t0 < 1.5:
        s, _, d, _ = c.call(c.APP_A, "GET", "/ready", timeout=1)
        if s == 503:
            ready = (s, d, round(time.monotonic() - t0, 2))
            break
        time.sleep(0.05)
    s, _, d, _ = c.call(c.APP_A, "GET", "/health", timeout=1)
    during = (s, round(time.monotonic() - t0, 2))
    while time.monotonic() - t0 < 8:
        s = c.call(c.APP_A, "GET", "/health", timeout=1)[0]
        if s == 0:
            after = round(time.monotonic() - t0, 2)
            break
        time.sleep(0.1)
    slow.join(30)
    stopper.join(60)
    run.set()
    loader.join()
    s_slow, _, d_slow, _ = slow.result
    k.check("/ready = 503 одразу після SIGTERM", ready and ready[1].get("status") == "draining" and ready[2] < 1,
            {"ready": ready})
    k.check("протягом DRAIN_DELAY_S запити ще обслуговуються, далі слухача закрито",
            during[0] == 200 and after is not None and 1.5 <= after <= 4, {"health_during": during, "refused_at_s": after})
    k.check("розпочатий запит (4,5 с) завершено 200 уже після закриття слухача",
            s_slow == 200 and d_slow.get("draining") is True and slow.done_at - t0 > after,
            {"status": s_slow, "body": d_slow, "finished_at_s": round(slow.done_at - t0, 2)})
    k.check("через nginx за час завершення - без помилок", not errors and served.get("app-b", 0) > 0,
            {"served": served, "errors": errors})
    events = logs("app-a", since, "process.draining", "process.stop_accepting", "process.inflight_done", "app.stopped")
    names = [e["event"] for e in events]
    k.check("журнал: draining -> stop_accepting -> inflight_done (1 запит) -> app.stopped",
            names == ["process.draining", "process.stop_accepting", "process.inflight_done", "app.stopped"]
            and events[2]["busy_at_close"] >= 1, events)
    c.compose("start", "app-a")
    k.wait_up("app-a")
    c.wait_ready()


def coverage_running(prefix: str) -> tuple[dict, str]:
    p = k.patients(1, prefix)[0]
    s, b = k.book(c.NGINX, p["token"], {"slots": 1})
    s, _, d, _ = c.call(c.NGINX, "POST", f"/v1/bookings/{b['id']}/coverage-checks", {}, token=p["token"],
                        headers={"Idempotency-Key": uuid.uuid4().hex})
    op = d["id"]
    for _ in range(100):
        if c.psql(f"SELECT status FROM operation WHERE id = '{op}'") == "running":
            return p, op
        time.sleep(0.1)
    raise SystemExit("operation did not start")


def effects(op: str) -> int:
    return (c.call("http://localhost:8090", "GET", f"/effects?key={op}")[2] or {}).get("effects", {}).get(op, {}).get(
        "effects", 0)


def part_worker() -> None:
    k.note("B. worker: SIGTERM під час обробки події")
    since = datetime.now(UTC).isoformat()
    p, op = coverage_running("l6sw")
    took = stop("worker")
    status = c.psql(f"SELECT status FROM operation WHERE id = '{op}'")
    events = logs("worker", since, "worker.draining", "coverage.finished", "worker.drained")
    c.compose("start", "worker")
    time.sleep(8)
    again = [e for e in logs("worker", since, "coverage.finished", "coverage.skipped") if e.get("operation_id") == op]
    k.check("подію в обробці доведено й підтверджено, потім вихід; після запуску повтору немає",
            status in ("succeeded", "failed") and [e["event"] for e in events] ==
            ["worker.draining", "coverage.finished", "worker.drained"] and len(again) == 1,
            {"operation": status, "stop_s": round(took, 1), "log": events, "processed": len(again)})

    k.note("B2. worker: WORKER_DRAIN_S = 0,2 с - подія не встигає")
    c.compose("up", "-d", "--no-deps", "--force-recreate", "worker", env={"APP_TAG": k.V2, "WORKER_DRAIN_S": "0.2"})
    time.sleep(5)
    since = datetime.now(UTC).isoformat()
    p, op = coverage_running("l6sw2")
    stop("worker")
    mid = c.psql(f"SELECT status FROM operation WHERE id = '{op}'")
    events = logs("worker", since, "worker.drain_timeout", "worker.drained")
    c.compose("up", "-d", "--no-deps", "--force-recreate", "worker", env={"APP_TAG": k.V2})
    final = None
    for _ in range(60):
        final = c.psql(f"SELECT status FROM operation WHERE id = '{op}'")
        if final in ("succeeded", "failed"):
            break
        time.sleep(1)
    marks = c.psql(f"SELECT count(*) FROM processed_event p JOIN outbox o ON o.id = p.event_id "
                   f"WHERE o.message_key = '{op}'")
    k.check("без підтвердження: подію доставлено знову, той самий ключ страхової - один ефект",
            mid == "running" and [e["event"] for e in events] == ["worker.drain_timeout", "worker.drained"]
            and final in ("succeeded", "failed") and marks == "1" and effects(op) <= 1,
            {"at_stop": mid, "log": events, "final": final, "processed_marks": marks, "insurer_effects": effects(op)})


def part_gateway() -> None:
    k.note("C. gateway-a: SIGTERM з 10 з'єднаннями")
    since = datetime.now(UTC).isoformat()
    user = w.patient("l6gw")
    conns = [w.connect(user["token"], GATEWAY_A)[0] for _ in range(10)]
    closes: list = []

    def wait_close(ws) -> None:
        try:
            while True:
                ws.recv(timeout=30)
        except w.Closed as exc:
            closes.append((time.monotonic(), exc.code, exc.reason))
        except TimeoutError:
            closes.append((time.monotonic(), "timeout", ""))

    readers = [threading.Thread(target=wait_close, args=(ws,), daemon=True) for ws in conns]
    for t in readers:
        t.start()
    t0 = time.monotonic()
    stopper = Background(stop, "gateway-a")
    ready = None
    while time.monotonic() - t0 < 2:
        s, _, d, _ = c.call(GATEWAY_A, "GET", "/ready", timeout=1)
        if s == 503:
            ready = (s, d, round(time.monotonic() - t0, 2))
            break
        time.sleep(0.05)
    try:
        w.WS(f"{GATEWAY_A}/v1/ws?ticket={w.ticket(user['token'])['ticket']}")
        direct = "accepted"
    except w.Rejected as exc:
        direct = exc.status
    via_nginx, ready_frame = w.connect(user["token"])
    for t in readers:
        t.join(20)
    stopper.join(60)
    times = sorted(t - t0 for t, _, _ in closes)
    k.check("/ready = 503; нове рукостискання напряму - 503; через nginx - на gateway-b",
            ready and ready[1]["status"] == "draining" and direct == 503 and ready_frame["instance"] == "gateway-b",
            {"ready": ready, "direct_handshake": direct, "via_nginx": ready_frame["instance"]})
    k.check("усі 10 закрито кодом 1012 порціями протягом вікна (не разом)",
            len(closes) == 10 and {code for _, code, _ in closes} == {1012} and times[-1] - times[0] >= 3,
            {"codes": sorted({code for _, code, _ in closes}), "close_s": [round(x, 2) for x in times]})
    events = logs("gateway-a", since, "gateway.draining", "gateway.drain_batch", "gateway.drained", "ws.rejected",
                  "process.stop_accepting")
    k.check("журнал шлюзу: draining, 5 порцій, drained (0 лишилось), потім stop_accepting",
            [e["event"] for e in events if e["event"] != "ws.rejected"] ==
            ["gateway.draining"] + ["gateway.drain_batch"] * 5 + ["gateway.drained", "process.stop_accepting"]
            and any(e.get("reason") == "draining" for e in events), events)
    via_nginx.close()
    c.compose("start", "gateway-a")
    k.wait_up("gateway-a")


def part_publisher() -> None:
    k.note("D. publisher: SIGTERM під час потоку подій")
    since = datetime.now(UTC).isoformat()
    user = w.patient("l6pub")
    sender = Background(w.send, user["id"], 300)
    time.sleep(1)
    stop("publisher")
    sender.join(60)
    pending = int(c.psql("SELECT count(*) FROM outbox WHERE published_at IS NULL"))
    c.compose("start", "publisher")
    deadline = time.monotonic() + 30
    while time.monotonic() < deadline and int(c.psql("SELECT count(*) FROM outbox WHERE published_at IS NULL")):
        time.sleep(0.5)
    events = logs("publisher", since, "publisher.drained", "process.stopped")
    k.check("публікатор вийшов між порціями; решту надіслав після запуску",
            [e["event"] for e in events][:2] == ["publisher.drained", "process.stopped"]
            and c.psql("SELECT count(*) FROM outbox WHERE published_at IS NULL") == "0",
            {"unpublished_at_stop": pending, "log": events[:2]})


def main() -> int:
    c.utf8_stdout()
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", default="web/results/lab6/shutdown")
    ap.add_argument("--only", choices=["app", "worker", "gateway", "publisher"])
    a = ap.parse_args()
    k.ensure_images()
    if any(k.version(s) != "2" for s in ("app-a", "app-b", "gateway-a", "gateway-b")):
        k.deploy(k.V2, "app-a", "app-b", "gateway-a", "gateway-b", "worker", "publisher")
    w.wait_gateways()
    parts = {"app": part_app, "worker": part_worker, "gateway": part_gateway, "publisher": part_publisher}
    for name, part in parts.items():
        if a.only in (None, name):
            part()
    return k.finish(a.out)


if __name__ == "__main__":
    raise SystemExit(main())
