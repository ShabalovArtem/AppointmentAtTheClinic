"""Наскрізна траса однієї операції: HTTP -> брокер -> обробник -> страхова -> сповіщення (Web Д4.3).

Із кореня проєкту (стек запущено):  python web/experiments/lab4/trace_check.py   (~1 хв)

Дослід вмикає OTEL_ENABLED для процесів Web і підіймає otel-collector та jaeger; наприкінці режим - типовий.
1. Клієнт надсилає POST .../coverage-checks із власним traceparent. У Jaeger - одна траса з цим trace_id: спани
   app -> publisher -> worker (дочірній - виклик страхової) -> publisher -> шлюз, ланцюжок батьків не розірваний.
2. Повторна публікація тієї самої події (позначку published_at знято, як після падіння публікатора між надсиланням
   і позначкою): у тій самій трасі - другий send і другий process, а виклик страхової лишається один.
"""

import argparse
import sys
import time
import urllib.error
import uuid
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent))
import lab4common as l4  # noqa: E402
from lab4common import c  # noqa: E402

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "lab5"))
import lab5common as w  # noqa: E402

JAEGER = "http://localhost:16686"
SERVICES = ("app-a", "app-b", "publisher", "worker", "gateway-a", "gateway-b")
CHAIN = ["POST /v1/bookings/{booking_id}/coverage-checks", "send domain-events", "process domain-events",
         "send notifications", "deliver notifications"]


def mode(**env: str) -> None:
    c.compose("up", "-d", "--no-deps", "--force-recreate", *SERVICES, env={**l4.SIM_DEFAULT, **env})
    c.wait_ready()
    w.wait_gateways()
    c.compose("exec", "-T", "nginx", "nginx", "-s", "reload")


def start_traced(patient: dict) -> tuple[str, str]:
    """-> (trace_id, operation_id); traceparent створює клієнт, як браузер із RUM."""
    trace_id = uuid.uuid4().hex
    s, _, d, _ = c.call(c.NGINX, "POST", f"/v1/bookings/{patient['booking']}/coverage-checks", {}, token=patient["token"],
                        headers={"Idempotency-Key": uuid.uuid4().hex, "traceparent": f"00-{trace_id}-{uuid.uuid4().hex[:16]}-01"})
    if s != 202:
        raise SystemExit(f"coverage check failed: {s} {d}")
    return trace_id, d["id"]


def spans(trace_id: str, wanted: list[str], timeout: float = 30) -> list[dict]:
    """Спани траси з Jaeger, коли в ній є всі wanted (експорт - порціями раз на 5 с)."""
    deadline = time.monotonic() + timeout
    found: list[dict] = []
    while time.monotonic() < deadline:
        data = (c.call(JAEGER, "GET", f"/api/traces/{trace_id}")[2] or {}).get("data") or []
        found = []
        for t in data:
            for s in t["spans"]:
                parent = next((r["spanID"] for r in s["references"] if r["refType"] == "CHILD_OF"), None)
                found.append({"id": s["spanID"], "parent": parent, "name": s["operationName"],
                              "service": t["processes"][s["processID"]]["serviceName"], "start": s["startTime"],
                              "ms": round(s["duration"] / 1000, 1)})
        names = [s["name"] for s in found]
        if all(names.count(n) >= wanted.count(n) for n in wanted):
            return sorted(found, key=lambda s: s["start"])
        time.sleep(1)
    return sorted(found, key=lambda s: s["start"])


def lineage(found: list[dict], last: str) -> list[dict]:
    """Предки спана last від кореня до нього, лише названі в CHAIN."""
    by_id = {s["id"]: s for s in found}
    node = next((s for s in found if s["name"] == last), None)
    out = []
    while node:
        out.append(node)
        node = by_id.get(node["parent"])
    return [s for s in reversed(out) if s["name"] in CHAIN]


def main() -> int:
    c.utf8_stdout()
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", default="web/results/lab4/trace")
    a = ap.parse_args()
    were_up = "jaeger" in c.compose("ps", "--services", "--status", "running").split()
    c.compose("up", "-d", "--no-deps", "jaeger", "otel-collector")
    mode(OTEL_ENABLED="on")
    try:
        patient = l4.patient_with_booking("l4t")
        ws, _ = w.connect(patient["token"])
        trace_id, op_id = start_traced(patient)
        op, _ = l4.wait_operation(patient, op_id)
        frame = ws.drain(4)
        ws.close()
        found = spans(trace_id, [*CHAIN, "POST insurer"])
        chain = lineage(found, CHAIN[-1])
        t0 = found[0]["start"] if found else 0
        insurer_calls = sum(s["name"] == "POST insurer" for s in found)  # 503 страхової дає повтор
        insurer = next((s for s in found if s["name"] == "POST insurer"), {})
        w.check("одна траса: HTTP -> публікатор -> обробник -> публікатор -> шлюз, кожен спан - нащадок попереднього",
                [s["name"] for s in chain] == CHAIN and op["status"] in l4.FINAL and len(frame) == 1,
                {"trace_id": trace_id, "operation": op["status"],
                 "chain": [f"+{(s['start'] - t0) / 1e6:.2f} с {s['service']}: {s['name']} ({s['ms']} мс)" for s in chain]})
        process = next((s for s in chain if s["name"] == "process domain-events"), {})
        w.check("виклик страхової - дочірній спан обробки й займає більшість її часу",
                insurer and insurer["parent"] == process.get("id") and insurer["ms"] <= process["ms"],
                {"process_ms": process.get("ms"), "insurer_ms": insurer.get("ms"), "spans_total": len(found),
                 "services": sorted({s["service"] for s in found})})
        log = [e for e in l4.logs("worker", "2m") if e.get("trace_id") == trace_id]
        w.check("журнал обробника містить той самий trace_id", len(log) >= 1, {"events": [e["event"] for e in log]})

        c.psql(f"""UPDATE outbox SET published_at = NULL WHERE envelope->>'type' = 'coverage.requested'
                   AND envelope->'data'->>'operation_id' = '{op_id}'""")
        found = spans(trace_id, [*CHAIN, "send domain-events", "process domain-events"])
        count = {n: sum(s["name"] == n for s in found) for n in (*CHAIN, "POST insurer")}
        ev = l4.evidence(op_id, patient["booking"])
        w.check("повторна публікація продовжує ту саму трасу: 2 надсилання, 2 обробки, 1 виклик страхової, 1 сповіщення",
                count["process domain-events"] == 2 and count["POST insurer"] == insurer_calls
                and len(ev["processed"]) == 1 and len(ev["notifications"]) == 1,
                {"spans": count, "processed_marks": len(ev["processed"]), "notifications": len(ev["notifications"])})
    finally:
        mode()
        if not were_up:
            c.compose("stop", "jaeger", "otel-collector")
    return w.finish(a.out)


if __name__ == "__main__":
    raise SystemExit(main())
