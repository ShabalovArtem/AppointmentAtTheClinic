"""Спільне для дослідів Web ЛР6: версії образів, міграції, прапорець, заповнення, запити до конкретного екземпляра.

Версії: N = project-web:v1 і project-dpc-api:v1 (коміт 0b90550, до ЛР6), N+1 = :v2 (поточний код):

    git archive 0b90550:web/server | docker build -t project-web:v1 -
    git archive 0b90550:DPC/api    | docker build -t project-dpc-api:v1 -
    docker build -t project-web:v2 web/server && docker build -t project-dpc-api:v2 DPC/api

`ensure_images()` робить це сам, якщо образів немає.
"""

import json
import subprocess
import sys
import time
import uuid
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "lab2"))
import lab2common as c  # noqa: E402

V1, V2 = "v1", "v2"
BASE_COMMIT = "0b90550"  # останній коміт до ЛР6 Web (DPC lab 6)
DAY = "dd-main"  # 100 000 слотів: записи дослідів не впираються в місткість
DIRECT = {"app-a": c.APP_A, "app-b": c.APP_B, "api": c.DPC,
          "gateway-a": "http://localhost:8091", "gateway-b": "http://localhost:8092"}
DPC_AUTH = {"Authorization": "Bearer dev-token"}

results: list[dict] = []


def check(name: str, ok, evidence) -> bool:
    results.append({"check": name, "ok": bool(ok), "evidence": evidence})
    print(f"{'OK  ' if ok else 'FAIL'} {name}: {json.dumps(evidence, ensure_ascii=False, default=str)[:500]}", flush=True)
    return bool(ok)


def note(text: str) -> None:
    results.append({"step": text})
    print(f"---- {text}", flush=True)


def finish(out: str, extra: dict | None = None) -> int:
    checks = [r for r in results if "check" in r]
    passed = sum(r["ok"] for r in checks)
    path = c.save(out, "summary.json", {"passed": passed, "total": len(checks), **(extra or {}), "log": results})
    print(f"{passed}/{len(checks)} -> {path}")
    return 0 if passed == len(checks) else 1


# образи й версії


def _image_exists(name: str) -> bool:
    return subprocess.run(["docker", "image", "inspect", name], capture_output=True).returncode == 0


def ensure_images() -> None:
    for repo, src in (("project-web", "web/server"), ("project-dpc-api", "DPC/api")):
        if not _image_exists(f"{repo}:{V1}"):
            archive = subprocess.Popen(["git", "archive", f"{BASE_COMMIT}:{src}"], cwd=c.ROOT, stdout=subprocess.PIPE)
            subprocess.run(["docker", "build", "-q", "-t", f"{repo}:{V1}", "-"], stdin=archive.stdout, check=True)
        if not _image_exists(f"{repo}:{V2}"):
            subprocess.run(["docker", "build", "-q", "-t", f"{repo}:{V2}", src], cwd=c.ROOT, check=True)


def version(service: str) -> str:
    """Версія за GET /health: немає поля - N ("1")."""
    s, _, d, _ = c.call(DIRECT[service], "GET", "/health", timeout=3)
    return str((d or {}).get("version", "1")) if s == 200 else f"http-{s}"


def wait_up(service: str, timeout: float = 90) -> None:
    path = "/ready" if service != "api" else "/health"
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if c.call(DIRECT[service], "GET", path, timeout=2)[0] == 200:
            if service.startswith("gateway"):
                body = c.call(DIRECT[service], "GET", "/v1/connections", timeout=2)[2] or {}
                if not body.get("reader_ready"):
                    time.sleep(0.5)
                    continue
            return
        time.sleep(0.5)
    raise SystemExit(f"{service} is not up")


def deploy(tag: str, *services: str) -> None:
    """Замінити сервіси образом tag по одному (кожен - SIGTERM старому, новий контейнер, очікування готовності)."""
    for svc in services:
        c.compose("up", "-d", "--no-deps", "--force-recreate", svc, env={"APP_TAG": tag})
        if svc in DIRECT:
            wait_up(svc)
    if any(s.startswith("app-") for s in services):
        c.wait_ready()  # nginx бачить нові адреси (resolver valid=5s)
    if any(s.startswith("gateway") for s in services):
        c.compose("exec", "-T", "nginx", "nginx", "-s", "reload")  # upstream шлюзів без resolve (Д5.7)


# схема, прапорець, заповнення


def schema_versions() -> list[str]:
    return c.psql("SELECT version FROM schema_migrations WHERE version BETWEEN '011' AND '899' ORDER BY version").split()


def migrate(to: str | None = None) -> str:
    return c.compose("run", "--rm", "migrate", env={"MIGRATE_TO": to or ""})


def contract_down() -> str:
    sql = (c.ROOT / "migrations/down/013_visit_types_contract.down.sql").read_text(encoding="utf-8")
    return c.psql(sql)


def column_nullable() -> bool:
    return c.psql("SELECT is_nullable FROM information_schema.columns "
                  "WHERE table_name = 'booking' AND column_name = 'visit_type'") == "YES"


def flags(*args: str) -> tuple[int, str]:
    res = subprocess.run(["docker", "compose", "exec", "-T", "app-a", "python", "-m", "app.flags", *args], cwd=c.ROOT,
                         capture_output=True, text=True, encoding="utf-8", errors="replace")
    return res.returncode, (res.stdout + res.stderr).strip()


def backfill(*args: str) -> tuple[int, str]:
    res = subprocess.run(["docker", "compose", "exec", "-T", "app-a", "python", "-m", "app.backfill", "visit-types",
                          *args], cwd=c.ROOT, capture_output=True, text=True, encoding="utf-8", errors="replace")
    lines = [ln for ln in res.stdout.splitlines() if not ln.startswith("{")]  # без рядків журналу JSON
    return res.returncode, "\n".join(lines).strip()


def missing_types() -> int:
    return int(c.psql("SELECT count(*) FROM booking WHERE visit_type IS NULL"))


def set_flag_raw(on: bool) -> None:
    """Скидання стенду, а не крок випуску: оминає перевірку `app.flags enable`."""
    c.psql(f"UPDATE feature_flag SET enabled = {'true' if on else 'false'} WHERE name = 'visit-types'")


# запити


def book(base: str, token: str, body: dict, key: str | None = None) -> tuple[int, dict]:
    s, _, d, _ = c.call(base, "POST", "/v1/bookings", {"doctor_day_id": DAY, **body}, token=token,
                        headers={"Idempotency-Key": key or uuid.uuid4().hex})
    return s, d or {}


def patients(n: int, prefix: str) -> list[dict]:
    return c.register(n, prefix)


def row(booking_id: str) -> dict:
    out = c.psql(f"SELECT row_to_json(t) FROM (SELECT id, slots, visit_type, status FROM booking "
                 f"WHERE id = '{booking_id}') t")
    return json.loads(out) if out else {}


def slots_taken(day: str = DAY) -> int:
    return int(c.psql(f"SELECT slots_taken FROM doctor_day WHERE id = '{day}'"))


def call_center(patient_id: str, slots: int) -> tuple[int, str]:
    """Запис кол-центру (другий писач записів): POST /v1/booking-requests і очікування кінцевого стану."""
    rid = f"l6-{uuid.uuid4().hex[:12]}"
    s, _, d, _ = c.call(c.DPC, "POST", "/v1/booking-requests",
                        {"request_id": rid, "doctor_day_id": DAY, "patient_id": patient_id, "slots": slots},
                        headers=DPC_AUTH)
    if s != 202:
        return s, rid
    for _ in range(60):
        s, _, d, _ = c.call(c.DPC, "GET", f"/v1/booking-requests/{rid}", headers=DPC_AUTH)
        if (d or {}).get("state") in ("done", "rejected", "failed"):
            return 200, rid if d["state"] == "done" else f"{d['state']}:{d.get('reason')}"
        time.sleep(0.5)
    return 0, rid
