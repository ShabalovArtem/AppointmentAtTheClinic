"""Усі підготовлені перевірки виконаних пунктів однією командою (методичка Web, розд. 1.8).

Із кореня проєкту (стек запущено: docker compose up -d --build nginx api publisher worker external-sim flags router spark-runner spark-worker-1 spark-worker-2 stream coordinator-a coordinator-b):
    python experiments/check_all.py --reset            # обидва курси
    python experiments/check_all.py --reset --only web # web | dpc | swarm | joint

УВАГА: --reset скидає дані сайту (web/experiments/reset_web.sql) і тестові дні дослідів; без нього скрипт нічого
не запускає. Результати пишуться у тимчасовий каталог, а не у web/results і DPC/results.
Вимірювальні досліди (models, speedup, accuracy, backpressure, compare, explain, skew, partitions) сюди не входять: це не перевірки «так/ні».
"""

import argparse
import os
import subprocess
import sys
import tempfile
import time
import urllib.request
from dataclasses import dataclass, field
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
WEB, DPC = "web/experiments", "DPC/experiments"
RESET_WEB, RESET_JOINT, RESET_RACE = f"{WEB}/reset_web.sql", "experiments/joint/reset.sql", f"{DPC}/lab1/reset.sql"
LOCAL = {"EXECUTION": "local", "CS_GAP_MS": "50"}


@dataclass
class Step:
    part: str
    items: str
    command: list[str]
    reset: list[str] = field(default_factory=list)  # SQL-файли перед перевіркою
    api_env: dict[str, str] | None = None  # режим api DPC; None — типовий
    expected: int = 0  # код виходу: дослід «без захисту» має завершитися невдачею
    needs: str | None = None  # модуль Python, без якого крок пропускається


def steps(out: Path) -> list[Step]:
    def o(name: str) -> list[str]:
        return ["--out", str(out / name)]

    race = [f"{DPC}/lab1/race.py", "--doctor-day"]
    return [
        Step("web", "ЛР1", [f"{WEB}/lab1_check.py", *o("w1")], [RESET_WEB]),
        Step("web", "Д1.1, Д1.3-Д1.5", [f"{WEB}/lab1_extras_check.py", *o("w1x")]),
        Step("web", "маршрути картки, Д2.4, Д2.5", [f"{WEB}/card_routes_check.py", *o("wc")], [RESET_WEB]),
        Step("web", "часові правила картки", [f"{WEB}/visit_time_check.py", *o("wvt")], [RESET_WEB]),
        Step("web", "О2.1 protected", [f"{WEB}/lab2/race.py", *o("wr1")], [RESET_WEB]),
        Step("web", "О2.1 conditional", [f"{WEB}/lab2/race.py", "--mode", "conditional", *o("wr2")]),
        Step("web", "О2.1 без захисту", [f"{WEB}/lab2/race.py", "--mode", "unprotected", "--gap-ms", "50", *o("wr3")]),
        Step("web", "О2.2, Д2.1", [f"{WEB}/lab2/idempotency_check.py", *o("wi")]),
        Step("web", "О2.2 дублікат під час обробки", [f"{WEB}/lab2/in_progress.py", *o("wp")]),
        Step("web", "О2.3", [f"{WEB}/lab2/lost_response.py", *o("wl")]),
        Step("web", "О2.4 (браузер)", [f"{WEB}/lab2/client_retry.py", *o("wb")], needs="playwright"),
        Step("web", "Д2.6", [f"{WEB}/lab2/limits.py", *o("wm")]),
        Step("web", "скасування і закриття дня", [f"{WEB}/cancel_close_race.py", "--rounds", "5", *o("wcc")]),
        Step("web", "О3.1-О3.3, Д3.3", [f"{WEB}/lab3/access_check.py", *o("w3")]),
        Step("web", "О3.4 (браузер)", [f"{WEB}/lab3/client_access.py", *o("w3b")], needs="playwright"),
        Step("web", "Д3.1", [f"{WEB}/lab3/jwt_revocation.py"]),
        Step("web", "Д3.2", [f"{WEB}/lab3/oidc_login.py"]),
        Step("web", "О4.1-О4.3, Д4.1", [f"{WEB}/lab4/operation_check.py", *o("w4")], [RESET_WEB]),
        Step("web", "О4.4", [f"{WEB}/lab4/faults_check.py", *o("w4f")]),
        Step("web", "Д4.4", [f"{WEB}/lab4/quarantine_check.py", *o("w4q")]),
        Step("web", "Д4.3", [f"{WEB}/lab4/trace_check.py", *o("w4t")]),
        Step("web", "О4.5 (браузер)", [f"{WEB}/lab4/client_operation.py", *o("w4c")], needs="playwright"),
        Step("web", "О5.1-О5.3, Д5.8", [f"{WEB}/lab5/ws_check.py", *o("w5")]),
        Step("web", "Д5.5-Д5.7", [f"{WEB}/lab5/resilience_check.py", *o("w5r")]),
        Step("web", "Д5.1", [f"{WEB}/lab5/routing_check.py", *o("w5a")]),
        Step("web", "Д5.2", [f"{WEB}/lab5/presence_check.py", *o("w5p")]),
        Step("web", "Д5.3", [f"{WEB}/lab5/sse_check.py", *o("w5s")]),
        Step("web", "Д5.4", [f"{WEB}/lab5/capacity.py", *o("w5m")]),
        Step("web", "Д5.2, Д5.3 (браузер)", [f"{WEB}/lab5/client_channels.py", *o("w5h")], needs="playwright"),
        Step("web", "О5.4 (браузер)", [f"{WEB}/lab5/client_notifications.py", *o("w5c")], needs="playwright"),
        Step("web", "О6.1 (міграції, прапорець, межа повернення)", [f"{WEB}/lab6/upgrade_check.py", *o("w6u")]),
        Step("web", "О6.2", [f"{WEB}/lab6/compat_check.py", *o("w6c")]),
        Step("web", "О6.3", [f"{WEB}/lab6/shutdown_check.py", *o("w6s")]),
        Step("web", "О6.1 клієнт (браузер)", [f"{WEB}/lab6/client_visit_types.py", *o("w6b")], needs="playwright"),
        Step("web", "О6.4", [f"{WEB}/lab6/rolling_check.py", *o("w6r")]),
        Step("web", "Д6.2", [f"{WEB}/lab6/canary_check.py", *o("w6k")]),
        Step("web", "Д6.3", [f"{WEB}/lab6/flag_service_check.py", *o("w6p")]),
        Step("swarm", "Web Д6.4", [f"{WEB}/lab6/swarm_update.py", *o("w6n")]),
        Step("dpc", "О1.2, О1.3, О1.5", [f"{DPC}/lab1/queue_full.py", "--clients", "16", "--seconds", "30", *o("dq")], api_env=LOCAL | {"CS_GAP_MS": "0"}),
        Step("dpc", "Д1.2", [f"{DPC}/lab1/littles_law.py", *o("dl")], api_env=LOCAL | {"CS_GAP_MS": "0"}),
        Step("dpc", "Д1.3", [f"{DPC}/lab1/queue_check.py", *o("dqc")], api_env=LOCAL | {"CS_GAP_MS": "0"}),
        Step("dpc", "О1.4 із захистом", [*race, "race-locked", *o("dr1")], [RESET_RACE], LOCAL),
        Step("dpc", "О1.4 без захисту", [*race, "race-unprotected", *o("dr2")], [RESET_RACE],
             LOCAL | {"RESOURCE_MODE": "unprotected"}, expected=1),
        Step("dpc", "О1.4 із захистом, потоки (Д1.1)", [*race, "race-locked", *o("dr3")], [RESET_RACE],
             LOCAL | {"WORKER_MODEL": "threads"}),
        Step("dpc", "Д1.4", [f"{DPC}/lab1/shutdown_check.py", *o("dsd")]),
        Step("dpc", "О2.1", [f"{DPC}/lab2/correctness.py"]),
        Step("dpc", "О2.4", [f"{DPC}/lab2/shared_sum.py"]),
        Step("dpc", "Д2.5, Д2.6", [f"{DPC}/lab2/extras.py"]),
        Step("dpc", "Д2.1", [f"{DPC}/lab2/montecarlo.py"]),
        Step("dpc", "Д2.3", [f"{DPC}/lab2/schedule.py"]),
        Step("dpc", "Д3.2", [f"{DPC}/lab3/ray_compute.py"]),
        Step("dpc", "Д3.3", [f"{DPC}/lab3/idempotency_check.py"]),
        Step("dpc", "Д3.1", [f"{DPC}/lab3/actors_vs_tasks.py"]),
        Step("dpc", "О3.1, О3.4", [f"{DPC}/lab3/fault.py"]),
        Step("dpc", "О3.3", [f"{DPC}/lab3/receiver_check.py"]),
        Step("dpc", "О4.2, О4.3, Д4.2, Д4.3", [f"{DPC}/lab4/report_check.py"]),
        Step("dpc", "О4.1", [f"{DPC}/lab4/data_check.py"]),
        Step("dpc", "О4.5", [f"{DPC}/lab4/executor_loss.py"]),
        Step("dpc", "О5.1, О5.2, О5.5", [f"{DPC}/lab5/stream_check.py", *o("d5")]),
        Step("dpc", "О5.3", [f"{DPC}/lab5/lateness.py", "--no-dedup-runs", *o("d5l")]),
        Step("dpc", "О5.4", [f"{DPC}/lab5/recovery.py", *o("d5r")]),
        Step("dpc", "Д5.1", [f"{DPC}/lab5/sliding_check.py", *o("d5w")]),
        Step("dpc", "Д5.2", [f"{DPC}/lab5/session_check.py", *o("d5s")]),
        Step("dpc", "О6.1", [f"{DPC}/lab6/takeover.py", "--rounds", "2", *o("d6t")]),
        Step("dpc", "О6.2, О6.3 із захистом", [f"{DPC}/lab6/stale_owner.py", *o("d6f")]),
        Step("dpc", "О6.3 без захисту (порушення видно)", [f"{DPC}/lab6/stale_owner.py", "--mode", "unprotected",
                                                           *o("d6u")]),
        Step("dpc", "Д6.1", [f"{DPC}/lab6/linearizability.py", *o("d6l")]),
        Step("dpc", "Д6.2", [f"{DPC}/lab6/lamport.py", *o("d6c")]),
        Step("swarm", "DPC Д6.4", [f"{DPC}/lab6/node_failure.py", *o("d6n")]),
        Step("joint", "два канали на один день", ["experiments/joint/both_channels.py", *o("j")], [RESET_WEB, RESET_JOINT]),
    ]


def compose(*args: str, env: dict[str, str] | None = None, stdin: bytes | None = None) -> None:
    subprocess.run(["docker", "compose", *args], cwd=ROOT, env={**os.environ, **(env or {})}, input=stdin, check=True,
                   capture_output=True)


def wait_api(execution: str) -> None:
    """Чекає, доки api відповідає у потрібному режимі."""
    deadline = time.monotonic() + 120
    while time.monotonic() < deadline:
        try:
            with urllib.request.urlopen("http://localhost:8000/metrics", timeout=3) as r:
                if f'"execution":"{execution}"' in r.read().decode():
                    return
        except OSError:
            pass
        time.sleep(1)
    raise SystemExit("api DPC не відповідає")


def set_api(env: dict[str, str] | None) -> None:
    compose("up", "-d", "--no-deps", "--force-recreate", "api", env=env)
    wait_api((env or {}).get("EXECUTION", "ray"))


def available(module: str | None) -> bool:
    import importlib.util

    return module is None or importlib.util.find_spec(module) is not None


def serve_client() -> subprocess.Popen | None:
    """Клієнт на :8081 для браузерних перевірок, якщо його ще не запущено."""
    try:
        urllib.request.urlopen("http://localhost:8081", timeout=2).close()
        return None
    except OSError:
        return subprocess.Popen([sys.executable, "-m", "http.server", "8081", "--bind", "127.0.0.1", "--directory", "frontend"],
                                cwd=ROOT, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)


def run(step: Step, out: Path) -> str:
    if not available(step.needs):
        return "SKIP"
    for path in step.reset:
        compose("exec", "-T", "postgres", "psql", "-q", "-U", "app", "-d", "app", "-v", "ON_ERROR_STOP=1",
                stdin=(ROOT / path).read_bytes())
    result = subprocess.run([sys.executable, *step.command], cwd=ROOT, capture_output=True, text=True, encoding="utf-8",
                            errors="replace", env={**os.environ, "RESULTS_ROOT": str(out), "PYTHONIOENCODING": "utf-8"})
    if result.returncode == step.expected and "Traceback" not in result.stderr:
        return "OK"
    print((result.stdout + result.stderr)[-1500:])
    return "FAIL"


def main() -> int:
    sys.stdout.reconfigure(encoding="utf-8", errors="replace")
    ap = argparse.ArgumentParser()
    ap.add_argument("--reset", action="store_true", help="дозволити скидання даних сайту й тестових днів")
    ap.add_argument("--only", choices=["web", "dpc", "swarm", "joint"])
    a = ap.parse_args()
    if not a.reset:
        print(__doc__)
        return 2

    out = Path(tempfile.mkdtemp(prefix="clinic-check-"))
    client = serve_client()
    verdicts: list[str] = []
    current: dict[str, str] | None = None
    try:
        for step in steps(out):
            if a.only and step.part != a.only:
                continue
            if step.api_env != current:
                set_api(step.api_env)
                current = step.api_env
            started = time.monotonic()
            verdict = run(step, out)
            verdicts.append(verdict)
            print(f"{verdict:4} {step.part:5} {step.items}  ({time.monotonic() - started:.0f} с)", flush=True)
    finally:
        if current is not None:
            set_api(None)
        if client:
            client.terminate()
    print(f"\nOK {verdicts.count('OK')}, FAIL {verdicts.count('FAIL')}, SKIP {verdicts.count('SKIP')}; результати: {out}")
    return 1 if "FAIL" in verdicts else 0


if __name__ == "__main__":
    sys.exit(main())
