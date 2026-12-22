"""Канаркове оновлення (Web Д6.2): нова версія отримує зростаючу частку трафіку, рішення приймають виміри.

Із кореня проєкту:
    python web/tools/canary.py --tag v3                        # кроки 5, 25, 50 % по 20 с; у кінці частка 0 %
    python web/tools/canary.py --tag v3 --promote              # після успіху: app-a, app-b по черзі на v3, далі 0 %
    python web/tools/canary.py --weight 0                      # лише змінити частку (аварійне повернення)

Частку ділить nginx (split_clients за токеном): користувач лишається на своїй версії, доки частка не зменшиться.
Зміна частки - `nginx -s reload`, без перезапуску: відкриті WebSocket не рвуться.

Крок пройдено, якщо в журналі nginx за час кроку канарка має щонайменше --min-requests відповідей, частка 5xx не
більша за частку стабільної версії + 1 в. п., а p95 - не більший за p95 стабільної * 1,5 + 50 мс. Інакше частка
одразу 0 %, код виходу 1. Схема бази має бути сумісна з обома версіями (розширення - до канарки, О6.2).
"""

import argparse
import json
import os
import subprocess
import sys
import time
from collections.abc import Iterator
from contextlib import contextmanager
from datetime import UTC, datetime
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
LONG_LIVED = {"/v1/ws", "/v1/sse"}  # не проходять через поділ версій


def compose(*args: str, env: dict[str, str] | None = None) -> str:
    res = subprocess.run(["docker", "compose", *args], cwd=ROOT, env={**os.environ, **(env or {})},
                         capture_output=True, text=True, encoding="utf-8", errors="replace")
    if res.returncode != 0:
        raise SystemExit(f"docker compose {' '.join(args)} failed:\n{res.stderr[-1500:]}")
    return res.stdout


def set_weight(percent: int) -> None:
    compose("exec", "-T", "nginx", "sh", "/etc/nginx/start.sh", str(percent))


def deploy(service: str, tag: str) -> None:
    compose("up", "-d", "--no-deps", "--force-recreate", service, env={"APP_TAG": tag, "CANARY_TAG": tag})
    probe = "import urllib.request as u; u.urlopen('http://localhost:8000/ready', timeout=2)"
    for _ in range(60):
        if subprocess.run(["docker", "compose", "exec", "-T", service, "python", "-c", probe], cwd=ROOT,
                          capture_output=True).returncode == 0:
            time.sleep(6)  # nginx бачить нову адресу контейнера (resolver valid=5s)
            return
        time.sleep(1)
    raise SystemExit(f"{service} ({tag}) is not ready")


def percentile95(values: list[float]) -> float:
    return sorted(values)[max(0, -(-95 * len(values) // 100) - 1)] if values else 0.0


def measure(since: str) -> dict[str, dict[str, float]]:
    """Відповіді за версіями з журналу nginx - того самого, що бачить користувач (502 канарки теж тут)."""
    rows: dict[str, list[dict]] = {"app": [], "canary": []}
    for line in compose("logs", "nginx", "--since", since, "--no-log-prefix").splitlines():
        if not line.startswith("{"):
            continue
        r = json.loads(line)
        if r.get("pool") in rows and r["uri"] not in LONG_LIVED and not r["uri"].startswith("/dpc/"):
            rows[r["pool"]].append(r)
    out = {}
    for pool, found in rows.items():
        errors = sum(r["status"] >= 500 for r in found)
        out[pool] = {"requests": len(found), "errors": errors,
                     "error_pct": round(100 * errors / len(found), 2) if found else 0.0,
                     "p95_ms": round(1000 * percentile95([r["rt"] for r in found]), 1)}
    return out


def verdict(m: dict[str, dict[str, float]], min_requests: int) -> str | None:
    """Причина відмови або None."""
    stable, canary = m["app"], m["canary"]
    if canary["requests"] < min_requests:
        return f"замало відповідей канарки: {canary['requests']} < {min_requests}"
    if canary["error_pct"] > stable["error_pct"] + 1:
        return f"5xx канарки {canary['error_pct']} % проти {stable['error_pct']} %"
    if canary["p95_ms"] > stable["p95_ms"] * 1.5 + 50:
        return f"p95 канарки {canary['p95_ms']} мс проти {stable['p95_ms']} мс"
    return None


@contextmanager
def zero_on_failure() -> Iterator[None]:
    """Ctrl+C чи збій команди не лишає користувачів на неперевіреній версії."""
    try:
        yield
    except BaseException:
        set_weight(0)
        raise


@zero_on_failure()
def release(tag: str, steps: list[int], hold_s: float, min_requests: int) -> dict:
    """Кроки канарки; після відмови частка вже 0 %."""
    set_weight(0)
    deploy("app-canary", tag)
    report: dict = {"tag": tag, "steps": [], "accepted": True, "reason": None}
    for weight in steps:
        set_weight(weight)
        time.sleep(1)  # старі процеси nginx дообслуговують розпочаті запити
        since = datetime.now(UTC).isoformat()
        time.sleep(hold_s)
        measured = measure(since)
        reason = verdict(measured, min_requests)
        report["steps"].append({"weight_pct": weight, **measured, "reason": reason})
        print(f"{weight:3} %  стабільна {measured['app']}  канарка {measured['canary']}  {reason or 'OK'}", flush=True)
        if reason:
            set_weight(0)
            report |= {"accepted": False, "reason": reason}
            break
    return report


def main() -> int:
    sys.stdout.reconfigure(encoding="utf-8", errors="replace")
    ap = argparse.ArgumentParser(description="Канаркове оновлення app-a, app-b")
    ap.add_argument("--tag")
    ap.add_argument("--steps", default="5,25,50")
    ap.add_argument("--hold", type=float, default=20)
    ap.add_argument("--min-requests", type=int, default=30)
    ap.add_argument("--promote", action="store_true")
    ap.add_argument("--weight", type=int, choices=range(101), metavar="0..100")
    a = ap.parse_args()
    if a.weight is not None:
        set_weight(a.weight)
        print(f"частка канарки: {a.weight} %")
        return 0
    if not a.tag:
        ap.error("--tag or --weight is required")
    report = release(a.tag, [int(s) for s in a.steps.split(",")], a.hold, a.min_requests)
    if not report["accepted"]:
        print(f"повернення на 0 %: {report['reason']}")
        return 1
    if a.promote:
        with zero_on_failure():
            for service in ("app-a", "app-b"):
                deploy(service, a.tag)
                print(f"{service}: {a.tag}")
    set_weight(0)
    print("частка канарки: 0 %; " + ("версію розгорнуто" if a.promote else "версію перевірено, стабільна не змінена"))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
