"""Спільне для дослідів DPC ЛР6: керування координаторами, стан ролі, історія, черга очікування.

Координатори запускаються з параметрами досліду через змінні середовища Compose (COORD_ROLE, WORK_DAYS,
WRITE_DELAY_MS); наприкінці restore() повертає типові. Дані дослідів - тестові дні wl-fenced і wl-unprotected
(міграція 905), скидання - reset.sql.
"""

import subprocess
import sys
import threading
import time
import uuid
from collections.abc import Callable
from pathlib import Path
from typing import Any

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "lab3"))
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "lab5"))
from lab3common import ROOT, call, compose, psql, restart_api, save, save_text, utf8_stdout  # noqa: E402, F401
from lab5common import Checks, wait_until  # noqa: E402, F401

COORDINATORS = ("coordinator-a", "coordinator-b")
RESET = Path(__file__).with_name("reset.sql")


def reset() -> None:
    psql(RESET.read_text(encoding="utf-8"))


# ----------------------------------------------------------------------------------- координатори


def coord_env(role: str, days: list[str] | None = None, write_delay_ms: int = 0) -> dict[str, str]:
    return {"COORD_ROLE": role, "WORK_DAYS": ",".join(days or []), "WRITE_DELAY_MS": str(write_delay_ms)}


def start_owner_first(env: dict[str, str], owner: str = "coordinator-a") -> dict:
    """Зупиняє обидва координатори й запускає спершу owner: він гарантовано бере роль, інший стає резервом."""
    compose("stop", *COORDINATORS)
    compose("up", "-d", "--no-deps", "--force-recreate", owner, env=env)
    state = wait_owner(env["COORD_ROLE"], lambda s: s["owner"] == owner and s["handover_complete"], 30)
    other = next(c for c in COORDINATORS if c != owner)
    compose("up", "-d", "--no-deps", "--force-recreate", other, env=env)
    wait_logged(other, "coordinator.started", since=time.time() - 5, timeout=30)
    return state


def restore() -> None:
    """Типові координатори: роль assigner, усі звичайні дні, без паузи перед записом."""
    compose("unpause", *COORDINATORS, check=False)
    compose("up", "-d", "--no-deps", "--force-recreate", *COORDINATORS)


def coordinator(role: str) -> dict:
    status, data = call("GET", f"/v1/coordinator?role={role}", timeout=5)
    if status != 200:
        raise SystemExit(f"GET /v1/coordinator: {status} {data}")
    return data


def wait_owner(role: str, ok: Callable[[dict], bool], timeout: float) -> dict:
    return wait_until(lambda: (s := coordinator(role)) and ok(s) and s, timeout, f"owner of {role}", every=0.2)


# ------------------------------------------------------------------------------------------ журнали


class LogTail:
    """Журнал контейнера наживо (docker compose logs -f): рядки JSON з потрібною подією."""

    def __init__(self, service: str) -> None:
        self.lines: list[str] = []
        self.proc = subprocess.Popen(["docker", "compose", "logs", "-f", "--no-log-prefix", "--since", "1s", service],
                                     cwd=ROOT, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, text=True,
                                     encoding="utf-8", errors="replace")
        threading.Thread(target=self._read, daemon=True).start()

    def _read(self) -> None:
        for line in self.proc.stdout:
            self.lines.append(line.strip())

    def find(self, event: str, *needles: str) -> str | None:
        for line in list(self.lines):
            if f'"event": "{event}"' in line and all(n in line for n in needles):
                return line
        return None

    def close(self) -> None:
        self.proc.kill()


def wait_logged(service: str, event: str, since: float, timeout: float) -> str:
    def seen() -> str | None:
        out = compose("logs", "--no-log-prefix", "--since", str(int(since)), service, check=False)
        return next((line for line in out.splitlines() if f'"event": "{event}"' in line), None)

    return wait_until(seen, timeout, f"{event} in {service}", every=0.5)


# --------------------------------------------------------------------------------- ресурс та історія


def history(role: str) -> list[dict]:
    items, after = [], 0
    while True:
        status, data = call("GET", f"/v1/history?role={role}&after={after}&limit=5000")
        if status != 200:
            raise SystemExit(f"GET /v1/history: {status} {data}")
        items += data["items"]
        if not data["items"]:
            return items
        after = data["next_after"]


def day_state(day: str) -> dict:
    status, data = call("GET", f"/v1/waitlist?doctor_day_id={day}")
    if status != 200:
        raise SystemExit(f"GET /v1/waitlist: {status} {data}")
    return data


def join_waitlist(day: str, priority: str = "normal") -> dict:
    patient = f"p-lab6-{uuid.uuid4().hex[:8]}"
    status, data = call("POST", "/v1/waitlist", {"doctor_day_id": day, "patient_id": patient, "priority": priority})
    if status != 201:
        raise SystemExit(f"POST /v1/waitlist: {status} {data}")
    return data


def free_slot(day: str) -> int:
    """Звільнений слот тестового дня (так само його створює тригер скасування бронювання)."""
    return int(psql(f"INSERT INTO freed_slot (doctor_day_id) VALUES ('{day}') RETURNING id"))


def ops(items: list[dict], **match: Any) -> list[dict]:
    return [i for i in items if all(i.get(k) == v for k, v in match.items())]
