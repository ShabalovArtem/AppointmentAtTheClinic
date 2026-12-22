"""Спільне для дослідів Web ЛР5: пацієнти й сесії, квитки, підключення до шлюзів, генерування сповіщень,
клієнт стрічки з протоколом О5.3 (той самий, що у frontend/src/site/notifications.js)."""

import hashlib
import json
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "lab2"))
sys.path.insert(0, str(Path(__file__).parent))
import lab2common as c  # noqa: E402
from sseclient import SSE  # noqa: E402,F401
from wsclient import WS, Closed, Rejected  # noqa: E402,F401

WS_NGINX = "http://localhost:8080"
GATEWAYS = {"gateway-a": "http://localhost:8091", "gateway-b": "http://localhost:8092"}
ORIGIN = "http://localhost:8081"
PASSWORD = "experiment-pass"

results: list[dict] = []


def check(name: str, ok, evidence) -> bool:
    results.append({"check": name, "ok": bool(ok), "evidence": evidence})
    print(f"{'OK  ' if ok else 'FAIL'} {name}: {json.dumps(evidence, ensure_ascii=False, default=str)[:400]}")
    return bool(ok)


def finish(out: str) -> int:
    passed = sum(r["ok"] for r in results)
    path = c.save(out, "summary.json", {"passed": passed, "total": len(results), "checks": results})
    print(f"{passed}/{len(results)} -> {path}")
    return 0 if passed == len(results) else 1


def patient(prefix: str) -> dict:
    """Новий пацієнт: {id, token, login}."""
    p = c.register(1, prefix)[0]
    p["login"] = c.psql(f"SELECT login FROM app_user WHERE id = '{p['id']}'")
    return p


def login(user: dict) -> str:
    """Ще одна сесія того самого користувача (інший браузер)."""
    s, _, d, _ = c.call(c.NGINX, "POST", "/v1/auth/login", {"login": user["login"], "password": PASSWORD})
    if s != 200:
        raise SystemExit(f"login failed: {s} {d}")
    return d["access_token"]


def session_hash(token: str) -> str:
    return hashlib.sha256(token.encode()).hexdigest()


def ticket(token: str) -> dict:
    s, _, d, _ = c.call(c.NGINX, "POST", "/v1/ws-tickets", {}, token=token)
    if s != 201:
        raise SystemExit(f"ticket failed: {s} {d}")
    return d


def connect(token: str, base: str = WS_NGINX, **kw) -> tuple[WS, dict]:
    """Підключення з новим квитком; -> (з'єднання, кадр ready)."""
    for attempt in range(10):
        try:
            ws = WS(f"{base}/v1/ws?ticket={ticket(token)['ticket']}", **kw)
            ready = ws.recv(timeout=10)
            if ready.get("type") == "ready":
                return ws, ready
        except (Rejected, Closed, OSError):  # шлюз перезапускається: nginx ще веде на нього (502)
            time.sleep(0.5 + attempt * 0.3)
    raise SystemExit("cannot connect to a gateway")


def staff_token() -> str:
    s, _, d, _ = c.call(c.NGINX, "POST", "/v1/auth/login", {"login": "registrar", "password": "registrar-pass"})
    if s != 200:
        raise SystemExit(f"staff login failed: {s} {d}")
    return d["access_token"]


def redis(*args: str) -> str:
    return c.compose("exec", "-T", "redis", "redis-cli", "--raw", *args).strip()


def recreate(services: tuple[str, ...], **env: str) -> None:
    """Перезапуск процесів шлюзового шляху з режимом досліду; без env - типовий режим."""
    c.compose("up", "-d", "--no-deps", "--force-recreate", *services, env=env)
    wait_gateways()
    c.compose("exec", "-T", "nginx", "nginx", "-s", "reload")  # upstream шлюзів без resolve (Д5.7)


def send(user_id: str, n: int, size: int = 16) -> None:
    """n сповіщень demo.message (шляхом notifications.add, через outbox)."""
    c.compose("exec", "-T", "app-a", "python", "-m", "app.feedtool", "send", user_id, str(n), "--size", str(size))


def head(token: str) -> dict:
    return c.call(c.NGINX, "GET", "/v1/me/notifications/head", token=token)[2]


def gateway_log(service: str, since: str, event: str) -> list[dict]:
    out = []
    for line in c.compose("logs", service, "--since", since, "--no-log-prefix").splitlines():
        if line.startswith("{") and f'"{event}"' in line:
            out.append(json.loads(line))
    return out


def wait_gateways(timeout: float = 60) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        ok = [(c.call(url, "GET", "/v1/connections", timeout=2)[2] or {}).get("reader_ready") for url in GATEWAYS.values()]
        if all(ok):
            time.sleep(6)  # nginx бачить нову адресу контейнера (resolver valid=5s)
            return
        time.sleep(1)
    raise SystemExit("gateways are not ready")


class Feed:
    """Клієнт стрічки за протоколом О5.3: ready → накопичення → head → історія до head → накопичені без повторів.
    applied — застосовані позиції по порядку; duplicates — відкинуті повтори; gaps — дочитані прогалини."""

    def __init__(self, token: str, page: int = 50, base: str = WS_NGINX) -> None:
        self.token, self.page, self.base = token, page, base
        self.cursor: int | None = None
        self.applied: list[int] = []
        self.ids: set[str] = set()
        self.duplicates = self.gaps = self.reconnects = 0
        self.buffer: list[dict] = []
        self.ws: WS | None = None
        self.instance = ""
        self.stale: list[dict] = []

    def _apply(self, item: dict) -> None:
        self.cursor = item["position"]
        self.applied.append(item["position"])
        self.ids.add(item["id"])

    def history(self, up_to: int) -> None:
        while self.cursor < up_to:
            s, _, d, _ = c.call(c.NGINX, "GET", f"/v1/me/notifications?after={self.cursor}&limit={self.page}",
                                token=self.token)
            if s == 410:  # Д5.8: курсор застарів — стан перечитано, продовжуємо з межі видалення
                self.stale.append(d)
                self.cursor = d["trimmed"]
                continue
            for item in d["items"]:
                if item["position"] > self.cursor:
                    self._apply(item)
                else:
                    self.duplicates += 1
            if not d["items"]:
                break

    def open(self, between=None) -> dict:
        """Підключення й синхронізація; between() викликається між ready і читанням межі."""
        if self.cursor is not None:
            self.reconnects += 1
        self.ws, ready = connect(self.token, self.base)
        self.instance = ready["instance"]
        self.buffer = []
        if between:
            between()
        self.collect(0.5)  # те, що прийшло наживо, поки межу ще не прочитано
        h = head(self.token)
        if self.cursor is None:
            self.cursor = h["trimmed"]
        self.history(h["position"])
        self.drain()
        return ready

    def collect(self, seconds: float) -> None:
        if self.ws is None:
            return
        for m in self.ws.drain(seconds):
            if m.get("type") == "notification":
                self.buffer.append(m)

    def drain(self) -> None:
        self.buffer.sort(key=lambda m: m["position"])
        while self.buffer:
            nxt = self.buffer[0]
            if nxt["position"] <= self.cursor:
                self.buffer.pop(0)
                self.duplicates += 1
            elif nxt["position"] == self.cursor + 1:
                self._apply(self.buffer.pop(0))
            else:
                self.gaps += 1
                self.history(nxt["position"] - 1)

    def pump(self, seconds: float) -> None:
        self.collect(seconds)
        self.drain()

    def contiguous(self, first: int, last: int) -> bool:
        return self.applied == list(range(first, last + 1))

    def close(self) -> None:
        if self.ws:
            self.ws.close()
            self.ws = None
