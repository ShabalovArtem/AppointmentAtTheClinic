"""Перевірка лінеаризовності історії одного регістра etcd (DPC Д6.1).

6 клієнтів одночасно читають, пишуть унікальні значення й виконують CAS над одним ключем; кожен запам'ятовує момент
виклику й відповіді. Історію перевіряє linearize.py. Тайм-аут запису - результат «невідомо», а не «не виконано».

  1. etcd проєкту (один вузол), звичайні читання - очікувано лінеаризовно.
  2. Тимчасовий кластер із трьох вузлів (окремі контейнери, прибираються наприкінці), клієнти на всіх вузлах;
     посеред досліду лідера вбито - очікувано лінеаризовно, частина операцій без відповіді.
  3. Той самий кластер, читання serializable, один вузол відрізано від решти: він відповідає зі свого стану -
     очікувано НЕ лінеаризовно; друкується мінімальний контрприклад.
  4. Той самий розрив, звичайні читання: відрізаний вузол не відповідає (CP), історія решти лінеаризовна.

Перевірка спростовує або не спростовує лінеаризовність цих історій; доказом для всіх виконань вона не є.
Із кореня проєкту:  python DPC/experiments/lab6/linearizability.py   (~1 хв)
"""

import argparse
import random
import subprocess
import sys
import threading
import time
import uuid
from collections import Counter
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent))
sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "coordinator"))
import lab6common as c  # noqa: E402
from etcd import Etcd, _text, b64  # noqa: E402
from linearize import Op, counterexample, linearize, self_test  # noqa: E402

IMAGE = "quay.io/coreos/etcd:v3.7.2"
NODES = ("lin-etcd-1", "lin-etcd-2", "lin-etcd-3")
PEERS, CLIENTS = "lin-etcd-peers", "lin-etcd-clients"
THREADS, TIMEOUT_S = 6, 1.0


class Client:
    """Клієнт одного вузла; записує історію своїх викликів."""

    def __init__(self, name: str, url: str, key: str, serializable: bool) -> None:
        self.name, self.key, self.serializable = name, key, serializable
        self.etcd = Etcd(url, TIMEOUT_S)
        self.history: list[Op] = []
        self.last: str | None = None

    def _do(self, kind: str, value: str | None, call, expected: str | None = None) -> None:
        start = time.monotonic()
        try:
            value, ok, end = *call(), time.monotonic()
        except (OSError, ValueError):  # тайм-аут або помилка сервера: чи виконано запис - невідомо
            ok, end = None, None
        self.history.append(Op(kind, start, end, value, expected, ok, self.name))

    def read(self) -> None:
        def call():
            kvs = self.etcd.call("/v3/kv/range", {"key": b64(self.key), "serializable": self.serializable}).get("kvs", [])
            self.last = _text(kvs[0]["value"]) if kvs else None
            return self.last, True
        self._do("read", None, call)

    def write(self, value: str) -> None:
        self._do("write", value, lambda: (self.etcd.put(self.key, value) and value, True))

    def cas(self, value: str) -> None:
        expected = self.last
        if expected is None:
            return self.write(value)
        self._do("cas", value, lambda: (value, self.etcd.txn(
            compare=[{"key": b64(self.key), "target": "VALUE", "result": "EQUAL", "value": b64(expected)}],
            success=[{"request_put": {"key": b64(self.key), "value": b64(value)}}]).get("succeeded", False)), expected)

    def step(self, rng: random.Random) -> None:
        value = f"{self.name}:{len(self.history)}"
        rng.choices((self.read, lambda: self.write(value), lambda: self.cas(value)), (6, 2, 2))[0]()
        time.sleep(rng.uniform(0.002, 0.02))


def workload(urls: list[str], seconds: float, serializable: bool = False, during=None) -> tuple[list[Op], str]:
    """Історія одного нового ключа; during() виконується посеред навантаження."""
    key = f"/lin/{uuid.uuid4().hex[:8]}"
    clients = [Client(f"c{i}", urls[i % len(urls)], key, serializable) for i in range(THREADS)]
    deadline = time.monotonic() + seconds

    def loop(i: int, client: Client) -> None:
        rng = random.Random(2026 + i)
        while time.monotonic() < deadline:
            client.step(rng)

    threads = [threading.Thread(target=loop, args=(i, x)) for i, x in enumerate(clients)]
    for t in threads:
        t.start()
    if during:
        time.sleep(seconds / 3)
        during()
    for t in threads:
        t.join()
    return [o for x in clients for o in x.history], key


def describe(history: list[Op]) -> dict:
    return {"operations": len(history), "kinds": dict(Counter(o.kind for o in history)),
            "without_reply": sum(o.end is None for o in history),
            "cas_failed": sum(o.kind == "cas" and o.ok is False for o in history)}


def judge(history: list[Op]) -> tuple[bool, dict]:
    started = time.monotonic()
    ok = linearize(history) is not None
    return ok, {**describe(history), "linearizable": ok, "check_s": round(time.monotonic() - started, 2)}


# тимчасовий кластер


def docker(*args: str, check: bool = True) -> str:
    res = subprocess.run(["docker", *args], capture_output=True, text=True, encoding="utf-8")
    if check and res.returncode:
        raise SystemExit(f"docker {' '.join(args)}: {res.stderr[-800:]}")
    return res.stdout.strip()


def remove_cluster() -> None:
    docker("rm", "-f", *NODES, check=False)
    docker("network", "rm", PEERS, CLIENTS, check=False)


def start_cluster() -> dict[str, str]:
    """Дві мережі: розрив між вузлами не забирає в клієнтів доступ до відрізаного вузла."""
    remove_cluster()
    docker("network", "create", PEERS)
    docker("network", "create", CLIENTS)
    peers = ",".join(f"{n}=http://{n}.{PEERS}:2380" for n in NODES)
    for n in NODES:
        docker("create", "--name", n, "--network", CLIENTS, "-p", "127.0.0.1::2379", IMAGE, "etcd", f"--name={n}",
               "--listen-client-urls=http://0.0.0.0:2379", f"--advertise-client-urls=http://{n}:2379",
               "--listen-peer-urls=http://0.0.0.0:2380", f"--initial-advertise-peer-urls=http://{n}.{PEERS}:2380",
               f"--initial-cluster={peers}", "--initial-cluster-state=new")
        docker("network", "connect", PEERS, n)
        docker("start", n)
    urls = {n: "http://" + docker("port", n, "2379").splitlines()[0] for n in NODES}
    c.wait_until(lambda: leader(urls), 40, "etcd cluster leader")
    return urls


def leader(urls: dict[str, str]) -> str | None:
    for n, url in urls.items():
        try:
            s = Etcd(url, TIMEOUT_S).call("/v3/maintenance/status", {})
        except (OSError, ValueError):
            continue
        if s.get("leader") and s["leader"] == s["header"]["member_id"]:
            return n
    return None


def main() -> int:
    c.utf8_stdout()
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", default="DPC/results/lab6/linearizability")
    args = ap.parse_args()
    check = c.Checks()
    self_test()

    project = "http://localhost:2379"
    history, key = workload([project], 5)
    Etcd(project).delete(key)
    ok, info = judge(history)
    check("etcd проєкту, один вузол: історія лінеаризовна", ok and info["operations"] > 500, info)

    try:
        urls = start_cluster()
        old = leader(urls)
        history, _ = workload(list(urls.values()), 9, during=lambda: docker("kill", old))
        ok, info = judge(history)
        docker("start", old)
        urls[old] = "http://" + docker("port", old, "2379").splitlines()[0]
        c.wait_until(lambda: all(_healthy(u) for u in urls.values()), 40, "cluster of three")
        check("кластер, лідера вбито посеред досліду: лінеаризовна, невідомі результати враховано",
              ok and info["without_reply"] > 0, {**info, "killed_leader": old, "new_leader": leader(urls)})

        victim = next(n for n in NODES if n != leader(urls))
        cut = lambda: docker("network", "disconnect", PEERS, victim)  # noqa: E731
        history, _ = workload(list(urls.values()), 6, serializable=True, during=cut)
        ok, info = judge(history)
        core = [] if ok else counterexample(history)
        t0 = min((o.start for o in core), default=0)
        witness = [{"client": o.client, "node": NODES[int(o.client[1:]) % 3], "op": o.kind, "value": o.value,
                    "start_ms": round(1000 * (o.start - t0), 1), "end_ms": o.end and round(1000 * (o.end - t0), 1)} for o in core]
        check("читання serializable і відрізаний вузол: НЕ лінеаризовна, є контрприклад", not ok and 2 <= len(core) <= 6,
              {**info, "cut_node": victim, "counterexample": witness})

        docker("network", "connect", PEERS, victim)
        c.wait_until(lambda: all(_healthy(u) for u in urls.values()), 40, "cluster healed")
        victim = next(n for n in NODES if n != leader(urls))
        history, _ = workload(list(urls.values()), 8, during=cut)
        ok, info = judge(history)
        cut_client = [o for o in history if NODES[int(o.client[1:]) % 3] == victim][-4:]
        check("звичайні читання за того самого розриву: лінеаризовна, відрізаний вузол не відповідає",
              ok and cut_client and all(o.end is None for o in cut_client), {**info, "cut_node": victim})
    finally:
        remove_cluster()
    return check.finish(args.out)


def _healthy(url: str) -> bool:
    try:
        Etcd(url, TIMEOUT_S).get("/lin/health")  # лінеаризовне читання: вузол бачить лідера
        return True
    except (OSError, ValueError):
        return False


if __name__ == "__main__":
    sys.exit(main())
