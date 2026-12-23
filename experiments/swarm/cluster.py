"""Навчальний кластер Docker Swarm на одній машині (Web Д6.4, DPC Д6.4).

Вузол - окремий демон Docker у контейнері (docker:dind) зі своєю мережею, образами й томами; `docker kill` такого
контейнера - відмова цілого вузла: разом зникають демон, усі його контейнери й мережа. Власний Docker комп'ютера
до кластера не входить. Для справжніх машин команди - у шапках web/configs/swarm/stack.yaml і DPC/configs/swarm/stack.yaml.

    lab-1   менеджер, мітка db=true; порти 28080 -> 8080 (сайт), 28000 -> 8000 (api DPC)
    lab-2, lab-3   робочі вузли

    python experiments/swarm/cluster.py up | down | ps
"""

import json
import subprocess
import sys
import time
from collections.abc import Callable, Iterable
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[2]
NODES = ("lab-1", "lab-2", "lab-3")
MANAGER, WORKERS = NODES[0], NODES[1:]
NETWORK, REGISTRY = "swarm-lab", "lab-registry"
PUSH, PULL = "localhost:5005", f"{REGISTRY}:5000"  # той самий реєстр з комп'ютера і з вузлів
PORTS = {"28080": "8080", "28000": "8000"}


def docker(*args: str, check: bool = True) -> str:
    res = subprocess.run(["docker", *args], cwd=ROOT, capture_output=True, text=True, encoding="utf-8", errors="replace")
    if check and res.returncode:
        raise SystemExit(f"docker {' '.join(args)[:200]}:\n{(res.stderr or res.stdout)[-1500:]}")
    return res.stdout.strip()


def on(node: str, *args: str, env: dict[str, str] | None = None, check: bool = True) -> str:
    """Команда docker на вузлі кластера."""
    flags = [x for k, v in (env or {}).items() for x in ("-e", f"{k}={v}")]
    return docker("exec", *flags, "-w", "/project", node, "docker", *args, check=check)


def wait(ready: Callable[[], Any], timeout: float, what: str, every: float = 0.5) -> Any:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if result := ready():
            return result
        time.sleep(every)
    raise SystemExit(f"timeout: {what}")


def down() -> None:
    """Прибирає лише контейнери цього модуля разом з їхніми анонімними томами."""
    docker("rm", "-f", "-v", *NODES, REGISTRY, check=False)
    docker("network", "rm", NETWORK, check=False)


def up(images: Iterable[str]) -> None:
    """Кластер із трьох вузлів і реєстр з образами: власні - за назвою, образи Docker Hub - через дзеркало."""
    images = list(images)
    for image in (*images, "registry:2", "docker:29-dind"):
        if not image.startswith("project-") and not docker("image", "ls", "-q", image):
            docker("pull", "-q", image)
    down()
    docker("network", "create", NETWORK)
    docker("run", "-d", "--name", REGISTRY, "--network", NETWORK, "-p", "127.0.0.1:5005:5000", "registry:2")
    for n in NODES:
        ports = [x for host, inner in PORTS.items() for x in ("-p", f"127.0.0.1:{host}:{inner}")] if n == MANAGER else []
        docker("run", "-d", "--privileged", "--name", n, "--hostname", n, "--network", NETWORK, *ports,
               "-e", "DOCKER_TLS_CERTDIR=", "-v", f"{ROOT}:/project:ro", "docker:29-dind", "dockerd",
               "--host=unix:///var/run/docker.sock", f"--insecure-registry={PULL}", f"--registry-mirror=http://{PULL}")
    foreign = [i for i in images if "." in i.split("/")[0] and "/" in i]
    for image in images:
        if image not in foreign:
            push(image)
    for n in NODES:
        wait(lambda n=n: on(n, "info", "--format", "{{.ServerVersion}}", check=False), 60, f"daemon of {n}")
    on(MANAGER, "swarm", "init", "--advertise-addr", "eth0")
    token = on(MANAGER, "swarm", "join-token", "-q", "worker")
    for n in WORKERS:
        on(n, "swarm", "join", "--token", token, f"{MANAGER}:2377")
    on(MANAGER, "node", "update", "--label-add", "db=true", MANAGER)
    for image in foreign:
        load(image)


def build(image: str, context: str, dockerfile: str | None = None) -> str:
    docker("build", "-q", "-t", image, *(("-f", dockerfile) if dockerfile else ()), context)
    return image


def build_from(image: str, text: str) -> str:
    """Образ із тексту Dockerfile без контексту."""
    res = subprocess.run(["docker", "build", "-q", "-t", image, "-"], input=text.encode(), capture_output=True)
    if res.returncode:
        raise SystemExit(res.stderr.decode(errors="replace")[-1500:])
    return image


def load(image: str, node: str = MANAGER) -> None:
    """Образ із реєстру, який дзеркало не обслуговує (quay.io, ghcr.io), - одразу на вузол."""
    save = subprocess.Popen(["docker", "save", image], stdout=subprocess.PIPE)
    subprocess.run(["docker", "exec", "-i", node, "docker", "load", "-q"], stdin=save.stdout, check=True, capture_output=True)


def push(image: str) -> None:
    """project-web:dev -> реєстр/project-web:dev; postgres:17.11 -> реєстр/library/postgres:17.11 (дзеркало Docker Hub)."""
    name = image if "/" in image or image.startswith("project-") else f"library/{image}"
    docker("tag", image, f"{PUSH}/{name}")
    docker("push", "-q", f"{PUSH}/{name}")
    docker("rmi", f"{PUSH}/{name}")  # прибирає лише додаткову назву


def deploy(stack: str, file: str, **env: str) -> None:
    on(MANAGER, "stack", "deploy", "--detach=true", "-c", file, stack, env={"REGISTRY": PULL, **env})


def tasks(service: str, running: bool = True) -> list[dict]:
    """Завдання сервісу: {name, node, state, error, image}."""
    extra = ["--filter", "desired-state=running"] if running else []
    out = on(MANAGER, "service", "ps", "--no-trunc", *extra, "--format", "{{json .}}", service, check=False)
    return [{"id": t["ID"], "name": t["Name"], "node": t["Node"], "state": t["CurrentState"], "error": t["Error"],
             "image": t["Image"].split("@")[0].rsplit("/", 1)[-1]} for t in map(json.loads, out.splitlines())]


def replicas(stack: str) -> dict[str, str]:
    out = on(MANAGER, "stack", "services", "--format", "{{.Name}} {{.Replicas}}", stack, check=False)
    return dict(line.split(" ")[:2] for line in out.splitlines())


def wait_replicas(stack: str, skip: tuple[str, ...] = (), timeout: float = 240) -> dict[str, str]:
    """Усі сервіси мають бажану кількість завдань; skip - одноразові (migrate)."""
    def full() -> dict[str, str] | None:
        r = {k: v for k, v in replicas(stack).items() if k not in {f"{stack}_{s}" for s in skip}}
        return r if r and all(v.split("/")[0] == v.split("/")[1] != "0" for v in r.values()) else None
    return wait(full, timeout, f"replicas of {stack}: {replicas(stack)}", every=2)


def container(service: str, node: str) -> str:
    """Контейнер завдання сервісу на вузлі."""
    return on(node, "ps", "-q", "--filter", f"label=com.docker.swarm.service.name={service}").splitlines()[0]


def exec_in(service: str, node: str, *args: str) -> str:
    return on(node, "exec", container(service, node), *args)


def psql(stack: str, sql: str) -> str:
    return exec_in(f"{stack}_postgres", MANAGER, "psql", "-U", "app", "-d", "app", "-q", "-At", "-v", "ON_ERROR_STOP=1", "-c", sql)


def wait_migrated(stack: str) -> None:
    """migrate - одноразове завдання: стек його не чекає, тому готовність схеми перевіряється явно."""
    expected = len(list((ROOT / "migrations").glob("[0-9][0-9][0-9]_*.sql")))

    def applied() -> bool:
        try:
            return int(psql(stack, "SELECT count(*) FROM schema_migrations")) == expected
        except (SystemExit, IndexError, ValueError):  # база ще запускається
            return False
    wait(applied, 180, f"migrations of {stack}", every=2)


def kill_node(node: str) -> None:
    docker("kill", node)


def start_node(node: str) -> None:
    docker("start", node)
    wait(lambda: node_state(node) == "ready", 60, f"{node} is ready")


def node_state(node: str) -> str:
    return on(MANAGER, "node", "inspect", "--format", "{{.Status.State}}", node, check=False)


if __name__ == "__main__":
    command = sys.argv[1] if len(sys.argv) > 1 else "ps"
    if command == "up":
        up(())
    elif command == "down":
        down()
    print(on(MANAGER, "node", "ls", check=False) if command != "down" else "прибрано")
