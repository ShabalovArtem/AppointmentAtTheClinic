"""Settings from environment variables: one image runs api, ray-head, ray-worker and coordinators."""

import os


def _int(name: str, default: int) -> int:
    return int(os.environ.get(name, default))


def _float(name: str, default: float) -> float:
    return float(os.environ.get(name, default))


INSTANCE = os.environ.get("INSTANCE", "api")

DATABASE_URL = os.environ.get("DATABASE_URL", "postgresql://app:app@localhost:5432/app")
POOL_MIN = _int("POOL_MIN", 1)
POOL_SIZE = _int("POOL_SIZE", 10)
POOL_TIMEOUT_S = _float("POOL_TIMEOUT_S", 2.0)
STATEMENT_TIMEOUT_MS = _int("STATEMENT_TIMEOUT_MS", 5000)

API_TOKEN = os.environ.get("API_TOKEN", "dev-token")
CLIENT_ORIGIN = os.environ.get("CLIENT_ORIGIN", "http://localhost:8081")

RAY_ADDRESS = os.environ.get("RAY_ADDRESS", "ray://localhost:10001")
RUNNER_URL = os.environ.get("RUNNER_URL", "http://localhost:8000")
DATA_DIR = os.environ.get("DATA_DIR", "/data")  # lab 4: datasets and reports, a volume shared with Spark
KAFKA_BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP", "localhost:9095")
EVENTS_TOPIC = os.environ.get("EVENTS_TOPIC", "arrivals")
PANEL_QUERY = os.environ.get("PANEL_QUERY", "main")  # lab 5: the stream query GET /v1/panel shows by default
PANEL_BATCH_MAX = _int("PANEL_BATCH_MAX", 200_000)  # lab 5: most messages /v1/panel/batch reads from Kafka
ETCD_URL = os.environ.get("ETCD_URL", "http://localhost:2379")

# experiment modes: what each value changes is yours to write
QUEUE_CAPACITY = _int("QUEUE_CAPACITY", 50)
WORKERS = _int("WORKERS", 4)
WORKER_MODEL = os.environ.get("WORKER_MODEL", "asyncio")  # asyncio | threads (D1.1), only with EXECUTION=local
RESOURCE_MODE = os.environ.get("RESOURCE_MODE", "locked")  # locked | unprotected (O1.4)
# C02: the slow call is the insurance policy check, 200-800 ms by the card
SLOW_MIN_MS = _int("SLOW_MIN_MS", 200)
SLOW_MAX_MS = _int("SLOW_MAX_MS", 800)
# a pause between the check and the change of the resource: widens the race window of O1.4
CS_GAP_MS = _int("CS_GAP_MS", 0)
RETRY_AFTER_S = _int("RETRY_AFTER_S", 1)  # Retry-After of 429 when the queue is full (O1.2)
DRAIN_TIMEOUT_S = _float("DRAIN_TIMEOUT_S", 100.0)  # how long the shutdown waits for the queue
# lab 2: parallel integration
COMPUTE_START_METHOD = os.environ.get("COMPUTE_START_METHOD", "forkserver")  # forkserver | fork | spawn (O2.3)
COMPUTE_TOLERANCE = _float("COMPUTE_TOLERANCE", 1e-6)  # relative tolerance against the reference (O2.1)
EXECUTION = os.environ.get("EXECUTION", "local")  # local | ray (lab 3)
IN_FLIGHT_LIMIT = _int("IN_FLIGHT_LIMIT", 4)  # O3.2; equals WORKERS, so O1.3 holds with Ray too
RECEIVER_DELAY_MS = _int("RECEIVER_DELAY_MS", 0)  # D3.4
# lab 3: Ray tasks and the effect receiver
RECEIVER_URL = os.environ.get("RECEIVER_URL", "http://api:8000")  # where Ray tasks publish effects (O3.3)
RECEIVER_TIMEOUT_S = _float("RECEIVER_TIMEOUT_S", 30.0)
RAY_TASK_MAX_RETRIES = _int("RAY_TASK_MAX_RETRIES", 3)  # retries after a system failure of the worker (O3.1)
RAY_TASK_CPUS = _float("RAY_TASK_CPUS", 0.5)
RAY_MODE = os.environ.get("RAY_MODE", "tasks")  # tasks | actors (D3.1): the same scenario, a pool of IN_FLIGHT_LIMIT actors
# lab 6: the coordinated role and fencing on the resource
COORD_ROLE = os.environ.get("COORD_ROLE", "assigner")  # role of GET /v1/coordinator; etcd key /roles/<role>
# O6.3: off disables the generation check, and only on doctor days marked unprotected_test
FENCING = os.environ.get("FENCING", "on") == "on"

PROBLEM_BASE = os.environ.get("PROBLEM_BASE", "https://example.edu/problems/")

FAULTS = os.environ.get("FAULTS", "off") == "on"
FAULT_DIR = os.environ.get("FAULT_DIR", "/faults")
