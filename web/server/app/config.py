"""Settings from environment variables (compose.yaml, .env); one image runs every process."""

import os


def _int(name: str, default: int) -> int:
    return int(os.environ.get(name, default))


def _float(name: str, default: float) -> float:
    return float(os.environ.get(name, default))


INSTANCE = os.environ.get("INSTANCE", "local")

DATABASE_URL = os.environ.get("DATABASE_URL", "postgresql://app:app@localhost:5432/app")
POOL_MIN = _int("POOL_MIN", 1)
POOL_SIZE = _int("POOL_SIZE", 10)
POOL_TIMEOUT_S = _float("POOL_TIMEOUT_S", 2.0)
STATEMENT_TIMEOUT_MS = _int("STATEMENT_TIMEOUT_MS", 2000)
REQUEST_BUDGET_S = _float("REQUEST_BUDGET_S", 5.0)  # D2.6

KAFKA_BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP", "localhost:9094")
GROUP_ID = os.environ.get("GROUP_ID", INSTANCE)
REDIS_URL = os.environ.get("REDIS_URL", "redis://localhost:6379/0")
EXTERNAL_URL = os.environ.get("EXTERNAL_URL", "http://localhost:8090")
FLAGS_URL = os.environ.get("FLAGS_URL", "http://localhost:8099")
OIDC_ISSUER = os.environ.get("OIDC_ISSUER", "http://localhost:8180/realms/project")
OIDC_INTERNAL_URL = os.environ.get("OIDC_INTERNAL_URL", OIDC_ISSUER)
CLIENT_ORIGIN = os.environ.get("CLIENT_ORIGIN", "http://localhost:8081")
# D3.2: OpenID Connect (Keycloak), Authorization Code + PKCE; the code is exchanged by the server with the secret
OIDC_CLIENT_ID = os.environ.get("OIDC_CLIENT_ID", "web-client")
OIDC_CLIENT_SECRET = os.environ.get("OIDC_CLIENT_SECRET", "")
OIDC_REDIRECT_URIS = os.environ.get("OIDC_REDIRECT_URIS", "http://localhost:8081/").split(",")

# D3.1: opaque | jwt - the kind of access token; JWT_REVOCATION=off only for the experiment that shows the problem
AUTH_TOKENS = os.environ.get("AUTH_TOKENS", "opaque")
JWT_SECRET = os.environ.get("JWT_SECRET", "")
JWT_ISSUER = os.environ.get("JWT_ISSUER", "clinic-web")
JWT_TTL_MIN = int(os.environ.get("JWT_TTL_MIN", 15))
JWT_REVOCATION = os.environ.get("JWT_REVOCATION", "on") == "on"
if AUTH_TOKENS == "jwt" and len(JWT_SECRET) < 32:
    raise RuntimeError("AUTH_TOKENS=jwt needs JWT_SECRET of at least 32 characters")

OTEL_ENABLED = os.environ.get("OTEL_ENABLED", "off") == "on"
OTEL_ENDPOINT = os.environ.get("OTEL_EXPORTER_OTLP_ENDPOINT", "http://localhost:4318")

# experiment modes: what each value changes is yours to write
INVARIANT_MODE = os.environ.get("INVARIANT_MODE", "protected")  # protected | conditional | unprotected
HOLD_MINUTES = _int("HOLD_MINUTES", 15)  # C02: how long a web booking stays held
SESSION_HOURS = _int("SESSION_HOURS", 12)  # lifetime of a login token
# lab 3: login attempts per (login, address) and per login within the window (D3.3)
LOGIN_ATTEMPTS = _int("LOGIN_ATTEMPTS", 10)
LOGIN_ATTEMPTS_TOTAL = _int("LOGIN_ATTEMPTS_TOTAL", 50)
LOGIN_WINDOW_S = _int("LOGIN_WINDOW_S", 300)
# lab 2: idempotency keys (O2.2) and the invariant modes (O2.1, D2.2)
IDEMPOTENCY_TTL_HOURS = _int("IDEMPOTENCY_TTL_HOURS", 24)
IDEMPOTENCY_WAIT_MS = _int("IDEMPOTENCY_WAIT_MS", 200)  # a duplicate waits this long, then 409
# expired idempotency keys and sessions
CLEANUP_S = _int("CLEANUP_S", 60)
CLEANUP_BATCH = _int("CLEANUP_BATCH", 500)
INVARIANT_GAP_MS = _int("INVARIANT_GAP_MS", 0)  # pause between read and write in INVARIANT_MODE=unprotected
RATE_LIMIT_PER_MIN = _int("RATE_LIMIT_PER_MIN", 120)

# lab 4: long operation, outbox publisher, event handler, simulator "insurance"
EXTERNAL_ROUTE = os.environ.get("EXTERNAL_ROUTE", "/coverage")
EXTERNAL_TIMEOUT_S = _float("EXTERNAL_TIMEOUT_S", 10.0)  # longer than the slowest answer of the simulator (6 s)
OPERATION_RETRY_AFTER_S = _int("OPERATION_RETRY_AFTER_S", 2)  # Retry-After of 202 and of an unfinished operation
PUBLISH_BATCH = _int("PUBLISH_BATCH", 100)
PUBLISH_IDLE_MS = _int("PUBLISH_IDLE_MS", 200)  # pause of the publisher when the outbox is empty
OUTBOX_RETENTION_H = _int("OUTBOX_RETENTION_H", 168)  # published outbox rows are deleted after this
WORKER_ATTEMPTS = _int("WORKER_ATTEMPTS", 5)  # D4.4: calls to the provider before the quarantine
WORKER_BACKOFF_S = _float("WORKER_BACKOFF_S", 1.0)  # first pause; doubles, jitter, at least Retry-After
WORKER_BACKOFF_CAP_S = _float("WORKER_BACKOFF_CAP_S", 8.0)
EXPIRY_S = _int("EXPIRY_S", 15)  # how often held bookings past expires_at become expired

# lab 5: WebSocket tickets, gateways, the notification feed
TICKET_TTL_S = _int("TICKET_TTL_S", 30)  # one-time ticket for GET /v1/ws
HEARTBEAT_S = _float("HEARTBEAT_S", 20.0)  # D5.5: ping period; shorter than nginx proxy_read_timeout (60 s)
HEARTBEAT_TIMEOUT_S = _float("HEARTBEAT_TIMEOUT_S", 45.0)  # no pong this long -> the connection is dead
SSE_SEND_TIMEOUT_S = _float("SSE_SEND_TIMEOUT_S", 10.0)  # D5.3: one write to an SSE client; longer - disconnect
SEND_BUFFER = _int("SEND_BUFFER", 64)  # D5.6: frames queued for one connection; more -> close 1013
READY_WAIT_S = _float("READY_WAIT_S", 5.0)  # a new connection waits this long for the broker reader
# D5.1: broadcast - every gateway reads all notifications; routed - the router sends each one only to the gateways
# that hold connections of its user. The registry of routes is kept in both modes: presence (D5.2) reads it.
DELIVERY_MODE = os.environ.get("DELIVERY_MODE", "broadcast")
ROUTE_LEASE_S = _float("ROUTE_LEASE_S", 15.0)  # a route lives this long without renewal (renewed every third of it)
ROUTE_TIMEOUT_S = _float("ROUTE_TIMEOUT_S", 2.0)  # one call to Redis
ROUTE_REMOVE = os.environ.get("ROUTE_REMOVE", "owned")  # owned | blind (the wrong variant, only for the experiment)
ROUTE_REMOVE_DELAY_MS = _int("ROUTE_REMOVE_DELAY_MS", 0)  # experiment: the close is handled late
FEED_LIMIT_MAX = _int("FEED_LIMIT_MAX", 100)
NOTIFICATION_RETENTION_H = _int("NOTIFICATION_RETENTION_H", 720)  # D5.8: older feed rows are deleted

# lab 6: version, feature flags, graceful shutdown
# Version of this code; GET /health reports it. Version N (before lab 6) has no field, so its absence means "1".
VERSION = "2"
BUILD = os.environ.get("APP_BUILD", "dev")  # image tag, shown by /health (D6.2)
FLAGS_TIMEOUT_S = _float("FLAGS_TIMEOUT_S", 0.5)  # D6.3: one call to flagd; then the last known value
FLAG_CACHE_S = _float("FLAG_CACHE_S", 2.0)  # how long an instance trusts a read flag value
# instances that write bookings: `python -m app.flags enable` asks each one for its version
FLAG_WRITERS = os.environ.get("FLAG_WRITERS", "http://app-a:8000,http://app-b:8000,http://api:8000").split(",")
DRAIN_DELAY_S = _float("DRAIN_DELAY_S", 2.0)  # after SIGTERM: /ready is 503, requests are still served
SHUTDOWN_TIMEOUT_S = _float("SHUTDOWN_TIMEOUT_S", 20.0)  # started requests may take this long, then cancelled
GATEWAY_DRAIN_S = _float("GATEWAY_DRAIN_S", 5.0)  # the gateway closes its connections (1012) over this window
WORKER_DRAIN_S = _float("WORKER_DRAIN_S", 20.0)  # the event in hand may finish this long; else not acknowledged

PROBLEM_BASE = os.environ.get("PROBLEM_BASE", "https://example.edu/problems/")

FAULTS = os.environ.get("FAULTS", "off") == "on"
FAULT_DIR = os.environ.get("FAULT_DIR", "/faults")
