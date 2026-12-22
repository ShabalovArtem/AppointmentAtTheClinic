"""Журнал координатора: рядок JSON на подію (час UTC з мілісекундами, час Лемпорта, екземпляр, подія, поля)."""

import json
import os
import sys
from datetime import UTC, datetime

from clock import CLOCK

INSTANCE = os.environ.get("INSTANCE", "coordinator")


def log(event: str, **fields: object) -> None:
    line = {"time": datetime.now(UTC).isoformat(timespec="milliseconds").replace("+00:00", "Z"),
            "lamport": CLOCK.tick(), "instance": INSTANCE, "event": event, **fields}
    sys.stdout.write(json.dumps(line, ensure_ascii=False, default=str) + "\n")
    sys.stdout.flush()
