"""Журнал координатора: рядок JSON на подію (час UTC з мілісекундами, екземпляр, подія, поля)."""

import json
import os
import sys
from datetime import UTC, datetime

INSTANCE = os.environ.get("INSTANCE", "coordinator")


def log(event: str, **fields: object) -> None:
    line = {"time": datetime.now(UTC).isoformat(timespec="milliseconds").replace("+00:00", "Z"),
            "instance": INSTANCE, "event": event, **fields}
    sys.stdout.write(json.dumps(line, ensure_ascii=False, default=str) + "\n")
    sys.stdout.flush()
