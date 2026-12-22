"""Д3.2 (DPC): розрахунок ЛР2 через Ray на кількох вузлах.

Кожна частина — задача Ray над суцільним діапазоном одиниць сітки (той самий поділ, що й у процесах ЛР2).
Стратегія SPREAD розкладає задачі по різних вузлах (ray-head, ray-worker ×2, ray-worker-extra). Вузли
не мають спільної пам'яті, тому підтримується лише mode=local: частина повертає локальну суму, а
батьківський процес (api) об'єднує суми в порядку номерів частин. Скасування — ray.cancel.
"""

import os
import socket
import time

import ray

from . import integrate


@ray.remote(num_cpus=1, scheduling_strategy="SPREAD", max_retries=1)
def integrate_part(params: dict, k: int, lo: int, hi: int) -> dict:
    started = time.time()
    result = integrate.range_sums(params, lo, hi)
    return {**result, "k": k, "lo": lo, "hi": hi, "node": ray.get_runtime_context().get_node_id()[:8],
            "host": socket.gethostname(), "pid": os.getpid(), "started_at": started}
