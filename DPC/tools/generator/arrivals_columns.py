"""Власні стовпці подій arrivals C02 для generate_events.py (--extend arrivals_columns.py), ЛР5.

late_min - запізнення ПАЦІЄНТА до лікаря (предметний показник), а не запізнення доставки події:
його задає сценарій генератора (late_share, late_minutes).
"""

import random
from typing import Any


def late_min(_n: int, rnd: random.Random, _row: dict[str, Any]) -> int:
    """60 % приходять вчасно (0), решта запізнюються на 1-40 хв, як в історії ЛР4."""
    return 0 if rnd.random() < 0.6 else rnd.randint(1, 40)
