"""Власні стовпці історії візитів C02 для generate_history.py (--extend clinic_columns.py), ЛР4.

Функція отримує номер рядка `n`, генератор `rnd` (лише він: набір має відтворюватися) і вже
побудовані стовпці рядка `row`.
"""

import random
from typing import Any

# Частка неявок за днем тижня (ISO: 1 - понеділок … 7 - неділя): у вихідні й понеділок неявок більше.
NO_SHOW_BY_WEEKDAY = {1: 0.16, 2: 0.11, 3: 0.10, 4: 0.11, 5: 0.14, 6: 0.20, 7: 0.22}


def patient_id(_n: int, rnd: random.Random, _row: dict[str, Any]) -> str:
    return f"p-{rnd.randint(1, 60000):05d}"


def came(_n: int, rnd: random.Random, row: dict[str, Any]) -> bool:
    return rnd.random() >= NO_SHOW_BY_WEEKDAY[row["day"].isoweekday()]


def late_min(_n: int, rnd: random.Random, row: dict[str, Any]) -> int | None:
    """Запізнення в цілих хвилинах; для неявки - NULL. 60 % приходять вчасно, решта - до 40 хв."""
    if not row["came"]:
        return None
    return 0 if rnd.random() < 0.6 else rnd.randint(1, 40)
