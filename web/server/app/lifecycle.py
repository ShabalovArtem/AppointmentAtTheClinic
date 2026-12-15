"""Стан готовності процесу (О6.3): спільний для /ready і коду завершення (app/serve.py, worker).

Прапорець лише повідомляє «нової роботи сюди не слати». Саме припинення приймання робить serve.py
(закриває слухача), шлюз (відхиляє нові рукостискання) й обробник (не бере нових повідомлень).
"""

import time

_draining_since: float | None = None


def start_draining() -> bool:
    """Позначає початок завершення; False, якщо його вже розпочато (повторний сигнал)."""
    global _draining_since
    if _draining_since is not None:
        return False
    _draining_since = time.monotonic()
    return True


def is_draining() -> bool:
    return _draining_since is not None


def draining_for() -> float:
    return 0.0 if _draining_since is None else time.monotonic() - _draining_since
