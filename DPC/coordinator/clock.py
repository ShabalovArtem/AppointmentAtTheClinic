"""Годинник Лемпорта процесу (Д6.2).

Правила: перед кожною подією (рядок журналу, надсилання) час +1; після отримання повідомлення з часом t -
max(власний, t) + 1. Тоді з «a спричинила b» випливає L(a) < L(b). Зворотне хибне: менший час не означає причину.

Повідомлення з часом: запит до ресурсу й відповідь (заголовок Lamport-Time) і ключ /clocks/<роль> в etcd (role.py).
"""

import threading

HEADER = "Lamport-Time"


class LamportClock:
    def __init__(self) -> None:
        self._time = 0
        self._lock = threading.Lock()  # журнал пише й потік продовження оренди

    def tick(self) -> int:
        with self._lock:
            self._time += 1
            return self._time

    def receive(self, sent: int) -> int:
        with self._lock:
            self._time = max(self._time, sent) + 1
            return self._time


CLOCK = LamportClock()
