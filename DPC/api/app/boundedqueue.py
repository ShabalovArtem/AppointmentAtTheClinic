"""Д1.3: власна обмежена черга на м'ютексі й умовних змінних. Лише стандартна бібліотека.

Один м'ютекс захищає весь стан, дві умовні змінні на ньому дають дві причини чекати: «з'явилася робота»
(обробники) і «усе оброблено» (завершення сервісу). wait() атомарно відпускає м'ютекс і засинає, тож порожня
черга не витрачає процесор, а сигнал між перевіркою й засинанням не губиться.

Умову перевіряє `while`, а не `if`: поки розбуджений потік знову бере м'ютекс, роботу міг забрати інший.
Виробник ніколи не чекає місця: повна черга - одразу QueueFull, тобто 429 (О1.2). М'ютекс тримається лише на час
кількох дій із deque, тому put_nowait() можна викликати й із циклу подій.
"""

import threading
import time
from asyncio import QueueFull
from collections import deque


class QueueClosed(Exception):
    """Чергу закрито й спорожнено: обробник завершується."""


class BoundedQueue[T]:
    def __init__(self, maxsize: int) -> None:
        if maxsize < 1:
            raise ValueError("maxsize must be positive")
        self._maxsize = maxsize
        self._items: deque[T] = deque()
        self._unfinished = 0  # у черзі або в обробленні
        self._closed = False
        mutex = threading.Lock()
        self._mutex = mutex
        self._not_empty = threading.Condition(mutex)
        self._all_done = threading.Condition(mutex)

    def qsize(self) -> int:
        with self._mutex:
            return len(self._items)

    def full(self) -> bool:
        return self.qsize() >= self._maxsize

    def put_nowait(self, item: T) -> None:
        with self._mutex:
            if self._closed:
                raise QueueClosed
            if len(self._items) >= self._maxsize:
                raise QueueFull
            self._items.append(item)
            self._unfinished += 1
            self._not_empty.notify()  # одна робота - один обробник

    def get(self) -> T:
        """Чекає роботу; QueueClosed - коли чергу закрито й роботи не лишилося."""
        with self._mutex:
            while not self._items:
                if self._closed:
                    raise QueueClosed
                self._not_empty.wait()
            return self._items.popleft()

    def task_done(self) -> None:
        with self._mutex:
            if self._unfinished == 0:
                raise ValueError("task_done() called too many times")
            self._unfinished -= 1
            if self._unfinished == 0:
                self._all_done.notify_all()

    def join(self, timeout: float) -> None:
        """Чекає, доки все прийняте оброблено; TimeoutError - якщо не встигли."""
        deadline = time.monotonic() + timeout
        with self._mutex:
            while self._unfinished:
                left = deadline - time.monotonic()
                if left <= 0:
                    raise TimeoutError
                self._all_done.wait(left)

    def close(self) -> None:
        with self._mutex:
            self._closed = True
            self._not_empty.notify_all()  # прокидаються всі, інакше частина обробників спала б вічно
