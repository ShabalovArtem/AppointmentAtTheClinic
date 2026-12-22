"""Запуск api з коректним завершенням (Д1.4): `python -m app.serve`.

uvicorn за SIGTERM одразу закриває слухача, і новий клієнт бачить обрив з'єднання замість відповіді. Тут порядок інший:

  1. SIGTERM -> booking.drain(): нові запити на запис отримують 503 з Retry-After, стан прийнятих можна читати;
  2. черга й обробники доводять усе прийняте до кінцевого стану (межа DRAIN_TIMEOUT_S);
  3. слухача закрито, розпочаті HTTP-запити завершено, lifespan зупиняє обробників і закриває пул бази.

Повторний сигнал завершує процес без очікування черги.
"""

import asyncio
import signal
from types import FrameType

import uvicorn

from . import booking
from .jsonlog import log


class DrainingServer(uvicorn.Server):
    _draining = False
    _drain_task: asyncio.Task[None] | None = None

    def handle_exit(self, sig: int, frame: FrameType | None) -> None:
        log("process.force_exit" if self._draining else "process.draining", signal=signal.Signals(sig).name)
        if self._draining:
            self.should_exit = True
        self._draining = True

    async def on_tick(self, counter: int) -> bool:
        if self._draining and self._drain_task is None:
            self._drain_task = asyncio.create_task(booking.drain())
        if self._drain_task is not None and self._drain_task.done():
            self.should_exit = True
        return await super().on_tick(counter)


def main() -> None:
    DrainingServer(uvicorn.Config("app.main:app", host="0.0.0.0", port=8000, access_log=False, lifespan="on")).run()


if __name__ == "__main__":
    main()
