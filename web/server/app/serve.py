"""Запуск HTTP-процесу з коректним завершенням (О6.3): `python -m app.serve` (app-a, app-b); шлюз - app.gateway.

uvicorn за SIGTERM одразу закриває слухача. Тут між сигналом і цим моментом є фаза «drain»:

  1. сигнал -> lifecycle.start_draining(): /ready = 503, журнал process.draining;
  2. drain() процесу: API лише чекає DRAIN_DELAY_S і далі обслуговує запити (балансувальник і сценарій оновлення
     встигають побачити 503); шлюз поступово закриває з'єднання кодом 1012 і не приймає нових;
  3. штатне завершення uvicorn: слухач закрито - нові з'єднання отримують відмову (nginx передає запит іншому
     екземпляру, бо запит ще не надіслано), розпочаті запити завершуються в межах SHUTDOWN_TIMEOUT_S,
     далі - скасування; потім lifespan закриває пул бази.

Повторний сигнал під час drain завершує процес без очікування drain().
Форма CMD у Dockerfile - масив: сигнал отримує сам Python, а не оболонка.
"""

import asyncio
import signal
import time
from collections.abc import Awaitable, Callable
from types import FrameType

import uvicorn

from . import config
from . import lifecycle
from .jsonlog import log

Drain = Callable[[], Awaitable[None]]


async def wait_delay() -> None:
    await asyncio.sleep(config.DRAIN_DELAY_S)


class DrainingServer(uvicorn.Server):
    def __init__(self, config_: uvicorn.Config, drain: Drain) -> None:
        super().__init__(config_)
        self.drain = drain
        self.drain_task: asyncio.Task[None] | None = None
        self.drain_cap_s = config.DRAIN_DELAY_S + config.GATEWAY_DRAIN_S + 5  # drain() не тримає процес вічно

    def handle_exit(self, sig: int, frame: FrameType | None) -> None:
        if lifecycle.start_draining():
            log("process.draining", signal=signal.Signals(sig).name, drain_delay_s=config.DRAIN_DELAY_S)
            return
        log("process.force_exit", signal=signal.Signals(sig).name)
        self.should_exit = True  # другий сигнал - без очікування drain()

    async def on_tick(self, counter: int) -> bool:
        if lifecycle.is_draining() and not self.should_exit:
            if self.drain_task is None:
                self.drain_task = asyncio.create_task(self.drain())
            if self.drain_task.done() or lifecycle.draining_for() > self.drain_cap_s:
                log("process.stop_accepting", drained_s=round(lifecycle.draining_for(), 2),
                    open_connections=len(self.server_state.connections))
                self.should_exit = True
        return await super().on_tick(counter)

    async def shutdown(self, sockets: list | None = None) -> None:
        # запити, відповідь на які ще не завершено в момент закриття слухача
        self._busy_at_close = sum(1 for c in self.server_state.connections if getattr(c, "cycle", None) is not None
                                  and not getattr(c.cycle, "response_complete", True))
        self._closed_at = time.monotonic()
        await super().shutdown(sockets)

    async def _wait_tasks_to_complete(self) -> None:
        """Розпочаті запити (межа - timeout_graceful_shutdown); після нього uvicorn зупиняє lifespan."""
        while self.server_state.connections and not self.force_exit:
            await asyncio.sleep(0.05)
        log("process.inflight_done", busy_at_close=self._busy_at_close,
            waited_s=round(time.monotonic() - self._closed_at, 2))
        await super()._wait_tasks_to_complete()


def run(app: str | object, drain: Drain = wait_delay) -> None:
    server = DrainingServer(
        uvicorn.Config(app, host="0.0.0.0", port=8000, access_log=False, lifespan="on",
                       timeout_graceful_shutdown=int(config.SHUTDOWN_TIMEOUT_S),
                       # прикладний heartbeat шлюзу (Д5.5) замість протокольних ping-кадрів
                       ws_ping_interval=None, ws_ping_timeout=None),
        drain,
    )
    server.run()


if __name__ == "__main__":
    run("app.main:app")
