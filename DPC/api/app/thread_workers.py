"""Д1.1: друга модель виконання - WORKER_MODEL=threads. Типова модель (asyncio) - booking._worker.

Те саме оброблення, але кожен обробник - потік ОС: чекає роботу у власній черзі (boundedqueue.py, Д1.3), а повільний
виклик і база блокують лише цей потік. Предметне правило спільне: функція бази take_slots() і ті самі запити SQL.

Лічильники Stats належать циклу подій, тому потік змінює їх не сам, а через call_soon_threadsafe.
"""

import asyncio
import threading
import time

import psycopg
from psycopg.rows import dict_row
from psycopg_pool import ConnectionPool

from . import booking, config
from .boundedqueue import BoundedQueue, QueueClosed
from .jsonlog import log


class ThreadWorkers:
    def __init__(self, queue: BoundedQueue[booking.Job], loop: asyncio.AbstractEventLoop) -> None:
        self._queue = queue
        self._loop = loop
        self._pool = ConnectionPool(
            config.DATABASE_URL, min_size=config.POOL_MIN, max_size=config.POOL_SIZE, timeout=config.POOL_TIMEOUT_S,
            kwargs={"row_factory": dict_row, "options": f"-c statement_timeout={config.STATEMENT_TIMEOUT_MS}"}, open=False)
        self._threads = [threading.Thread(target=self._run, args=(n,), name=f"worker-{n}", daemon=True)
                         for n in range(config.WORKERS)]

    def start(self) -> None:
        self._pool.open(wait=False)
        for thread in self._threads:
            thread.start()

    def stop(self) -> None:
        """Блокує: викликати поза циклом подій (asyncio.to_thread)."""
        self._queue.close()
        deadline = time.monotonic() + 5  # спільна межа: після drain потоки вже вільні
        for thread in self._threads:
            thread.join(timeout=max(0.0, deadline - time.monotonic()))
        self._pool.close()

    def _run(self, n: int) -> None:
        while True:
            try:
                job = self._queue.get()
            except QueueClosed:
                return
            try:
                # рядок запиту пише маршрут у циклі подій; потік чекає на його позначку
                asyncio.run_coroutine_threadsafe(job.persisted.wait(), self._loop).result()
                if not job.dropped:
                    self._loop.call_soon_threadsafe(booking.stats.change_busy, 1)
                    try:
                        self._process(job)
                    finally:
                        self._loop.call_soon_threadsafe(booking.stats.change_busy, -1)
            except Exception as exc:  # noqa: BLE001 - обробник не має зупинятися
                log("booking.worker_error", worker=n, error=type(exc).__name__)
            finally:
                self._queue.task_done()

    def _process(self, job: booking.Job) -> None:
        timing = booking.timings.get(job.request_id)
        if timing is not None:
            timing.started = time.monotonic()
        try:
            with self._pool.connection() as conn:
                conn.execute(booking.SET_PROCESSING, (job.request_id,))
            time.sleep(booking.policy_delay_s())  # повільний виклик блокує лише цей потік, поза критичною секцією
            state, reason = self._book(job) if booking.policy_valid(job.patient_id) else ("rejected", "policy-invalid")
            if state != "done":
                self._set_state(job, state, reason)
        except Exception as exc:  # noqa: BLE001 - помилка оброблення -> failed
            log("booking.failed", request_id=job.request_id, error=type(exc).__name__)
            state = "failed"
            try:
                self._set_state(job, state, type(exc).__name__)
            except Exception:  # noqa: BLE001 - база недоступна
                log("booking.state_lost", request_id=job.request_id)
                return
        if timing is not None:
            timing.finished = time.monotonic()
        self._loop.call_soon_threadsafe(booking.mark_finished, job, state)

    def _book(self, job: booking.Job) -> tuple[str, str | None]:
        """Критична секція - та сама транзакція, що в booking._book_locked."""
        try:
            with self._pool.connection() as conn, conn.transaction():
                conn.execute(booking.LOCK_DAY, (job.doctor_day_id,))
                if config.CS_GAP_MS:
                    time.sleep(config.CS_GAP_MS / 1000)
                reason = conn.execute(booking.TAKE_SLOTS, (job.doctor_day_id, job.slots)).fetchone()["reason"]
                if reason is not None:
                    return "rejected", reason
                conn.execute(booking.INSERT_BOOKING,
                             (job.request_id, job.request_id, job.patient_id, job.doctor_day_id, job.slots))
                conn.execute(booking.SET_STATE, ("done", None, job.request_id))
                return "done", None
        except psycopg.errors.UniqueViolation:
            return "rejected", "patient-already-booked"

    def _set_state(self, job: booking.Job, state: str, reason: str | None) -> None:
        with self._pool.connection() as conn:
            conn.execute(booking.SET_STATE, (state, reason, job.request_id))
