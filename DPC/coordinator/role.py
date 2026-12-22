"""Роль-одинак через оренду etcd (О6.1): захоплення, продовження, втрата, передача.

Захоплення - одна транзакція etcd: якщо ключа ролі немає (version == 0), створити його з орендою TTL.
Покоління (fencing token) - create_revision цього ключа: кожне нове захоплення створює ключ заново, тож воно
строго зростає від власника до власника. Не mod_revision, не version і не час: лекція 14, розд. 4.2.

Та сама транзакція пише в /clocks/<роль> час Лемпорта нового власника (Д6.2) за умови, що ключ не змінився від
читання: час у ньому лише зростає, тож захоплення пізнішого власника завжди має більший час, ніж попереднього.

Оренду продовжує окремий потік кожну третину TTL. Якщо продовження повертає TTL 0 (оренда сплила) або
не вдається довше за TTL, роль втрачено, і цикл запису зупиняється. Це лише оптимізація: після паузи процес
продовжує з тієї інструкції, де став, і не знає, що оренда сплила. Захищає ресурс, а не ця перевірка.
"""

import threading
import time
from dataclasses import dataclass

from clock import CLOCK
from etcd import Etcd, b64
from log import log


@dataclass(frozen=True)
class Grant:
    lease: str
    generation: int  # create_revision ключа ролі
    acquired_at: float  # time.monotonic()


class Role:
    def __init__(self, client: Etcd, key: str, owner: str, ttl_s: int, stop: threading.Event) -> None:
        self.client = client
        self.key = key
        self.clock_key = key.replace("/roles/", "/clocks/", 1)
        self.owner = owner
        self.ttl_s = ttl_s
        self.stop = stop
        self.grant: Grant | None = None
        self._deadline = 0.0  # монотонний час, до якого оренда точно жива за оцінкою цього процесу
        self._lock = threading.Lock()

    # стан

    def holding(self) -> Grant | None:
        """Поточне право, якщо за локальною оцінкою оренда ще жива. Інакше право втрачено остаточно: оренда
        відкликається, щоб запізніле продовження не залишило ключ ролі процесу, який уже не працює з роллю."""
        with self._lock:
            if self.grant is None or time.monotonic() < self._deadline:
                return self.grant
        self.lose("local lease estimate expired", revoke=True)
        return None

    def lose(self, reason: str, revoke: bool = False) -> None:
        with self._lock:
            grant, self.grant = self.grant, None
        if grant is None:
            return
        log("role.lost", reason=reason, generation=grant.generation, lease=grant.lease,
            held_s=round(time.monotonic() - grant.acquired_at, 3))
        if revoke:
            self._revoke(grant.lease)

    def release(self) -> None:
        """Штатне завершення: відкликана оренда видаляє ключ одразу, наступник не чекає TTL."""
        with self._lock:
            grant, self.grant = self.grant, None
        if grant:
            self._revoke(grant.lease)
            log("role.released", generation=grant.generation)

    # захоплення

    def try_acquire(self) -> tuple[Grant | None, int]:
        """(право або None, ревізія etcd, з якої стежити за ключем)."""
        known = self.client.get(self.clock_key)
        if known:
            CLOCK.receive(int(known["value"]))
        lease = self.client.grant(self.ttl_s)
        sent = time.monotonic()
        try:
            reply = self.client.txn(
                compare=[{"key": b64(self.key), "target": "VERSION", "result": "EQUAL", "version": "0"},
                         {"key": b64(self.clock_key), "target": "MOD", "result": "EQUAL",
                          "mod_revision": str(known["mod_revision"] if known else 0)}],
                success=[{"request_put": {"key": b64(self.key), "value": b64(self.owner), "lease": lease}},
                         {"request_put": {"key": b64(self.clock_key), "value": b64(str(CLOCK.tick()))}}],
                failure=[{"request_range": {"key": b64(self.key)}}],
            )
        except OSError:
            return self._after_lost_reply(lease, sent), 0

        revision = int(reply["header"]["revision"])
        if not reply.get("succeeded"):
            self._revoke(lease)
            if not reply["responses"][0]["response_range"].get("kvs"):  # роль уже вільна, змінився лише ключ часу
                return self.try_acquire()
            return None, revision + 1  # ключ має інший власник
        # ревізія успішної транзакції = create_revision створеного нею ключа
        return self._take(lease, revision, sent), revision + 1

    def _after_lost_reply(self, lease: str, sent: float) -> Grant | None:
        """Відповідь на транзакцію загубилася: перечитати ключ і порівняти власника й оренду зі своїми."""
        try:
            kv = self.client.get(self.key)
        except OSError:
            kv = None
        if kv and kv["value"] == self.owner and str(kv["lease"]) == str(lease):
            return self._take(lease, kv["create_revision"], sent)
        self._revoke(lease)
        return None

    def _take(self, lease: str, generation: int, sent: float) -> Grant:
        grant = Grant(lease, generation, time.monotonic())
        with self._lock:
            self.grant = grant
            self._deadline = sent + self.ttl_s  # відлік від надсилання: годинник лідера etcd почав раніше
        threading.Thread(target=self._keepalive, args=(grant,), name="keepalive", daemon=True).start()
        return grant

    def wait_vacancy(self, start_revision: int) -> None:
        """Чекає видалення ключа ролі (оренда власника сплила або відкликана), не довше за TTL."""
        try:
            for event in self.client.watch(self.key, timeout_s=self.ttl_s, start_revision=start_revision or None):
                if event["type"] == "DELETE" or self.stop.is_set():
                    return
        except (OSError, ValueError):  # тайм-аут спостереження або etcd недоступний: наступна спроба захоплення
            self.stop.wait(0.2)

    # ------------------------------------------------------------------------------- продовження

    def _keepalive(self, grant: Grant) -> None:
        period = self.ttl_s / 3
        while not self.stop.wait(period):
            with self._lock:
                if self.grant is not grant:
                    return
            sent = time.monotonic()
            try:
                ttl = self.client.keepalive(grant.lease)
            except (OSError, ValueError) as exc:
                if time.monotonic() >= self._deadline:
                    self.lose(f"keepalive failed for longer than TTL: {type(exc).__name__}", revoke=True)
                    return
                continue
            if ttl <= 0:
                self.lose("lease expired")
                return
            with self._lock:
                if self.grant is grant:
                    self._deadline = sent + ttl

    def _revoke(self, lease: str) -> None:
        try:
            self.client.revoke(lease)
        except OSError:
            pass  # оренда сплине сама
