"""Д2.1 (DPC): моделювання неявок методом Монте-Карло для вибору овербукінгу; еталон — біноміальна формула.

День лікаря має `capacity` слотів. Записали `k ≥ capacity` пацієнтів, кожен приходить незалежно з
імовірністю p = 1 − no_show. Кількість тих, хто прийшов, S_k ~ Bin(k, p). Для кожного k від capacity до
capacity + max_extra шукаємо:
  P(S_k > capacity)        — ризик, що комусь не вистачить слоту;
  E[(S_k − capacity)+]     — скільки пацієнтів у середньому доведеться переносити;
  E[(capacity − S_k)+]     — скільки слотів у середньому простоює.
Рекомендований овербукінг — найбільше k, за якого ризик не перевищує `risk`.

Паралелізм: вибірки діляться на блоки по BLOCK; блок b має власний генератор із зерном (seed, b), тож
результат залежить лише від seed і n, а не від кількості процесів. Частина бере суцільний діапазон
блоків і повертає цілі лічильники; батьківський процес додає їх наприкінці. Одна вибірка моделює всі k
одночасно (спільні випадкові числа): перші capacity пацієнтів, потім по одному додатковому.
"""

import math
import random
import time

BLOCK = 10_000


def block_rng(seed: int, block: int) -> random.Random:
    return random.Random(seed * 1_000_003 + block)


def simulate_blocks(capacity: int, extra: int, p: float, n: int, seed: int, b_lo: int, b_hi: int, out) -> None:
    """Тіло процесу: блоки [b_lo, b_hi) з n вибірок; лічильники для k = capacity … capacity + extra."""
    t_ready = time.perf_counter()
    over = [0] * (extra + 1)
    bumped = [0] * (extra + 1)
    idle = [0] * (extra + 1)
    samples = 0
    for b in range(b_lo, b_hi):
        r = block_rng(seed, b).random
        for _ in range(min(BLOCK, n - b * BLOCK)):
            s = 0
            for _ in range(capacity):
                if r() < p:
                    s += 1
            for e in range(extra + 1):
                if e:
                    if r() < p:
                        s += 1
                if s > capacity:
                    over[e] += 1
                    bumped[e] += s - capacity
                else:
                    idle[e] += capacity - s
            samples += 1
    out.put({"b_lo": b_lo, "b_hi": b_hi, "samples": samples, "over": over, "bumped": bumped, "idle": idle,
             "t_ready": t_ready, "t_done": time.perf_counter()})


def exact(capacity: int, k: int, p: float) -> dict[str, float]:
    """Біноміальна формула: P(S = s) = C(k, s)·p^s·(1 − p)^(k − s)."""
    pmf = [math.comb(k, s) * p ** s * (1 - p) ** (k - s) for s in range(k + 1)]
    return {"p_overflow": math.fsum(pmf[capacity + 1:]),
            "expected_bumped": math.fsum((s - capacity) * pmf[s] for s in range(capacity + 1, k + 1)),
            "expected_idle": math.fsum((capacity - s) * pmf[s] for s in range(min(capacity, k) + 1))}
