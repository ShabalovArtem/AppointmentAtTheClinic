"""Перевірка лінеаризовності історії одного регістра (DPC Д6.1): пошук Вінга-Гонга з відсіканням Лоу (WGL).

Операція - інтервал [start, end] виклику; end = None - відповіді не було: операція могла виконатися будь-коли після
start або не виконатися зовсім. Історія лінеаризовна, якщо кожній операції можна дати точку всередині її інтервалу так,
що послідовне виконання в порядку точок пояснює всі відповіді.

Пошук: наступною може стати лише операція, що почалася до найранішого завершення ще не розставлених. Стан пошуку -
(множина розставлених, значення регістра); повторно той самий стан не досліджується.
"""

import sys
from collections.abc import Iterable
from dataclasses import dataclass
from math import inf
from typing import Any


@dataclass(frozen=True)
class Op:
    kind: str  # write | read | cas
    start: float
    end: float | None
    value: Any  # write: що записано; read: що прочитано; cas: нове значення
    expected: Any = None  # cas: очікуване старе
    ok: bool | None = True  # cas: чи вдалося; None - невідомо (end = None)
    client: str = ""


_REFUSED = object()


def apply(op: Op, state: Any) -> Any:
    """Новий стан регістра або _REFUSED, якщо відповідь op у стані state неможлива."""
    if op.kind == "write":
        return op.value
    if op.kind == "read":
        return state if state == op.value else _REFUSED
    if op.ok is None:
        return op.value if state == op.expected else state
    if op.ok:
        return op.value if state == op.expected else _REFUSED
    return state if state != op.expected else _REFUSED


def linearize(history: Iterable[Op], initial: Any = None) -> list[Op] | None:
    """Порядок, що пояснює історію, або None.

    Спершу пошук без записів невідомого результату, яких ніхто не побачив: «не виконалися» - дозволене пояснення, а
    кожен такий запис подвоює простір пошуку. Невдача ще нічого не означає (побачити його міг CAS, якому відмовлено),
    тож далі - пошук за повною історією. Читання без відповіді нічого не стверджує.
    """
    ops = sorted((o for o in history if not (o.kind == "read" and o.end is None)), key=lambda o: o.start)
    seen = {o.value for o in ops if o.kind == "read"} | {o.expected for o in ops if o.kind == "cas" and o.ok}
    likely = [o for o in ops if o.end is not None or o.value in seen]
    order = _search(likely, initial)
    return order if order is not None or len(likely) == len(ops) else _search(ops, initial)


def _search(ops: list[Op], initial: Any) -> list[Op] | None:
    ends = [o.end if o.end is not None else inf for o in ops]
    required = sum(1 << i for i, o in enumerate(ops) if o.end is not None)
    seen: set[tuple[int, Any]] = set()
    order: list[int] = []

    def candidates(done: int) -> list[int]:
        out, limit = [], inf
        for i, op in enumerate(ops):
            if done >> i & 1:
                continue
            if op.start > limit:
                break  # впорядковано за start: далі - лише пізніші
            out.append(i)
            limit = min(limit, ends[i])
        return sorted((i for i in out if ops[i].start <= limit), key=lambda i: ends[i])  # невідомі - останніми

    stack: list[tuple[int, Any, list[int]]] = [(0, initial, candidates(0))]
    while stack:
        done, state, todo = stack[-1]
        if done & required == required:
            return [ops[i] for i in order]
        if not todo:
            stack.pop()
            if order:
                order.pop()
            continue
        i = todo.pop(0)
        after = apply(ops[i], state)
        step = (done | 1 << i, after)
        if after is _REFUSED or step in seen:
            continue
        seen.add(step)
        order.append(i)
        stack.append((*step, candidates(step[0])))
    return None


def counterexample(history: Iterable[Op], initial: Any = None) -> list[Op]:
    """Частина нелінеаризовної історії, з якої вже нічого не вилучити. Запис лишається, доки хтось бачить його значення:
    інакше суперечність створило б саме вилучення."""
    ops = sorted(history, key=lambda o: o.start)
    # перший момент, у який префікс завершених операцій уже суперечливий
    finished = sorted((o.end for o in ops if o.end is not None))
    low, high = 0, len(finished) - 1
    while low < high:
        mid = (low + high) // 2
        if linearize(_prefix(ops, finished[mid]), initial) is None:
            high = mid
        else:
            low = mid + 1
    core = _prefix(ops, finished[low])
    changed = True
    while changed:
        changed = False
        for op in sorted(core, key=lambda o: o.kind != "read"):  # спершу читання: вони тримають записи
            smaller = [o for o in core if o is not op]
            observed = {o.value for o in smaller if o.kind == "read"} | {o.expected for o in smaller if o.kind == "cas"}
            if (op.kind == "read" or op.value not in observed) and linearize(smaller, initial) is None:
                core, changed = smaller, True
    return core


def _prefix(ops: list[Op], until: float) -> list[Op]:
    """Історія, як її бачив спостерігач у момент until: пізніші відповіді ще невідомі."""
    out = []
    for o in ops:
        if o.start > until:
            continue
        pending = o.end is None or o.end > until
        out.append(Op(o.kind, o.start, None, o.value, o.expected, None if o.kind == "cas" else o.ok, o.client) if pending else o)
    return out


def self_test() -> None:
    w, r = (lambda v, s, e: Op("write", s, e, v)), (lambda v, s, e: Op("read", s, e, v))
    cases = {
        "читання під час запису бачить старе, після - нове": ([w(1, 1, 4), r(0, 2, 3), r(1, 5, 6)], True),
        "після завершеного запису прочитано старе": ([w(1, 1, 2), r(0, 3, 4)], False),
        "нове, а потім старе (new-old inversion)": ([w(1, 1, 10), r(1, 2, 3), r(0, 4, 5)], False),
        "запис без відповіді міг виконатися": ([w(1, 1, None), r(0, 2, 3), r(1, 4, 5)], True),
        "два CAS з того самого значення": ([Op("cas", 1, 3, 1, 0), Op("cas", 1, 3, 2, 0)], False),
        "другий CAS відмовлено": ([Op("cas", 1, 3, 1, 0), Op("cas", 2, 4, 2, 0, False)], True),
    }
    for name, (history, expected) in cases.items():
        got = linearize(history, 0) is not None
        if got != expected:
            raise AssertionError(f"{name}: {got}, очікувалося {expected}")


if __name__ == "__main__":
    sys.stdout.reconfigure(encoding="utf-8")
    self_test()
    print("OK")
