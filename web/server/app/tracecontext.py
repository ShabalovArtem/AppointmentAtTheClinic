"""Д1.4: перевірка заголовка traceparent (W3C Trace Context) - чиста функція без залежностей.

    00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01
    версія - trace-id (32 hex) - parent-id (16 hex) - прапорці

Неправильний заголовок - це не помилка запиту: його ігнорують, а в журналі просто немає trace_id. Так чужі дані
не потрапляють у журнал під виглядом ідентифікатора траси.
"""

import re

_TRACEPARENT = re.compile(r"([0-9a-f]{2})-([0-9a-f]{32})-([0-9a-f]{16})-([0-9a-f]{2})(-.*)?")


def trace_id(headers: list[str]) -> str | None:
    """trace-id з єдиного правильного заголовка traceparent, інакше None."""
    if len(headers) != 1:
        return None
    match = _TRACEPARENT.fullmatch(headers[0])
    if match is None:
        return None
    version, trace, parent, _flags, rest = match.groups()
    if version == "ff" or (version == "00" and rest is not None):
        return None  # ff заборонено; продовження після прапорців дозволено лише майбутнім версіям
    if set(trace) == {"0"} or set(parent) == {"0"}:
        return None
    return trace
