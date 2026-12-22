"""Сеанси прийому з власним станом і тайм-аутом (DPC Д5.2): applyInPandasWithState.

Сеанс - прибуття до одного лікаря з паузами, меншими за GAP. Стан ключа - незавершені сеанси
[початок, останнє прибуття, прибуттів, із запізненням] у мс. Кількох сеансів вистачає одного стану, але одного сеансу
замало: події надходять не по порядку, і подія між двома відкритими сеансами їх зливає.

Сеанс завершено, коли watermark ≥ останнє прибуття + GAP: жодна подія, яку Spark ще пропустить, до нього не належить.
Тайм-аут за часом ПОДІЙ будить ключ, для якого нових подій немає; коли стан порожній, його видалено.
"""

import json
from collections.abc import Callable, Iterator

import pandas as pd
from pyspark.sql.streaming.state import GroupState

Session = list[int]  # [start_ms, last_ms, arrivals, late_arrivals]

OUTPUT = "doctor_id string, session_start timestamp, session_end timestamp, arrivals long, late_arrivals long"
STATE = "sessions string"  # JSON: масив масивів у схемі стану Spark 4.2 не відтворює (KeyError elementType)


def merge(sessions: list[Session], gap_ms: int) -> list[Session]:
    """Зливає сеанси, між якими пауза менша за gap_ms."""
    out: list[Session] = []
    for s in sorted(sessions):
        if out and s[0] - out[-1][1] < gap_ms:
            last = out[-1]
            out[-1] = [last[0], max(last[1], s[1]), last[2] + s[2], last[3] + s[3]]
        else:
            out.append(s)
    return out


def split(sessions: list[Session], gap_ms: int, watermark_ms: int) -> tuple[list[Session], list[Session]]:
    """(завершені, відкриті)."""
    done = [s for s in sessions if s[1] + gap_ms <= watermark_ms]
    return done, [s for s in sessions if s[1] + gap_ms > watermark_ms]


def session_function(gap_minutes: int) -> Callable[..., Iterator[pd.DataFrame]]:
    gap_ms = gap_minutes * 60_000

    def update(key: tuple[str], frames: Iterator[pd.DataFrame], state: GroupState) -> Iterator[pd.DataFrame]:
        sessions: list[Session] = json.loads(state.get[0]) if state.exists else []
        if not state.hasTimedOut:
            for frame in frames:
                sessions += [[int(ms), int(ms), 1, int(late > 0)] for ms, late in zip(frame["event_ms"], frame["late_min"])]
                sessions = merge(sessions, gap_ms)
        done, still_open = split(sessions, gap_ms, state.getCurrentWatermarkMs())
        if still_open:
            state.update((json.dumps(still_open),))
            state.setTimeoutTimestamp(min(s[1] for s in still_open) + gap_ms)
        else:
            state.remove()
        if done:
            yield pd.DataFrame({
                "doctor_id": [key[0]] * len(done),
                "session_start": pd.to_datetime([s[0] for s in done], unit="ms", utc=True),
                "session_end": pd.to_datetime([s[1] for s in done], unit="ms", utc=True),
                "arrivals": [s[2] for s in done],
                "late_arrivals": [s[3] for s in done],
            })

    return update
