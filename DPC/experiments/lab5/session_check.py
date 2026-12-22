"""Сеанси прийому: власний стан із тайм-аутом (DPC Д5.2), spark/jobs/sessions.py.

Сеанс - прибуття до лікаря з паузами, меншими за 15 хв; завершується, коли watermark (допуск 10 хв) пройшов останнє
прибуття + 15 хв. Дослід на наборі late (10 % подій запізнюються на 1-5 хв, тобто приходять не по порядку):
  1. подія-місток: до doc-x приходять 12:00, 12:20 (два сеанси), а потім із запізненням 12:14 - стан зливає їх в один;
  2. процес убито (SIGKILL) посеред потоку: стан відновлено з checkpoint, відкриті сеанси продовжуються;
  3. тайм-аут: doc-x більше не має подій, і сеанс видано лише завдяки watermark від інших лікарів;
  4. підсумок = розрахунку без Spark; стан наприкінці порожній (лишається тільки tick).
Із кореня проєкту:  python DPC/experiments/lab5/session_check.py   (~2 хв)
"""

import argparse
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent))
import lab5common as c  # noqa: E402

WATERMARK, GAP = 10, 15
check = c.Checks()


def cells(items: list[dict]) -> dict:
    return {(s["doctor_id"], s["session_start"]): (s["session_end"], s["arrivals"], s["late_arrivals"]) for s in items}


def bridge(events: list[dict]) -> list[dict]:
    """Події doc-x: 12:14 доставлено після 12:20, у межах допуску watermark."""
    day = events[0]["event_time"][:10]
    out = list(events)
    for i, (moment, after) in enumerate((("12:00", "12:00"), ("12:20", "12:20"), ("12:14", "12:21"))):
        e = {"event_id": f"x-{i}", "visit_id": f"v-x-{i}", "doctor_id": "doc-x", "late_min": 5,
             "event_time": f"{day}T{moment}:00.000Z"}
        at = max(j for j, o in enumerate(out) if o["event_time"] <= f"{day}T{after}:00.000Z" and o["doctor_id"] != "tick") + 1
        out.insert(at, e)
    return out


def main() -> int:
    c.utf8_stdout()
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", default="DPC/results/lab5/session")
    args = ap.parse_args()
    events = bridge(c.generate("late"))
    cut = next(i for i, e in enumerate(events) if e["event_id"] == "x-1") + 1  # відмова між 12:20 і містком 12:14
    name = c.new_name("session")
    c.create_topic(name)
    env = c.stream_env(name, name, WATERMARK, max_offsets=150, STREAM_PROFILE="session", SESSION_GAP_MINUTES=str(GAP))
    try:
        c.start_stream(env)
        feed = c.Feed(name)
        feed.send(events[:cut])
        c.wait_watermark(name, c.minus_minutes(max(e["event_time"] for e in events[:cut]), WATERMARK))
        half = c.sessions(name)
        open_before = [s for s in half["sessions"] if s["doctor_id"] == "doc-x"]
        c.compose("kill", "stream")
        feed.send(events[cut:])  # до запуску: без нових даних відновлений процес не виконує мікропакетів
        c.start_stream(env, recreate=False)
        c.wait_watermark(name, c.minus_minutes(c.max_time(events), WATERMARK))
        c.wait_until(lambda: (p := c.progress(name)) and p[-1]["input_rows"] == 0, 60, "no-data batch")
        panel, ref = c.sessions(name), c.sessions(name, "/batch")
        progress = c.progress(name)
    finally:
        c.restore_main()

    got, want = cells(panel["sessions"]), cells(ref["sessions"])
    x = [s for s in panel["sessions"] if s["doctor_id"] == "doc-x"]
    check("подія-місток 12:14 злила два відкриті сеанси в один 12:00-12:20, хоча процес між ними вбито",
          not open_before and len(x) == 1 and x[0]["arrivals"] == 3
          and (x[0]["session_start"][11:16], x[0]["session_end"][11:16]) == ("12:00", "12:20"),
          {"finalized_before_kill": open_before, "session": x, "starts": panel["starts"]})
    check("сеанси = розрахунку без Spark (лікар, початок): кінець, прибуття, запізнення",
          got == want and len(got) > 20 and panel["starts"] == 2,
          {"sessions": len(got), "batch": ref["stats"], "compare": c.diff(got, want)})
    counted = sum(s["arrivals"] for s in panel["sessions"])
    check("кожну подію враховано рівно один раз", counted == ref["stats"]["counted"],
          {"arrivals": counted, "events": ref["stats"]["counted"], "dropped_by_watermark": sum(p["dropped_by_watermark"] for p in progress)})
    states = [next((v for k, v in p["state_rows"].items() if "PandasWithState" in k), None) for p in progress]
    check("тайм-аут прибрав стан: наприкінці - щонайбільше ключ tick", states[-1] is not None and states[-1] <= 1 < max(states),
          {"keys_max": max(s or 0 for s in states), "keys_last": states[-1], "operators": list(progress[-1]["state_rows"])})
    return check.finish(args.out, query=name, gap_minutes=GAP, watermark_minutes=WATERMARK, sessions=len(got),
                        signals=sum(s["late_arrivals"] > 3 for s in panel["sessions"]))


if __name__ == "__main__":
    sys.exit(main())
