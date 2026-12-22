"""Другий профіль вікна (DPC Д5.1): ковзне вікно 30 хв із кроком 10 хв поруч із фіксованим.

Навіщо: сигнал «понад 3 запізнення за 30 хв» у фіксованому вікні залежить від того, як сплеск ліг на межу. Дослід
додає до набору генератора сплеск: 4 прибуття із запізненням до doc-edge за 6 хв, по два з обох боків межі 11:00.
Очікування: у фіксованих вікнах 10:30 і 11:00 - по 2, сигналу немає; ковзні вікна 10:40 і 10:50 містять усі 4 -
сигнал є. Кожна подія входить у 30 / 10 = 3 вікна, тож сума прибуттів утричі більша, а вікон і стану - близько втричі.

Набір - duplicates (дублі доставки), усунення ввімкнене; обидва профілі порівнюються з пакетним розрахунком.
Із кореня проєкту:  python DPC/experiments/lab5/sliding_check.py   (~2 хв)
"""

import argparse
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent))
import lab5common as c  # noqa: E402

WATERMARK, SLIDE, WINDOW = 10, 10, 30
PROFILES = {"tumbling": {}, "sliding": {"STREAM_PROFILE": "sliding", "SLIDE_MINUTES": str(SLIDE)}}
check = c.Checks()


def with_burst(events: list[dict]) -> list[dict]:
    day = events[0]["event_time"][:10]
    burst = [{"event_id": f"edge-{i}", "visit_id": f"v-edge-{i}", "doctor_id": "doc-edge", "late_min": 12,
              "event_time": f"{day}T{t}.000Z"} for i, t in enumerate(("10:57:00", "10:59:00", "11:01:00", "11:03:00"))]
    at = next(i for i, e in enumerate(events) if e["event_time"] >= burst[-1]["event_time"])
    return [*events[:at], *burst, *events[at:]]


def run(profile: str, events: list[dict]) -> dict:
    name = c.new_name(profile)
    c.create_topic(name)
    c.start_stream(c.stream_env(name, name, WATERMARK, **PROFILES[profile]))
    c.Feed(name).send(events)
    c.wait_watermark(name, c.minus_minutes(c.max_time(events), WATERMARK))
    panel, ref = c.panel(name), c.batch(name)
    state = [sum(p["state_rows"].values()) for p in c.progress(name)]
    return {"query": name, "panel": panel, "batch": ref, "compare": c.diff(c.cells(panel["windows"]), c.cells(ref["windows"])),
            "state_rows_max": max(state)}


def main() -> int:
    c.utf8_stdout()
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", default="DPC/results/lab5/sliding")
    args = ap.parse_args()
    events = with_burst(c.generate("duplicates"))
    distinct = {e["event_id"] for e in events if e["doctor_id"] != "tick"}
    try:
        runs = {p: run(p, events) for p in PROFILES}
    finally:
        c.restore_main()

    summary = {}
    for name, r in runs.items():
        windows = r["panel"]["windows"]
        summary[name] = {"query": r["query"], "windows": len(windows), "arrivals_sum": sum(w["arrivals"] for w in windows),
                         "signals": sum(w["delay_signal"] for w in windows), "state_rows_max": r["state_rows_max"],
                         "edge": [(w["window_start"][11:16], w["late_arrivals"], w["delay_signal"]) for w in windows
                                  if w["doctor_id"] == "doc-edge"], "compare": r["compare"]}
    fixed, sliding = summary["tumbling"], summary["sliding"]
    check("обидва профілі дорівнюють пакетному розрахунку за ключем (лікар, вікно)",
          all(s["compare"]["equal"] and s["windows"] for s in summary.values()), summary)
    check("кожна подія - в одному фіксованому і в трьох ковзних вікнах",
          fixed["arrivals_sum"] == len(distinct) and sliding["arrivals_sum"] == len(distinct) * WINDOW // SLIDE,
          {"events": len(distinct), "tumbling": fixed["arrivals_sum"], "sliding": sliding["arrivals_sum"]})
    check("сплеск на межі: фіксовані вікна мовчать, ковзні дають сигнал",
          not any(s for *_, s in fixed["edge"]) and [t for t, _, s in sliding["edge"] if s] == ["10:40", "10:50"],
          {"tumbling": fixed["edge"], "sliding": sliding["edge"]})
    status, data = c.call("GET", f"/v1/panel/sessions?query={sliding['query']}")
    check("сеанси вікнового запиту - 409 other-profile", status == 409, {"status": status, "type": data.get("type")})
    return check.finish(args.out, window_minutes=WINDOW, slide_minutes=SLIDE, summary=summary)


if __name__ == "__main__":
    sys.exit(main())
