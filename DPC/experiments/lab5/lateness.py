"""О5.3: вплив допустимого запізнення - та сама керована послідовність із Δ = 2 і Δ = 10 хв.

Послідовність (одна партиція - порядок у Kafka = порядок подавання):
  - звичайні події: лікарі d-01, d-02, d-03, по одній на хвилину о hh:mm:30, від 08:00 до 10:29 (450 подій);
    подаються хвилина за хвилиною з паузою PACE с - так вимірюється затримка результату;
  - п'ять запізнілих відміток кіоску, кожна - окремий «лікар» late-N, тобто власна клітинка (лікар, вікно):
    наявність клітинки на панелі = подію враховано;
  - tick о 11:00 закриває всі вікна.
Перед кожною запізнілою подією скрипт чекає, доки Spark виконає пакет із watermark = max(подано) − Δ: так
подія завжди оцінюється за тим самим watermark, і результат не залежить від того, як ляг розподіл на пакети.
Умова очікування («усе подане оброблено») однакова для обох Δ.

Очікування до запуску (правило Spark для віконного агрегування: подію відкидає ЗАКРИТЕ вікно, тобто
кінець вікна ≤ watermark; не «час події < watermark»):
  подія  час    подано після  max      Δ=2: wm / вікно           Δ=10: wm / вікно
  L1     08:29  08:33         08:33:30 08:31:30 / [8:00,8:30) закр.  08:23:30 / відкр.
  L2     08:31  08:34         08:34:30 08:32:30 / [8:30,9:00) відкр. 08:24:30 / відкр.  ← час < wm, але враховано
  L3     08:58  09:03         09:03:30 09:01:30 / [8:30,9:00) закр.  08:53:30 / відкр.
  L4     09:05  09:17         09:17:30 09:15:30 / [9:00,9:30) відкр. 09:07:30 / відкр.  ← 12 хв запізнення
  L5     08:10  09:40         09:40:30 закр.                         закр.
  Δ = 2: враховано L2, L4; відкинуто L1, L3, L5 (3 з 5). Δ = 10: враховано L1-L4; відкинуто L5 (1 з 5).
  Затримка фіналізації вікна - Δ хвилин часу подій після його кінця: ≈ 2 і ≈ 10 хв, тобто ≈ 2·PACE і 10·PACE с.
З усуненням дублів (DEDUP=on) перед агрегуванням стоїть ще один оператор зі станом, і він відкидає рядок,
якщо час ПОДІЇ ≤ watermark. Тоді L2 і L4 при Δ = 2 теж відкинуто, а L4 відкинуто навіть при Δ = 10 - це
додаткові прогони dedup=on.

Із кореня проєкту:  python DPC/experiments/lab5/lateness.py
"""

import argparse
import sys
import threading
import time
from datetime import UTC, datetime, timedelta
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent))
import lab5common as c  # noqa: E402

START = datetime(2026, 12, 7, 8, 0, tzinfo=UTC)
MINUTES = 150  # 08:00 … 10:29
DOCTORS = ("d-01", "d-02", "d-03")
LATE = {  # подія: (час події, подано після хвилини)
    "L1": ("08:29:00", "08:33"),
    "L2": ("08:31:00", "08:34"),
    "L3": ("08:58:00", "09:03"),
    "L4": ("09:05:00", "09:17"),
    "L5": ("08:10:00", "09:40"),
}
EXPECTED = {  # (Δ, dedup) → відкинуті
    (2, False): {"L1", "L3", "L5"},
    (10, False): {"L5"},
    (2, True): {"L1", "L2", "L3", "L4", "L5"},
    (10, True): {"L4", "L5"},
}
LATENCY_WINDOWS = ("09:00", "09:30")  # між їхньою останньою подією й фіналізацією немає очікувань перед L*


def at(hhmmss: str) -> datetime:
    h, m, *s = (int(x) for x in hhmmss.split(":"))
    return START.replace(hour=h, minute=m, second=s[0] if s else 0)


def iso(moment: datetime) -> str:
    return moment.isoformat(timespec="milliseconds").replace("+00:00", "Z")


def regular(minute: int) -> list[dict]:
    moment = START + timedelta(minutes=minute, seconds=30)
    return [{"event_id": f"r-{minute:03d}-{d}", "visit_id": f"v-{minute:03d}-{d}", "doctor_id": d,
             "late_min": 5 if (minute + i) % 4 == 0 else 0, "event_time": iso(moment)}
            for i, d in enumerate(DOCTORS)]


def late(name: str) -> dict:
    return {"event_id": name, "visit_id": f"v-{name}", "doctor_id": f"late-{name[1:]}", "late_min": 0,
            "event_time": iso(at(LATE[name][0]))}


class PanelWatch(threading.Thread):
    """Коли кожне вікно вперше з'явилося на панелі (опитування кожні 0,2 с)."""

    def __init__(self, query: str) -> None:
        super().__init__(daemon=True)
        self.query, self.seen, self.stop = query, {}, threading.Event()

    def run(self) -> None:
        while not self.stop.is_set():
            status, data = c.call("GET", f"/v1/panel?query={self.query}", timeout=5)
            now = time.monotonic()
            if status == 200:
                for w in data["windows"]:
                    self.seen.setdefault(w["window_start"], now)
            time.sleep(0.2)


def run(delta: int, dedup: bool, pace: float) -> dict:
    name = c.new_name(f"late{delta}{'d' if dedup else ''}")
    c.create_topic(name)
    c.start_stream(c.stream_env(name, name, delta, dedup))
    feed, watch = c.Feed(name), PanelWatch(name)
    watch.start()
    after = {LATE[k][1]: k for k in LATE}
    sent_at, waits = {}, {}
    for minute in range(MINUTES):
        moment = START + timedelta(minutes=minute)
        sent_at[moment.strftime("%H:%M")] = feed.send(regular(minute))
        if (late_name := after.get(moment.strftime("%H:%M"))) is not None:
            target = iso(moment + timedelta(seconds=30) - timedelta(minutes=delta))
            started = time.monotonic()
            c.wait_watermark(name, target)
            waits[late_name] = round(time.monotonic() - started, 2)
            feed.send([late(late_name)])
        time.sleep(pace)
    feed.send([{"event_id": "tick-11:00", "visit_id": "-", "doctor_id": "tick", "late_min": 0,
                "event_time": iso(at("11:00:00"))}])
    c.wait_watermark(name, iso(at("11:00:00") - timedelta(minutes=delta)))
    time.sleep(1)
    watch.stop.set()

    windows = c.panel(name)["windows"]
    counted = {w["doctor_id"].replace("late-", "L") for w in windows if w["doctor_id"].startswith("late-")}
    dropped = sorted(set(LATE) - counted)
    progress = c.progress(name)
    latency = {}
    for start in LATENCY_WINDOWS:
        window = at(start)
        last = (window + timedelta(minutes=29)).strftime("%H:%M")
        first_seen = watch.seen.get(iso(window))
        latency[start] = round(first_seen - sent_at[last], 2) if first_seen else None
    total = feed.sent - 1  # без tick
    return {
        "delta_min": delta, "dedup": dedup, "query": name, "events": total,
        "counted_late": sorted(counted), "dropped_late": dropped,
        "expected_dropped": sorted(EXPECTED[delta, dedup]), "as_expected": set(dropped) == EXPECTED[delta, dedup],
        "dropped_share_late": round(len(dropped) / len(LATE), 3),
        "dropped_share_all": round(len(dropped) / total, 4),
        "spark_dropped_by_watermark": sum(p["dropped_by_watermark"] for p in progress),
        "counted_total": sum(w["arrivals"] for w in windows),
        "finalization_latency_s": latency, "event_time_latency_min": delta,
        "barrier_wait_s": waits, "batches": len(progress),
        "median_batch_ms": sorted(p["duration_ms"] or 0 for p in progress)[len(progress) // 2],
    }


def main() -> int:
    c.utf8_stdout()
    ap = argparse.ArgumentParser()
    ap.add_argument("--pace", type=float, default=0.5, help="секунд між хвилинами часу подій")
    ap.add_argument("--no-dedup-runs", action="store_true", help="лише основне порівняння (dedup off)")
    ap.add_argument("--out", default="DPC/results/lab5/lateness")
    args = ap.parse_args()

    check = c.Checks()
    plan = [(2, False), (10, False)] + ([] if args.no_dedup_runs else [(2, True), (10, True)])
    runs = []
    for delta, dedup in plan:
        r = run(delta, dedup, args.pace)
        runs.append(r)
        print(f"Δ={delta:>2} dedup={'on ' if dedup else 'off'}: відкинуто {r['dropped_late']} "
              f"(очікувано {r['expected_dropped']}), Spark dropped={r['spark_dropped_by_watermark']}, "
              f"затримка {r['finalization_latency_s']} с", flush=True)
        check(f"Δ={delta} dedup={'on' if dedup else 'off'}: відкинуто саме очікувані події; лічильник Spark збігається",
              r["as_expected"] and r["spark_dropped_by_watermark"] == len(r["dropped_late"])
              and r["counted_total"] == r["events"] - len(r["dropped_late"]), r)

    base = {(r["delta_min"], r["dedup"]): r for r in runs}
    small, large = base[2, False], base[10, False]
    lat_ok = all(None not in (a := small["finalization_latency_s"][w], b := large["finalization_latency_s"][w])
                 and a < b for w in LATENCY_WINDOWS)
    check("більше Δ - менше відкинутих, але пізніший результат", len(small["dropped_late"]) > len(
        large["dropped_late"]) and lat_ok, {"dropped": {2: small["dropped_late"], 10: large["dropped_late"]},
                                             "latency_s": {2: small["finalization_latency_s"],
                                                           10: large["finalization_latency_s"]}})
    c.restore_main()
    return check.finish(args.out, pace_s=args.pace, late_events={k: {"event_time": v[0], "sent_after": v[1]}
                                                                 for k, v in LATE.items()}, runs=runs)


if __name__ == "__main__":
    sys.exit(main())
