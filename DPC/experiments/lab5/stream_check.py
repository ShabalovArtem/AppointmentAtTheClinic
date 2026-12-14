"""О5.1, О5.2, О5.5: агрегування за часом події, лише фіналізовані вікна, дублікати, порівняння з пакетом.

Набори генератора комплекту зі специфікації arrivals.spec.json (seed 2026, 1 238 різних подій за 10 год,
зокрема пари на межах вікон: край − 1 мс і край). Сценарії мають ті самі події, різниться лише доставка:
  normal      - кожна подія один раз, у порядку часу;
  duplicates  - 10 % подій надіслано вдруге через 1-30 с (повтор кіоску).
Кожен прогін - новий топік з однією партицією й новий запит (свій checkpoint). Допустиме запізнення 10 хв.

  1. без токена - 401; невідомий запит - 404 на /v1/panel і /v1/panel/batch;
  2. О5.2: до tick панель містить лише вікна з кінцем ≤ watermark; останні вікна (ще відкриті) відсутні;
  3. О5.2, О5.5: після tick watermark проходить кінець останнього вікна; панель = пакетному розрахунку
     за ключем (лікар, вікно), усі події враховано, delay_signal = late_arrivals > 3;
  4. О5.1: дублікати з усуненням дають той самий результат, що й normal; стан усунення обмежений watermark;
  5. О5.1: ті самі дублікати без усунення змінюють результат на кількість дублів.

Із кореня проєкту (stream, spark-worker-1, -2, api запущено):  python DPC/experiments/lab5/stream_check.py
"""

import argparse
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent))
import lab5common as c  # noqa: E402

WATERMARK = 10
check = c.Checks()


def run(prefix: str, events: list[dict], dedup: bool = True, max_offsets: int = 0) -> tuple[str, dict]:
    """Прогін до кінця: усі події, потім tick; повертає ім'я запиту й панель."""
    name = c.new_name(prefix)
    c.create_topic(name)
    c.start_stream(c.stream_env(name, name, WATERMARK, dedup, max_offsets=max_offsets))
    c.Feed(name).send(events)
    c.wait_watermark(name, c.minus_minutes(c.max_time(events), WATERMARK))
    return name, c.panel(name)


def main() -> int:
    c.utf8_stdout()
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", default="DPC/results/lab5/stream")
    args = ap.parse_args()

    normal, duplicates = c.generate("normal"), c.generate("duplicates")
    tick = [e for e in normal if e["doctor_id"] == "tick"]
    body = [e for e in normal if e["doctor_id"] != "tick"]
    edges = sum(e["event_id"].startswith("boundary-") for e in body)

    # 1. відмови
    s_auth = _no_token()
    s_404, d_404 = c.call("GET", "/v1/panel?query=no-such-query")
    s_404b, _ = c.call("GET", "/v1/panel/batch?query=no-such-query")
    check("без токена 401; невідомий запит 404 (panel і panel/batch)",
          s_auth == 401 and s_404 == 404 and s_404b == 404, {"no_token": s_auth, "panel": [s_404, d_404.get("type")],
                                                              "batch": s_404b})

    # 2. О5.2: до tick - лише фіналізовані вікна
    name, before = run("base", body)
    wm = before["watermark"]
    ref_before = c.batch(name)
    open_cells = ref_before["stats"]["windows_open"]
    check("О5.2: до tick - лише вікна з кінцем ≤ watermark; відкриті вікна відсутні; панель = пакету",
          before["windows"] and all(w["window_end"] <= wm for w in before["windows"]) and open_cells > 0
          and c.cells(before["windows"]) == c.cells(ref_before["windows"]),
          {"query": name, "watermark": wm, "windows": len(before["windows"]), "open_windows": open_cells,
           "last_finalized": max(w["window_end"] for w in before["windows"]), "batch_stats": ref_before["stats"]})

    # 3. tick фіналізує останні вікна; О5.5 - порівняння з пакетом
    c.Feed(name).send(tick)
    final_wm = c.wait_watermark(name, c.minus_minutes(tick[0]["event_time"], WATERMARK))
    after, ref = c.panel(name), c.batch(name)
    cmp = c.diff(c.cells(after["windows"]), c.cells(ref["windows"]))
    signals_ok = all(w["delay_signal"] == (w["late_arrivals"] > 3) for w in after["windows"])
    counted = sum(w["arrivals"] for w in after["windows"])
    check("О5.2, О5.5: після tick усі вікна фіналізовано; панель = пакетному розрахунку; враховано всі події",
          cmp["equal"] and ref["stats"]["windows_open"] == 0 and counted == len(body) and signals_ok,
          {"tick": tick[0]["event_id"], "watermark": final_wm, "windows": len(after["windows"]),
           "events": len(body), "counted": counted, "boundary_events": edges,
           "signals": sum(w["delay_signal"] for w in after["windows"]), "compare": cmp,
           "last_window": after["windows"][-1]})
    base_cells = c.cells(after["windows"])

    # 4. О5.1: дублікати з усуненням (подаються порціями по 100 - видно, що стан не росте з потоком)
    dup_count = len(duplicates) - len(normal)
    dname, dpanel = run("dup", duplicates, dedup=True, max_offsets=100)
    dref = c.batch(dname)
    state = [p["state_rows"].get("dedupeWithinWatermark", 0) for p in c.progress(dname)]
    dropped = sum(p["dropped_by_watermark"] for p in c.progress(dname))
    check("О5.1: з усуненням дублів результат = normal і = пакету; стан усунення обмежений",
          c.cells(dpanel["windows"]) == base_cells and c.cells(dref["windows"]) == base_cells
          and dref["stats"]["duplicates_removed"] == dup_count and max(state) < len(normal) // 4 and dropped == 0,
          {"query": dname, "messages": len(duplicates), "duplicates": dup_count,
           "batch_duplicates_removed": dref["stats"]["duplicates_removed"],
           "dedup_state_rows_max": max(state), "dedup_state_rows_last": state[-1], "distinct_events": len(body),
           "dropped_by_watermark": dropped, "batches": len(state)})

    # 5. О5.1: ті самі повідомлення без усунення
    nname, npanel = run("nodedup", duplicates, dedup=False)
    ncells = c.cells(npanel["windows"])
    extra = sum(w["arrivals"] for w in npanel["windows"]) - len(body)
    cmp_n = c.diff(ncells, base_cells)
    check("О5.1: без усунення дублі змінюють результат (зайві прибуття = кількості дублів)",
          not cmp_n["equal"] and extra == dup_count,
          {"query": nname, "extra_arrivals": extra, "duplicates": dup_count, "cells_changed": cmp_n["different"],
           "signals_without_dedup": sum(w["delay_signal"] for w in npanel["windows"]),
           "signals_with_dedup": sum(w["delay_signal"] for w in after["windows"])})

    c.restore_main()
    return check.finish(args.out, queries={"base": name, "dup": dname, "nodedup": nname})


def _no_token() -> int:
    import urllib.error
    import urllib.request

    try:
        with urllib.request.urlopen("http://localhost:8000/v1/panel", timeout=10) as r:
            return r.status
    except urllib.error.HTTPError as e:
        return e.code


if __name__ == "__main__":
    sys.exit(main())
