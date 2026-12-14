"""О5.4: відновлення з тієї самої контрольної точки без повторного результату.

Набір - сценарій late генератора (10 % подій доставлено на 1-5 хв пізніше, у межах Δ = 10 хв) і tick; його
заздалегідь записано в один топік з однією партицією. MAX_OFFSETS_PER_TRIGGER = 100: ~13 пакетів із даними,
межі пакетів визначаються offsets і однакові в усіх прогонах.

  clean   - запуск без відмов: еталон для порівняння;
  fault   - дві відмови в одному прогоні, обидві з тим самим checkpoint:
            1) керована: /faults/stream_after_sink_before_commit - процес падає ПІСЛЯ COMMIT вікон у базі, але
               ДО запису commits/<batch> у checkpoint; Docker перезапускає контейнер, Spark виконує той самий
               пакет удруге, облік stream_batch розпізнає повтор;
            2) зовнішня: docker compose kill stream посеред потоку, потім docker compose up -d stream;
  naive   - та сама керована відмова з приймачем «додати до підсумку» (SINK=naive): повтор подвоює вікна.

Перевірки: fault = clean = пакетному розрахунку за ключем (лікар, вікно); повтор пакета зафіксовано й не
змінив результату; нумерація пакетів продовжується з checkpoint (новий процес не починає з 0);
naive відрізняється від clean рівно на вікна повтореного пакета (подвоєні).

Із кореня проєкту:  python DPC/experiments/lab5/recovery.py
"""

import argparse
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent))
import lab5common as c  # noqa: E402

WATERMARK = 10
MAX_OFFSETS = 100
FAULT = "stream_after_sink_before_commit"
MIDDAY = "2026-12-07T11:00:00.000Z"


def arm() -> None:
    c.compose("exec", "-T", "api", "touch", f"/faults/{FAULT}")  # том dpc-faults спільний з stream


def finish(name: str, final_wm: str) -> dict:
    c.wait_watermark(name, final_wm, timeout=300)
    return c.panel(name)


def checkpoint_listing(name: str) -> dict:
    out = c.compose("exec", "-T", "stream", "sh", "-c",
                    f"cd /data/checkpoints/{name} && ls offsets | sort -n | tail -3 && echo --- && "
                    "ls commits | sort -n | tail -3", check=False)
    offsets, _, commits = out.strip().partition("---")
    return {"offsets_last": offsets.split(), "commits_last": commits.split()}


def main() -> int:
    c.utf8_stdout()
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", default="DPC/results/lab5/recovery")
    args = ap.parse_args()
    check = c.Checks()

    events = c.generate("late")
    topic = c.new_name("rec")
    c.create_topic(topic)
    c.Feed(topic).send(events)
    final_wm = c.minus_minutes(c.max_time(events), WATERMARK)

    # clean
    clean = f"{topic}-clean"
    c.start_stream(c.stream_env(clean, topic, WATERMARK, max_offsets=MAX_OFFSETS))
    clean_cells = c.cells(finish(clean, final_wm)["windows"])
    ref = c.batch(clean)
    ref_cmp = c.diff(clean_cells, c.cells(ref["windows"]))
    check("clean: усі вікна фіналізовано й дорівнюють пакетному розрахунку",
          ref_cmp["equal"] and ref["stats"]["windows_open"] == 0,
          {"query": clean, "windows": len(clean_cells), "compare": ref_cmp, "batch_stats": ref["stats"],
           "ledger_replays": sum(b["replays"] for b in c.ledger(clean))})

    # fault: керована відмова, потім зовнішнє завершення посеред потоку
    fault = f"{topic}-fault"
    env = c.stream_env(fault, topic, WATERMARK, max_offsets=MAX_OFFSETS)
    arm()
    c.start_stream(env)
    after_fault = c.wait_new_run(fault, 1, timeout=240)  # Docker перезапустив контейнер після fault.hit
    hits = [line for line in c.compose("logs", "stream", "--since", "10m", check=False).splitlines()
            if "fault.hit" in line and fault in line]
    replayed = [b for b in c.ledger(fault) if b["replays"]]
    check("керована відмова: процес упав після COMMIT вікон; новий процес повторив той самий пакет; облік "
          "розпізнав повтор",
          hits and len(replayed) == 1 and after_fault["first_batch"] == replayed[0]["batch_id"],
          {"fault_hit": hits[-1:], "replayed": replayed, "runs": c.runs(fault)})

    c.wait_watermark(fault, MIDDAY, timeout=240)  # приблизно половина набору оброблена
    killed_at = c.progress(fault)[-1]["batch_id"]
    c.compose("kill", "stream")
    known = len(c.runs(fault))
    c.compose("up", "-d", "--no-deps", "stream", env=env)
    resumed = c.wait_new_run(fault, known, timeout=240)
    fault_cells = c.cells(finish(fault, final_wm)["windows"])
    listing = checkpoint_listing(fault)
    cmp = c.diff(fault_cells, clean_cells)
    runs = c.runs(fault)
    progress = c.progress(fault)
    check("зовнішнє завершення (kill) посеред потоку: новий процес продовжив нумерацію пакетів із checkpoint",
          resumed["first_batch"] >= killed_at and resumed["first_batch"] > 0,
          {"last_batch_before_kill": killed_at, "first_batch_after_restart": resumed["first_batch"],
           "checkpoint": listing})
    check("fault = clean за ключем (лікар, вікно): жодного другого запису, жодного подвоєння",
          cmp["equal"] and len(runs) == 3,
          {"query": fault, "compare": cmp, "runs": runs, "batches_total": len(progress),
           "ledger": c.ledger(fault), "query_row": c.query_row(fault)})

    # naive: та сама керована відмова, приймач «додати до підсумку»
    naive = f"{topic}-naive"
    arm()
    c.start_stream(c.stream_env(naive, topic, WATERMARK, sink="naive", max_offsets=MAX_OFFSETS))
    c.wait_new_run(naive, 1, timeout=240)
    naive_cells = c.cells(finish(naive, final_wm)["windows"])
    nreplayed = [b for b in c.ledger(naive) if b["replays"]]
    replay_cells = {(r["doctor_id"], r["window_start"]) for r in c.panel(naive)["windows"]
                    if nreplayed and r["batch_id"] == nreplayed[0]["batch_id"]}
    doubled = {k for k in naive_cells if naive_cells[k] != clean_cells.get(k)}
    exact_double = all(naive_cells[k] == tuple(2 * x for x in clean_cells[k]) for k in doubled)
    check("naive (додати до підсумку): той самий повтор подвоїв рівно вікна повтореного пакета",
          len(nreplayed) == 1 and doubled and doubled == replay_cells and exact_double,
          {"query": naive, "replayed": nreplayed, "doubled_windows": len(doubled), "exact_double": exact_double,
           "examples": [{"cell": k, "clean": clean_cells[k], "naive": naive_cells[k]} for k in sorted(doubled)[:3]]})

    c.restore_main()
    return check.finish(args.out, topic=topic, events=len(events), max_offsets_per_trigger=MAX_OFFSETS)


if __name__ == "__main__":
    sys.exit(main())
