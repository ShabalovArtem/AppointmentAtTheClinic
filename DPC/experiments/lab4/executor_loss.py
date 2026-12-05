"""О4.5: втрата виконавця Spark під час оновлення звіту - задача завершується, звіт дорівнює еталону.

Звіт на наборі big з'єднанням із перетасуванням (найдовший варіант). У контейнері spark-worker-1 працює
спостерігач: кожні 50 мс читає стадії з REST API координатора (spark-runner:4040) і в заданій фазі
завершує процес виконавця цього вузла (pkill -9 -f CoarseGrainedExecutorBackend):
  map    - іде читання історії (стадія з кількома задачами), жодна така стадія ще не завершилась:
           задачі втраченого виконавця (ExecutorLostFailure) перезапускаються на інших;
  after-map - читання історії завершено, з'єднання ще не почалося: виходи перетасування втраченого
           виконавця Spark перераховує заздалегідь, без невдалих задач;
  reduce - іде з'єднання: разом із виконавцем зникають його файли перетасування, задачі отримують
           FetchFailed, і Spark повторює батьківську стадію.
Спостерігач працює всередині мережі Docker, бо docker compose exec з Windows стартує ≈ 2 с - довше за
стадію читання. Worker сам запускає новий виконавець. Свідчення - журнал подій застосунку
(/data/spark-events/eventlog_v2_<app>, частини стиснуто zstd): ExecutorRemoved, невдалі задачі за стадіями.

Із кореня проєкту (стек запущено):  python DPC/experiments/lab4/executor_loss.py
"""

import argparse
import json
import subprocess
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent))
import lab4common as c  # noqa: E402

PHASES = ("map", "after-map", "reduce")

WATCHER = """
import json, subprocess, sys, time, urllib.request
phase, base = sys.argv[1], "http://spark-runner:4040/api/v1/applications"
def get(url):
    try:
        with urllib.request.urlopen(url, timeout=1) as r:
            return json.loads(r.read())
    except Exception:
        return None
deadline = time.time() + 180
while time.time() < deadline:
    apps = get(base)
    stages = get(f"{base}/{apps[0]['id']}/stages") if apps else None
    if stages:
        active = [s for s in stages if s["status"] == "ACTIVE" and s["numTasks"] > 1]
        done = [s for s in stages if s["status"] == "COMPLETE" and s["shuffleWriteRecords"] > 0]
        big_done = [s for s in done if s["numTasks"] > 1]
        hit = {"map": not big_done and any(s["numActiveTasks"] >= 1 for s in active),
               "after-map": bool(big_done) and len(done) >= 2 and not active,
               "reduce": len(done) >= 2 and any(s["numActiveTasks"] >= 1 for s in active)}[phase]
        if hit:
            # шаблон складено з частин: інакше pkill -f знайде його в тексті цього ж скрипту й завершить і його
            subprocess.run(["pkill", "-9", "-f", "CoarseGrained" + "ExecutorBackend"])
            print(json.dumps({"app": apps[0]["id"], "phase": phase, "active_stages": [
                {"stage": s["stageId"], "tasks": s["numTasks"], "complete": s["numCompleteTasks"],
                 "running": s["numActiveTasks"]} for s in active]}))
            sys.exit(0)
    time.sleep(0.05)
print("null")
"""

EVENTS = """
import collections, glob, json, sys
from compression import zstd
failed = collections.Counter(); attempts = collections.Counter(); removed = []; added = 0
for path in sorted(glob.glob(f"/data/spark-events/eventlog_v2_{sys.argv[1]}/events_*")):
    data = open(path, "rb").read()
    for line in (zstd.decompress(data) if path.endswith(".zstd") else data).decode().splitlines():
        e = json.loads(line); kind = e["Event"]
        if kind == "SparkListenerExecutorAdded":
            added += 1
        elif kind == "SparkListenerExecutorRemoved":
            removed.append({"executor": e["Executor ID"], "reason": e["Removed Reason"][:200]})
        elif kind == "SparkListenerTaskEnd" and e["Task End Reason"]["Reason"] != "Success":
            failed[f"stage {e['Stage ID']}: {e['Task End Reason']['Reason']}"] += 1
        elif kind == "SparkListenerStageSubmitted":
            attempts[e["Stage Info"]["Stage ID"]] += 1
print(json.dumps({"executors_added": added, "executors_removed": removed, "failed_tasks": dict(failed),
                  "stage_resubmissions": {k: v - 1 for k, v in attempts.items() if v > 1},
                  "stages_submitted": len(attempts)}))
"""


def main() -> int:
    c.utf8_stdout()
    ap = argparse.ArgumentParser()
    ap.add_argument("--dataset", default="big")
    ap.add_argument("--out", default="DPC/results/lab4/executor-loss")
    args = ap.parse_args()

    ref = c.reference(args.dataset)
    results = []
    for phase in PHASES:
        while c.call("GET", "/v1/reports/main")[1].get("state") == "running":
            time.sleep(2)
        watcher = subprocess.Popen(["docker", "compose", "exec", "-T", "spark-worker-1", "python", "-c", WATCHER,
                                    phase], cwd=c.ROOT, stdout=subprocess.PIPE, text=True)
        time.sleep(3)  # спостерігач має запуститися раніше за задачу
        started = c.refresh({"dataset": args.dataset, "join": "shuffle"})
        report = c.wait_report(started["run"])
        killed = json.loads(watcher.communicate(timeout=200)[0].strip() or "null")
        cmp = c.compare(report["rows"], ref["rows"])
        events = json.loads(c.compose("exec", "-T", "spark-runner", "python", "-c", EVENTS,
                                      report["published"]["app_id"])) if report["state"] == "done" else {}
        lost_work = sum(events.get("failed_tasks", {}).values()) >= 1 or phase == "after-map"
        ok = bool(killed) and report["state"] == "done" and report["published"]["run"] == started["run"] \
            and cmp["ok"] and len(events.get("executors_removed", [])) >= 1 and lost_work
        results.append({"phase": phase, "ok": ok, "run": started["run"], "killed": killed,
                        "state": report["state"], "seconds": report["published"]["seconds"],
                        "equals_reference": cmp["ok"], "compare": cmp, "events": events})
        print(f"{'OK  ' if ok else 'FAIL'} {phase}: {report['state']}, {report['published']['seconds']} s, "
              f"ref={cmp['ok']}, killed={killed and killed['active_stages']}, events={events}")

    passed = sum(r["ok"] for r in results)
    path = c.save(args.out, "summary.json", {"passed": passed, "total": len(results), "runs": results})
    print(f"\n{passed}/{len(results)} → {path}")
    return 0 if passed == len(results) else 1


if __name__ == "__main__":
    sys.exit(main())
