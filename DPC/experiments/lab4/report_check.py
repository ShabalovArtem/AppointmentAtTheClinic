"""О4.2, О4.3, Д4.3: звіт Spark через API, незалежний еталон, атомарна публікація.

Перевірки «так/ні» на малому наборі small (10^5 рядків, створює служба spark-data):
  1. без токена - 401; невідомий параметр і невідомий набір - 400 і 404;
  2. POST /v1/reports/main/refresh - 202 і Location; повторний запуск під час виконання - 409;
  3. звіт завершився й дорівнює еталону за ключами (doctor_id, weekday): лічильники й суми точно, частки
     й середні - з допуском 1e-9; сума visits дорівнює кількості рядків набору;
  4. Д4.3: поки виконується новий запуск, GET щоразу повертає ЦІЛИЙ попередній звіт (усі групи, той самий
     run), а після завершення - цілий новий; часткового звіту читач не бачить;
  5. розсилання довідника (broadcast) і з'єднання з перетасуванням (shuffle) дають той самий звіт (Д4.2).

Із кореня проєкту:  python DPC/experiments/lab4/report_check.py
"""

import argparse
import sys
import time
import urllib.error
import urllib.request
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent))
import lab4common as c  # noqa: E402

results: list[dict] = []


def check(name: str, ok: bool, evidence) -> None:
    results.append({"check": name, "ok": bool(ok), "evidence": evidence})
    print(f"{'OK  ' if ok else 'FAIL'} {name}")


def run_and_compare(body: dict, ref: dict) -> tuple[dict, dict]:
    started = c.refresh(body)
    report = c.wait_report(started["run"])
    return report, c.compare(report["rows"], ref["rows"])


def main() -> int:
    c.utf8_stdout()
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", default="DPC/results/lab4/report")
    args = ap.parse_args()

    manifest = c.ensure_dataset("small")
    ref = c.reference("small")

    # 1. відмови
    s_noauth = _no_token("/v1/reports/main")
    s_bad, d_bad = c.call("POST", "/v1/reports/main/refresh", {"skew": "magic"})
    s_nods, d_nods = c.call("POST", "/v1/reports/main/refresh", {"dataset": "no-such"})
    check("без токена 401; неправильне тіло 400; невідомий набір 404",
          s_noauth == 401 and s_bad == 400 and s_nods == 404,
          {"no_token": s_noauth, "bad_body": [s_bad, d_bad.get("type")], "no_dataset": [s_nods, d_nods.get("type")]})

    # 2-3. запуск, 409 під час виконання, рівність еталону
    while c.call("GET", "/v1/reports/main")[1].get("state") == "running":
        time.sleep(2)
    status, first = c.call("POST", "/v1/reports/main/refresh", {"dataset": "small"})
    status2, second = c.call("POST", "/v1/reports/main/refresh", {"dataset": "small"})
    check("refresh - 202 і run; повторний під час виконання - 409",
          status == 202 and first.get("state") == "running" and status2 == 409,
          {"first": [status, first], "second": [status2, second.get("type")]})

    report = c.wait_report(first["run"])
    cmp = c.compare(report["rows"], ref["rows"])
    check("звіт = еталон за ключами (лічильники й суми точно, частки ±1e-9), сума visits = рядкам набору",
          report["state"] == "done" and cmp["ok"] and cmp["visits_total"] == manifest["rows"]
          and report["published"]["dataset_id"] == ref["dataset_id"] == manifest["id"],
          {"published": report["published"], "compare": cmp, "reference_seconds": ref["seconds"],
           "reference_stats": ref["stats"]})

    # 4. Д4.3: атомарна публікація
    old_run = report["published"]["run"]
    started = c.refresh({"dataset": "small"})
    seen, partial = [], 0
    while True:
        s, d = c.call("GET", "/v1/reports/main")
        if s == 200:
            seen.append((d["state"], d["published"]["run"]))
            partial += d["published"]["groups"] != len(ref["rows"]) or len(d["rows"]) != len(ref["rows"])
            if d["job"]["run"] == started["run"] and d["state"] != "running":
                break
        time.sleep(0.5)
    # вказівник замінюється до того, як запускач позначить задачу done: кілька читань «running + новий звіт»
    # нормальні; важливо, що звіт цілий і після першої появи нового старий уже не повертається
    order = [run for _, run in seen]
    first_new = order.index(started["run"]) if started["run"] in order else len(order)
    monotonic = set(order[:first_new]) <= {old_run} and set(order[first_new:]) == {started["run"]}
    check("Д4.3: кожне читання - цілий старий або цілий новий звіт, після нового старий не повертається",
          partial == 0 and monotonic and seen[-1][1] == started["run"],
          {"reads": len(seen), "reads_old": first_new, "reads_new": len(order) - first_new,
           "reads_new_while_running": sum(1 for st, run in seen if st == "running" and run == started["run"]),
           "partial_reads": partial, "old": old_run, "new": started["run"]})

    # 5. broadcast і shuffle дають той самий звіт
    out = {}
    for join in ("broadcast", "shuffle"):
        rep, cmp = run_and_compare({"dataset": "small", "join": join}, ref)
        plan = c.run_file(rep["published"]["run"], "plan-final.txt")
        out[join] = {"compare_ok": cmp["ok"], "seconds": rep["published"]["seconds"],
                     "join_operator": next((op for op in ("BroadcastHashJoin", "SortMergeJoin", "ShuffledHashJoin")
                                            if op in plan), None)}
    check("broadcast і shuffle: обидва = еталону, оператори BroadcastHashJoin і SortMergeJoin",
          out["broadcast"]["compare_ok"] and out["shuffle"]["compare_ok"]
          and out["broadcast"]["join_operator"] == "BroadcastHashJoin"
          and out["shuffle"]["join_operator"] == "SortMergeJoin", out)

    passed = sum(r["ok"] for r in results)
    path = c.save(args.out, "summary.json", {"passed": passed, "total": len(results), "dataset": manifest,
                                             "checks": results})
    print(f"\n{passed}/{len(results)} → {path}")
    return 0 if passed == len(results) else 1


def _no_token(path: str) -> int:
    try:
        with urllib.request.urlopen(c.API + path, timeout=10) as r:
            return r.status
    except urllib.error.HTTPError as e:
        return e.code


if __name__ == "__main__":
    sys.exit(main())
