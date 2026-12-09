"""Клієнт асинхронної операції в реальному браузері (Web О4.5): клієнт на :8081.

Із кореня проєкту (стек запущено; pip install playwright, потрібен Microsoft Edge):
    python web/experiments/lab4/client_operation.py

Пацієнт натискає «Перевірити поліс» у «Моїх записах»; клієнт запускає операцію й опитує її стан.
Перевіряється: показано кінцевий результат (успіх) і причину невдачі (відмова страхової); паузи між
запитами стану не менші за Retry-After; таблиця записів оновлюється. Симулятор на час досліду
перезапускається з частками 0 або 1 відмов, наприкінці — типові частки.
"""

import argparse
import sys
import time
from pathlib import Path

from playwright.sync_api import Page, sync_playwright

sys.path.insert(0, str(Path(__file__).parent))
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "lab3"))
import lab4common as w  # noqa: E402
from client_access import login, serve  # noqa: E402
from lab4common import c  # noqa: E402

SITE = "http://localhost:8081/"
results: list[dict] = []


def check(name: str, ok, evidence) -> None:
    results.append({"check": name, "ok": bool(ok), "evidence": evidence})
    print(f"{'OK  ' if ok else 'FAIL'} {name}: {evidence}")


def scenario(page: Page, outcome: str) -> None:
    patient = w.patient_with_booking("lab4c")
    patient["login"] = c.psql(f"SELECT login FROM app_user WHERE id = '{patient['id']}'")
    polls: list[float] = []
    page.on("request", lambda r: polls.append(time.monotonic()) if "/v1/operations/" in r.url and r.method == "GET" else None)

    page.goto(SITE)
    login(page, patient["login"], "experiment-pass")
    page.click("button[data-pane=mine]")
    page.click(f"[data-coverage='{patient['booking']}']")
    expected = "покриття підтверджено" if outcome == "approved" else "Причина: страхова відмовила"
    page.wait_for_function("t => document.querySelector('#mine-result').innerText.includes(t)", arg=expected, timeout=60_000)
    shown = page.inner_text("#mine-result")
    page.wait_for_function("id => !document.querySelector(`[data-coverage='${id}']`)", arg=patient["booking"], timeout=10_000)
    row = page.locator("#bookings tr", has_text=patient["booking"]).inner_text()
    gaps = [round(b - a, 2) for a, b in zip(polls, polls[1:])]
    status = "підтверджено" if outcome == "approved" else "скасовано"
    check(f"{outcome}: показано результат, запис оновлено", expected in shown and status in row,
          {"message": shown.replace("\n", " "), "row": row.replace("\n", " ").replace("\t", " ")})
    check(f"{outcome}: паузи опитування не менші за Retry-After (2 с)", polls and all(g >= 1.9 for g in gaps),
          {"polls": len(polls), "gaps_s": gaps})
    page.click("#logout")


def main() -> int:
    c.utf8_stdout()
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", default="web/results/lab4/client-operation")
    a = ap.parse_args()

    c.wait_ready()
    serve(8081, "frontend")
    try:
        with sync_playwright() as p:
            browser = p.chromium.launch(channel="msedge", headless=True)
            for outcome, share in (("approved", "0"), ("rejected", "1")):
                w.sim_mode(SIM_REJECT_SHARE=share, SIM_ERROR_SHARE="0")
                scenario(browser.new_page(), outcome)
            browser.close()
    finally:
        w.sim_mode()

    passed = sum(r["ok"] for r in results)
    path = c.save(a.out, "summary.json", {"passed": passed, "total": len(results), "checks": results})
    print(f"{passed}/{len(results)} -> {path}")
    return 0 if passed == len(results) else 1


if __name__ == "__main__":
    sys.exit(main())
