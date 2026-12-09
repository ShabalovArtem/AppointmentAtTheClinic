"""Клієнт сповіщень у реальному браузері (Web О5.4): клієнт на :8081, Microsoft Edge (Playwright).

Із кореня проєкту (стек запущено; pip install playwright):  python web/experiments/lab5/client_notifications.py

1. Предметне сповіщення ЛР4 доходить наживо: пацієнт натискає «Перевірити поліс», результат страхової
   з'являється в панелі «Сповіщення» без опитування сторінкою, «Мої записи» оновлюються.
2. Історія: сповіщення, створені до входу, показано після підключення.
3. Зупинка шлюзу, до якого підключено сторінку: сторінка підключається до іншого й дочитує сповіщення,
   створені під час розриву, без пропусків і повторів (позиції суцільні).
4. Вихід: шлюз закриває з'єднання кодом 1008, сторінка не підключається знову.
"""

import argparse
import sys
import time
from pathlib import Path

from playwright.sync_api import Page, sync_playwright

sys.path.insert(0, str(Path(__file__).parent))
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "lab3"))
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "lab4"))
import lab4common as l4  # noqa: E402
import lab5common as w  # noqa: E402
from client_access import login, serve  # noqa: E402
from lab5common import c, check  # noqa: E402

SITE = "http://localhost:8081/"


def panel(page: Page) -> dict:
    return page.evaluate("""() => ({
        status: document.querySelector('#notif-status').innerText,
        stats: document.querySelector('#notif-stats').innerText,
        cursor: Number(document.querySelector('#notif').dataset.cursor),
        instance: document.querySelector('#notif').dataset.instance,
        positions: [...document.querySelectorAll('#notif-list li[data-position]')].map(li => Number(li.dataset.position)),
        texts: [...document.querySelectorAll('#notif-list li[data-position]')].map(li => li.innerText)})""")


def wait_cursor(page: Page, position: int, timeout: float = 30_000) -> None:
    page.wait_for_function("p => Number(document.querySelector('#notif').dataset.cursor) >= p", arg=position,
                           timeout=timeout)


def run(page: Page) -> None:
    patient = l4.patient_with_booking("l5c")  # запис held на тестовому дні ЛР4
    patient["login"] = c.psql(f"SELECT login FROM app_user WHERE id = '{patient['id']}'")
    w.send(patient["id"], 3)  # історія до входу

    page.goto(SITE)
    login(page, patient["login"], w.PASSWORD)
    page.wait_for_function("() => document.querySelector('#notif-status').innerText.includes('наживо')", timeout=20_000)
    p = panel(page)
    check("історія після підключення: сповіщення до входу показано", p["cursor"] == 3 and sorted(p["positions"]) == [1, 2, 3],
          {"cursor": p["cursor"], "positions": p["positions"], "status": p["status"]})

    page.click("button[data-pane=mine]")
    page.wait_for_selector(f"[data-coverage='{patient['booking']}']")
    page.click(f"[data-coverage='{patient['booking']}']")
    wait_cursor(page, 4, 60_000)
    p = panel(page)
    page.wait_for_function("id => !document.querySelector(`[data-coverage='${id}']`)", arg=patient["booking"])
    check("результат перевірки поліса (ЛР4) прийшов сповіщенням наживо, «Мої записи» оновлено",
          p["cursor"] == 4 and ("Поліс підтверджено" in p["texts"][0] or "відмова" in p["texts"][0]),
          {"notification": p["texts"][0], "booking": l4.booking(patient)["status"]})

    w.send(patient["id"], 2)
    wait_cursor(page, 6)
    p = panel(page)
    check("нові сповіщення з'являються наживо", sorted(p["positions"]) == [1, 2, 3, 4, 5, 6], {"positions": p["positions"]})

    victim = p["instance"]
    c.compose("stop", victim)
    page.wait_for_function("v => document.querySelector('#notif').dataset.instance !== v", arg=victim, timeout=30_000)
    w.send(patient["id"], 3)
    wait_cursor(page, 9)
    c.compose("start", victim)
    time.sleep(1)
    p = panel(page)
    check(f"зупинка {victim}: сторінка перейшла на {p['instance']} і дочитала без пропусків і повторів",
          p["instance"] != victim and sorted(p["positions"]) == list(range(1, 10)) and "повторів" in p["stats"],
          {"positions": p["positions"], "stats": p["stats"], "status": p["status"]})

    page.click("#logout")
    page.wait_for_function("() => document.querySelector('#notif-status').innerText.includes('1008')", timeout=15_000)
    time.sleep(3)
    p = panel(page)
    warning = page.inner_text("#auth-result")
    check("вихід: сервер підтвердив (без попередження), шлюз закрив з'єднання кодом 1008, повторного підключення немає",
          "1008" in p["status"] and "session-ended" in p["status"] and not warning,
          {"status": p["status"], "auth_result": warning})


def main() -> int:
    c.utf8_stdout()
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", default="web/results/lab5/client")
    a = ap.parse_args()
    c.wait_ready()
    w.wait_gateways()
    l4.sim_reset()
    serve(8081, "frontend")
    with sync_playwright() as pw:
        browser = pw.chromium.launch(channel="msedge", headless=True)
        try:
            run(browser.new_page(viewport={"width": 1400, "height": 900}))
        finally:
            browser.close()
    w.wait_gateways()
    return w.finish(a.out)


if __name__ == "__main__":
    sys.exit(main())
