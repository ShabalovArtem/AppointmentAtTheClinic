"""Другий канал і присутність у реальному браузері (Web Д5.2, Д5.3): клієнт на :8081, Microsoft Edge (Playwright).

Із кореня проєкту (стек запущено; pip install playwright):  python web/experiments/lab5/client_channels.py   (~30 с)

Канал вибирає GET /v1/client-config; тут відповідь підмінено на sse, сам прапорець перевіряє lab6/flag_service_check.py.
1. Історія й нові сповіщення приходять через EventSource, показ той самий, що з WebSocket.
2. Зупинка шлюзу: новий квиток, інший шлюз, пропущене дочитує сервер від курсора клієнта.
3. Реєстратор бачить пацієнта в мережі, пацієнт - лише те, що реєстратура на зв'язку.
4. Вихід: подія close 1008, повторного підключення немає.
"""

import argparse
import sys
import time
from pathlib import Path

from playwright.sync_api import Browser, Page, sync_playwright

sys.path.insert(0, str(Path(__file__).parent))
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "lab3"))
import client_notifications as cn  # noqa: E402
import lab5common as w  # noqa: E402
from client_access import login, serve  # noqa: E402
from lab5common import c, check  # noqa: E402


def open_page(browser: Browser, user: str, password: str) -> Page:
    page = browser.new_context(viewport={"width": 1400, "height": 900}).new_page()
    page.route("**/v1/client-config", lambda route: route.fulfill(
        json={"notification_channel": "sse"}, headers={"Access-Control-Allow-Origin": "http://localhost:8081"}))
    page.goto(cn.SITE)
    login(page, user, password)
    page.wait_for_function("() => document.querySelector('#notif-status').innerText.includes('наживо')", timeout=20_000)
    return page


def run(browser: Browser) -> None:
    patient = w.patient("l5ch")
    name = c.psql(f"SELECT login FROM app_user WHERE id = '{patient['id']}'")
    w.send(patient["id"], 2)
    page = open_page(browser, name, w.PASSWORD)
    cn.wait_cursor(page, 2)
    w.send(patient["id"], 2)
    cn.wait_cursor(page, 4)
    p = cn.panel(page)
    check("SSE: історія й нові сповіщення показано", "SSE" in p["status"] and sorted(p["positions"]) == [1, 2, 3, 4],
          {"status": p["status"], "positions": p["positions"]})

    victim = p["instance"]
    c.compose("stop", victim)
    page.wait_for_function("v => document.querySelector('#notif').dataset.instance !== v", arg=victim, timeout=30_000)
    w.send(patient["id"], 2)
    cn.wait_cursor(page, 6)
    c.compose("start", victim)
    p = cn.panel(page)
    check(f"SSE: зупинка {victim} - сторінка на {p['instance']}, без пропусків і повторів",
          p["instance"] != victim and sorted(p["positions"]) == [1, 2, 3, 4, 5, 6], {"positions": p["positions"], "stats": p["stats"]})

    staff = open_page(browser, "registrar", "registrar-pass")
    staff.click("button[data-pane=registry]")
    row = staff.wait_for_selector(f"#presence-rows tr[data-user='{patient['id']}']", timeout=15_000).inner_text()
    page.wait_for_function("() => document.querySelector('#registry-online').innerText.includes(\"на зв'язку\")", timeout=15_000)
    check("присутність: реєстратор бачить пацієнта, пацієнт - лише стан реєстратури", "у мережі" in row,
          {"row": row, "patient_sees": page.inner_text("#registry-online")})

    page.click("#logout")
    page.wait_for_function("() => document.querySelector('#notif-status').innerText.includes('1008')", timeout=15_000)
    time.sleep(3)
    p = cn.panel(page)
    check("вихід: SSE закрито з кодом 1008, повторного підключення немає", "1008" in p["status"], {"status": p["status"]})


def main() -> int:
    c.utf8_stdout()
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", default="web/results/lab5/client-channels")
    a = ap.parse_args()
    c.wait_ready()
    w.wait_gateways()
    serve(8081, "frontend")
    with sync_playwright() as pw:
        browser = pw.chromium.launch(channel="msedge", headless=True)
        try:
            run(browser)
        finally:
            browser.close()
    w.wait_gateways()
    return w.finish(a.out)


if __name__ == "__main__":
    sys.exit(main())
