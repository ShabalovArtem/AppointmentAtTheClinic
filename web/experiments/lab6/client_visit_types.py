"""Клієнт N+1 у реальному браузері (Web ЛР6, О6.1/О6.2): вибір типу прийому лише за ввімкненого прапорця.

    python web/experiments/lab6/client_visit_types.py     # pip install playwright, потрібен Microsoft Edge

Прапорець вимкнено - кнопки «1 слот / 2 слоти» і тіло {slots}, як у клієнта N. Увімкнено - «Консультація / Огляд»
і тіло {visit_type}; запис огляду займає 2 слоти, тип видно в «Моїх записах». Стан прапорця наприкінці відновлюється.
"""

import argparse
import json
import sys
import time
from pathlib import Path

from playwright.sync_api import Page, sync_playwright

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "lab3"))
import lab6common as k  # noqa: E402
from client_access import login, serve  # noqa: E402
from lab6common import c  # noqa: E402

SITE = "http://localhost:8081/"


def choices(page: Page) -> list[str]:
    page.click("button.doctor[data-id='doc-1']")
    page.wait_for_selector(f"#days button[data-day='{k.DAY}']")
    return [b.inner_text().strip() for b in page.locator(f"#days button[data-day='{k.DAY}']").all()]


def main() -> int:
    c.utf8_stdout()
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", default="web/results/lab6/client")
    a = ap.parse_args()
    c.wait_ready()
    serve(8081, "frontend")
    flag_on = k.flags("status")[1].startswith("visit-types: on")
    user = k.patients(1, "l6cl")[0]
    user["login"] = c.psql(f"SELECT login FROM app_user WHERE id = '{user['id']}'")
    bodies: list[dict] = []
    try:
        with sync_playwright() as p:
            browser = p.chromium.launch(channel="msedge", headless=True)
            page = browser.new_page()
            page.on("request", lambda r: bodies.append(json.loads(r.post_data)) if r.method == "POST"
                    and r.url.endswith("/v1/bookings") else None)
            page.goto(SITE)
            login(page, user["login"], "experiment-pass")

            k.set_flag_raw(False)
            time.sleep(2.5)
            off = choices(page)
            k.check("прапорець вимкнено: вибір кількості слотів, як у клієнта N", off == ["1 слот", "2 слоти"], off)

            k.set_flag_raw(True)
            time.sleep(2.5)
            on = choices(page)
            k.check("прапорець увімкнено: вибір типу прийому", on == ["Консультація · 1 сл.", "Огляд · 2 сл."], on)
            page.locator(f"#days button[data-day='{k.DAY}']", has_text="Огляд").click()
            page.wait_for_function("() => document.querySelector('#book-result').innerText.includes('201')",
                                   timeout=15_000)
            shown = page.inner_text("#book-result").replace("\n", " ")
            k.check("запис огляду: тіло {visit_type}, у відповіді огляд на 2 слоти",
                    bodies and bodies[-1].get("visit_type") == "examination" and "slots" not in bodies[-1]
                    and "огляд, 2 сл." in shown, {"request": bodies[-1] if bodies else None, "shown": shown})
            page.click("button[data-pane=mine]")
            page.wait_for_selector("#bookings tr td.mono")
            row = page.locator("#bookings tr").nth(0).inner_text().replace("\n", " ").replace("\t", " ")
            k.check("«Мої записи» показують тип прийому", "огляд" in row, row)
            browser.close()
    finally:
        k.set_flag_raw(flag_on)
        for b in c.call(c.NGINX, "GET", "/v1/bookings", token=user["token"])[2]["items"]:
            c.call(c.NGINX, "POST", f"/v1/bookings/{b['id']}/cancel", {}, token=user["token"])
    return k.finish(a.out)


if __name__ == "__main__":
    raise SystemExit(main())
