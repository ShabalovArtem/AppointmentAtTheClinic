"""Сценарії входу й доступу в реальному браузері (Web О3.4): клієнт на :8081, стороння сторінка на :8082.

Із кореня проєкту (стек запущено; pip install playwright, потрібен Microsoft Edge):
    python web/experiments/lab3/client_access.py

Обидва сайти скрипт запускає сам, якщо порти вільні. Тестовий день web-retry скидається до і після.
Результат: web/results/lab3/client-access/summary.json.
"""

import argparse
import contextlib
import functools
import http.server
import sys
import threading
import uuid
from pathlib import Path

from playwright.sync_api import Page, sync_playwright

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "lab2"))
import lab2common as c  # noqa: E402

DAY = "web-retry"
SITE = "http://localhost:8081/"
EVIL = "http://localhost:8082/"

results: list[dict] = []


def check(name: str, ok, evidence) -> None:
    results.append({"check": name, "ok": bool(ok), "evidence": evidence})
    print(f"{'OK  ' if ok else 'FAIL'} {name}")


class _Quiet(http.server.SimpleHTTPRequestHandler):
    def log_message(self, *_) -> None:
        pass


def serve(port: int, directory: str) -> None:
    with contextlib.suppress(OSError):  # порт зайнято — сайт уже запущено вручну
        handler = functools.partial(_Quiet, directory=str(c.ROOT / directory))
        server = http.server.ThreadingHTTPServer(("127.0.0.1", port), handler)
        threading.Thread(target=server.serve_forever, daemon=True).start()


def login(page: Page, user: str, password: str) -> None:
    page.fill("#login-form input[name=login]", user)
    page.fill("#login-form input[name=password]", password)
    page.click("#login-form button.primary")
    page.wait_for_selector("#me-view:not([hidden])")


def logout(page: Page) -> None:
    page.click("#logout")
    page.wait_for_selector("#login-view:not([hidden])")


def attempt(page: Page, scenario: str) -> list[str]:
    """Натискає кнопку сценарію й повертає верхній рядок таблиці: спроба, хто, статус, відповідь."""
    before = page.locator("#access-results tr:not(.empty)").count()
    page.click(f"[data-scenario={scenario}]")
    page.wait_for_function("n => document.querySelectorAll('#access-results tr:not(.empty)').length > n", arg=before)
    return page.locator("#access-results tr").first.locator("td").all_inner_texts()


def patient_with_booking() -> dict:
    patient = c.register(1, "lab3c")[0]
    patient["login"] = c.psql(f"SELECT login FROM app_user WHERE id = '{patient['id']}'")
    s, _, d, _ = c.call(c.NGINX, "POST", "/v1/bookings", {"doctor_day_id": DAY, "slots": 1}, token=patient["token"],
                        headers={"Idempotency-Key": uuid.uuid4().hex})
    if s != 201:
        raise SystemExit(f"booking failed: {s} {d}")
    patient["booking"] = d["id"]
    return patient


def check_client(page: Page, owner: dict, stranger: dict) -> None:
    page.goto(SITE)
    login(page, owner["login"], "experiment-pass")
    page.click("button[data-pane=mine]")
    page.wait_for_selector(f"#bookings tr:has-text('{owner['booking']}')")
    stored = page.evaluate("[sessionStorage.getItem('web.token'), JSON.stringify(localStorage), document.cookie]")
    check("вхід; токен лише в sessionStorage, не в localStorage і не в cookie",
          stored[0] and stored[0] not in stored[1] and stored[0] not in stored[2], {"cookie": stored[2]})
    page.reload()
    page.wait_for_selector("#me-view:not([hidden])")
    check("сесія відновлюється після перезавантаження сторінки", True, page.inner_text("#me-info"))

    logout(page)
    s = c.call(c.NGINX, "GET", "/v1/me", token=stored[0])[0]
    check("вихід: токен видалено в клієнті й не діє на сервері",
          s == 401 and page.evaluate("sessionStorage.getItem('web.token')") is None, {"me": s})

    login(page, stranger["login"], "experiment-pass")
    check("вкладка реєстратури пацієнту не показується", page.locator("button[data-pane=registry]").is_hidden(), None)
    page.click("button[data-pane=access]")
    shown = page.input_value("#access-booking")
    check("клієнт підставив запис іншого пацієнта", shown == owner["booking"], shown)
    foreign, missing = attempt(page, "foreign"), attempt(page, "missing")
    check("чужий і відсутній запис — однаковий 404", foreign[2:] == missing[2:] and foreign[2] == "404", [foreign, missing])
    for scenario, status in {"fields": "422", "staff": "403", "guest": "401"}.items():
        row = attempt(page, scenario)
        check(f"{row[0]} — {status}", row[2] == status, row)
    page.fill("#access-booking", "")
    page.click("[data-scenario=foreign]")
    hint = page.inner_text("#access-hint")
    check("без ідентифікатора чужого запису спроба не виконується", "Вкажіть" in hint, hint)
    row = attempt(page, "header")
    check("X-User-Id: браузер не надсилає запит (заголовок не дозволено в CORS)", row[2] == "без відповіді", row)


def check_stale_401(page: Page, owner: dict, stranger: dict) -> None:
    """Запит попередньої сесії, що отримав 401 уже після нового входу, не завершує нову сесію."""
    logout(page)
    login(page, owner["login"], "experiment-pass")
    page.click("button[data-pane=catalog]")
    held: list = []
    page.route("**/v1/bookings?*", lambda route: held.append(route))
    page.click("button[data-pane=mine]")
    page.wait_for_timeout(300)
    logout(page)
    login(page, stranger["login"], "experiment-pass")
    page.unroute("**/v1/bookings?*")
    for route in held:
        with contextlib.suppress(Exception):
            route.fulfill(status=401, content_type="application/problem+json", body='{"status": 401}',
                          headers={"Access-Control-Allow-Origin": "http://localhost:8081"})
    page.wait_for_timeout(500)
    check("пізній 401 попередньої сесії не завершує нової", held and page.locator("#me-view").is_visible(),
          {"held": len(held), "user": page.inner_text("#me-info")})


def check_evil(page: Page, evil: Page, victim: dict) -> None:
    count = lambda: int(c.psql(f"SELECT count(*) FROM booking WHERE doctor_day_id = '{DAY}'"))  # noqa: E731
    before = count()
    evil.goto(EVIL)
    evil.fill("#url", "http://localhost:8080/v1/bookings")
    evil.fill("#body", f'{{"doctor_day_id": "{DAY}", "slots": 1}}')
    evil.click("#fetch")
    evil.wait_for_function("document.getElementById('out').textContent !== '—'")
    message = evil.inner_text("#out")
    check("стороння сторінка, fetch: браузер не дав прочитати відповідь, записів не додалося",
          "did not let" in message and count() == before, {"page": message.splitlines()[0], "bookings": count()})

    with evil.expect_response(lambda r: r.url.endswith("/v1/bookings") and r.request.method == "POST") as reply:
        evil.click("#form")
    check("стороння сторінка, HTML-форма без preflight: 403, записів не додалося",
          reply.value.status == 403 and count() == before, {"status": reply.value.status, "bookings": count()})
    check("сесія жертви не постраждала", page.evaluate("sessionStorage.getItem('web.token')") is not None, victim["login"])


def check_expired(page: Page, user: dict) -> None:
    c.psql(f"DELETE FROM user_session WHERE user_id = '{user['id']}'")
    page.click("button[data-pane=mine]")
    page.wait_for_selector("#login-view:not([hidden])")
    text = page.inner_text("#auth-result")
    check("сесію завершено на сервері: клієнт просить увійти знову", "Сесію завершено" in text, text)


def main() -> int:
    c.utf8_stdout()
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", default="web/results/lab3/client-access")
    a = ap.parse_args()
    serve(8081, "frontend")
    serve(8082, "web/tools/evil-origin")
    c.wait_ready()
    c.reset_day(DAY)
    try:
        owner, stranger = patient_with_booking(), patient_with_booking()
        with sync_playwright() as p:
            browser = p.chromium.launch(channel="msedge", headless=True)
            context = browser.new_context(viewport={"width": 1440, "height": 900})
            page = context.new_page()
            errors: list[str] = []
            page.on("pageerror", lambda e: errors.append(str(e)))
            check_client(page, owner, stranger)
            check_stale_401(page, owner, stranger)
            check_evil(page, context.new_page(), stranger)
            check_expired(page, stranger)
            check("помилок JavaScript немає", not errors, errors)
            browser.close()
    finally:
        c.reset_day(DAY)
    passed = sum(r["ok"] for r in results)
    print(f"\n{passed}/{len(results)}", c.save(a.out, "summary.json", results))
    return 0 if passed == len(results) else 1


if __name__ == "__main__":
    sys.exit(main())
