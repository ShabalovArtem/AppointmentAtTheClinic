"""Перевірка Web ЛР3: вхід (О3.1), доступ (О3.2), захист браузерних запитів (О3.3), спроби входу (Д3.3).

Із кореня проєкту (стек запущено: docker compose up -d --build nginx api):
    python web/experiments/lab3/access_check.py

Скрипт реєструє власних пацієнтів і працює на тестовому дні web-retry, який скидає до і після.
Результат: web/results/lab3/access/summary.json. Тривалість — до двох хвилин (очікування прибирання сесій).
"""

import argparse
import statistics
import sys
import threading
import time
import uuid
from collections import Counter
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "lab2"))
import lab2common as c  # noqa: E402

DAY = "web-retry"
OWN_ORIGIN = "http://localhost:8081"
EVIL_ORIGIN = "http://localhost:8082"
PASSWORD = "experiment-pass"  # пароль, з яким пацієнтів створює lab2common.register

results: list[dict] = []
tag = uuid.uuid4().hex[:6]


def check(item: str, name: str, ok, evidence) -> None:
    results.append({"item": item, "check": name, "ok": bool(ok), "evidence": evidence})
    print(f"{'OK  ' if ok else 'FAIL'} {item} {name}")


def login(user: str, password: str, base: str = c.NGINX, headers: dict | None = None):
    return c.call(base, "POST", "/v1/auth/login", {"login": user, "password": password}, headers=headers)


def me(token: str, base: str = c.NGINX) -> int:
    return c.call(base, "GET", "/v1/me", token=token)[0]


def book(token: str, headers: dict | None = None, base: str = c.NGINX):
    return c.call(base, "POST", "/v1/bookings", {"doctor_day_id": DAY, "slots": 1}, token=token,
                  headers={"Idempotency-Key": uuid.uuid4().hex, **(headers or {})})


def without_instance(problem: dict) -> dict:
    """Problem Details без шляху запиту: він повторює те, що надіслав сам клієнт."""
    return {k: v for k, v in problem.items() if k != "instance"}


def booking_row(booking_id: str) -> str:
    return c.psql(f"SELECT patient_id, status, version, coalesce(visit_reason, '') FROM booking WHERE id = '{booking_id}'")


def check_login() -> None:
    s, h, d, _ = login("patient1", "patient-pass", c.APP_A)
    token = d["access_token"]
    check("О3.1", "вхід на app-a, токен діє на app-b і через nginx",
          s == 200 and me(token, c.APP_B) == 200 and me(token) == 200, {"login": s, "expires_at": d["expires_at"]})
    check("О3.1", "відповідь із токеном не кешується", h.get("cache-control") == "no-store", h.get("cache-control"))

    scheme = c.psql("SELECT DISTINCT left(password_hash, 7) FROM app_user WHERE id LIKE 'p-100%' OR id = 'u-registrar'")
    check("О3.1", "у базі bcrypt-хеші паролів (вартість 10)", scheme == "$2a$10$", scheme)
    stored = c.psql(f"SELECT count(*) FROM user_session WHERE token_hash = '{token}'")
    hashed = c.psql(f"SELECT count(*) FROM user_session WHERE token_hash = encode(digest('{token}', 'sha256'), 'hex')")
    check("О3.1", "у базі SHA-256 токена, а не сам токен", (stored, hashed) == ("0", "1"),
          {"token_as_is": stored, "sha256": hashed})

    wrong, unknown = login("patient1", "wrong"), login(f"nobody-{tag}", "wrong")
    check("О3.1", "хибний пароль і невідомий логін — однаковий 401",
          wrong[0] == unknown[0] == 401 and wrong[2] == unknown[2], wrong[2])
    login("patient1", "patient-pass")  # обнуляє лічильник спроб

    s, _, d, _ = c.call(c.NGINX, "GET", "/v1/bookings", headers={"X-User-Id": "p-1001"})
    check("О3.1", "X-User-Id без токена не приймається — 401", s == 401, d)
    token2 = login("patient2", "patient-pass")[2]["access_token"]
    s, _, d, _ = c.call(c.NGINX, "GET", "/v1/me", token=token2, headers={"X-User-Id": "u-registrar"})
    check("О3.1", "X-User-Id не змінює особу власника токена", s == 200 and d["id"] == "p-1002", d)

    out = c.call(c.APP_B, "POST", "/v1/auth/logout", token=token)[0]
    left = c.psql(f"SELECT count(*) FROM user_session WHERE token_hash = encode(digest('{token}', 'sha256'), 'hex')")
    after = {"app-a": me(token, c.APP_A), "app-b": me(token, c.APP_B)}
    check("О3.1", "вихід на app-b: рядок сесії знищено, токен не діє на обох екземплярах",
          out == 204 and left == "0" and set(after.values()) == {401}, {"logout": out, "rows": left, "me": after})
    check("О3.1", "вихід не зачіпає інших сесій", me(token2) == 200, me(token2))

    c.psql(f"""UPDATE user_session SET created_at = now() - interval '13 hours', expires_at = now() - interval '1 second'
               WHERE token_hash = encode(digest('{token2}', 'sha256'), 'hex')""")
    expired = me(token2)
    check("О3.1", "строк сесії минув — 401", expired == 401, {"status": expired})
    left = "1"
    deadline = time.monotonic() + 75
    while left != "0" and time.monotonic() < deadline:
        time.sleep(3)
        left = c.psql(f"SELECT count(*) FROM user_session WHERE token_hash = encode(digest('{token2}', 'sha256'), 'hex')")
    check("О3.1", "прострочену сесію прибрано з бази", left == "0", {"rows": left})

    logs = c.compose("logs", "--no-log-prefix", "--since", "5m", "app-a", "app-b")
    check("О3.1", "токенів і паролів у журналі немає", token not in logs and token2 not in logs and "patient-pass" not in logs,
          {"log_lines": logs.count("\n")})


def check_access(owner: dict, stranger: dict, staff: str) -> None:
    booking = book(owner["token"])[2]["id"]
    other = book(stranger["token"])[2]["id"]
    before = booking_row(booking)
    missing = "bk-no-such-booking"
    operations = {
        "GET": lambda i: c.call(c.NGINX, "GET", f"/v1/bookings/{i}", token=stranger["token"]),
        "PATCH": lambda i: c.call(c.NGINX, "PATCH", f"/v1/bookings/{i}", {"visit_reason": "чуже"}, stranger["token"], {"If-Match": '"1"'}),
        "cancel": lambda i: c.call(c.NGINX, "POST", f"/v1/bookings/{i}/cancel", token=stranger["token"]),
    }
    for name, run in operations.items():
        foreign, absent = run(booking), run(missing)
        check("О3.2", f"{name}: чужий і відсутній запис — однаковий 404",
              foreign[0] == absent[0] == 404 and without_instance(foreign[2]) == without_instance(absent[2]),
              without_instance(foreign[2]))
    s = c.call(c.NGINX, "GET", f"/v1/bookings/{booking}", token=staff)[0]
    check("О3.2", "роль staff не дає доступу до записів пацієнтів — 404", s == 404, {"status": s})
    check("О3.2", "чужі спроби не змінили запису", booking_row(booking) == before, before)

    _, _, page, _ = c.call(c.NGINX, "GET", "/v1/bookings?limit=50", token=stranger["token"])
    ids = [b["id"] for b in page["items"]]
    check("О3.2", "у списку лише власні записи", ids == [other], ids)

    for field, value in {"patient_id": stranger["id"], "status": "confirmed", "version": "9"}.items():
        s = c.call(c.NGINX, "PATCH", f"/v1/bookings/{booking}", {field: value}, owner["token"], {"If-Match": '"1"'})[0]
        check("О3.2", f"зміна поля {field} — 422, запис без змін", s == 422 and booking_row(booking) == before, {"status": s})
    s = c.call(c.NGINX, "POST", "/v1/auth/register",
               {"login": f"evil-{tag}", "password": PASSWORD, "name": "Тест", "role": "staff"})[0]
    check("О3.2", "реєстрація з роллю staff — 422", s == 422, {"status": s})

    s = c.call(c.NGINX, "PATCH", f"/v1/bookings/{booking}", {"visit_reason": "a\u0000b"}, owner["token"], {"If-Match": '"1"'})[0]
    check("О3.2", "символ NUL у тексті — 422, а не 500", s == 422, {"status": s})

    def close(token, day=DAY):
        return c.call(c.NGINX, "POST", f"/v1/doctor-days/{day}/close", token=token)[0]

    closed = lambda: c.psql(f"SELECT closed FROM doctor_day WHERE id = '{DAY}'")  # noqa: E731
    statuses = {"пацієнт": close(owner["token"]), "пацієнт, дня немає": close(owner["token"], "no-day"), "без входу": close(None)}
    check("О3.2", "закриття дня: пацієнт — 403 (і для відсутнього дня), без входу — 401; день не змінено",
          list(statuses.values()) == [403, 403, 401] and closed() == "f", statuses)
    s = c.call(c.NGINX, "GET", "/v1/doctor-days", token=owner["token"])[0]
    check("О3.2", "розклад реєстратури пацієнту — 403", s == 403, {"status": s})

    c.psql(f"UPDATE app_user SET role = 'staff' WHERE id = '{stranger['id']}'")
    granted = c.call(c.NGINX, "GET", "/v1/doctor-days", token=stranger["token"])[0]
    c.psql(f"UPDATE app_user SET role = 'patient' WHERE id = '{stranger['id']}'")
    revoked = c.call(c.NGINX, "GET", "/v1/doctor-days", token=stranger["token"])[0]
    check("О3.2", "зміна ролі діє з наступного запиту без нового входу", (granted, revoked) == (200, 403),
          {"staff": granted, "patient": revoked})

    s = close(staff)
    check("О3.2", "закриття дня реєстратором — 200, активні записи скасовано",
          s == 200 and closed() == "t" and "cancelled" in booking_row(booking), {"status": s, "booking": booking_row(booking)})


def check_browser(user: dict) -> None:
    def preflight(origin: str):
        s, h, _, _ = c.call(c.NGINX, "OPTIONS", "/v1/bookings", headers={
            "Origin": origin, "Access-Control-Request-Method": "POST",
            "Access-Control-Request-Headers": "authorization,content-type,idempotency-key"})
        return s, h.get("access-control-allow-origin")

    own, evil = preflight(OWN_ORIGIN), preflight(EVIL_ORIGIN)
    check("О3.3", "OPTIONS: свій Origin дозволено явно (не *)", own == (200, OWN_ORIGIN), own)
    check("О3.3", "OPTIONS: сторонній Origin відхилено, дозволу немає", evil == (400, None), evil)
    _, h, _, _ = c.call(c.NGINX, "OPTIONS", "/v1/bookings", headers={
        "Origin": OWN_ORIGIN, "Access-Control-Request-Method": "POST", "Access-Control-Request-Headers": "x-user-id"})
    check("О3.3", "OPTIONS: X-User-Id серед дозволених заголовків немає",
          "x-user-id" not in h.get("access-control-allow-headers", "").lower(), h.get("access-control-allow-headers"))
    _, h, _, _ = c.call(c.NGINX, "GET", "/v1/bookings", token=user["token"], headers={"Origin": EVIL_ORIGIN})
    check("О3.3", "GET зі стороннього Origin: читання відповіді браузером не дозволено",
          "access-control-allow-origin" not in h, h.get("access-control-allow-origin"))

    count = lambda: int(c.psql(f"SELECT count(*) FROM booking WHERE patient_id = '{user['id']}'"))  # noqa: E731
    before = count()
    for name, headers in {
        "сторонній Origin": {"Origin": EVIL_ORIGIN},
        "сторонній Origin, форма text/plain": {"Origin": EVIL_ORIGIN, "Content-Type": "text/plain"},
        "Origin: null": {"Origin": "null"},
        "без Origin, Sec-Fetch-Site: cross-site": {"Sec-Fetch-Site": "cross-site"},
    }.items():
        s, _, d, _ = book(user["token"], headers)
        check("О3.3", f"{name}: зміна з дійсним токеном — 403 до виконання",
              s == 403 and d["type"].endswith("foreign-origin") and count() == before, {"status": s, "bookings": count()})
    s = login("patient1", "patient-pass", headers={"Origin": EVIL_ORIGIN})[0]
    check("О3.3", "вхід зі стороннього Origin — 403", s == 403, {"status": s})

    s, h, _, _ = book(user["token"], {"Origin": OWN_ORIGIN, "Sec-Fetch-Site": "same-site"})
    check("О3.3", "свій Origin: запис створено, відповідь дозволено читати",
          s == 201 and h.get("access-control-allow-origin") == OWN_ORIGIN and count() == before + 1,
          {"status": s, "allow_origin": h.get("access-control-allow-origin")})


def check_attempts(patients: list[dict]) -> None:
    def name(p: dict) -> str:
        return c.psql(f"SELECT login FROM app_user WHERE id = '{p['id']}'")

    users = [name(p) for p in patients]
    bases = (c.APP_A, c.APP_B)
    tries = [login(users[0], "wrong", bases[i % 2])[0] for i in range(10)]
    blocked = login(users[0], "wrong", c.APP_A)
    right = login(users[0], PASSWORD, c.APP_B)
    check("Д3.3", "10 спроб через обидва екземпляри — 401, далі 429 з Retry-After, навіть із правильним паролем",
          set(tries) == {401} and blocked[0] == right[0] == 429 and int(blocked[1]["retry-after"]) > 0,
          {"tries": Counter(tries), "next": blocked[0], "right_password": right[0], "retry_after": blocked[1].get("retry-after")})
    s = login(users[1], PASSWORD, c.APP_A)[0]
    check("Д3.3", "інший користувач із тієї самої адреси входить", s == 200, {"status": s})

    ghost = f"ghost-{tag}"
    tries = Counter(login(ghost, "wrong")[0] for _ in range(12))
    check("Д3.3", "невідомий логін обмежується так само", tries == {401: 10, 429: 2}, tries)

    first = {login(users[2], "wrong")[0] for _ in range(9)}
    middle = login(users[2], PASSWORD)[0]
    second = {login(users[2], "wrong")[0] for _ in range(9)}
    check("Д3.3", "успішний вхід обнуляє лічильник", first == second == {401} and middle == 200,
          {"before": list(first), "login": middle, "after": list(second)})

    spoofed = Counter(login(users[3], "wrong", headers={"X-Forwarded-For": f"10.0.0.{i}"})[0] for i in range(12))
    check("Д3.3", "підроблений X-Forwarded-For через nginx не обходить межу", spoofed == {401: 10, 429: 2}, spoofed)

    # Прямий порт екземпляра (без nginx) імітує підбір з багатьох адрес.
    many = Counter(login(users[4], "wrong", c.APP_A, {"X-Forwarded-For": f"10.0.1.{i}"})[0] for i in range(55))
    check("Д3.3", "підбір із 55 адрес: 50 спроб на логін, далі 429", many == {401: 50, 429: 5}, many)

    stranger = Counter(login(users[11], "wrong", c.APP_A, {"X-Forwarded-For": "10.0.2.1"})[0] for _ in range(60))
    owner = login(users[11], PASSWORD, c.APP_B, {"X-Forwarded-For": "10.0.2.2"})[0]
    check("Д3.3", "60 спроб з однієї адреси не блокують власника з іншої", stranger == {401: 10, 429: 50} and owner == 200,
          {"stranger": stranger, "owner": owner})

    statuses: list[int] = []
    barrier = threading.Barrier(20)

    def attempt(i: int) -> None:
        barrier.wait()
        statuses.append(login(users[5], "wrong", bases[i % 2])[0])

    threads = [threading.Thread(target=attempt, args=(i,)) for i in range(20)]
    [t.start() for t in threads]
    [t.join() for t in threads]
    check("Д3.3", "20 одночасних спроб: перевірено рівно 10", Counter(statuses) == {401: 10, 429: 10}, Counter(statuses))

    def timing(logins: list[str]) -> float:
        return statistics.median(login(u, "wrong")[3] * 1000 for u in logins for _ in range(8))

    timing(users[6:8])  # розігрів
    unknown = [f"none-{tag}-{i}" for i in range(3)]
    known_ms, unknown_ms = timing(users[8:11]), timing(unknown)
    check("Д3.3", "час відповіді не видає, чи існує логін (різниця медіан до 25 %)",
          abs(known_ms - unknown_ms) <= 0.25 * max(known_ms, unknown_ms),
          {"known_ms": round(known_ms, 1), "unknown_ms": round(unknown_ms, 1)})


def main() -> int:
    c.utf8_stdout()
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", default="web/results/lab3/access")
    a = ap.parse_args()
    c.wait_ready()
    c.reset_day(DAY)
    patients = c.register(15, "lab3")
    staff = login("registrar", "registrar-pass")[2]["access_token"]
    try:
        check_login()
        check_access(patients[0], patients[1], staff)
        c.reset_day(DAY)
        check_browser(patients[2])
        check_attempts(patients[3:])
    finally:
        c.reset_day(DAY)
    passed = sum(r["ok"] for r in results)
    print(f"\n{passed}/{len(results)}", c.save(a.out, "summary.json", results))
    return 0 if passed == len(results) else 1


if __name__ == "__main__":
    sys.exit(main())
