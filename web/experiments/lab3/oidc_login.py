"""Web Д3.2: вхід через OpenID Connect із готовим провайдером (Keycloak), Authorization Code + PKCE.

Скрипт проходить той самий шлях, що й браузер (frontend/src/site/oidc.js), без браузера:
  GET /v1/auth/oidc/config -> сторінка входу Keycloak (code_challenge S256, state, nonce) -> форма логіна й пароля
  -> переадресація на redirect_uri?code&state -> POST /v1/auth/oidc/callback {code, code_verifier, redirect_uri, nonce}.
Перевіряється:
  - user1 (роль realm user) входить як patient, staff1 (роль staff) — як staff: функцію персоналу дозволено лише йому;
  - сесія — звичайна локальна: /v1/me на app-a й app-b, вихід — 401;
  - повторний вхід — той самий локальний користувач (зв'язок за issuer + sub, а не за логіном);
  - той самий код удруге, хибний code_verifier (PKCE), чужий nonce, недозволений redirect_uri — відмова;
  - локальний вхід паролем Keycloak до запису kc.* неможливий.
Користувачі Keycloak — у web/configs/keycloak/realm-project.json (user1/user1-pass, staff1/staff1-pass).

Із кореня проєкту (docker compose up -d keycloak app-a app-b nginx):  python web/experiments/lab3/oidc_login.py
"""

import base64
import hashlib
import html
import http.cookiejar
import re
import secrets
import sys
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "lab2"))
import lab2common as c  # noqa: E402

ORIGIN = "http://localhost:8081"
REDIRECT = "http://localhost:8081/"
results: list[dict] = []


def check(name: str, ok, evidence) -> None:
    results.append({"check": name, "ok": bool(ok), "evidence": evidence})
    print(f"{'OK  ' if ok else 'FAIL'} {name}")


class StopAtClient(urllib.request.HTTPRedirectHandler):
    """Не йти за переадресацією на redirect_uri: код потрібен самому скрипту, як і JavaScript клієнта."""

    def redirect_request(self, req, fp, code, msg, headers, newurl):
        if newurl.startswith(REDIRECT):
            raise urllib.error.HTTPError(newurl, code, msg, headers, fp)
        return super().redirect_request(req, fp, code, msg, headers, newurl)


def authorize(user: str, password: str) -> dict:
    """-> {code, state, verifier, nonce}: вхід на сторінці Keycloak, як у браузері."""
    cfg = c.call(c.NGINX, "GET", "/v1/auth/oidc/config")[2]
    verifier = secrets.token_urlsafe(48)
    challenge = base64.urlsafe_b64encode(hashlib.sha256(verifier.encode()).digest()).rstrip(b"=").decode()
    state, nonce = secrets.token_urlsafe(16), secrets.token_urlsafe(16)
    url = cfg["authorization_endpoint"] + "?" + urllib.parse.urlencode({
        "response_type": "code", "client_id": cfg["client_id"], "redirect_uri": REDIRECT, "scope": cfg["scope"],
        "state": state, "nonce": nonce, "code_challenge": challenge, "code_challenge_method": "S256"})
    jar = http.cookiejar.CookieJar()
    opener = urllib.request.build_opener(urllib.request.HTTPCookieProcessor(jar), StopAtClient)
    page = opener.open(url, timeout=15).read().decode()
    for cookie in jar:  # Keycloak ставить Secure; браузер вважає http://localhost безпечним і надсилає їх, cookiejar — ні
        cookie.secure = False
    action = html.unescape(re.search(r'<form[^>]*action="([^"]+)"', page).group(1))
    try:
        opener.open(action, urllib.parse.urlencode({"username": user, "password": password}).encode(), timeout=15)
        raise SystemExit(f"Keycloak did not redirect for {user}: wrong password?")
    except urllib.error.HTTPError as e:
        location = e.headers.get("Location") or e.url
    query = urllib.parse.parse_qs(urllib.parse.urlparse(location).query)
    return {"code": query["code"][0], "state": query["state"][0], "sent_state": state, "verifier": verifier,
            "nonce": nonce, "config": cfg}


def callback(a: dict, **override):
    body = {"code": a["code"], "code_verifier": a["verifier"], "redirect_uri": REDIRECT, "nonce": a["nonce"], **override}
    return c.call(c.NGINX, "POST", "/v1/auth/oidc/callback", body, headers={"Origin": ORIGIN})


def main() -> int:
    c.utf8_stdout()
    a = authorize("user1", "user1-pass")
    check("Keycloak повертає код і той самий state; у конфігурації S256",
          a["state"] == a["sent_state"] and a["config"]["code_challenge_method"] == "S256", a["config"])
    s, h, d, _ = callback(a)
    token, user = d["access_token"], d["user"]
    check("user1: обмін коду — 200, локальна сесія, роль patient, логін kc.user1",
          s == 200 and user["role"] == "patient" and user["login"] == "kc.user1" and h.get("cache-control") == "no-store",
          {"status": s, "user": user, "token_kind": d.get("token_kind")})
    check("сесія діє на app-a і app-b", c.call(c.APP_A, "GET", "/v1/me", token=token)[0] ==
          c.call(c.APP_B, "GET", "/v1/me", token=token)[0] == 200, None)
    staff_only = c.call(c.NGINX, "GET", "/v1/doctor-days", token=token)[0]
    check("пацієнт із Keycloak не має функції персоналу (403)", staff_only == 403, staff_only)

    replay = callback(a)
    check("той самий код удруге — 401 (код одноразовий)", replay[0] == 401, replay[2])
    b = authorize("user1", "user1-pass")
    bad_verifier = callback(b, code_verifier=secrets.token_urlsafe(48))
    check("хибний code_verifier — 401 (PKCE)", bad_verifier[0] == 401, bad_verifier[2])
    b = authorize("user1", "user1-pass")
    bad_nonce = callback(b, nonce=secrets.token_urlsafe(16))
    check("чужий nonce — 401", bad_nonce[0] == 401, bad_nonce[2])
    bad_redirect = callback(b, redirect_uri="http://evil.example/")
    check("недозволений redirect_uri — 400 до звернення до провайдера", bad_redirect[0] == 400, bad_redirect[2])

    again = callback(authorize("user1", "user1-pass"))[2]
    links = c.psql(f"SELECT count(*) FROM oidc_identity WHERE user_id = '{user['id']}'")
    check("повторний вхід — той самий локальний користувач (issuer + sub)",
          again["user"]["id"] == user["id"] and links == "1", {"first": user["id"], "again": again["user"]["id"]})

    st = callback(authorize("staff1", "staff1-pass"))[2]
    staff_token = st["access_token"]
    check("staff1 (роль staff у Keycloak) — роль staff, функція персоналу 200",
          st["user"]["role"] == "staff" and c.call(c.NGINX, "GET", "/v1/doctor-days", token=staff_token)[0] == 200,
          st["user"])

    local = c.call(c.NGINX, "POST", "/v1/auth/login", {"login": "kc.user1", "password": "user1-pass"})[0]
    check("пароль Keycloak не дає локального входу до kc.user1 (401)", local == 401, local)
    out = c.call(c.NGINX, "POST", "/v1/auth/logout", token=token, headers={"Origin": ORIGIN})[0]
    check("вихід — 204, далі токен 401", out == 204 and c.call(c.NGINX, "GET", "/v1/me", token=token)[0] == 401, out)
    c.call(c.NGINX, "POST", "/v1/auth/logout", token=staff_token, headers={"Origin": ORIGIN})

    ok = all(r["ok"] for r in results)
    path = c.save("web/results/lab3/oidc", "summary.json", {"checks": results, "ok": ok,
                  "passed": sum(r["ok"] for r in results), "total": len(results)})
    print(f"{sum(r['ok'] for r in results)}/{len(results)} -> {path}")
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
