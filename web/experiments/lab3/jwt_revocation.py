"""Web Д3.1: JWT і дослід відкликання.

Для JWT_REVOCATION=off і on app-a та app-b перезапускаються з AUTH_TOKENS=jwt (HS256, строк JWT_TTL_MIN = 15 хв):
  1. вхід patient1 через nginx: токен — JWT {iss, sub, jti, iat, exp}; діє на app-a і app-b без спільної сесії;
  2. квиток WebSocket за цим токеном видається (зв'язок «сесія — з'єднання» О5.1 зберігається);
  3. вихід (204), потім той самий токен на app-a і app-b:
       off — 200: підпис і строк ще чинні, сервер не має чим відрізнити токен після виходу (проблема);
       on  — 401: jti у revoked_jwt до exp, перевірка за первинним ключем на кожен запит (усунення);
  4. змінений sub із чужим підписом, "alg": "none" і токен зі сплилим exp — 401 в обох режимах.
Наприкінці app-a і app-b повертаються до типового AUTH_TOKENS=opaque.

Із кореня проєкту:  python web/experiments/lab3/jwt_revocation.py
"""

import base64
import hashlib
import hmac
import json
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "lab2"))
import lab2common as c  # noqa: E402

SECRET = "dev-only-jwt-secret-0123456789abcdef"  # значення за замовчуванням із compose.yaml (лише для стенда)
results: list[dict] = []


def check(mode: str, name: str, ok, evidence) -> None:
    results.append({"mode": mode, "check": name, "ok": bool(ok), "evidence": evidence})
    print(f"{'OK  ' if ok else 'FAIL'} [{mode}] {name}")


def b64(data: bytes) -> str:
    return base64.urlsafe_b64encode(data).rstrip(b"=").decode()


def parts(token: str) -> tuple[dict, dict]:
    head, body, _ = token.split(".")
    pad = lambda s: s + "=" * (-len(s) % 4)  # noqa: E731
    return json.loads(base64.urlsafe_b64decode(pad(head))), json.loads(base64.urlsafe_b64decode(pad(body)))


def sign(claims: dict, header: dict | None = None, secret: str = SECRET) -> str:
    head = b64(json.dumps(header or {"alg": "HS256", "typ": "JWT"}).encode())
    body = b64(json.dumps(claims).encode())
    sig = hmac.new(secret.encode(), f"{head}.{body}".encode(), hashlib.sha256).digest()
    return f"{head}.{body}.{b64(sig)}"


def me(token: str, base: str) -> int:
    return c.call(base, "GET", "/v1/me", token=token)[0]


def run(mode: str) -> None:
    c.restart_apps({"AUTH_TOKENS": "jwt", "JWT_REVOCATION": mode})
    s, h, d, _ = c.call(c.NGINX, "POST", "/v1/auth/login", {"login": "patient1", "password": "patient-pass"})
    token = d["access_token"]
    header, claims = parts(token)
    check(mode, "вхід видає JWT HS256 із sub, jti, exp; строк 15 хв",
          s == 200 and d.get("token_kind") == "jwt" and header["alg"] == "HS256" and claims["sub"] == "p-1001"
          and claims["exp"] - claims["iat"] == 15 * 60 and claims.get("jti"),
          {"header": header, "claims": claims})
    check(mode, "токен діє на app-a і app-b", me(token, c.APP_A) == me(token, c.APP_B) == 200, None)
    ts = c.call(c.NGINX, "POST", "/v1/ws-tickets", token=token, headers={"Origin": "http://localhost:8081"})[0]
    check(mode, "квиток WebSocket за JWT видається (201)", ts == 201, ts)

    out = c.call(c.NGINX, "POST", "/v1/auth/logout", token=token, headers={"Origin": "http://localhost:8081"})[0]
    after = {"app-a": me(token, c.APP_A), "app-b": me(token, c.APP_B)}
    row = c.psql(f"SELECT extract(epoch FROM expires_at)::bigint FROM revoked_jwt WHERE jti = '{claims['jti']}'")
    if mode == "off":
        check(mode, "ПРОБЛЕМА: після виходу старий токен ще діє (200) до exp", out == 204 and set(after.values()) == {200},
              {"logout": out, "after_logout": after, "seconds_left": claims["exp"] - int(time.time())})
    else:
        check(mode, "після виходу старий токен відхилено (401) на обох екземплярах",
              out == 204 and set(after.values()) == {401}, {"logout": out, "after_logout": after})
        check(mode, "jti у revoked_jwt лише до exp токена", row == str(claims["exp"]),
              {"revoked_expires_at": row, "exp": claims["exp"]})

    fresh = c.call(c.NGINX, "POST", "/v1/auth/login", {"login": "patient2", "password": "patient-pass"})[2]["access_token"]
    _, other = parts(fresh)
    h2, b2, sig2 = fresh.split(".")
    forged = f"{h2}.{b64(json.dumps({**other, 'sub': 'u-registrar'}).encode())}.{sig2}"
    none_alg = f"{b64(json.dumps({'alg': 'none', 'typ': 'JWT'}).encode())}.{b2}."
    expired = sign({**other, "jti": "expired-" + other["jti"], "iat": other["iat"] - 3600, "exp": int(time.time()) - 5})
    codes = {"forged_sub": me(forged, c.NGINX), "alg_none": me(none_alg, c.NGINX), "expired": me(expired, c.NGINX),
             "untouched": me(fresh, c.NGINX)}
    check(mode, "змінений sub, alg=none і сплилий exp — 401; незмінений — 200",
          codes == {"forged_sub": 401, "alg_none": 401, "expired": 401, "untouched": 200}, codes)


def main() -> int:
    c.utf8_stdout()
    for mode in ("off", "on"):
        run(mode)
    c.restart_apps({})
    ok = all(r["ok"] for r in results)
    path = c.save("web/results/lab3/jwt", "summary.json", {"checks": results, "ok": ok,
                  "passed": sum(r["ok"] for r in results), "total": len(results)})
    print(f"{sum(r['ok'] for r in results)}/{len(results)} -> {path}")
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
