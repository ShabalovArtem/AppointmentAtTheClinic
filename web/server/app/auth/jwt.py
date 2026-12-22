"""JSON Web Token (RFC 7519) без сторонніх бібліотек.

  HS256 — власні токени доступу (Д3.1): HMAC-SHA256 спільним секретом JWT_SECRET; підписує й перевіряє лише сервер.
  RS256 — токени Keycloak (Д3.2): перевірка підпису RSASSA-PKCS1-v1_5 відкритим ключем з JWKS провайдера.
          Потрібна лише операція з відкритим ключем: s^e mod n і порівняння з очікуваним кодуванням EMSA-PKCS1-v1_5.

Алгоритм береться з налаштування, а не із заголовка токена: токен з "alg": "none" або з HS256 замість RS256
(підпис відкритим ключем як секретом) відхиляється.
"""

import base64
import hashlib
import hmac
import json
import time
from typing import Any

# DigestInfo для SHA-256 (RFC 8017 §9.2, примітка 1)
_SHA256_PREFIX = bytes.fromhex("3031300d060960864801650304020105000420")


class InvalidToken(Exception):
    pass


def b64url(data: bytes) -> str:
    return base64.urlsafe_b64encode(data).rstrip(b"=").decode()


def b64url_decode(text: str) -> bytes:
    return base64.urlsafe_b64decode(text + "=" * (-len(text) % 4))


def _split(token: str) -> tuple[dict[str, Any], dict[str, Any], bytes, bytes]:
    try:
        head, body, sig = token.split(".")
        return json.loads(b64url_decode(head)), json.loads(b64url_decode(body)), f"{head}.{body}".encode(), \
            b64url_decode(sig)
    except (ValueError, json.JSONDecodeError) as exc:
        raise InvalidToken("malformed") from exc


def encode_hs256(claims: dict[str, Any], secret: str) -> str:
    head = b64url(json.dumps({"alg": "HS256", "typ": "JWT"}, separators=(",", ":")).encode())
    body = b64url(json.dumps(claims, separators=(",", ":")).encode())
    sig = hmac.new(secret.encode(), f"{head}.{body}".encode(), hashlib.sha256).digest()
    return f"{head}.{body}.{b64url(sig)}"


def _check_time(claims: dict[str, Any], leeway_s: int) -> None:
    now = time.time()
    if not isinstance(claims.get("exp"), (int, float)) or claims["exp"] <= now - leeway_s:
        raise InvalidToken("expired")
    if isinstance(claims.get("nbf"), (int, float)) and claims["nbf"] > now + leeway_s:
        raise InvalidToken("not yet valid")


def decode_hs256(token: str, secret: str, issuer: str, leeway_s: int = 0) -> dict[str, Any]:
    header, claims, signed, sig = _split(token)
    if header.get("alg") != "HS256":
        raise InvalidToken("alg")
    expected = hmac.new(secret.encode(), signed, hashlib.sha256).digest()
    if not hmac.compare_digest(expected, sig):  # порівняння за сталий час
        raise InvalidToken("signature")
    _check_time(claims, leeway_s)
    if claims.get("iss") != issuer:
        raise InvalidToken("issuer")
    return claims


def _rsa_verify(n: int, e: int, signed: bytes, sig: bytes) -> bool:
    k = (n.bit_length() + 7) // 8
    if len(sig) != k:
        return False
    s = int.from_bytes(sig, "big")
    if s >= n:
        return False
    em = pow(s, e, n).to_bytes(k, "big")
    digest_info = _SHA256_PREFIX + hashlib.sha256(signed).digest()
    expected = b"\x00\x01" + b"\xff" * (k - len(digest_info) - 3) + b"\x00" + digest_info
    return hmac.compare_digest(em, expected)


def decode_rs256(token: str, keys: dict[str, dict[str, Any]], issuer: str, audience: str,
                 leeway_s: int = 30) -> dict[str, Any]:
    """keys — JWKS провайдера за kid. Перевіряє підпис, iss, aud (або azp) і строк дії."""
    header, claims, signed, sig = _split(token)
    if header.get("alg") != "RS256":
        raise InvalidToken("alg")
    jwk = keys.get(header.get("kid", ""))
    if jwk is None or jwk.get("kty") != "RSA":
        raise InvalidToken("unknown key")
    n = int.from_bytes(b64url_decode(jwk["n"]), "big")
    e = int.from_bytes(b64url_decode(jwk["e"]), "big")
    if not _rsa_verify(n, e, signed, sig):
        raise InvalidToken("signature")
    _check_time(claims, leeway_s)
    if claims.get("iss") != issuer:
        raise InvalidToken("issuer")
    aud = claims.get("aud")
    audiences = aud if isinstance(aud, list) else [aud]
    if audience not in audiences and claims.get("azp") != audience:
        raise InvalidToken("audience")
    return claims
