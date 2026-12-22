"""Вхід і доступ (Web ЛР3).

Токен — випадковий рядок (256 біт) у заголовку `Authorization: Bearer`; у базі лише його SHA-256.
Сесія спільна для app-a й app-b, тож вихід одразу діє на обох екземплярах.

  routes.py        маршрути /v1/auth/*, /v1/me
  dependencies.py  User, Staff — хто виконує запит
  passwords.py     облікові записи й перевірка пароля
  sessions.py      відкриття, пошук і знищення сесії
  attempts.py      обмеження спроб входу (Д3.3)
  jwt.py           JWT HS256 (Д3.1) і перевірка RS256 токенів провайдера (Д3.2)
  oidc.py          вхід через OpenID Connect, Keycloak (Д3.2)
"""

from .dependencies import Staff, User
from .oidc import router as oidc_router
from .routes import router

__all__ = ["Staff", "User", "oidc_router", "router"]
