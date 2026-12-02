"""Вхід і доступ (Web ЛР3).

Токен — випадковий рядок (256 біт) у заголовку `Authorization: Bearer`; у базі лише його SHA-256.
Сесія спільна для app-a й app-b, тож вихід одразу діє на обох екземплярах.

  routes.py        маршрути /v1/auth/*, /v1/me
  dependencies.py  User, Staff — хто виконує запит
  passwords.py     облікові записи й перевірка пароля
  sessions.py      відкриття, пошук і знищення сесії
  attempts.py      обмеження спроб входу (Д3.3)
"""

from .dependencies import Staff, User
from .routes import router

__all__ = ["Staff", "User", "router"]
