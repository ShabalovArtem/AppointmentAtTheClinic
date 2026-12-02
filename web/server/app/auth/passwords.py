"""Облікові записи й паролі: bcrypt з pgcrypto, хеш і сіль у app_user.password_hash."""

import uuid
from typing import Any

import psycopg

BCRYPT_COST = 10
# Хеш тієї самої вартості: для невідомого логіна виконується така сама робота, тож за часом
# відповіді не видно, чи існує обліковий запис.
_DUMMY_HASH = f"$2a${BCRYPT_COST}$" + "." * 53


class LoginTaken(Exception):
    pass


async def create_patient(conn: psycopg.AsyncConnection, login: str, name: str, password: str) -> dict[str, Any]:
    try:
        return await (
            await conn.execute(
                """INSERT INTO app_user (id, login, name, password_hash, role)
                   VALUES (%s, %s, %s, crypt(%s, gen_salt('bf', %s)), 'patient')
                   RETURNING id, login, name, role""",
                (f"p-{uuid.uuid4().hex[:12]}", login, name, password, BCRYPT_COST),
            )
        ).fetchone()
    except psycopg.errors.UniqueViolation:
        raise LoginTaken from None


async def verify(conn: psycopg.AsyncConnection, login: str, password: str) -> dict[str, Any] | None:
    user = await (
        await conn.execute("SELECT id, login, name, role, password_hash FROM app_user WHERE login = %s", (login,))
    ).fetchone()
    stored = user.pop("password_hash") if user else _DUMMY_HASH
    row = await (await conn.execute("SELECT crypt(%s, %s) = %s AS ok", (password, stored, stored))).fetchone()
    return user if user and row["ok"] else None
