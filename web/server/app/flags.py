"""Прапорці функцій (О6.1): таблиця feature_flag у спільній базі, кеш FLAG_CACHE_S у кожному екземплярі.

Чому база, а не змінна середовища: прапорець змінюється без перезапуску й однаково для всіх екземплярів
(розходження - не довше FLAG_CACHE_S). Якщо прочитати не вдалося, діє попереднє значення або «вимкнено»:
вимкнений прапорець - це поведінка версії N, безпечна для всіх клієнтів.

Ввімкнення - лише командою з перевіркою (типова помилка - увімкнути нову поведінку, поки працюють писачі
попередньої версії):

    docker compose exec app-a python -m app.flags status
    docker compose exec app-a python -m app.flags enable visit-types     # відмовить, якщо перевірку не пройдено
    docker compose exec app-a python -m app.flags disable visit-types    # повернення: вимикач, а не відкат даних
"""

import argparse
import asyncio
import sys
import time

import httpx
import psycopg

from . import config
from . import db
from .jsonlog import log

VISIT_TYPES = "visit-types"

_cache: dict[str, tuple[bool, float]] = {}


async def enabled(name: str) -> bool:
    value, read_at = _cache.get(name, (False, 0.0))
    if time.monotonic() - read_at < config.FLAG_CACHE_S:
        return value
    try:
        async with db.connection() as conn:
            row = await (await conn.execute("SELECT enabled FROM feature_flag WHERE name = %s", (name,))).fetchone()
        value = bool(row and row["enabled"])
    except psycopg.Error as exc:  # база недоступна або таблиці ще немає (крок розширення не застосовано)
        log("flag.read_failed", flag=name, error=type(exc).__name__, keep=value)
    _cache[name] = (value, time.monotonic())
    return value


# перевірка перед увімкненням


async def writer_versions() -> dict[str, str]:
    """Версія кожного писача записів за GET /health; немає поля - версія N ("1"); не відповідає - "unreachable"."""
    out: dict[str, str] = {}
    async with httpx.AsyncClient(timeout=3) as http:
        for url in config.FLAG_WRITERS:
            try:
                body = (await http.get(url.rstrip("/") + "/health")).json()
                out[url] = str(body.get("version", "1"))
            except (httpx.HTTPError, ValueError):
                out[url] = "unreachable"
    return out


async def readiness() -> dict[str, object]:
    """Умови ввімкнення visit-types: крок розширення застосовано, рядків без типу немає, усі писачі - N+1."""
    async with db.connection() as conn:
        migrated = await (await conn.execute(
            "SELECT count(*) AS n FROM schema_migrations WHERE version IN ('011', '012')")).fetchone()
        missing = await (await conn.execute("SELECT count(*) AS n FROM booking WHERE visit_type IS NULL")).fetchone()
    versions = await writer_versions()
    old = {url: v for url, v in versions.items() if v != config.VERSION}
    problems = []
    if migrated["n"] < 2:
        problems.append("expand migrations 011, 012 are not applied")
    if missing["n"]:
        problems.append(f"{missing['n']} bookings without visit_type: run `python -m app.backfill visit-types`")
    if old:
        problems.append(f"writers of another version: {old}")
    return {"ok": not problems, "problems": problems, "writers": versions, "bookings_without_type": missing["n"]}


async def _set(name: str, value: bool, note: str) -> None:
    async with db.connection() as conn:
        await conn.execute(
            "UPDATE feature_flag SET enabled = %s, changed_at = now(), changed_by = %s, note = %s WHERE name = %s",
            (value, config.INSTANCE, note, name))
    log("flag.changed", flag=name, enabled=value, note=note)


async def _cli(args: argparse.Namespace) -> int:
    await db.open_pool(size=1)
    try:
        if args.command == "status":
            async with db.connection() as conn:
                rows = await (await conn.execute("SELECT * FROM feature_flag ORDER BY name")).fetchall()
            for r in rows:
                print(f"{r['name']}: {'on' if r['enabled'] else 'off'} ({r['changed_at']:%Y-%m-%d %H:%M:%S}, {r['note']})")
            print("readiness:", await readiness())
            return 0
        if args.command == "disable":
            await _set(args.flag, False, "disabled by operator")
            print(f"{args.flag}: off")
            return 0
        check = await readiness()
        if not check["ok"] and not args.force:
            print(f"refused: {'; '.join(check['problems'])}")
            return 1
        await _set(args.flag, True, "enabled after check" if check["ok"] else "FORCED: " + "; ".join(check["problems"]))
        print(f"{args.flag}: on; writers {check['writers']}")
        return 0
    finally:
        await db.close_pool()


def main() -> int:
    ap = argparse.ArgumentParser(prog="python -m app.flags")
    ap.add_argument("command", choices=["status", "enable", "disable"])
    ap.add_argument("flag", nargs="?", default=VISIT_TYPES, choices=[VISIT_TYPES])
    ap.add_argument("--force", action="store_true", help="enable despite failed checks (experiments only)")
    return asyncio.run(_cli(ap.parse_args()))


if __name__ == "__main__":
    sys.exit(main())
