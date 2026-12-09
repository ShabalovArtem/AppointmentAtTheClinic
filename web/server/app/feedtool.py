"""Інструмент дослідів ЛР5 (у контейнері app-a): `python -m app.feedtool send <user_id> <n> [--size B]` | `trim`.

send — n сповіщень типу demo.message тим самим шляхом, що й предметні (notifications.add: позиція, рядок
стрічки й подія outbox в одній транзакції), без створення записів до лікаря. Потрібен повільному клієнту
(Д5.6) і перевіркам стрічки. trim — одна прогонка видалення за строком зберігання (Д5.8), не чекаючи
фонового циклу.
"""

import argparse
import asyncio

from . import db
from . import feed
from . import notifications


async def send(user_id: str, n: int, size: int) -> None:
    text = "x" * size
    async with db.connection() as conn:
        for i in range(n):
            async with conn.transaction():
                position = await notifications.add(conn, user_id, "demo.message", {"n": i + 1, "text": text})
            if position is None:
                raise SystemExit(f"no user {user_id}")
    print(f"sent {n}, last position {position}")


async def trim() -> None:
    total = 0
    while (users := await feed.trim_once()) > 0:
        total += users
    print(f"trimmed users {total}")


async def main() -> None:
    parser = argparse.ArgumentParser()
    sub = parser.add_subparsers(dest="command", required=True)
    s = sub.add_parser("send")
    s.add_argument("user_id")
    s.add_argument("n", type=int)
    s.add_argument("--size", type=int, default=16)
    sub.add_parser("trim")
    args = parser.parse_args()
    await db.open_pool(size=1)
    try:
        await (send(args.user_id, args.n, args.size) if args.command == "send" else trim())
    finally:
        await db.close_pool()


if __name__ == "__main__":
    asyncio.run(main())
