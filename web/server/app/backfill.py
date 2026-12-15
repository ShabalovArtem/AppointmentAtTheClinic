"""Заповнення нових полів порціями (О6.1, крок 3 і 5 «розширення - міграція - скорочення»).

    docker compose exec app-a python -m app.backfill visit-types              # заповнити
    docker compose exec app-a python -m app.backfill visit-types --check      # лише перевірити: 0 - можна далі

Кожна порція - окрема коротка транзакція: UPDATE ... WHERE id IN (SELECT ... LIMIT n FOR UPDATE SKIP LOCKED).
Довгих блокувань немає, рядки, які саме змінює запит, пропускаються й дістануться наступному проходу. Роботу
можна перервати й продовжити: заповнені рядки не перетираються (умова visit_type IS NULL).

Тип - за тим самим запасним правилом, що й читання сервера N+1 (visit_types.SQL_TYPE), тож представлення запису
не змінюється, і version (ETag) не збільшується.
"""

import argparse
import asyncio
import sys
import time

from . import db
from .jsonlog import log

_BATCH_SQL = """
UPDATE booking SET visit_type = CASE slots WHEN 1 THEN 'consultation' ELSE 'examination' END
WHERE id IN (SELECT id FROM booking WHERE visit_type IS NULL LIMIT %s FOR UPDATE SKIP LOCKED)
"""


async def missing() -> int:
    async with db.connection() as conn:
        row = await (await conn.execute("SELECT count(*) AS n FROM booking WHERE visit_type IS NULL")).fetchone()
    return row["n"]


async def visit_types(batch: int, pause_s: float) -> dict[str, int]:
    started, total, batches = time.monotonic(), 0, 0
    while True:
        async with db.connection() as conn, conn.transaction():
            updated = (await conn.execute(_BATCH_SQL, (batch,))).rowcount
        if not updated:
            break
        total += updated
        batches += 1
        log("backfill.batch", field="booking.visit_type", updated=updated, total=total)
        await asyncio.sleep(pause_s)  # не займати базу суцільно: між порціями проходять звичайні запити
    left = await missing()
    log("backfill.done", field="booking.visit_type", updated=total, batches=batches, left=left,
        seconds=round(time.monotonic() - started, 2))
    return {"updated": total, "batches": batches, "left": left}


async def _main(args: argparse.Namespace) -> int:
    await db.open_pool(size=1)
    try:
        if args.check:
            left = await missing()
            print(f"bookings without visit_type: {left}")
            return 0 if left == 0 else 1
        result = await visit_types(args.batch, args.pause_ms / 1000)
        print(f"updated {result['updated']} in {result['batches']} batches; without visit_type: {result['left']}")
        return 0 if result["left"] == 0 else 1
    finally:
        await db.close_pool()


def main() -> int:
    ap = argparse.ArgumentParser(prog="python -m app.backfill")
    ap.add_argument("field", choices=["visit-types"])
    ap.add_argument("--batch", type=int, default=500)
    ap.add_argument("--pause-ms", type=int, default=20)
    ap.add_argument("--check", action="store_true", help="only count rows without a value; exit 1 if any")
    return asyncio.run(_main(ap.parse_args()))


if __name__ == "__main__":
    sys.exit(main())
