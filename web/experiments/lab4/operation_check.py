"""Асинхронна операція, outbox, обробник (Web О4.1-О4.3, Д4.1).

Із кореня проєкту (стек запущено):  python web/experiments/lab4/operation_check.py [--ops 12]

1. Контракт запуску: 202 + Location + Retry-After; повтор із тим самим ключем через інший екземпляр —
   та сама операція; той самий ключ для іншого запису — 422; без ключа — 400; друга перевірка запису
   іншим ключем — 409; чужа операція — 404; If-None-Match з поточним ETag — 304.
2. --ops пацієнтів одночасно запускають перевірку (симулятор із типовими частками картки). Для кожної
   операції: кінцевий стан узгоджений (succeeded <-> confirmed і один ефект; failed policy-rejected <->
   cancelled і жодного ефекту), одне сповіщення, одна позначка обробника, події опубліковані у форматі
   CloudEvents; зайняті слоти дня дорівнюють сумі активних записів.
3. Тимчасова недоступність: симулятор «лежить» 3 с — обробник повторює тим самим ключем і завершує.
4. Часова умова: утримання сплило — 409 hold-expired; прострочене утримання стає expired, слоти повертаються.
"""

import argparse
import sys
import time
import uuid
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent))
import lab4common as w  # noqa: E402
from lab4common import c  # noqa: E402

CE_FIELDS = {"specversion", "id", "source", "type", "subject", "time", "datacontenttype", "data"}
results: list[dict] = []


def check(name: str, ok, evidence) -> None:
    results.append({"check": name, "ok": bool(ok), "evidence": evidence})
    print(f"{'OK  ' if ok else 'FAIL'} {name}: {evidence}")


def contract() -> None:
    owner, other = w.patient_with_booking("lab4o"), w.patient_with_booking("lab4o")
    s, _, _, _ = c.call(c.NGINX, "POST", f"/v1/bookings/{owner['booking']}/coverage-checks", {}, token=owner["token"])
    check("без Idempotency-Key", s == 400, s)

    key = f"lab4-{uuid.uuid4()}"
    s1, h1, op = w.start_check(owner, key, base=c.APP_A)
    check("202, Location, Retry-After", s1 == 202 and h1.get("location") == f"/v1/operations/{op.get('id')}"
          and h1.get("retry-after", "").isdigit() and op.get("status") == "pending" and op.get("version") == 1,
          {"status": s1, "location": h1.get("location"), "retry_after": h1.get("retry-after"), "body": op})
    s2, h2, op2 = w.start_check(owner, key, base=c.APP_B)
    check("повтор із тим самим ключем через інший екземпляр — та сама операція",
          s2 == 202 and op2.get("id") == op["id"] and h2.get("idempotent-replayed") == "true",
          {"status": s2, "id": op2.get("id"), "instance": h2.get("x-instance")})
    s3, _, d3, _ = c.call(c.NGINX, "POST", f"/v1/bookings/{other['booking']}/coverage-checks", {}, token=owner["token"],
                       headers={"Idempotency-Key": key})
    check("той самий ключ для іншого запису — 422", s3 == 422, (d3 or {}).get("type"))
    s4, _, d4 = w.start_check(owner)
    check("друга перевірка того самого запису іншим ключем — 409", s4 == 409
          and d4.get("operation_id") == op["id"], d4.get("type"))
    s5, _, _, _ = c.call(c.NGINX, "GET", f"/v1/operations/{op['id']}", token=other["token"])
    s6, _, _, _ = c.call(c.NGINX, "GET", "/v1/operations/op-missing", token=other["token"])
    check("чужа й відсутня операція — однаковий 404", s5 == s6 == 404, [s5, s6])
    s7, h7, _, _ = c.call(c.NGINX, "GET", f"/v1/operations/{op['id']}", token=owner["token"])
    s8, _, _, _ = c.call(c.NGINX, "GET", f"/v1/operations/{op['id']}", token=owner["token"],
                         headers={"If-None-Match": h7.get("etag", "")})
    s9, _, _, _ = c.call(c.NGINX, "GET", f"/v1/operations/{op['id']}", token=owner["token"],
                         headers={"If-None-Match": '"0"'})
    check("If-None-Match: та сама версія — 304, інша — 200", s8 == 304 and s9 == 200, {"etag": h7.get("etag"), "same": s8, "other": s9})
    final, _ = w.wait_operation(owner, op["id"])
    versions = final.get("version")
    check("стани pending -> running -> кінцевий, версія 3", final["status"] in w.FINAL and versions == 3,
          {"status": final["status"], "version": versions, "result": final.get("result")})


def one_operation(patient: dict) -> dict:
    s, h, op = w.start_check(patient)
    if s != 202:
        return {"start": s, "body": op}
    final, polls = w.wait_operation(patient, op["id"])
    return {"patient": patient, "op": final, "polls": polls}


def many(n: int) -> None:
    patients = [w.patient_with_booking("lab4m") for _ in range(n)]
    started = time.monotonic()
    with ThreadPoolExecutor(n) as pool:
        runs = list(pool.map(one_operation, patients))
    took = time.monotonic() - started
    ops = [r["op"] for r in runs if "op" in r]
    eff = w.effects([o["id"] for o in ops])
    rows, bad = [], []
    for r in runs:
        if "op" not in r:
            bad.append(r)
            continue
        op, bk = r["op"], w.booking(r["patient"])
        ev = w.evidence(op["id"], bk["id"])
        ok, what = w.consistent(op, bk, eff, ev)
        rows.append({"operation": op["id"], "status": op["status"], "booking": bk["status"], "ok": ok, "what": what,
                     "polls": r["polls"], "attempts": op.get("attempts")})
        if not ok:
            bad.append(rows[-1])
    succeeded = sum(1 for x in rows if x["status"] == "succeeded")
    check(f"{n} одночасних операцій — кінцевий стан узгоджений", not bad and len(rows) == n,
          {"succeeded": succeeded, "rejected": len(rows) - succeeded, "seconds": round(took, 1), "bad": bad})
    total = sum(v["effects"] for v in eff.values())
    check("ефектів у страховій стільки, скільки успішних операцій; дублікатів немає", total == succeeded
          and not any(v["effects"] > 1 for v in eff.values()), {"effects": total, "succeeded": succeeded})

    sample = w.evidence(ops[0]["id"], ops[0]["booking_id"])
    types = [e["type"] for e in sample["events"]]
    envelope = w.db_rows(f"SELECT envelope FROM outbox WHERE envelope->>'id' = '{sample['events'][1]['id']}'")[0]["envelope"]
    check("події в outbox: booking.created, coverage.requested, результат; усі опубліковані",
          types[:2] == ["booking.created", "coverage.requested"] and types[2] in ("coverage.approved", "coverage.rejected")
          and all(e["published"] for e in sample["events"]), sample["events"])
    check("конверт CloudEvents 1.0; ключ повідомлення — ідентифікатор сутності",
          CE_FIELDS <= envelope.keys() and envelope["specversion"] == "1.0"
          and all(e["message_key"] in (ops[0]["id"], ops[0]["booking_id"], e["message_key"]) for e in sample["events"])
          and envelope["subject"] == ops[0]["id"], envelope)
    day = w.day_state()
    check("слоти дня = сума активних записів (відхилені повернули слоти)", day["slots_taken"] == day["active"], day)


def unavailable() -> None:
    patient = w.patient_with_booking("lab4u")
    w.sim_down(3)
    s, _, op = w.start_check(patient)
    final, _ = w.wait_operation(patient, op["id"])
    retries = [x for x in w.logs("worker", "2m") if x.get("event") == "insurer.retry" and x.get("operation_id") == op["id"]]
    check("страхова недоступна 3 с — повтор тим самим ключем, операція завершилась",
          s == 202 and final["status"] in w.FINAL and retries and final.get("attempts", 0) > 1,
          {"status": final["status"], "attempts": final.get("attempts"), "retries": [r.get("reason") for r in retries]})


def expired_hold() -> None:
    patient = w.patient_with_booking("lab4e")
    before = w.day_state()  # до того, як утримання стане простроченим: прибирання може спрацювати будь-якої миті
    c.psql(f"UPDATE booking SET expires_at = now() - interval '1 second' WHERE id = '{patient['booking']}'")
    s, _, d = w.start_check(patient)
    check("утримання сплило — 409 hold-expired, операції немає", s == 409 and d.get("type", "").endswith("hold-expired"),
          {"status": s, "type": d.get("type")})
    deadline = time.monotonic() + 40
    while time.monotonic() < deadline and w.booking(patient)["status"] == "held":
        time.sleep(1)
    after = w.day_state()
    check("прострочене утримання стає expired, слот повертається", w.booking(patient)["status"] == "expired"
          and after["slots_taken"] == before["slots_taken"] - 1 and after["slots_taken"] == after["active"],
          {"before": before, "after": after})


def main() -> int:
    c.utf8_stdout()
    ap = argparse.ArgumentParser()
    ap.add_argument("--ops", type=int, default=12)
    ap.add_argument("--out", default="web/results/lab4/operation")
    a = ap.parse_args()

    c.wait_ready()
    w.sim_mode()  # типові частки картки: 15 % відмов, 5 % 503, 1-6 с
    w.sim_reset()
    contract()
    many(a.ops)
    unavailable()
    expired_hold()

    passed = sum(r["ok"] for r in results)
    path = c.save(a.out, "summary.json", {"passed": passed, "total": len(results), "checks": results})
    print(f"{passed}/{len(results)} -> {path}")
    return 0 if passed == len(results) else 1


if __name__ == "__main__":
    sys.exit(main())
