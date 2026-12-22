"""DPC Д3.3: ідемпотентність API кол-центру (заголовок Idempotency-Key на POST /v1/booking-requests).

  1. повтор із тим самим ключем і тілом — 202, той самий id, Idempotent-Replayed: true; рядок запиту один;
  2. той самий ключ з іншим тілом — 409 idempotency-key-reused;
  3. 20 одночасних запитів з одним ключем і тілом — усі отримують той самий id, рядків booking_request і
     ключів — по одному, запит оброблено один раз (слот зайнято один раз);
  4. без заголовка повтор request_id, як і раніше, — 409 duplicate-request.

Із кореня проєкту:  python DPC/experiments/lab3/idempotency_check.py
"""

import json
import sys
import threading
import urllib.error
import urllib.request
import uuid
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent))
import lab3common as c  # noqa: E402

results: list[dict] = []


def check(name: str, ok, evidence) -> None:
    results.append({"check": name, "ok": bool(ok), "evidence": evidence})
    print(f"{'OK  ' if ok else 'FAIL'} {name}")


def post(body: dict, key: str | None) -> tuple[int, dict, dict]:
    req = urllib.request.Request(c.API + "/v1/booking-requests", data=json.dumps(body).encode(), method="POST")
    req.add_header("Authorization", f"Bearer {c.TOKEN}")
    req.add_header("Content-Type", "application/json")
    if key:
        req.add_header("Idempotency-Key", key)
    try:
        with urllib.request.urlopen(req, timeout=30) as r:
            return r.status, {k.lower(): v for k, v in r.headers.items()}, json.loads(r.read())
    except urllib.error.HTTPError as e:
        return e.code, {k.lower(): v for k, v in e.headers.items()}, json.loads(e.read() or b"null")


def body(tag: str) -> dict:
    return {"request_id": f"idem-{tag}", "doctor_day_id": "dd-main", "patient_id": f"cc-idem-{tag}", "slots": 1}


def main() -> int:
    c.utf8_stdout()
    tag, key = uuid.uuid4().hex[:10], f"idem-{uuid.uuid4().hex}"
    first, second = post(body(tag), key), post(body(tag), key)
    rows = c.psql(f"SELECT count(*) FROM booking_request WHERE id = 'idem-{tag}'")
    check("повтор із тим самим ключем і тілом — той самий id, Idempotent-Replayed",
          first[0] == second[0] == 202 and first[2]["id"] == second[2]["id"]
          and second[1].get("idempotent-replayed") == "true" and rows == "1",
          {"first": first[2], "second": second[2], "rows": rows})
    other = post({**body(tag), "slots": 2}, key)
    check("той самий ключ з іншим тілом — 409 idempotency-key-reused",
          other[0] == 409 and other[2]["type"].endswith("idempotency-key-reused"), other[2])

    c.wait_final(f"idem-{tag}")  # перший запит має завершитися, інакше його слот потрапить у різницю нижче
    tag2, key2 = uuid.uuid4().hex[:10], f"idem-{uuid.uuid4().hex}"
    before = c.resource("dd-main")["slots_taken"]
    barrier, replies = threading.Barrier(20), []

    def go():
        barrier.wait()
        replies.append(post(body(tag2), key2))

    threads = [threading.Thread(target=go) for _ in range(20)]
    [t.start() for t in threads]
    [t.join() for t in threads]
    final = c.wait_final(f"idem-{tag2}")
    counts = c.psql(f"SELECT (SELECT count(*) FROM booking_request WHERE id = 'idem-{tag2}') || '|' || "
                    f"(SELECT count(*) FROM dpc_idempotency WHERE key = '{key2}') || '|' || "
                    f"(SELECT count(*) FROM booking WHERE request_id = 'idem-{tag2}')").split("|")
    after = c.resource("dd-main")["slots_taken"]
    check("20 одночасних дублікатів — одне приймання, слот зайнято один раз",
          {r[0] for r in replies} == {202} and {r[2]["id"] for r in replies} == {f"idem-{tag2}"}
          and counts == ["1", "1", "1"] and final and final["state"] == "done" and after - before == 1,
          {"statuses": sorted(r[0] for r in replies), "replayed": sum(r[1].get("idempotent-replayed") == "true"
                                                                       for r in replies),
           "booking_request/keys/bookings": counts, "slots_taken_delta": after - before})
    plain = post(body(tag), None)
    check("без заголовка повтор request_id — 409 duplicate-request",
          plain[0] == 409 and plain[2]["type"].endswith("duplicate-request"), plain[2])
    ok = all(r["ok"] for r in results)
    path = c.save("DPC/results/lab3/idempotency", "summary.json", {"checks": results, "ok": ok})
    print(f"{sum(r['ok'] for r in results)}/{len(results)} -> {path}")
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
