"""Web ЛР6, О6.1: запланована зміна «типи прийому» крок за кроком і повернення попередньої версії.

    python web/experiments/lab6/upgrade_check.py            # стенд: схема N, писачі v1 (скидання - reset_n.sql)

Кроки (розширення - перехідний режим - заповнення - прапорець - скорочення):
  1. N: app-a, app-b, api DPC - образи v1, схема до 011.
  2. Розширення 011-012 під працюючою N: N працює далі.
  3. app-a -> v2 (прапорець вимкнено): змішаний стан; рядки обох версій читаються обома; той самий ключ
     ідемпотентності на N і на N+1 дає той самий запис.
  4. Спроба ввімкнути прапорець - відмова (писачі v1, рядки без типу).
  5. Повернення N до межі: app-a -> v1; дані після нього.
  6. Усі писачі -> v2; заповнення порціями; перевірка 0 рядків без типу.
  7. Прапорець - ввімкнено; нова поведінка.
  8. Повернення N після прапорця (до скорочення): вимкнути прапорець, app-a -> v1, скасування огляду
     повертає 2 слоти; назад - v2, дозаповнення, прапорець.
  9. Скорочення 013. Межа: N на app-a - 500 на створенні запису.
 10. За межею: down-скрипт 013 (без зміни даних) - N знову працює; назад - v2, дозаповнення, 013.
Скидає СХЕМУ стенду до N (reset_n.sql): видаляє колонку visit_type разом із даними - лише для досліду.
"""

import argparse
import time
import uuid

import lab6common as k
from lab6common import c

ACTIVE = "('held', 'confirmed', 'visited', 'no_show')"


def invariant_ok() -> bool:
    return k.c.psql(f"""SELECT d.slots_taken = coalesce(sum(b.slots), 0) FROM doctor_day d
                        LEFT JOIN booking b ON b.doctor_day_id = d.id AND b.status IN {ACTIVE}
                        WHERE d.id = '{k.DAY}' GROUP BY d.slots_taken""") == "t"


def main() -> int:
    c.utf8_stdout()
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", default="web/results/lab6/upgrade")
    a = ap.parse_args()
    k.ensure_images()

    k.note("1. версія N: app-a, app-b, api - v1; схема до 011")
    k.deploy(k.V1, "app-a", "app-b", "api")
    c.psql((c.ROOT / "web/experiments/lab6/reset_n.sql").read_text(encoding="utf-8"))
    k.check("писачі - версія N", all(k.version(s) == "1" for s in ("app-a", "app-b", "api")),
            {s: k.version(s) for s in ("app-a", "app-b", "api")})
    p = k.patients(12, "l6up")
    tok = [x["token"] for x in p]
    s1, b_n1 = k.book(c.APP_A, tok[0], {"slots": 1})
    s2, b_n2 = k.book(c.APP_B, tok[1], {"slots": 2})
    k.check("N: записи на 1 і 2 слоти", (s1, s2) == (201, 201), {"app-a": s1, "app-b": s2})

    k.note("2. розширення 011-012 під працюючою N")
    out = k.migrate("012")
    k.check("міграції 011, 012 застосовано", k.schema_versions() == ["011", "012"],
            {"applied": k.schema_versions(), "log": [ln for ln in out.splitlines() if "applied" in ln]})
    s1, b_n3 = k.book(c.APP_A, tok[2], {"slots": 1})
    s2, _ = c.call(c.APP_B, "GET", f"/v1/bookings/{b_n1['id']}", token=tok[0])[:2]
    k.check("N після розширення: створення й читання", (s1, s2) == (201, 200),
            {"create": s1, "read": s2, "row": k.row(b_n3["id"])})

    k.note("3. app-a -> v2, прапорець вимкнено: змішаний стан")
    k.set_flag_raw(False)
    k.deploy(k.V2, "app-a")
    s, new = k.book(c.APP_A, tok[3], {"slots": 2})
    k.check("N+1 пише тип (подвійний запис) і віддає нове поле", s == 201 and new.get("visit_type") == "examination"
            and k.row(new["id"])["visit_type"] == "examination", {"status": s, "row": k.row(new.get("id", ""))})
    _, _, d_new_reads_old, _ = c.call(c.APP_A, "GET", f"/v1/bookings/{b_n2['id']}", token=tok[1])
    k.check("N+1 читає рядок N: тип за запасним правилом", d_new_reads_old.get("visit_type") == "examination"
            and k.row(b_n2["id"])["visit_type"] is None, {"response": d_new_reads_old.get("visit_type"),
                                                          "row": k.row(b_n2["id"])})
    s, _, d_old_reads_new, _ = c.call(c.APP_B, "GET", f"/v1/bookings/{new['id']}", token=tok[3])
    k.check("N читає рядок N+1: поле не знає й не віддає", s == 200 and "visit_type" not in d_old_reads_new
            and d_old_reads_new["slots"] == 2, {"status": s, "slots": d_old_reads_new.get("slots")})
    sa, da = k.book(c.APP_A, tok[4], {"visit_type": "examination"})
    sb, db = k.book(c.APP_B, tok[4], {"visit_type": "examination"})
    k.check("прапорець вимкнено: visit_type відхиляє і N+1, і N (однаково)", sa == sb == 422,
            {"N+1": [sa, da.get("errors")], "N": [sb, db.get("errors")]})
    key = uuid.uuid4().hex
    s1, first = k.book(c.APP_B, tok[5], {"slots": 1, "visit_reason": "повтор"}, key)
    s2, second = k.book(c.APP_A, tok[5], {"slots": 1, "visit_reason": "повтор"}, key)
    k.check("той самий ключ: перша спроба на N, повтор на N+1 - той самий запис", s1 == s2 == 201
            and first["id"] == second["id"], {"N": [s1, first.get("id")], "N+1": [s2, second.get("id")]})
    s, cc_n = k.call_center(p[6]["id"], 2)
    k.check("кол-центр N пише рядок без типу", s == 200 and k.row(cc_n)["visit_type"] is None, k.row(cc_n))

    k.note("4. спроба ввімкнути прапорець у змішаному стані")
    code, text = k.flags("enable", "visit-types")
    k.check("відмова: є писачі v1 і рядки без типу", code == 1 and "writers of another version" in text
            and "without visit_type" in text, text)

    k.note("5. повернення N до межі: app-a -> v1")
    k.deploy(k.V1, "app-a")
    s1, b_back = k.book(c.APP_A, tok[7], {"slots": 1})
    s2, _, d, _ = c.call(c.APP_A, "GET", f"/v1/bookings/{new['id']}", token=tok[3])
    k.check("N після повернення: створює і читає записи N+1", (s1, s2) == (201, 200) and d["slots"] == 2,
            {"create": s1, "read_new_row": s2, "new_row_after": k.row(new["id"]), "row_by_N": k.row(b_back["id"])})

    k.note("6. усі писачі -> v2; заповнення порціями")
    k.deploy(k.V2, "app-a", "app-b", "api")
    before = k.missing_types()
    code, text = k.backfill("--batch", "200")
    code2, text2 = k.backfill("--check")
    k.check("заповнення: рядків без типу 0", before > 0 and code == 0 and code2 == 0 and k.missing_types() == 0,
            {"before": before, "backfill": text, "check": text2})
    k.check("заповнення відповідає кількості слотів", k.c.psql(
        "SELECT count(*) FROM booking WHERE visit_type <> CASE slots WHEN 1 THEN 'consultation' ELSE 'examination' END")
        == "0", "consultation = 1 слот, examination = 2")

    k.note("7. прапорець: перевірка пройдена - ввімкнено")
    code, text = k.flags("enable", "visit-types")
    k.check("ввімкнено після перевірки", code == 0, text)
    time.sleep(2.5)  # FLAG_CACHE_S
    ok = c.call(c.NGINX, "GET", "/v1/visit-types")[2]
    q = [x["token"] for x in k.patients(6, "l6new")]
    r_exam = k.book(c.NGINX, q[0], {"visit_type": "examination"})
    r_none = k.book(c.NGINX, q[1], {})
    r_mism = k.book(c.NGINX, q[2], {"visit_type": "consultation", "slots": 2})
    r_old = k.book(c.NGINX, q[3], {"slots": 2})
    r_unk = k.book(c.NGINX, q[4], {"visit_type": "surgery"})
    k.check("нова поведінка", ok["enabled"] and r_exam[0] == 201 and r_exam[1]["slots"] == 2
            and r_none[0] == 201 and (r_none[1]["visit_type"], r_none[1]["slots"]) == ("consultation", 1)
            and r_mism[0] == 422 and r_mism[1]["type"].endswith("slots-mismatch")
            and r_old[0] == 201 and r_old[1]["visit_type"] == "examination"
            and r_unk[0] == 422 and r_unk[1]["type"].endswith("unknown-visit-type"),
            {"examination": [r_exam[0], r_exam[1].get("slots")], "no type": [r_none[0], r_none[1].get("visit_type"),
             r_none[1].get("slots")], "mismatch": [r_mism[0], r_mism[1].get("type")],
             "old {slots: 2}": [r_old[0], r_old[1].get("visit_type")], "unknown": [r_unk[0], r_unk[1].get("type")]})
    s, cc_v2 = k.call_center(p[8]["id"], 2)
    k.check("кол-центр N+1 пише тип", s == 200 and k.row(cc_v2)["visit_type"] == "examination", k.row(cc_v2))

    k.note("8. повернення N після прапорця, до скорочення")
    code, text = k.flags("disable", "visit-types")
    k.deploy(k.V1, "app-a")
    taken = k.slots_taken()
    s1, _, d, _ = c.call(c.APP_A, "POST", f"/v1/bookings/{r_exam[1]['id']}/cancel", {}, token=q[0])
    s2, b_n4 = k.book(c.APP_A, tok[9], {"slots": 1})
    k.check("N скасовує огляд, створений N+1: повертає 2 слоти; пише рядок без типу",
            s1 == 200 and d["status"] == "cancelled" and k.slots_taken() == taken - 2 + 1
            and k.row(b_n4["id"])["visit_type"] is None,
            {"cancel": s1, "slots_taken": [taken, k.slots_taken()], "row_by_N": k.row(b_n4["id"])})
    k.deploy(k.V2, "app-a")
    code, text = k.backfill()
    code2, text2 = k.flags("enable", "visit-types")
    k.check("назад: v2, дозаповнення, прапорець", code == 0 and code2 == 0, {"backfill": text, "flag": text2})

    k.note("9. скорочення 013 - межа повернення")
    k.migrate()
    k.check("013 застосовано: visit_type NOT NULL", "013" in k.schema_versions() and not k.column_nullable(),
            k.schema_versions())
    bad = c.psql("""DO $$ BEGIN
      INSERT INTO booking (id, channel, patient_id, doctor_day_id, slots, visit_type, status, expires_at)
      VALUES ('l6-bad', 'web', 'nobody', 'dd-main', 1, 'examination', 'held', now());
      RAISE NOTICE 'inserted';
    EXCEPTION WHEN foreign_key_violation THEN RAISE NOTICE 'rejected'; END $$;
    SELECT count(*) FROM booking WHERE id = 'l6-bad'""")
    k.check("база відхиляє огляд на 1 слот (складений ключ)", bad.endswith("0"), bad)
    k.deploy(k.V1, "app-a")
    s, d = k.book(c.APP_A, tok[10], {"slots": 1})
    k.check("N за межею: створення запису - 500 (NOT NULL)", s == 500, {"status": s, "body": d})

    k.note("10. за межею: down-скрипт 013, потім знову вперед")
    k.contract_down()
    s, b_n5 = k.book(c.APP_A, tok[10], {"slots": 1})
    k.check("після down 013 N створює записи; рядків не змінено", s == 201 and k.column_nullable(),
            {"status": s, "row": k.row(b_n5.get("id", ""))})
    k.deploy(k.V2, "app-a")
    k.backfill()
    k.migrate()
    final = {s: k.version(s) for s in ("app-a", "app-b", "api")}
    k.check("кінцевий стан: усі писачі v2, 013, прапорець увімкнено, без рядків без типу",
            set(final.values()) == {"2"} and "013" in k.schema_versions() and not k.column_nullable()
            and k.missing_types() == 0 and k.flags("status")[1].startswith("visit-types: on"), final)
    k.check("інваріант 1 дня dd-main", invariant_ok(), k.slots_taken())
    return k.finish(a.out)


if __name__ == "__main__":
    raise SystemExit(main())
