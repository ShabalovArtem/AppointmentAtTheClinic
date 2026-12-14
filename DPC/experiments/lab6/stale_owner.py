"""О6.3: старий власник після паузи довше за TTL; та сама історія без перевірки покоління.

Сценарій (обидва режими однакові, різняться лише перевіркою на ресурсі):
  1. coordinator-a - власник ролі (поколінням g_A), coordinator-b - резерв; WRITE_DELAY_MS розширює вікно між
     локальною перевіркою права й записом (як CS_GAP_MS у О1.4);
  2. у черзі дня пацієнт P1; звільняється слот S. A вирішує «S -> P1» (assign.prepared у журналі) і в цю
     мить docker compose pause coordinator-a - довше за TTL;
  3. під час паузи в чергу стає терміновий пацієнт P0; оренда A спливає, B бере роль (g_B > g_A), реєструє
     g_B на ресурсі й пропонує S пацієнтові P0 (терміновий - першим);
  4. docker compose unpause coordinator-a: A продовжує з того самого місця й надсилає «S -> P1» з g_A.

  fenced       (день wl-fenced, роль assigner): ресурс відхиляє запис A - STALE; A віддає роль; історія чиста.
  unprotected  (день wl-unprotected, роль assigner-unsafe, api з FENCING=off): запис A прийнято - слот S
               запропоновано двом пацієнтам, перевірка історії повідомляє про порушення (код виходу 1).

Із кореня проєкту:
  python DPC/experiments/lab6/stale_owner.py                    # fenced
  python DPC/experiments/lab6/stale_owner.py --mode unprotected
"""

import argparse
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent))
import lab6common as c  # noqa: E402
from history_check import verify  # noqa: E402

MODES = {
    "fenced": {"role": "assigner", "day": "wl-fenced", "fencing": "on"},
    "unprotected": {"role": "assigner-unsafe", "day": "wl-unprotected", "fencing": "off"},
}
WRITE_DELAY_MS = 2000
TTL_S = 5


def main() -> int:
    c.utf8_stdout()
    ap = argparse.ArgumentParser()
    ap.add_argument("--mode", choices=MODES, default="fenced")
    ap.add_argument("--out", default="")
    args = ap.parse_args()
    mode = MODES[args.mode]
    role, day = mode["role"], mode["day"]
    out = args.out or f"DPC/results/lab6/stale-owner-{args.mode}"
    check = c.Checks()

    c.reset()
    if args.mode == "unprotected":
        c.restart_api({"FENCING": "off"})
    try:
        report = run(check, role, day, args.mode)
    finally:
        c.restore()
        if args.mode == "unprotected":
            c.restart_api({})
    return check.finish(out, mode=args.mode, role=role, day=day, write_delay_ms=WRITE_DELAY_MS, **report)


def run(check: c.Checks, role: str, day: str, mode: str) -> dict:
    env = c.coord_env(role, [day], WRITE_DELAY_MS)
    first = c.start_owner_first(env, "coordinator-a")
    gen_a = first["generation"]
    p1 = c.join_waitlist(day)

    tail = c.LogTail("coordinator-a")
    try:
        time.sleep(1)  # docker compose logs -f підключився
        slot = c.free_slot(day)
        prepared = c.wait_until(lambda: tail.find("assign.prepared", f'"slot_id": {slot}'), 15,
                                "A prepared the write", every=0.05)
        c.compose("pause", "coordinator-a")
        paused_at = time.monotonic()
    finally:
        tail.close()
    p0 = c.join_waitlist(day, "urgent")

    b = c.wait_owner(role, lambda s: s["owner"] == "coordinator-b" and s["handover_complete"], 30)
    b_offer = c.wait_until(lambda: c.ops(c.history(role), kind="assign", owner="coordinator-b", slot_id=slot,
                                         result="OK"), 30, "B offered the slot")[0]
    paused_s = time.monotonic() - paused_at
    c.compose("unpause", "coordinator-a")
    a_write = c.wait_until(lambda: c.ops(c.history(role), kind="assign", owner="coordinator-a", slot_id=slot), 30,
                           "A's late write reached the resource")[0]
    time.sleep(2)  # A встигає відреагувати на відповідь (role.lost) і не пише далі
    items = c.history(role)
    a_after = [i for i in items if i["owner"] == "coordinator-a" and i["seq"] > a_write["seq"]]
    lost = c.compose("logs", "--no-log-prefix", "--since", "30s", "coordinator-a", check=False)

    check("A підготував запис S -> P1 до паузи; пауза довша за TTL",
          prepared and paused_s > TTL_S, {"prepared": prepared, "paused_s": round(paused_s, 2), "ttl_s": TTL_S})
    check("B отримав роль з більшим поколінням і зареєстрував його на ресурсі до запису A",
          b["generation"] > gen_a and b["registered"]["generation"] == b["generation"],
          {"generation_a": gen_a, "generation_b": b["generation"], "coordinator": b})
    check("B запропонував S терміновому пацієнтові P0",
          b_offer["waitlist_id"] == p0["id"] and b_offer["generation"] == b["generation"], b_offer)

    report = verify(role, [day])
    evidence = {"a_write": a_write, "writes_of_a_after": a_after,
                "a_log": [line for line in lost.splitlines() if "role.lost" in line or "assign.result" in line][-4:],
                "history_check": report}
    if mode == "fenced":
        check("запізнілий запис A з g_A відхилено (STALE) в одній транзакції з історією",
              a_write["result"] == "STALE" and a_write["generation"] == gen_a
              and a_write["current_generation"] == b["generation"], evidence)
        check("A після STALE віддав роль і більше не пише", not a_after and "role.lost" in lost, evidence)
        check("перевірка історії й інваріанта: порушень немає", report["ok"], report["checks"])
    else:
        check("без перевірки покоління запізнілий запис A прийнято (OK)",
              a_write["result"] == "OK" and not a_write["fenced"], evidence)
        check("порушення видно: слот S запропоновано двом пацієнтам, інваріант дня порушено",
              not report["checks"]["one_patient_per_slot"] and not report["checks"][f"invariant_ok[{day}]"],
              {"slots_with_two_patients": report["slots_with_two_patients"], "days": report["days"],
               "stale_accepted": report["stale_accepted"]})
    return {"slot_id": slot, "p0": p0["id"], "p1": p1["id"], "generation_a": gen_a, "generation_b": b["generation"],
            "history_ok": report["ok"]}


if __name__ == "__main__":
    sys.exit(main())
