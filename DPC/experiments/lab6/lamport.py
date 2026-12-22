"""Годинники Лемпорта в журналах координаторів і ресурсу (DPC Д6.2).

Сценарій О6.3 (stale_owner.py): A готує запис і зупиняється довше за TTL, B переймає роль і пише, A продовжує. Дослід
збирає журнали обох координаторів та історію ресурсу за цей час і перевіряє умову годинника «a спричинила b =>
L(a) < L(b)»:
  1. у кожному процесі час строго зростає; на ресурсі - у порядку фіксації (seq);
  2. кожне повідомлення: час у запиті < час рядка історії < час наступного рядка журналу відправника;
  3. ланцюжок через два процеси: A отримав роль -> B отримав роль (ключ /clocks/<роль>) -> B зареєструвався;
  4. зворотне хибне: під час паузи A події B одночасні з «assign.prepared» процесу A і навіть пізніші за годинником
     стіни, а час Лемпорта мають менший. Порядок (L, процес) сумісний із причинністю, але не доводить її.
Спільна часова шкала - timeline.txt поруч із summary.json.

Із кореня проєкту:  python DPC/experiments/lab6/lamport.py   (~50 с)
"""

import argparse
import json
import sys
import time
from datetime import UTC, datetime
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent))
import lab6common as c  # noqa: E402
import stale_owner  # noqa: E402

ROLE, DAY = "assigner", "wl-fenced"


def journal(service: str, since: str) -> list[dict]:
    out = c.compose("logs", "--no-log-prefix", "--since", since, service, check=False)
    return [json.loads(line) for line in out.splitlines() if line.startswith("{")]


def lives(events: list[dict]) -> list[list[dict]]:
    """Перезапуск процесу починає його годинник з нуля: перевіряється кожне життя окремо."""
    out: list[list[dict]] = []
    for e in events:
        if e["event"] == "coordinator.started" or not out:
            out.append([])
        out[-1].append(e)
    return out


def increasing(values: list[int]) -> bool:
    return all(a < b for a, b in zip(values, values[1:]))


def first(events: list[dict], event: str, **match: object) -> dict:
    return next(e for e in events if e["event"] == event and all(e.get(k) == v for k, v in match.items()))


def messages(events: list[dict], items: list[dict], owner: str) -> list[dict]:
    """Запит координатора: рядок історії й перший рядок журналу відправника після відповіді."""
    out = []
    for h in items:
        if h["owner"] != owner or h["lamport_sent"] is None:
            continue
        if h["kind"] == "assign":
            reply = next((e for e in events if e["event"] == "assign.result" and e["operation_id"] == h["operation_id"]), None)
        else:
            reply = next((e for e in events if e["event"] == "generation.registered" and e["generation"] == h["generation"]), None)
        if reply:
            out.append({"kind": h["kind"], "result": h["result"], "sent": h["lamport_sent"], "resource": h["lamport"],
                        "reply_logged": reply["lamport"]})
    return out


def main() -> int:
    c.utf8_stdout()
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", default="DPC/results/lab6/lamport")
    args = ap.parse_args()
    check, scenario = c.Checks(), c.Checks()
    c.reset()
    since = datetime.now(UTC).isoformat()
    time.sleep(1)
    try:
        facts = stale_owner.run(scenario, ROLE, DAY, "fenced")
        logs = {s: journal(s, since) for s in c.COORDINATORS}
        items = [h for h in c.history(ROLE) if h["lamport"] is not None]  # до міграції 018 часу не було
    finally:
        c.restore()

    # останнє життя, у якому є сценарій: start_owner_first перезапускає обидва процеси
    a = next(x for x in reversed(lives(logs["coordinator-a"])) if any(e["event"] == "assign.prepared" for e in x))
    b = next(x for x in reversed(lives(logs["coordinator-b"])) if any(e["event"] == "role.acquired" for e in x))
    check("сценарій О6.3 відтворено: запізнілий запис A відхилено", all(r["ok"] for r in scenario.results),
          [r["check"] for r in scenario.results])
    check("у кожному процесі час строго зростає; на ресурсі - у порядку фіксації",
          increasing([e["lamport"] for e in a]) and increasing([e["lamport"] for e in b])
          and increasing([h["lamport"] for h in items]),
          {"events_a": len(a), "events_b": len(b), "history": len(items)})

    sent = messages(a, items, "coordinator-a") + messages(b, items, "coordinator-b")
    check("кожне повідомлення: надсилання < подія ресурсу < отримання відповіді",
          len(sent) >= 4 and all(m["sent"] < m["resource"] < m["reply_logged"] for m in sent), sent)

    a_got = first(a, "role.acquired", generation=facts["generation_a"])
    b_got = first(b, "role.acquired", generation=facts["generation_b"])
    b_reg = first(b, "generation.registered", generation=facts["generation_b"])
    stale = first(a, "assign.result", result="STALE")
    chain = [("A role.acquired", a_got["lamport"]), ("B role.acquired", b_got["lamport"]),
             ("B generation.registered", b_reg["lamport"]), ("A assign.result STALE", stale["lamport"])]
    check("ланцюжок передачі ролі між процесами має зростаючий час", increasing([t for _, t in chain]), chain)

    prepared = first(a, "assign.prepared")
    during = [e for e in b if prepared["time"] < e["time"] < stale["time"]]
    # між prepared і відповіддю STALE процес A мовчав, а B нічого від нього не отримував: події одночасні
    behind = [e for e in during if e["lamport"] < prepared["lamport"]]
    check("час Лемпорта не є причинністю: події B пізніші за годинником стіни, але мають менший час, ніж у A", len(behind) > 0,
          {"a_prepared": {k: prepared[k] for k in ("time", "lamport")}, "b_events_during_pause": len(during),
           "b_smaller_lamport": [{k: e[k] for k in ("time", "lamport", "event")} for e in behind]})

    merged = [(e["lamport"], e["instance"], e["time"], e["event"]) for e in (*a, *b)]
    merged += [(h["lamport"], "resource", h["at"], f"{h['kind']} {h['owner']} g={h['generation']} {h['result']}") for h in items if h["at"] >= since[:19]]
    lines = [f"{lamport:>5}  {who:14} {moment}  {what}" for lamport, who, moment, what in sorted(merged)]
    c.save_text(args.out, "timeline.txt", "\n".join(lines) + "\n")
    return check.finish(args.out, facts=facts)


if __name__ == "__main__":
    sys.exit(main())
