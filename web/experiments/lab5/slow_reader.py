"""Повільний клієнт для Д5.6; виконується В МЕРЕЖІ Docker (python у контейнері app-a, код — зі stdin разом із
wsclient.py). Між шлюзом і клієнтом немає проксі портів Docker Desktop, який на Windows сам буферизує мегабайти
й ховав би зворотний тиск від шлюзу.

argv: url, пауза без читання (с). Друкує JSON: {ready, got, end}.
"""

import json
import sys
import time

url, pause = sys.argv[1], float(sys.argv[2])
ws = WS(url, rcvbuf=4096)  # noqa: F821 - WS з wsclient.py, переданого тим самим stdin
ready = ws.recv(10)
print(json.dumps({"phase": "ready", "instance": ready["instance"]}), flush=True)
time.sleep(pause)  # клієнт «не встигає»: сокет не читається, TCP-вікно заповнюється
got, end = 0, None
try:
    while True:
        if ws.recv(timeout=5).get("type") == "notification":
            got += 1
except Closed as exc:  # noqa: F821
    end = [exc.code, exc.reason]
except TimeoutError:
    end = "timeout"
print(json.dumps({"phase": "done", "instance": ready["instance"], "got": got, "end": end}), flush=True)
