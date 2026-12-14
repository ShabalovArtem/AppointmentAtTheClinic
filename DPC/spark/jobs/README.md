# Задачі Spark

Каталог підключено до всіх контейнерів Spark як `/jobs`, тому зміни видно без перезбирання образу.

| Файл | Як запускається |
|---|---|
| `report.py` (ЛР4) | Звіт Spark; `api` викликає `POST http://spark-runner:8000/jobs` – параметри в шапці файлу |
| `reference.py` (ЛР4) | Еталон без Spark; той самий запускач з `"engine": "python"` |
| `stream.py` (ЛР5) | Сервіс `stream`: потік `arrivals` → вікна 30 хв → таблиця `arrival_window`. Параметри - змінні середовища в шапці файлу. Після зміни коду - `docker compose restart stream`; зміна вікна, ключа чи `STATE_PARTITIONS` потребує нового `STREAM_QUERY` (новий checkpoint) |

Запускач `../runner.py` має два маршрути:

- `POST /jobs {script, args, py_files, engine}` → `202 {run, state}`; `engine` – `spark` (типово, `spark-submit`)
  або `python` (звичайний процес, без Spark)
- `GET /jobs/<run>` – стан `running | done | failed` і останні рядки журналу

`{run}` в `args` замінюється ідентифікатором запуску. Допоміжні модулі передавайте в `py_files`.

Журнали подій усіх задач зберігаються в `/data/spark-events`. Їх показує сервер історії (http://localhost:18080).
