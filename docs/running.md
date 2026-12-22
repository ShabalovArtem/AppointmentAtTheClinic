# Експлуатація стенду

Базовий запуск – у [README](../README.md#5-збирання-й-запуск). Команди виконуються з кореня проєкту.

## Нотатки до запуску

Міграції застосовуються автоматично (служба `migrate`). Kafka, шлюзи, etcd і набір `small` для звіту стартують як
залежності. Уся платформа запускається командою `docker compose up -d --build`. На Windows, якщо `python` відкриває
Microsoft Store, використовуйте `py`.

Після перестворення або зупинки шлюзів (`up -d --build`, `stop`) їхні адреси можуть змінитися, а nginx тримає старі:
WebSocket через :8080 відповідає 502. Виправлення – `docker compose exec nginx nginx -s reload`.

## Адреси

| Що | Адреса |
|---|---|
| Сайт / кол-центр | http://localhost:8081/#site, http://localhost:8081/#call-center |
| API Web / DPC через nginx | http://localhost:8080, http://localhost:8080/dpc |
| Напряму: `app-a`, `app-b`, `api`, шлюзи | :8001, :8002, :8000, :8091/:8092 |
| PostgreSQL | `localhost:5432`, база `app`, `app` / `app` |
| Страхова, Kafka UI, Spark master, etcd | :8090, :8085, :8280, :2379 |

## Демодані й параметри

**Демодані.** Пацієнти `patient1` … `patient5` (пароль `patient-pass`), реєстратор `registrar` (`registrar-pass`).
Дні демоданих – 1–18 червня 2027 (`1202` в id дня – початкова дата, 2 грудня). День на сьогодні для показу штрафу
й затримки: `docker compose exec -T postgres psql -U app -d app < web/experiments/demo_today.sql`.
Токен API DPC – `dev-token`. Секретів у репозиторії немає; параметри з типовими значеннями й поясненнями лежать у
[web/.env.example](../web/.env.example) і [DPC/.env.example](../DPC/.env.example). Режими дослідів перемикаються змінними,
наприклад `EXECUTION=local RESOURCE_MODE=unprotected CS_GAP_MS=50 docker compose up -d api`.

## Корисні команди

| Дія | Команда |
|---|---|
| Скидання бази | `docker compose down -v`, потім знову `up` |
| Карантин: перегляд / повтор | `docker compose exec worker python -m app.dlq list` \| `replay` |
| Великий набір ЛР4 (10⁷ рядків) | `docker compose exec spark-runner python /generator/dataset.py big --rows 10000000 --jobs 6` |
| Події ЛР5 і подавання в Kafka | `python DPC/tools/generator/generate_events.py DPC/tools/generator/arrivals.spec.json --scenario normal --extend DPC/tools/generator/arrivals_columns.py --out arrivals.jsonl`, потім `python DPC/tools/jsonl_to_kafka.py arrivals.jsonl arrivals --key doctor_id` |
| Власник ролі ЛР6 наживо | `python DPC/tools/etcd_watch.py /roles/assigner` |
| Прапорець і заповнення ЛР6 | `docker compose exec app-a python -m app.flags status` \| `enable visit-types`; `python -m app.backfill visit-types` |
| Образи версії N (ЛР6) | `git archive 0b90550:web/server \| docker build -t project-web:v1 -` (так само `DPC/api` → `project-dpc-api:v1`) |
| Поступове оновлення | `APP_TAG=v2 sh web/tools/rolling-update.sh app-a app-b worker publisher gateway-a gateway-b` |
