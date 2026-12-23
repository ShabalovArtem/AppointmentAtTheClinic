# C02 «Запис до клініки»

Спільний проєкт курсів «Обмін даними у Web-застосунках» (Web) і «Розподілені та паралельні обчислення» (DPC).
Автор: Шабалов.

## Що це за система

Пацієнти записуються до лікарів на 15-хвилинні слоти двома каналами: через сайт (Web) або телефоном через кол-центр
(DPC). На сайті запис утримується 15 хвилин (`held`) і стає `confirmed`, коли страхова підтвердить поліс. Запит
кол-центру проходить чергу і стає `confirmed` одразу після обробки.

```mermaid
flowchart LR
    C["клієнт :8081"] --> N["nginx :8080"]
    N --> A["app-a, app-b"] -- "запис + outbox" --> PG[("PostgreSQL")]
    PG --> P["publisher"] --> K[["Kafka"]]
    K --> W["worker"] --> S["страхова"]
    K --> G["gateway-a, gateway-b"] -- "WebSocket / SSE" --> C
    N --> D["DPC api"] --> PG
    D --> R["Ray"]
    D --> SP["Spark: звіт"]
    DK[["Kafka DPC"]] --> ST["Spark: потік"] --> PG
    CO["координатори"] --> E[("etcd")]
    CO --> D
```

Частини мають спільну лише базу. Слоти обидві займають однією функцією `take_slots()`, тому правила однакові:

1. Зайнято не більше слотів, ніж є в дні лікаря.
2. Пацієнт має не більше одного активного запису до лікаря на день.
3. Повторений запит не створює другого запису.
4. Звільнений слот пропонують лише одному пацієнтові.

## Запуск

Потрібні Docker Desktop (14-16 ГБ пам'яті для всієї платформи) і Python 3.14. Команди виконуються з кореня проєкту.

```bash
cp web/.env.example web/.env && cp DPC/.env.example DPC/.env
docker compose up -d --build                                        # міграції й демодані застосуються самі
python -m http.server 8081 --bind 127.0.0.1 --directory frontend    # клієнт: http://localhost:8081
```

Щоб заощадити пам'ять, запускайте лише потрібне:

```bash
docker compose up -d --build nginx api publisher worker external-sim flags router   # Web ЛР1-ЛР6, DPC ЛР1-ЛР3
docker compose up -d --build spark-runner spark-worker-1 spark-worker-2             # DPC ЛР4
docker compose up -d --build stream                                                 # DPC ЛР5
docker compose up -d --build coordinator-a coordinator-b                            # DPC ЛР6
```

- **Входи:** `patient1` ... `patient5` / `patient-pass` (пацієнти), `registrar` / `registrar-pass` (реєстратор).
  Токен API DPC: `dev-token`.
- **Адреси:** API Web :8080, DPC :8000, Kafka UI :8085, Spark :8280, страхова :8090, PostgreSQL :5432.
- **Скинути базу:** `docker compose down -v`, потім знову `up`.
- **WebSocket відповідає 502** після перестворення шлюзів: `docker compose exec nginx nginx -s reload`.

## Як показати роботу в клієнті

| ЛР | Сторінка | Що зробити | Що видно |
|---|---|---|---|
| Web 1 | Лікарі, Мої записи | записатися на 1-2 слоти | запис із ціною, список гортається сторінками |
| Web 2 | Мої записи у двох вкладках | змінити причину візиту того самого запису | друга зміна отримує `412`: запис уже змінено |
| Web 3 | Доступ | «Прочитати чужий запис», «Закрити день» | чужий запис дає `404`, як і відсутній; пацієнт не може закрити день |
| Web 4 | Мої записи | «Перевірити поліс» | стан перевірки, потім запис `confirmed` або відмова страхової |
| Web 5 | Сповіщення у двох вкладках | записатися; `docker compose stop gateway-a` | сповіщення в обох вкладках, після розриву пропущене дочитується |
| Web 5 | Реєстратура | «Затримка...» для дня лікаря | пацієнти із записом отримують сповіщення |
| DPC 1 | ЛР1 Черга й пул | «Надіслати серію одночасно», «40 запитів на 20 слотів» | частина запитів отримує `429`; зайнято рівно 20 слотів |
| DPC 2 | ЛР2 Розрахунок | «Обчислити» для 1, 2, 4 процесів | значення, похибка, час |
| DPC 3 | ЛР3 Ray | «Оновити метрики» під час серії запитів | незавершених задач не більше за ліміт |
| DPC 4 | ЛР4 Spark | «Оновити звіт», «Порівняти з еталоном» | звіт про неявки збігається з еталоном |
| DPC 5 | ЛР5 Потік | «Фіналізовані вікна», «Порівняти» | вікна потоку збігаються з пакетним розрахунком |
| DPC 6 | ЛР6 Координація | `docker compose stop coordinator-a` | змінюються власник ролі й покоління, інваріант виконано |

Web ЛР6 (зміна схеми, поступове оновлення) показують досліди нижче.

## Лабораторні роботи

| ЛР | Що зроблено | Де в коді |
|---|---|---|
| Web 1 | контракт, модель, запис, курсор, правила часу й грошей | [clinic.py](web/server/app/clinic.py), [openapi.yaml](web/openapi.yaml), [migrations/](migrations/) |
| Web 2 | блокування рядка дня, ідемпотентність, `If-Match`, ліміт частоти | [clinic.py](web/server/app/clinic.py), [idempotency.py](web/server/app/idempotency.py), [ratelimit.py](web/server/app/ratelimit.py) |
| Web 3 | сесії, JWT з відкликанням, Keycloak, перевірка `Origin` | [auth/](web/server/app/auth/), [origin_guard.py](web/server/app/origin_guard.py) |
| Web 4 | довга операція, outbox, обробник, карантин, наскрізна траса | [operations.py](web/server/app/operations.py), [outbox.py](web/server/app/outbox.py), [worker.py](web/server/app/worker.py), [dlq.py](web/server/app/dlq.py) |
| Web 5 | WebSocket і SSE, стрічка без пропусків, маршрутизація, присутність | [gateway.py](web/server/app/gateway.py), [feed.py](web/server/app/feed.py), [router.py](web/server/app/router.py) |
| Web 6 | типи прийому, прапорці, сумісність версій, канарка | [visit_types.py](web/server/app/visit_types.py), [flags.py](web/server/app/flags.py), [canary.py](web/tools/canary.py), [таблиця сумісності](web/docs/compat-table.md) |
| DPC 1 | обмежена черга, 4 обробники, корутини або потоки | [booking.py](DPC/api/app/booking.py), [thread_workers.py](DPC/api/app/thread_workers.py) |
| DPC 2 | паралельне інтегрування, спільна сума, Монте-Карло | [integrate.py](DPC/api/app/integrate.py), [montecarlo.py](DPC/api/app/montecarlo.py) |
| DPC 3 | задачі й актори Ray, атомарний приймач ефекту | [ray_tasks.py](DPC/api/app/ray_tasks.py), [receiver.py](DPC/api/app/receiver.py) |
| DPC 4 | звіт про неявки, перекіс даних, еталон без Spark | [report.py](DPC/spark/jobs/report.py), [reference.py](DPC/spark/jobs/reference.py) |
| DPC 5 | вікна за часом події, запізнення, сеанси, відновлення | [stream.py](DPC/spark/jobs/stream.py), [sessions.py](DPC/spark/jobs/sessions.py) |
| DPC 6 | роль з орендою в etcd, перевірка покоління, годинники Лемпорта | [role.py](DPC/coordinator/role.py), [coordination.py](DPC/api/app/coordination.py), [clock.py](DPC/coordinator/clock.py) |

Архітектурні рішення: [маршрутизація сповіщень](web/docs/adr-001-notification-routing.md) (Web),
[роль з орендою й поколінням](DPC/docs/adr-001-role-lease-and-fencing.md) (DPC).

**Ще не завершено:** DPC Д4.4 (кількість частин даних), Web Д6.4 і DPC Д6.4 (Docker Swarm).

## Перевірка

```bash
python experiments/check_all.py --reset               # усі перевірки; скидає дані сайту й тестові дні
python experiments/check_all.py --reset --only web    # одна частина: web, dpc, swarm, joint
```

Основні досліди запускаються й окремо. Повні числа лежать у `summary.json` в [web/results/](web/results/) і
[DPC/results/](DPC/results/). Скрипти Web: `web/experiments/`, скрипти DPC: `DPC/experiments/`.

| Що | Скрипт | Результат |
|---|---|---|
| останній слот (Web 2) | `lab2/race.py` | 20 запитів на 1 слот: із захистом 1 запис, без захисту 20 |
| втрачена відповідь (Web 2) | `lab2/lost_response.py` | процес упав після `COMMIT`, повтор дає той самий запис |
| вхід і доступ (Web 3) | `lab3/access_check.py` | 46 з 46 перевірок |
| відмови довгої операції (Web 4) | `lab4/faults_check.py` | після падіння процесів ефект і сповіщення по одному |
| зупинка шлюзу (Web 5) | `lab5/ws_check.py` | 36 сповіщень без пропусків і повторів |
| зміна схеми (Web 6) | `lab6/upgrade_check.py` | 25 з 25; до міграції 013 версію можна повернути, після неї лише з down-скриптом (межа повернення) |
| оновлення під навантаженням (Web 6) | `lab6/rolling_check.py` | понад 10 000 запитів, 0 технічних помилок |
| заповнена черга (DPC 1) | `lab1/queue_full.py` | черга не більше 50, решта `429`, `/health` p95 3,79 мс |
| гонка за слоти (DPC 1) | `lab1/race.py` | 40 запитів на 20 слотів: із блокуванням 20 записів, без нього 32 |
| прискорення (DPC 2) | `lab2/speedup.py` | 1,85 на 2 процесах, 3,04 на 4 |
| спільна сума (DPC 2) | `lab2/shared_sum.py` | без блокування похибка 1,3-1,4 %, з ним 3·10⁻¹⁴ |
| відмова після ефекту (DPC 3) | `lab3/fault.py` | 2 доставки, 1 запис |
| перекіс даних (DPC 4) | `lab4/skew.py` | 10⁷ рядків: 7,94 с, з AQE 6,42 с, з broadcast 4,66 с |
| відновлення потоку (DPC 5) | `lab5/recovery.py` | пакет повторено, результат той самий, що й без відмови |
| перехід ролі (DPC 6) | `lab6/takeover.py` | новий власник за 0,30 с після `stop`, за 4,70 с після `kill` |
| старий власник (DPC 6) | `lab6/stale_owner.py` | запізнілий запис відхилено; без захисту слот отримали двоє |
| два канали на один день | `experiments/joint/both_channels.py` | 25 запитів на 10 слотів: зайнято рівно 10 |

Режими без захисту й потрібні параметри описано в шапках скриптів. Керовану відмову вмикає файл, наприклад
`docker compose exec api touch /faults/after_effect_before_ack`; спрацювання видно в журналі як `fault.hit`.

## Межі

- Усе перевірено на одній машині (Intel Core i5-12400F, 6 ядер), по одній відмові за раз.
- База, Kafka та etcd мають по одному екземпляру: їхня втрата зупиняє систему.
- Події доставляються щонайменше один раз, дублікати відсіює обробник.
- Сповіщення наживо можуть загубитися; без пропусків їх дає стрічка в базі.
- Черга кол-центру живе в пам'яті `api`: SIGTERM її не втрачає, аварія процесу втрачає.

## Структура

```text
compose.yaml      стенд обох частин
frontend/         клієнт: сайт і кол-центр
migrations/       спільна схема бази й демодані
web/              сервер, конфігурації, досліди й результати Web
DPC/              api, координатор, Spark, досліди й результати DPC
experiments/      спільні досліди, check_all.py, кластер Swarm
```

## Внесок і інструменти

Шабалов: усі роботи й досліди обох курсів.

Python 3.14 (FastAPI, Pydantic, psycopg, aiokafka, confluent-kafka, httpx, redis, pyarrow), JavaScript, PostgreSQL 17,
Kafka, Redis, nginx, flagd, Keycloak, etcd, Ray, Apache Spark, Playwright, Docker Compose. Точні версії зафіксовано в
`web/server/uv.lock` і `DPC/api/uv.lock`.
