# Web: лабораторні роботи й досліди

**Ядро** – обов'язковий мінімум. Число 7.N у стовпці «Перевірка» – номер досліду зі списку під таблицею.
Спільні умови: Intel Core i5-12400F (6 ядер), Docker Desktop на WSL2, демодані з міграцій. Команди виконуються з кореня
проєкту; числа взято з `summary.json` за посиланнями.

## ЛР1. Контракт, модель і перша операція

| Пункт | Де реалізовано | Перевірка |
|---|---|---|
| О1.1–О1.2. Модель і схема (Ядро) | [Предметна область](domain.md), [001_clinic.sql](../migrations/001_clinic.sql): `CHECK` для слотів, станів і грошей | Міграції застосовує `migrate` |
| О1.3. Контракт (Ядро) | [openapi.yaml](../web/openapi.yaml) | Redocly: 0 помилок (`npx @redocly/cli@1.34.5 lint web/openapi.yaml`) |
| О1.4–О1.6. Операція, курсор, `/health`, журнал | `create_booking`, `list_bookings` у [clinic.py](../web/server/app/clinic.py); [middleware.py](../web/server/app/middleware.py), [jsonlog.py](../web/server/app/jsonlog.py) | 7.1: 24/24 |
| О1.7, Д1.2. Клієнт іншою мовою (JS) | [frontend/src/site/](../frontend/src/site/) | Браузер; 7.5 |
| Д1.1. Правило за часом | Чисті функції бази з «зараз» у параметрі: `cancel_fee(ціна, прийом, момент)` у [014](../migrations/014_visit_time_rules.sql), `doctor_day_is_past(день, зона, зараз)` у [015](../migrations/015_time_functions.sql) | 7.43 |
| Д1.3. Правило RFC як тест | RFC 9110 §15.5.6: `405` має `Allow` з усіма методами ресурсу – `_allowed_methods()` у [problems.py](../web/server/app/problems.py); RFC 9457 §3.1.2: `status` = код відповіді | 7.43 |
| Д1.4. `traceparent` → `trace_id` | [tracecontext.py](../web/server/app/tracecontext.py); неправильний заголовок ігнорується, запит виконується | 7.43 |
| Д1.5. Гроші, точні величини, час | `late_cancel_fee`, `doctor_day_range` – доба `[початок, кінець)`; показ у зоні клініки – [format.js](../frontend/src/site/format.js) | 7.43 |

**Досліди**

| № | Дослід | Команда | Результат |
|---|---|---|---|
| 7.1 | Функціональні перевірки (ЛР1, Д2.3–Д2.5) | `python web/experiments/lab1_check.py`; `card_routes_check.py` | 24/24 і 24/24 – [lab1](../web/results/lab1/summary.json), [card-routes](../web/results/card-routes/summary.json) |
| 7.43 | Правила часу й грошей, RFC, `traceparent` (Д1.1, Д1.3–Д1.5) | `python web/experiments/lab1_extras_check.py` | 14/14: межа 2 год до секунди; доба 23, 24 і 25 год; `trace_id` лише з правильних заголовків – [lab1-extras](../web/results/lab1-extras/summary.json) |

## ЛР2. Конкуренція та повторення запитів

| Пункт | Де реалізовано | Перевірка |
|---|---|---|
| О2.1. Інваріант (Ядро) | `_take_slots()` у [clinic.py](../web/server/app/clinic.py): блокування рядка дня | 7.2: 1 запис із 20 |
| О2.2. Ідемпотентність (Ядро) | [idempotency.py](../web/server/app/idempotency.py): ключ і відповідь у транзакції запису, відбиток SHA-256 | 7.3: 10/10 |
| О2.3. Втрачена відповідь | Відмова `after_commit_before_response` | 7.4: запис один |
| О2.4. Повтори в клієнті | [api.js](../frontend/src/site/api.js): один ключ на дію, до 5 спроб, пауза ≥ `Retry-After` | 7.5: запис один |
| Д2.1. Ліміт частоти | [ratelimit.py](../web/server/app/ratelimit.py) (Redis) | 7.3: 120 пропущено, 10 × 429 |
| Д2.2. Два способи захисту | `INVARIANT_MODE=protected \| conditional` | 7.6: різниця в межах шуму |
| Д2.3–Д2.5. Другий інваріант, `If-Match`, повторне скасування | Індекс `booking_one_active_per_patient_day`; `PATCH` (428/412); `cancel` | 7.1: 24/24 |
| Д2.6. Межі ресурсів | [resilience.py](../web/server/app/resilience.py): пул 2 с, інструкція 2 с, запит 5 с; 52 з'єднання < 97 | 7.21: 40 × 503 |
| Д2.7. План запиту | Індекс `booking_patient_newest` | 7.7: 8,0 → 0,19 мс |

Блокування рядка обрано тому, що одна функція бази перевіряє всі умови й однаково викликається обома каналами.
Умовний `UPDATE` не повідомляє причину відмови, серіалізовна транзакція потребує повторів.

**Досліди**

| № | Дослід | Команда | Результат |
|---|---|---|---|
| 7.2 | Останній слот (О2.1) | `python web/experiments/lab2/race.py --mode protected \| conditional \| unprotected --gap-ms 50` | 20 запитів на 1 слот: із захистом 1 × 201 і 19 × 409; без захисту 20 записів – `web/results/lab2/race-*/` |
| 7.3 | Ідемпотентність і ліміт (О2.2, Д2.1) | `python web/experiments/lab2/idempotency_check.py`; `in_progress.py` | 10/10: 12 дублікатів – 1 запис; інше тіло – 422; 130 запитів – 120 + 10 × 429 – [idempotency](../web/results/lab2/idempotency/summary.json) |
| 7.4 | Втрачена відповідь (О2.3) | `python web/experiments/lab2/lost_response.py` | Процес упав після `COMMIT`; повтор на `app-b` – 201 `Idempotent-Replayed`, запис один – [lost-response](../web/results/lab2/lost-response/summary.json) |
| 7.5 | Повтори в клієнті (О2.4) | `python web/experiments/lab2/client_retry.py` (Edge) | Втрачена відповідь – запис один; обидва екземпляри зупинено – «Результат невідомий» – [client-retry](../web/results/lab2/client-retry/summary.json) |
| 7.6 | Два способи захисту (Д2.2) | `python web/experiments/lab2/compare.py --rounds 5` | 100 пацієнтів на 50 слотів: 312 і 308 мс на раунд – [compare](../web/results/lab2/compare/summary.json) |
| 7.7 | План запиту (Д2.7) | `python web/experiments/lab2/explain.py` | 10⁵ записів: `Seq Scan` 1 560 буферів, 8,0 мс → `Index Scan` 28 буферів, 0,19 мс – `web/results/lab2/explain/` |
| 7.8 | Скасування і закриття дня (Web) | `python web/experiments/cancel_close_race.py` | Після впорядкування блокувань «день → запис» взаємоблокувань 69 → 0 – [cancel-close](../web/results/cancel-close/summary.json) |
| 7.21 | Межі ресурсів (Д2.6) | `python web/experiments/lab2/limits.py` | 40 × 503 з `Retry-After`, найдовша 4,05 с; `/health` 200 – [limits](../web/results/lab2/limits/summary.json) |

**7.2. Останній слот, докладно**

| Поле | Зміст |
|---|---|
| Пункт і твердження | Web О2.1. З одночасних запитів на єдиний слот успішний лише один, хоча запити йдуть на обидва екземпляри |
| Умови | `app-a` і `app-b`, PostgreSQL; тестовий день з 1 вільним слотом і без активних записів; 20 різних пацієнтів |
| Прогноз | `protected` і `conditional`: 1 × 201, 19 × 409, 1 запис. `unprotected` з паузою 50 мс: інваріант порушено |
| Вимірювання | `protected` – 1 / 19 / 1 запис; `conditional` – 1 / 19 / 1; `unprotected` – 20 × 201, 20 записів |
| Свідчення | `web/results/lab2/race-protected/`, `race-conditional/`, `race-unprotected/` – відповіді й кінцевий стан бази |
| Висновок | Блокування рядка дня й умовний `UPDATE` тримають інваріант. Кількість зайвих записів без захисту залежить від прогону |

## ЛР3. Вхід і доступ

| Пункт | Де реалізовано | Перевірка |
|---|---|---|
| О3.1. Вхід (Ядро) | [auth/](../web/server/app/auth/): непрозорий токен, у базі лише SHA-256, паролі – bcrypt (pgcrypto); вихід видаляє сесію | 7.19: 46/46 |
| О3.2. Доступ до об'єктів (Ядро) | Власник у самому запиті до бази: чужий і відсутній запис – однаковий 404; роль читається на кожен запит | 7.19 |
| О3.3. Браузерні запити | [origin_guard.py](../web/server/app/origin_guard.py): зміна зі стороннього `Origin` – 403 до виконання; CORS без `*` | 7.19, 7.20 |
| О3.4. Клієнт | [auth.js](../frontend/src/site/auth.js), [access.js](../frontend/src/site/access.js): токен у `sessionStorage`, екранування | 7.20: 17/17 |
| Д3.1. JWT і відкликання | `AUTH_TOKENS=jwt`: HS256 `{iss, sub, jti, iat, exp}`, 15 хв – [jwt.py](../web/server/app/auth/jwt.py), [sessions.py](../web/server/app/auth/sessions.py). Вихід пише `jti` у `revoked_jwt` до `exp` ([017](../migrations/017_web_jwt_oidc.sql)), кожен запит перевіряє його за ключем | 7.48: 11/11; з `JWT_REVOCATION=off` токен після виходу діє (200) |
| Д3.2. Вхід через Keycloak | Authorization Code + PKCE: [oidc.py](../web/server/app/auth/oidc.py), [oidc.js](../frontend/src/site/oidc.js). Код обмінює сервер із секретом; id_token і access_token перевіряються (RS256 за JWKS, `iss`, `aud`, `exp`, `nonce`); користувач – за `(issuer, sub)`, роль – з `realm_access.roles` | 7.49: 12/12 |
| Д3.3. Спроби входу | [attempts.py](../web/server/app/auth/attempts.py): лічильники в Redis до перевірки пароля | 7.19 |

**Досліди**

| № | Дослід | Команда | Результат |
|---|---|---|---|
| 7.19 | Вхід і доступ (О3.1–О3.3, Д3.3) | `python web/experiments/lab3/access_check.py` | 46/46; без `origin_guard` 6 перевірок О3.3 падають – [access](../web/results/lab3/access/summary.json) |
| 7.20 | Доступ у браузері (О3.3, О3.4) | `python web/experiments/lab3/client_access.py` (Edge) | 17/17, зокрема стороння сторінка `web/tools/evil-origin` – [client-access](../web/results/lab3/client-access/summary.json) |
| 7.48 | JWT і відкликання (Д3.1) | `python web/experiments/lab3/jwt_revocation.py` | 11/11: `off` – після виходу 200; `on` – 401 на app-a і app-b; підробка, `alg=none`, сплилий `exp` – 401 – [jwt](../web/results/lab3/jwt/summary.json) |
| 7.49 | Вхід через Keycloak (Д3.2) | `docker compose up -d keycloak`; `python web/experiments/lab3/oidc_login.py` | 12/12: user1 → patient, staff1 → staff; повтор коду, хибний `code_verifier`, чужий `nonce` – 401 – [oidc](../web/results/lab3/oidc/summary.json) |

## ЛР4. Довгі операції, події й зовнішня система

| Пункт | Де реалізовано | Перевірка |
|---|---|---|
| О4.1. Асинхронна операція (Ядро) | [operations.py](../web/server/app/operations.py): ключ + операція + подія в одній транзакції; одна жива перевірка на запис | 7.26: 16/16 |
| О4.2. Outbox і публікатор (Ядро) | [outbox.py](../web/server/app/outbox.py), [publisher.py](../web/server/app/publisher.py): `FOR UPDATE SKIP LOCKED`, `acks=all` | 7.26, 7.27 |
| О4.3. Обробник (Ядро) | [worker.py](../web/server/app/worker.py), [coverage.py](../web/server/app/coverage.py), [insurer.py](../web/server/app/insurer.py): ключ страхової = id операції | 7.26: 10 успіхів – 10 ефектів |
| О4.4. Керовані відмови | `publisher_before_send`, `after_external_before_commit` | 7.27: 4/4 |
| О4.5. Клієнт | [coverage.js](../frontend/src/site/coverage.js): опитування не частіше `Retry-After`, ліміт 90 с | 7.29: 4/4 |
| Д4.1–Д4.2. CloudEvents, AsyncAPI | `envelope()` в [outbox.py](../web/server/app/outbox.py); [asyncapi.yaml](../web/asyncapi.yaml) | `npx @asyncapi/cli validate web/asyncapi.yaml` – 0 помилок |
| Д4.3. Наскрізна траса | [telemetry.py](../web/server/app/telemetry.py): `traceparent` зберігається в конверті outbox і йде заголовком Kafka; відрізки HTTP, публікатора, обробника, виклику страхової та шлюзу | 7.55: 4/4 |
| Д4.4. Карантин | `Worker.quarantine()`, [dlq.py](../web/server/app/dlq.py): 5 звернень, далі `domain-events.dlq` | 7.28: 6/6 |

**Досліди**

| № | Дослід | Команда | Результат |
|---|---|---|---|
| 7.26 | Довга операція (О4.1–О4.3, Д4.1) | `python web/experiments/lab4/operation_check.py --ops 12` | 16/16: 10 `succeeded`, 2 `failed`, ефектів 10, сповіщень по 1 – [operation](../web/results/lab4/operation/summary.json) |
| 7.27 | Керовані відмови ЛР4 (О4.4) | `python web/experiments/lab4/faults_check.py` | 4/4: після падіння публікатора й обробника ефект і сповіщення по одному – [faults](../web/results/lab4/faults/summary.json) |
| 7.28 | Карантин (Д4.4) | `python web/experiments/lab4/quarantine_check.py` | 6/6: 5 звернень → `dlq`; `replay` – той самий id події, ефект 1 – [quarantine](../web/results/lab4/quarantine/summary.json) |
| 7.29 | Клієнт довгої операції (О4.5) | `python web/experiments/lab4/client_operation.py` (Edge) | 4/4, опитування раз на 2,01 с – [client-operation](../web/results/lab4/client-operation/summary.json) |
| 7.55 | Наскрізна траса (Д4.3) | `python web/experiments/lab4/trace_check.py` | Один `trace_id` від HTTP до шлюзу, 5 процесів; обробка 3 025 мс, з них 3 004 – страхова; повторна публікація: 2 обробки, 1 виклик – [trace](../web/results/lab4/trace/summary.json) |

## ЛР5. Сповіщення через WebSocket

| Пункт | Де реалізовано | Перевірка |
|---|---|---|
| О5.1. Авторизоване підключення (Ядро) | [tickets.py](../web/server/app/tickets.py), `channel()` у [gateway.py](../web/server/app/gateway.py): `Origin` і квиток до `accept()`; вихід – закриття 1008 | 7.30: 17/17 |
| О5.2. Два шлюзи (Ядро) | [gateway.py](../web/server/app/gateway.py), [connections.py](../web/server/app/connections.py): кожен шлюз – власна група споживачів | 7.30 |
| О5.3. Стрічка й відновлення | [feed.py](../web/server/app/feed.py): суцільні позиції, межа `head`, `?after=` | 7.30: 36 сповіщень без пропусків і повторів |
| О5.4. Клієнт | [notifications.js](../frontend/src/site/notifications.js) | 7.32: 5/5 |
| Д5.1. Адресна маршрутизація | `DELIVERY_MODE=routed`: реєстр з орендою [routes.py](../web/server/app/routes.py), надсилання [router.py](../web/server/app/router.py) | 7.56: 5/5 |
| Д5.2. Присутність | [presence.py](../web/server/app/presence.py) – з того самого реєстру; [presence.js](../frontend/src/site/presence.js) | 7.57: 3/3 |
| Д5.3. Server-Sent Events | [sse.py](../web/server/app/sse.py): `GET /v1/sse`, історію після курсора дочитує сервер; [channels.js](../frontend/src/site/channels.js) | 7.58: 9/9 |
| Д5.4. 100 з'єднань і пам'ять | `GET /v1/connections`: `ws`, `sse`, `rss_mb` | 7.59: 50/50; 39–78 КБ на з'єднання |
| Д5.5–Д5.7. Heartbeat, повільний клієнт, балансування | ping 20 с / межа 45 с; черга `SEND_BUFFER` 64 → 1013; `least_conn` без `max_fails` і `resolve` | 7.31: 7/7 |
| Д5.8. Застарілий курсор | `trim_once()` і `410` у [feed.py](../web/server/app/feed.py) | 7.30 |

**Досліди**

| № | Дослід | Команда | Результат |
|---|---|---|---|
| 7.30 | Підключення, шлюзи, стрічка (О5.1–О5.3, Д5.8) | `python web/experiments/lab5/ws_check.py` | 17/17: зупинка шлюзу – 36 позицій поспіль, повторів 0; старий курсор – 410 – [ws](../web/results/lab5/ws/summary.json) |
| 7.31 | Heartbeat, повільний клієнт, балансування (Д5.5–Д5.7) | `python web/experiments/lab5/resilience_check.py` | 7/7: мовчазний – 4000; черга ≤ 64 → 1013; розподіл 10/10 → 20/0 → 20/20 – [resilience](../web/results/lab5/resilience/summary.json) |
| 7.32 | Клієнт сповіщень (О5.4) | `python web/experiments/lab5/client_notifications.py` (Edge) | 5/5: після зупинки gateway-a позиції 1–9 без повторів – [client](../web/results/lab5/client/summary.json) |
| 7.56 | Адресна маршрутизація (Д5.1) | `python web/experiments/lab5/routing_check.py` | 30 подій: `broadcast` – 30 на кожному шлюзі, `routed` – по 10. Запізніле видалення: свій запис – 5 із 5 доставлено, «всі маршрути користувача» – 0 із 5 – [routing](../web/results/lab5/routing/summary.json) |
| 7.57 | Присутність (Д5.2) | `python web/experiments/lab5/presence_check.py` | Дві вкладки, закриття, доступ за роллю; без Redis – 503, сповіщення йдуть – [presence](../web/results/lab5/presence/summary.json) |
| 7.58 | SSE (Д5.3) | `python web/experiments/lab5/sse_check.py` | 360 подій без пропусків і повторів; `Last-Event-ID`; клієнт, що не читає, закритий за 10,9 с – [sse](../web/results/lab5/sse/summary.json) |
| 7.59 | 100 з'єднань і пам'ять (Д5.4) | `python web/experiments/lab5/capacity.py` | 50/50; на з'єднання: `ws` 39 КБ, `ws` зі стисненням 73–78 КБ, `sse` 60 КБ; RSS 89 → 92 МБ – [capacity](../web/results/lab5/capacity/summary.json) |

## ЛР6. Зміна системи та поступове оновлення

Зміна з картки – типи прийому (`visit_type`). Версія N – коміт `0b90550` (образи `v1`), N+1 – поточний код (`v2`).

| Пункт | Де реалізовано | Перевірка |
|---|---|---|
| О6.1. Зміна й повернення N (Ядро) | [011](../migrations/011_visit_types_expand.sql), [012](../migrations/012_booking_visit_type_missing.notx.sql), [013](../migrations/013_visit_types_contract.sql), [down 013](../migrations/down/013_visit_types_contract.down.sql); [visit_types.py](../web/server/app/visit_types.py), [flags.py](../web/server/app/flags.py), [backfill.py](../web/server/app/backfill.py) | 7.38: 25/25 |
| О6.2. Сумісність | [client-v1.json](../web/docs/client-v1.json); `upgrade()` у [worker.py](../web/server/app/worker.py) | 7.39: 8/8 |
| О6.3. Готовність і завершення (Ядро) | [serve.py](../web/server/app/serve.py), [lifecycle.py](../web/server/app/lifecycle.py), `drain()` у [gateway.py](../web/server/app/gateway.py) | 7.40: 11/11 |
| О6.4. Поступове оновлення | [rolling-update.sh](../web/tools/rolling-update.sh), [rolling_check.py](../web/experiments/lab6/rolling_check.py) | 7.41: 0 технічних помилок |
| Д6.1. Архітектурне рішення | [ADR-001](../web/docs/adr-001-notification-routing.md): сповіщення лише шлюзам адресата | 7.56 |
| Д6.2. Канаркове оновлення | [canary.py](../web/tools/canary.py): кроки 10, 50 %, рішення за часткою 5xx і p95; `split_clients` за токеном у [nginx.conf](../web/configs/nginx/nginx.conf) | 7.60: 6/6 |
| Д6.3. Сервіс прапорців | flagd, [flags.json](../web/configs/flags/flags.json) → `GET /v1/client-config` – [client_config.py](../web/server/app/client_config.py) | 7.61: 5/5 |
| Д6.4. Кілька вузлів | Docker Swarm: [stack.yaml](../web/configs/swarm/stack.yaml), [опис](../web/configs/swarm/README.md) | 7.62: дослід ще не завершено |

`visit-types` лишається в базі: його вмикання залежить від міграцій і версій писачів. У flagd – операційний прапорець
`notification-channel` (WebSocket чи SSE), який від даних не залежить.

План «розширення – міграція – скорочення»:

| Крок | Що | Повернення N |
|---|---|---|
| 1. Розширення | 011: довідник, `feature_flag`, колонка без значення за замовчуванням, FK `NOT VALID`; 012: `CREATE INDEX CONCURRENTLY` | так |
| 2. Перехід | N+1 пише `slots` + `visit_type`, читає `coalesce(visit_type, за slots)`; прапорець вимкнено – поведінка N | так |
| 3. Заповнення | Порції по 500, `FOR UPDATE SKIP LOCKED`, кожна окремою транзакцією | так |
| 4. Прапорець | `flags enable` перевіряє: рядків без типу 0, усі писачі (app-a, app-b, api) версії 2 | так, після `flags disable` |
| 5. Скорочення | 013: `VALIDATE`, `NOT NULL` через `CHECK`, складений ключ `(visit_type, slots)` | **межа**: лише з down-скриптом |

Клієнт N надсилає `{slots: 2}`, і сервер читає це як огляд, а не як запит без типу. Інакше прийом мовчки скоротився б
удвічі. Отримавши SIGTERM, процес віддає `/ready` 503, ще 2 с обслуговує запити, потім закриває слухача й доводить
розпочаті запити (до 20 с). Шлюз закриває з'єднання кодом 1012 порціями, обробник доводить подію або не підтверджує її.

**Досліди**

| № | Дослід | Команда | Результат |
|---|---|---|---|
| 7.38 | Зміна схеми й повернення N (О6.1) | `python web/experiments/lab6/upgrade_check.py` | 25/25: 10 676 рядків за 54 порції; N повертається до 013, після – з down-скриптом; клієнт 4/4 – [upgrade](../web/results/lab6/upgrade/summary.json) |
| 7.39 | Сумісність (О6.2) | `python web/experiments/lab6/compat_check.py` | 8/8: клієнт N 16/16 кроків; подія схеми 1 – новим обробником, схеми 3 – карантин – [compat](../web/results/lab6/compat/summary.json) |
| 7.40 | Коректне завершення (О6.3) | `python web/experiments/lab6/shutdown_check.py` | 11/11: `/ready` 503 за 0,33 с; довгий запит 200; 185 запитів через nginx – 0 помилок – [shutdown](../web/results/lab6/shutdown/summary.json) |
| 7.41 | Поступове оновлення (О6.4) | `python web/experiments/lab6/rolling_check.py` | 10 568 і 13 138 запитів – 0 технічних помилок (межа 0,5 %); сповіщення без пропусків – [rolling](../web/results/lab6/rolling/summary.json) |
| 7.60 | Канаркове оновлення (Д6.2) | `python web/experiments/lab6/canary_check.py` | Справна: 3,3 і 43,3 % запитів за ваги 10 і 50 %, 0 помилок. Несправна: відхилено на першому кроці, помилки бачили 6 із 40 користувачів – [canary](../web/results/lab6/canary/summary.json) |
| 7.61 | Сервіс прапорців (Д6.3) | `python web/experiments/lab6/flag_service_check.py` | 30 % → 21 із 60, однаково на `app-a` й `app-b`; зміна діє за 1,6 с; без flagd – останнє відоме значення – [flag-service](../web/results/lab6/flag-service/summary.json) |
| 7.62 | Кілька вузлів, оновлення оркестратором (Д6.4) | `python web/experiments/lab6/swarm_update.py` | Скрипт і стек готові, дослід ще не завершено |

## Спільні досліди Web і DPC

| № | Дослід | Команда | Результат |
|---|---|---|---|
| 7.18 | Два канали на один день (спільний) | `python experiments/joint/both_channels.py` (після `reset.sql`) | 5 запитів сайту + 20 кол-центру на 10 слотів – зайнято рівно 10 – [joint](../experiments/joint/results/summary.json) |
| 7.42 | Часові правила картки (Web + DPC) | `python web/experiments/visit_time_check.py` | 22/22: минулий день, межа 2 год з точністю до секунди, одна подія `doctor.delayed` – [visit-time](../web/results/visit-time/summary.json) |
