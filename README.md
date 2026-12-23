# C02 «Запис до клініки»

Пацієнти записуються до лікарів на 15-хвилинні слоти двома каналами: через сайт (**Web**) або телефоном через
кол-центр (**DPC**). Обидва канали займають ті самі слоти. Головна складність – популярний лікар, до якого слоти
розходяться за хвилини.

**Зміст:** [1. Курс і тема](#1-курс-і-тема) · [2. Проєкт](#2-проєкт) · [3. Архітектура](#3-архітектура) ·
[4. Структура](#4-структура-репозиторію) · [5. Запуск](#5-збирання-й-запуск) ·
[6. Лабораторні: Web](#61-web), [DPC](#62-dpc) · [7. Досліди](#7-досліди) ·
[8. Межі й відмови](#8-межі-гарантій-і-керовані-відмови) · [9. Внесок і бібліотеки](#9-внесок-учасників)

## 1. Курс і тема

Спільний проєкт курсів «Обмін даними у Web-застосунках» (Web) і «Розподілені та паралельні обчислення» (DPC), тема C02.
Автор – Шабалов. Сервери й досліди – Python, клієнт – JavaScript.

## 2. Проєкт

| Роль | Що робить |
|---|---|
| Пацієнт | Переглядає розклад, утримує 1–2 слоти на 15 хв, перевіряє поліс, скасовує запис |
| Реєстратор | Закриває день лікаря, повідомляє про затримку |
| Кол-центр | Подає запити на запис через API DPC |

**Головна операція – запис на 1–2 слоти.**

- *Сайт:* `POST /v1/bookings` утримує слоти (`held`, 15 хв). `POST /v1/bookings/{id}/coverage-checks` запускає
  перевірку поліса у страховій (довга операція, `202`). Якщо покриття є, запис стає `confirmed`; якщо страхова
  відмовила, `cancelled` і слоти повертаються. Якщо утримання сплило, запис `expired`.
- *Кол-центр:* `POST /v1/booking-requests` ставить запит у чергу (`202`). Обробник перевіряє поліс (200–800 мс),
  займає слоти й одразу створює `confirmed`.

```mermaid
stateDiagram-v2
    [*] --> held: сайт
    [*] --> confirmed: кол-центр
    held --> confirmed: покриття підтверджено
    held --> expired: строк утримання минув
    held --> cancelled: скасовано або страхова відмовила
    confirmed --> visited: пацієнт прийшов
    confirmed --> no_show: неявка
    confirmed --> cancelled: скасовано
```

Слоти займають `held`, `confirmed`, `visited`, `no_show`. Інші стани:
перевірка поліса: `pending`, далі `running`, далі `succeeded` або `failed` (версія зростає на кожному переході),
запит кол-центру: `queued`, далі `processing`, далі `done`, `rejected` або `failed`.

**Інваріанти**

1. **Місткість дня:** `slots_taken ≤ slots_total`, і `slots_taken` дорівнює сумі слотів активних записів обох каналів.
2. **Один активний запис** (`held`/`confirmed`) пацієнта до одного лікаря на день.
3. **Повтор без повторного ефекту:** запит із тим самим ключем не створює другого запису.
4. **Один пацієнт на звільнений слот** (DPC ЛР6): пропонує лише власник ролі з поточним зареєстрованим поколінням.

Правила 1–2 перевіряє база (`take_slots()`, частковий унікальний індекс), тож вони однакові для обох каналів.

**Часові правила** (функції бази в [014](migrations/014_visit_time_rules.sql), дослід 7.42)

- Запис на день, що минув за датою в зоні клініки, відхиляється (`day-past`) в обох каналах.
- Скасування підтвердженого запису менш ніж за 2 год до прийому – штраф 20 % вартості; рівно за 2 год – без штрафу.
  Утримання `held`, закриття дня й відмова страхової – без штрафу.
- Затримка лікаря (`POST /v1/doctor-days/{id}/delay`, [delays.py](web/server/app/delays.py)) однією транзакцією зсуває
  прийом, записує подію `doctor.delayed` і сповіщає пацієнтів з активним записом.

**Точні величини й час.** Гроші зберігаються в цілих копійках (`price_minor`, `UAH`). День прийому – дата в зоні
`Europe/Kyiv`, моменти – `timestamptz`, у JSON – RFC 3339.

**Предметні частини лабораторних**

| Робота | Зміст |
|---|---|
| Web ЛР4 | Симулятор страхової: `POST /coverage`, 1–6 с, 15 % відмов, 5 % `503` |
| Web ЛР6 | Типи прийому: консультація – 1 слот, огляд – 2, запит без типу – консультація |
| DPC ЛР2 | Інтеграл Q(t) = a·t²·(T − t) на [0; T] (людино-години очікування), еталон a·T⁴/12 |
| DPC ЛР4 | Частка неявок за лікарями й днями тижня (Parquet `visits` ⋈ `doctors`) |
| DPC ЛР5 | Потік `arrivals`: вікно 30 хв за `doctor_id`, понад 3 запізнілі прибуття – сигнал затримок |
| DPC ЛР6 | Розподільник скасованих слотів: роль через оренду etcd, захищений запис – пропозиція слоту з черги |

## 3. Архітектура

```mermaid
flowchart LR
    client["Клієнт :8081"] --> nginx["nginx :8080"]
    subgraph Web
        app["app-a, app-b"]
        redis[("Redis")]
        publisher["publisher"]
        worker["worker"]
        kafka[["Kafka"]]
        sim["страхова"]
        gw["gateway-a, gateway-b"]
    end
    subgraph DPC
        api["api"]
        ray["Ray"]
        spark["Spark + spark-runner"]
        stream["stream"]
        dkafka[["Kafka DPC"]]
        coord["coordinator-a, -b"]
        etcd[("etcd")]
    end
    pg[("PostgreSQL")]
    nginx -- "/v1/" --> app
    nginx -- "/v1/ws" --> gw
    nginx -- "/dpc/" --> api
    app --> redis
    app -- "запис + outbox" --> pg
    publisher -- "outbox" --> pg
    publisher --> kafka --> worker
    worker --> sim
    worker --> pg
    kafka -- "notifications" --> gw
    api -- "задача" --> ray -- "ефект" --> api
    api -- "take_slots()" --> pg
    api --> spark
    dkafka --> stream --> pg
    coord --> etcd
    coord -- "покоління + пропозиція" --> api
```

**Шлях запиту й події**

- **Запис через сайт.** nginx передає запит на `app-a` або `app-b`. Одна транзакція займає ключ ідемпотентності,
  викликає `take_slots()` і додає запис. `201` надсилається лише після `COMMIT`.
- **Перевірка поліса (Web ЛР4).** Запит в одній транзакції записує `operation(pending)` і подію в `outbox`,
  відповідає `202`. Публікатор надсилає подію в Kafka (`acks=all`). Обробник викликає страхову з ключем = id
  операції. Результат, стан запису, сповіщення й позначка `processed_event` фіксуються однією транзакцією, позиція
  Kafka – після неї.
- **Сповіщення (Web ЛР5).** Клієнт отримує одноразовий квиток (30 с) і підключається до шлюзу (WebSocket або SSE –
  за прапорцем). Кожен шлюз читає весь топік `notifications` і пише своїм з'єднанням; за `DELIVERY_MODE=routed` топік
  читає `router` і надсилає подію лише шлюзам адресата. Історія з суцільними позиціями лежить у базі, тож клієнт
  дочитує прогалини від курсора.
- **Кол-центр (DPC ЛР1, ЛР3).** `api` ставить запит в обмежену чергу (повна – одразу `429`). Диспетчер подає задачу
  в Ray (не більше 4 незавершених). Задача перевіряє поліс і надсилає ефект приймачу. Приймач атомарно займає слоти
  й зберігає рішення за ключем ефекту.
- **Звіт (DPC ЛР4).** `spark-runner` запускає `report.py` на двох виконавцях. Результат пишеться в новий каталог,
  вказівник `CURRENT` замінюється атомарно.
- **Потік (DPC ЛР5).** Spark Structured Streaming читає `arrivals` і пише фіналізовані вікна разом з обліком
  `batch_id` однією транзакцією. Checkpoint зберігається на томі `/data`.
- **Координація (DPC ЛР6).** Координатори захоплюють `/roles/assigner` транзакцією etcd з орендою, поколінням є
  `create_revision`. Ресурс перевіряє покоління в транзакції запису.

**Навчальні припущення.** Слот і утримання – 15 хв. День має 16–32 слоти, ціна слоту 500–900 грн. Тестові дні:
`dd-main` (100 000 слотів для навантаження), `dd-one` (1 слот для гонки).

### Спільний проєкт Web і DPC

| Питання | Рішення |
|---|---|
| Хто змінює стан | Web – записи каналу `web`, DPC – канал `call-center`. Слоти обидві частини займають однією функцією бази `take_slots()` (блокування рядка дня, перевірка, збільшення `slots_taken`) |
| Як частини дізнаються про зміни | Через спільну базу. Синхронно одна одну не викликають, HTTP-команд і подій між частинами немає |
| Спільні ідентифікатори | `doctor_day_id`, `patient_id` |
| Ключі повтору | Web – `Idempotency-Key`; DPC – `request_id` (повторне подання – `409`), ключ ефекту однаковий у всіх спробах задачі |
| Контракти | [web/openapi.yaml](web/openapi.yaml), [web/asyncapi.yaml](web/asyncapi.yaml), [DPC/openapi.yaml](DPC/openapi.yaml), схема [migrations/](migrations/) |
| Недоступність іншої частини | Друга працює далі: стан лише в базі |

**Наскрізний приклад.** Пацієнт `p-1001` записується через сайт (`201`, зайнято 1 слот). Кол-центр подає запит для
нього на той самий день (`202`). Спрацьовує інваріант 2, транзакцію приймача відкочено:
`rejected / patient-already-booked`. Зайнято, як і раніше, 1 слот. Клієнт кол-центру показує відмову, сайт – один
запис. Автоматична перевірка – у [checks.yaml](checks.yaml).

## 4. Структура репозиторію

| Шлях | Призначення |
|---|---|
| `web/server/app/` | Сервер Web; той самий образ запускає публікатора, обробника, маршрутизатор і шлюзи |
| `DPC/api/`, `DPC/coordinator/`, `DPC/spark/` | Сервіс DPC, координатор ролі, задачі Spark |
| `frontend/` | Клієнт: сайт і кол-центр |
| `migrations/` | Спільна схема бази й демодані |
| `web/configs/`, `DPC/configs/` | nginx, Kafka, прапорці, моніторинг, Docker Swarm |
| `web/tools/`, `DPC/tools/` | Симулятор страхової, канарка, генератори даних |
| `*/experiments/`, `*/results/` | Досліди та їхні результати (`summary.json`) |
| `web/openapi.yaml`, `web/asyncapi.yaml`, `DPC/openapi.yaml` | Контракти |

## 5. Збирання й запуск

Потрібні Docker Desktop (Engine 29.9, Compose v5.7), 14–16 ГБ пам'яті для всієї платформи та Python 3.14.

```bash
cp web/.env.example web/.env && cp DPC/.env.example DPC/.env
docker compose up -d --build                                        # уся платформа; міграції застосуються самі
python -m http.server 8081 --bind 127.0.0.1 --directory frontend    # клієнт
```

Відкрийте http://localhost:8081. Вхід: пацієнт `patient1` / `patient-pass`, реєстратор `registrar` / `registrar-pass`.

Щоб заощадити пам'ять, запускайте лише потрібне:

```bash
docker compose up -d --build nginx api publisher worker external-sim flags router   # Web ЛР1–ЛР6, DPC ЛР1–ЛР3
docker compose up -d --build spark-runner spark-worker-1 spark-worker-2             # DPC ЛР4
docker compose up -d --build stream                                                 # DPC ЛР5
docker compose up -d --build coordinator-a coordinator-b                            # DPC ЛР6
```

Міграції застосовуються автоматично (служба `migrate`). Kafka, шлюзи, etcd і набір `small` для звіту стартують як
залежності. На Windows, якщо `python` відкриває
Microsoft Store, використовуйте `py`.

Після перестворення або зупинки шлюзів (`up -d --build`, `stop`) їхні адреси можуть змінитися, а nginx тримає старі:
WebSocket через :8080 відповідає 502. Виправлення – `docker compose exec nginx nginx -s reload`.

### Адреси

| Що | Адреса |
|---|---|
| Сайт / кол-центр | http://localhost:8081/#site, http://localhost:8081/#call-center |
| API Web / DPC через nginx | http://localhost:8080, http://localhost:8080/dpc |
| Напряму: `app-a`, `app-b`, `api`, шлюзи | :8001, :8002, :8000, :8091/:8092 |
| PostgreSQL | `localhost:5432`, база `app`, `app` / `app` |
| Страхова, Kafka UI, Spark master, etcd | :8090, :8085, :8280, :2379 |

### Демодані й параметри

**Демодані.** Пацієнти `patient1` … `patient5` (пароль `patient-pass`), реєстратор `registrar` (`registrar-pass`).
Дні демоданих – 1–18 червня 2027 (`1202` в id дня – початкова дата, 2 грудня). День на сьогодні для показу штрафу
й затримки: `docker compose exec -T postgres psql -U app -d app < web/experiments/demo_today.sql`.
Токен API DPC – `dev-token`. Секретів у репозиторії немає; параметри з типовими значеннями й поясненнями лежать у
[web/.env.example](web/.env.example) і [DPC/.env.example](DPC/.env.example). Режими дослідів перемикаються змінними,
наприклад `EXECUTION=local RESOURCE_MODE=unprotected CS_GAP_MS=50 docker compose up -d api`.

### Корисні команди

| Дія | Команда |
|---|---|
| Скидання бази | `docker compose down -v`, потім знову `up` |
| Карантин: перегляд / повтор | `docker compose exec worker python -m app.dlq list` \| `replay` |
| Великий набір ЛР4 (10⁷ рядків) | `docker compose exec spark-runner python /generator/dataset.py big --rows 10000000 --jobs 6` |
| Події ЛР5 і подавання в Kafka | `python DPC/tools/generator/generate_events.py DPC/tools/generator/arrivals.spec.json --scenario normal --extend DPC/tools/generator/arrivals_columns.py --out arrivals.jsonl`, потім `python DPC/tools/jsonl_to_kafka.py arrivals.jsonl arrivals --key doctor_id` |
| Власник ролі ЛР6 наживо | `python DPC/tools/etcd_watch.py /roles/assigner` |
| Прапорець і заповнення ЛР6 | `docker compose exec app-a python -m app.flags status` \| `enable visit-types`; `python -m app.backfill visit-types` |
| Образи версії N (ЛР6) | `git archive 0b90550:web/server \| docker build -t project-web:v1 -` (так само `DPC/api` як `project-dpc-api:v1`) |
| Поступове оновлення | `APP_TAG=v2 sh web/tools/rolling-update.sh app-a app-b worker publisher gateway-a gateway-b` |

### Службові компоненти

**Сервери Web і DPC.** Один образ `web/server` запускає всі процеси Web, а образ `DPC/api` запускає `api` і вузли Ray;
процес задає `command` у Compose. Версії Python і Ray у клієнті й кластері мають збігатися. На Windows запускайте
сервери лише в Docker або WSL: асинхронний psycopg не працює зі стандартним циклом подій Windows.

**Координатор** ([main.py](DPC/coordinator/main.py)): захоплює роль, реєструє покоління на ресурсі, пропонує слоти, а після `STALE`
віддає роль. Параметри `ROLE`, `LEASE_TTL_S`, `WORK_DAYS`, `POLL_S`, `WRITE_DELAY_MS` описано в шапці файлу.

**Задачі Spark** (`DPC/spark/jobs/`) підключено до контейнерів як `/jobs`, тому образ перезбирати не треба. Після зміни
`stream.py` виконайте `docker compose restart stream`; зміна вікна, ключа чи `STATE_PARTITIONS` потребує нового
`STREAM_QUERY` (новий checkpoint). Запускач `runner.py` має маршрути:

- `POST /jobs {script, args, py_files, engine}` повертає `202 {run, state}`; `engine` – `spark` (типово) або `python`;
  `{run}` в `args` замінюється ідентифікатором запуску.
- `GET /jobs/<run>` повертає стан `running | done | failed` і останні рядки журналу.

Журнали подій лежать у `/data/spark-events`, їх показує сервер історії http://localhost:18080.

**Симулятор страхової** (`web/tools/external-sim/`, порт 8090) запам'ятовує остаточний результат за `Idempotency-Key`
на постійному томі, тож повтор не створює другого ефекту. Відповідь `503` не запам'ятовується.

| Змінна | Типово в симуляторі | Що задає |
|---|---|---|
| `SIM_NAME`, `SIM_ROUTE` | `provider`, `/operations` | Назва постачальника й маршрут операції |
| `SIM_DELAY_MS` | `1000-8000` | Затримка відповіді |
| `SIM_REJECT_SHARE`, `SIM_REJECT_REASONS` | `0.2` | Частка відмов і їхні причини через `\|` |
| `SIM_ERROR_SHARE` | `0.05` | Частка тимчасових `503` |
| `SIM_SEED` | порожньо | Відтворюваний вибір результату й затримки |
| `SIM_STATE_FILE` | `/data/state.jsonl` у Compose і Swarm | Файл збережених результатів |

| Маршрут | Що робить |
|---|---|
| `POST {SIM_ROUTE}` з `Idempotency-Key` | `200` зі `status: accepted` чи `rejected` або `503` |
| `GET /effects?key=...` | Ефекти за ключем, не більше одного на ключ |
| `POST /admin/unavailable?seconds=N` | `503` на всі нові звернення N секунд |
| `POST /admin/reset` | Забути все (`409`, поки операції виконуються) |

### Docker Swarm (Web Д6.4, DPC Д6.4)

Кожен стек розраховано на три вузли. Вузол `lab-1` (мітка `db=true`) тримає все, що має том.

- **Web:** на `lab-1` – PostgreSQL, Kafka, Redis, flagd і симулятор; `app` і `gateway` – по два завдання, не більше
  одного на вузол; nginx – на кожному вузлі.
- **DPC:** на `lab-1` – PostgreSQL, etcd, `api` і `ray-head` без обчислень; `ray-worker` і `coordinator` – по одному на
  кожному іншому вузлі. Spark і Kafka до стека не входять.

**На одній машині.** Вузол – окремий демон Docker у контейнері `docker:dind`
([cluster.py](experiments/swarm/cluster.py)). Власний Docker комп'ютера до кластера не входить.

```bash
python web/experiments/lab6/swarm_update.py     # створює кластер, перевіряє, прибирає; --keep - залишити
python DPC/experiments/lab6/node_failure.py     # створює кластер, убиває вузли, прибирає; --keep - залишити
docker exec lab-1 docker service ps web_app     # за --keep; для DPC - dpc_ray-worker
python experiments/swarm/cluster.py down
```

За `--keep` сайт доступний на http://localhost:28080, `api` – на http://localhost:28000.

**На справжніх машинах** (на першому вузлі):

```bash
docker swarm init --advertise-addr <IP>         # на інших вузлах - надрукована команда join
docker node update --label-add db=true <перший вузол>
docker service create --name registry --publish 5000:5000 registry:2
R=localhost:5000

# Web
docker build -t $R/project-web:dev web/server
docker build -t $R/project-external-sim:dev web/tools/external-sim
docker build -f web/configs/swarm/Dockerfile.migrate -t $R/project-migrate:dev .
for i in web external-sim migrate; do docker push $R/project-$i:dev; done
docker stack deploy -c web/configs/swarm/stack.yaml web
APP_TAG=v2 docker stack deploy -c web/configs/swarm/stack.yaml web   # поступове оновлення (образи :v2 - у реєстрі)

# DPC
docker build -t $R/project-dpc-api:dev DPC/api
docker build -t $R/project-dpc-coordinator:dev DPC/coordinator
docker build -f DPC/configs/swarm/Dockerfile.migrate -t $R/project-dpc-migrate:dev .
for i in api coordinator migrate; do docker push $R/project-dpc-$i:dev; done
docker stack deploy -c DPC/configs/swarm/stack.yaml dpc
```

- `docker stack deploy` не читає `.env`: змінні (`REGISTRY`, `APP_TAG`; Web – `JWT_SECRET`, `CLIENT_ORIGIN`; DPC –
  `RECEIVER_DELAY_MS`, `WORK_DAYS`) експортуйте в оболонці.
- Конфігурації Swarm незмінні: після правки `flags.json` чи `nginx-swarm.conf` збільште `CONFIG_VERSION`. Прапорець тут
  змінюється перезапуском flagd, а не наживо.
- Оновлення Web іде по одному завданню (`stop-first`): старе отримує SIGTERM і доводить запити, потім стартує нове.
  Справність визначає `healthcheck` (`/ready` для `app`, `reader_ready` для `gateway`). Несправна версія `app`
  повертається до попередньої сама (`failure_action: rollback`), решта сервісів відкату не має. nginx бере адреси
  завдань із `tasks.app` і переходить до живого, якщо з'єднатися не вдалося.
- Відмова вузла – це вимкнення машини. За `docker node update --availability drain` завдання отримують SIGTERM, і роль
  переходить одразу, тож це інша перевірка.
- Втрата вузла `db=true` зупиняє систему: локальний том не переноситься. Менеджер один, кворуму немає.
- Керовані відмови (`faults.yaml` у каталогах стеків) потребують спільної файлової системи за шляхом `FAULTS_DIR` на
  всіх вузлах; типово вимкнені.

## 6. Лабораторні роботи

| ЛР | [Web](#61-web) | [DPC](#62-dpc) |
|---|---|---|
| 1 | Контракт, модель, перша операція | Сервіс із чергою, моделі виконання |
| 2 | Конкуренція, ідемпотентність | Паралельне інтегрування, Монте-Карло |
| 3 | Вхід і доступ, JWT, Keycloak | Ray, відновлення після відмови |
| 4 | Довга операція, outbox, карантин, траса | Звіт у Spark, перекіс даних |
| 5 | WebSocket, SSE, маршрутизація, присутність | Потік, вікна, сеанси, відновлення |
| 6 | Зміна схеми, канарка, прапорці | Роль в etcd, годинники Лемпорта, лінеаризовність |

Архітектурні рішення: [маршрутизація сповіщень](web/docs/adr-001-notification-routing.md) (Web),
[роль з орендою й поколінням](DPC/docs/adr-001-role-lease-and-fencing.md) (DPC).

**Ще не завершено:** DPC Д4.4 (кількість частин даних), Web Д6.4 і DPC Д6.4 (Docker Swarm).

**Ядро** – обов'язковий мінімум. Число 7.N у стовпці «Перевірка» – номер досліду зі списку під таблицею.
Спільні умови: Intel Core i5-12400F (6 ядер), Docker Desktop на WSL2, демодані з міграцій. Команди виконуються з кореня
проєкту; числа взято з `summary.json` за посиланнями.

### 6.1. Web

#### ЛР1. Контракт, модель і перша операція

| Пункт | Де реалізовано | Перевірка |
|---|---|---|
| О1.1–О1.2. Модель і схема (Ядро) | [Проєкт](#2-проєкт), [001_clinic.sql](migrations/001_clinic.sql): `CHECK` для слотів, станів і грошей | Міграції застосовує `migrate` |
| О1.3. Контракт (Ядро) | [openapi.yaml](web/openapi.yaml) | Redocly: 0 помилок (`npx @redocly/cli@1.34.5 lint web/openapi.yaml`) |
| О1.4–О1.6. Операція, курсор, `/health`, журнал | `create_booking`, `list_bookings` у [clinic.py](web/server/app/clinic.py); [middleware.py](web/server/app/middleware.py), [jsonlog.py](web/server/app/jsonlog.py) | 7.1: 24/24 |
| О1.7, Д1.2. Клієнт іншою мовою (JS) | [frontend/src/site/](frontend/src/site/) | Браузер; 7.5 |
| Д1.1. Правило за часом | Чисті функції бази з «зараз» у параметрі: `cancel_fee(ціна, прийом, момент)` у [014](migrations/014_visit_time_rules.sql), `doctor_day_is_past(день, зона, зараз)` у [015](migrations/015_time_functions.sql) | 7.43 |
| Д1.3. Правило RFC як тест | RFC 9110 §15.5.6: `405` має `Allow` з усіма методами ресурсу – `_allowed_methods()` у [problems.py](web/server/app/problems.py); RFC 9457 §3.1.2: `status` = код відповіді | 7.43 |
| Д1.4. `trace_id` з `traceparent` | [tracecontext.py](web/server/app/tracecontext.py); неправильний заголовок ігнорується, запит виконується | 7.43 |
| Д1.5. Гроші, точні величини, час | `late_cancel_fee`, `doctor_day_range` – доба `[початок, кінець)`; показ у зоні клініки – [format.js](frontend/src/site/format.js) | 7.43 |

**Досліди**

| № | Дослід | Команда | Результат |
|---|---|---|---|
| 7.1 | Функціональні перевірки (ЛР1, Д2.3–Д2.5) | `python web/experiments/lab1_check.py`; `card_routes_check.py` | 24/24 і 24/24 – [lab1](web/results/lab1/summary.json), [card-routes](web/results/card-routes/summary.json) |
| 7.43 | Правила часу й грошей, RFC, `traceparent` (Д1.1, Д1.3–Д1.5) | `python web/experiments/lab1_extras_check.py` | 14/14: межа 2 год до секунди; доба 23, 24 і 25 год; `trace_id` лише з правильних заголовків – [lab1-extras](web/results/lab1-extras/summary.json) |

#### ЛР2. Конкуренція та повторення запитів

| Пункт | Де реалізовано | Перевірка |
|---|---|---|
| О2.1. Інваріант (Ядро) | `_take_slots()` у [clinic.py](web/server/app/clinic.py): блокування рядка дня | 7.2: 1 запис із 20 |
| О2.2. Ідемпотентність (Ядро) | [idempotency.py](web/server/app/idempotency.py): ключ і відповідь у транзакції запису, відбиток SHA-256 | 7.3: 10/10 |
| О2.3. Втрачена відповідь | Відмова `after_commit_before_response` | 7.4: запис один |
| О2.4. Повтори в клієнті | [api.js](frontend/src/site/api.js): один ключ на дію, до 5 спроб, пауза ≥ `Retry-After` | 7.5: запис один |
| Д2.1. Ліміт частоти | [ratelimit.py](web/server/app/ratelimit.py) (Redis) | 7.3: 120 пропущено, 10 × 429 |
| Д2.2. Два способи захисту | `INVARIANT_MODE=protected \| conditional` | 7.6: різниця в межах шуму |
| Д2.3–Д2.5. Другий інваріант, `If-Match`, повторне скасування | Індекс `booking_one_active_per_patient_day`; `PATCH` (428/412); `cancel` | 7.1: 24/24 |
| Д2.6. Межі ресурсів | [resilience.py](web/server/app/resilience.py): пул 2 с, інструкція 2 с, запит 5 с; 52 з'єднання < 97 | 7.21: 40 × 503 |
| Д2.7. План запиту | Індекс `booking_patient_newest` | 7.7: було 8,0 мс, стало 0,19 мс |

Блокування рядка обрано тому, що одна функція бази перевіряє всі умови й однаково викликається обома каналами.
Умовний `UPDATE` не повідомляє причину відмови, серіалізовна транзакція потребує повторів.

**Досліди**

| № | Дослід | Команда | Результат |
|---|---|---|---|
| 7.2 | Останній слот (О2.1) | `python web/experiments/lab2/race.py --mode protected \| conditional \| unprotected --gap-ms 50` | 20 запитів на 1 слот: із захистом 1 × 201 і 19 × 409; без захисту 20 записів – `web/results/lab2/race-*/` |
| 7.3 | Ідемпотентність і ліміт (О2.2, Д2.1) | `python web/experiments/lab2/idempotency_check.py`; `in_progress.py` | 10/10: 12 дублікатів – 1 запис; інше тіло – 422; 130 запитів – 120 + 10 × 429 – [idempotency](web/results/lab2/idempotency/summary.json) |
| 7.4 | Втрачена відповідь (О2.3) | `python web/experiments/lab2/lost_response.py` | Процес упав після `COMMIT`; повтор на `app-b` – 201 `Idempotent-Replayed`, запис один – [lost-response](web/results/lab2/lost-response/summary.json) |
| 7.5 | Повтори в клієнті (О2.4) | `python web/experiments/lab2/client_retry.py` (Edge) | Втрачена відповідь – запис один; обидва екземпляри зупинено – «Результат невідомий» – [client-retry](web/results/lab2/client-retry/summary.json) |
| 7.6 | Два способи захисту (Д2.2) | `python web/experiments/lab2/compare.py --rounds 5` | 100 пацієнтів на 50 слотів: 312 і 308 мс на раунд – [compare](web/results/lab2/compare/summary.json) |
| 7.7 | План запиту (Д2.7) | `python web/experiments/lab2/explain.py` | 10⁵ записів: `Seq Scan` 1 560 буферів, 8,0 мс; з індексом `Index Scan` 28 буферів, 0,19 мс – `web/results/lab2/explain/` |
| 7.8 | Скасування і закриття дня (Web) | `python web/experiments/cancel_close_race.py` | Після впорядкування блокувань «спершу день, потім запис» взаємоблокувань 0 замість 69 – [cancel-close](web/results/cancel-close/summary.json) |
| 7.21 | Межі ресурсів (Д2.6) | `python web/experiments/lab2/limits.py` | 40 × 503 з `Retry-After`, найдовша 4,05 с; `/health` 200 – [limits](web/results/lab2/limits/summary.json) |

**7.2. Останній слот, докладно**

| Поле | Зміст |
|---|---|
| Пункт і твердження | Web О2.1. З одночасних запитів на єдиний слот успішний лише один, хоча запити йдуть на обидва екземпляри |
| Умови | `app-a` і `app-b`, PostgreSQL; тестовий день з 1 вільним слотом і без активних записів; 20 різних пацієнтів |
| Прогноз | `protected` і `conditional`: 1 × 201, 19 × 409, 1 запис. `unprotected` з паузою 50 мс: інваріант порушено |
| Вимірювання | `protected` – 1 / 19 / 1 запис; `conditional` – 1 / 19 / 1; `unprotected` – 20 × 201, 20 записів |
| Свідчення | `web/results/lab2/race-protected/`, `race-conditional/`, `race-unprotected/` – відповіді й кінцевий стан бази |
| Висновок | Блокування рядка дня й умовний `UPDATE` тримають інваріант. Кількість зайвих записів без захисту залежить від прогону |

#### ЛР3. Вхід і доступ

| Пункт | Де реалізовано | Перевірка |
|---|---|---|
| О3.1. Вхід (Ядро) | [auth/](web/server/app/auth/): непрозорий токен, у базі лише SHA-256, паролі – bcrypt (pgcrypto); вихід видаляє сесію | 7.19: 46/46 |
| О3.2. Доступ до об'єктів (Ядро) | Власник у самому запиті до бази: чужий і відсутній запис – однаковий 404; роль читається на кожен запит | 7.19 |
| О3.3. Браузерні запити | [origin_guard.py](web/server/app/origin_guard.py): зміна зі стороннього `Origin` – 403 до виконання; CORS без `*` | 7.19, 7.20 |
| О3.4. Клієнт | [auth.js](frontend/src/site/auth.js), [access.js](frontend/src/site/access.js): токен у `sessionStorage`, екранування | 7.20: 17/17 |
| Д3.1. JWT і відкликання | `AUTH_TOKENS=jwt`: HS256 `{iss, sub, jti, iat, exp}`, 15 хв – [jwt.py](web/server/app/auth/jwt.py), [sessions.py](web/server/app/auth/sessions.py). Вихід пише `jti` у `revoked_jwt` до `exp` ([017](migrations/017_web_jwt_oidc.sql)), кожен запит перевіряє його за ключем | 7.48: 11/11; з `JWT_REVOCATION=off` токен після виходу діє (200) |
| Д3.2. Вхід через Keycloak | Authorization Code + PKCE: [oidc.py](web/server/app/auth/oidc.py), [oidc.js](frontend/src/site/oidc.js). Код обмінює сервер із секретом; id_token і access_token перевіряються (RS256 за JWKS, `iss`, `aud`, `exp`, `nonce`); користувач – за `(issuer, sub)`, роль – з `realm_access.roles` | 7.49: 12/12 |
| Д3.3. Спроби входу | [attempts.py](web/server/app/auth/attempts.py): лічильники в Redis до перевірки пароля | 7.19 |

**Досліди**

| № | Дослід | Команда | Результат |
|---|---|---|---|
| 7.19 | Вхід і доступ (О3.1–О3.3, Д3.3) | `python web/experiments/lab3/access_check.py` | 46/46; без `origin_guard` 6 перевірок О3.3 падають – [access](web/results/lab3/access/summary.json) |
| 7.20 | Доступ у браузері (О3.3, О3.4) | `python web/experiments/lab3/client_access.py` (Edge) | 17/17, зокрема стороння сторінка `web/tools/evil-origin` – [client-access](web/results/lab3/client-access/summary.json) |
| 7.48 | JWT і відкликання (Д3.1) | `python web/experiments/lab3/jwt_revocation.py` | 11/11: `off` – після виходу 200; `on` – 401 на app-a і app-b; підробка, `alg=none`, сплилий `exp` – 401 – [jwt](web/results/lab3/jwt/summary.json) |
| 7.49 | Вхід через Keycloak (Д3.2) | `docker compose up -d keycloak`; `python web/experiments/lab3/oidc_login.py` | 12/12: user1 має роль patient, staff1 – staff; повтор коду, хибний `code_verifier`, чужий `nonce` – 401 – [oidc](web/results/lab3/oidc/summary.json) |

#### ЛР4. Довгі операції, події й зовнішня система

| Пункт | Де реалізовано | Перевірка |
|---|---|---|
| О4.1. Асинхронна операція (Ядро) | [operations.py](web/server/app/operations.py): ключ + операція + подія в одній транзакції; одна жива перевірка на запис | 7.26: 16/16 |
| О4.2. Outbox і публікатор (Ядро) | [outbox.py](web/server/app/outbox.py), [publisher.py](web/server/app/publisher.py): `FOR UPDATE SKIP LOCKED`, `acks=all` | 7.26, 7.27 |
| О4.3. Обробник (Ядро) | [worker.py](web/server/app/worker.py), [coverage.py](web/server/app/coverage.py), [insurer.py](web/server/app/insurer.py): ключ страхової = id операції | 7.26: 10 успіхів – 10 ефектів |
| О4.4. Керовані відмови | `publisher_before_send`, `after_external_before_commit` | 7.27: 4/4 |
| О4.5. Клієнт | [coverage.js](frontend/src/site/coverage.js): опитування не частіше `Retry-After`, ліміт 90 с | 7.29: 4/4 |
| Д4.1–Д4.2. CloudEvents, AsyncAPI | `envelope()` в [outbox.py](web/server/app/outbox.py); [asyncapi.yaml](web/asyncapi.yaml) | `npx @asyncapi/cli validate web/asyncapi.yaml` – 0 помилок |
| Д4.3. Наскрізна траса | [telemetry.py](web/server/app/telemetry.py): `traceparent` зберігається в конверті outbox і йде заголовком Kafka; відрізки HTTP, публікатора, обробника, виклику страхової та шлюзу | 7.55: 4/4 |
| Д4.4. Карантин | `Worker.quarantine()`, [dlq.py](web/server/app/dlq.py): 5 звернень, далі `domain-events.dlq` | 7.28: 6/6 |

**Досліди**

| № | Дослід | Команда | Результат |
|---|---|---|---|
| 7.26 | Довга операція (О4.1–О4.3, Д4.1) | `python web/experiments/lab4/operation_check.py --ops 12` | 16/16: 10 `succeeded`, 2 `failed`, ефектів 10, сповіщень по 1 – [operation](web/results/lab4/operation/summary.json) |
| 7.27 | Керовані відмови ЛР4 (О4.4) | `python web/experiments/lab4/faults_check.py` | 4/4: після падіння публікатора й обробника ефект і сповіщення по одному – [faults](web/results/lab4/faults/summary.json) |
| 7.28 | Карантин (Д4.4) | `python web/experiments/lab4/quarantine_check.py` | 6/6: після 5 звернень подія в `dlq`; `replay` – той самий id події, ефект 1 – [quarantine](web/results/lab4/quarantine/summary.json) |
| 7.29 | Клієнт довгої операції (О4.5) | `python web/experiments/lab4/client_operation.py` (Edge) | 4/4, опитування раз на 2,01 с – [client-operation](web/results/lab4/client-operation/summary.json) |
| 7.55 | Наскрізна траса (Д4.3) | `python web/experiments/lab4/trace_check.py` | Один `trace_id` від HTTP до шлюзу, 5 процесів; обробка 3 025 мс, з них 3 004 – страхова; повторна публікація: 2 обробки, 1 виклик – [trace](web/results/lab4/trace/summary.json) |

#### ЛР5. Сповіщення через WebSocket

| Пункт | Де реалізовано | Перевірка |
|---|---|---|
| О5.1. Авторизоване підключення (Ядро) | [tickets.py](web/server/app/tickets.py), `channel()` у [gateway.py](web/server/app/gateway.py): `Origin` і квиток до `accept()`; вихід – закриття 1008 | 7.30: 17/17 |
| О5.2. Два шлюзи (Ядро) | [gateway.py](web/server/app/gateway.py), [connections.py](web/server/app/connections.py): кожен шлюз – власна група споживачів | 7.30 |
| О5.3. Стрічка й відновлення | [feed.py](web/server/app/feed.py): суцільні позиції, межа `head`, `?after=` | 7.30: 36 сповіщень без пропусків і повторів |
| О5.4. Клієнт | [notifications.js](frontend/src/site/notifications.js) | 7.32: 5/5 |
| Д5.1. Адресна маршрутизація | `DELIVERY_MODE=routed`: реєстр з орендою [routes.py](web/server/app/routes.py), надсилання [router.py](web/server/app/router.py) | 7.56: 5/5 |
| Д5.2. Присутність | [presence.py](web/server/app/presence.py) – з того самого реєстру; [presence.js](frontend/src/site/presence.js) | 7.57: 3/3 |
| Д5.3. Server-Sent Events | [sse.py](web/server/app/sse.py): `GET /v1/sse`, історію після курсора дочитує сервер; [channels.js](frontend/src/site/channels.js) | 7.58: 9/9 |
| Д5.4. 100 з'єднань і пам'ять | `GET /v1/connections`: `ws`, `sse`, `rss_mb` | 7.59: 50/50; 39–78 КБ на з'єднання |
| Д5.5–Д5.7. Heartbeat, повільний клієнт, балансування | ping 20 с / межа 45 с; переповнена черга `SEND_BUFFER` (64) – закриття 1013; `least_conn` без `max_fails` і `resolve` | 7.31: 7/7 |
| Д5.8. Застарілий курсор | `trim_once()` і `410` у [feed.py](web/server/app/feed.py) | 7.30 |

**Досліди**

| № | Дослід | Команда | Результат |
|---|---|---|---|
| 7.30 | Підключення, шлюзи, стрічка (О5.1–О5.3, Д5.8) | `python web/experiments/lab5/ws_check.py` | 17/17: зупинка шлюзу – 36 позицій поспіль, повторів 0; старий курсор – 410 – [ws](web/results/lab5/ws/summary.json) |
| 7.31 | Heartbeat, повільний клієнт, балансування (Д5.5–Д5.7) | `python web/experiments/lab5/resilience_check.py` | 7/7: мовчазний – 4000; черга ≤ 64, далі закриття 1013; розподіл 10/10, потім 20/0, потім 20/20 – [resilience](web/results/lab5/resilience/summary.json) |
| 7.32 | Клієнт сповіщень (О5.4) | `python web/experiments/lab5/client_notifications.py` (Edge) | 5/5: після зупинки gateway-a позиції 1–9 без повторів – [client](web/results/lab5/client/summary.json) |
| 7.56 | Адресна маршрутизація (Д5.1) | `python web/experiments/lab5/routing_check.py` | 30 подій: `broadcast` – 30 на кожному шлюзі, `routed` – по 10. Запізніле видалення: свій запис – 5 із 5 доставлено, «всі маршрути користувача» – 0 із 5 – [routing](web/results/lab5/routing/summary.json) |
| 7.57 | Присутність (Д5.2) | `python web/experiments/lab5/presence_check.py` | Дві вкладки, закриття, доступ за роллю; без Redis – 503, сповіщення йдуть – [presence](web/results/lab5/presence/summary.json) |
| 7.58 | SSE (Д5.3) | `python web/experiments/lab5/sse_check.py` | 360 подій без пропусків і повторів; `Last-Event-ID`; клієнт, що не читає, закритий за 10,9 с – [sse](web/results/lab5/sse/summary.json) |
| 7.59 | 100 з'єднань і пам'ять (Д5.4) | `python web/experiments/lab5/capacity.py` | 50/50; на з'єднання: `ws` 39 КБ, `ws` зі стисненням 73–78 КБ, `sse` 60 КБ; RSS зріс із 89 до 92 МБ – [capacity](web/results/lab5/capacity/summary.json) |

#### ЛР6. Зміна системи та поступове оновлення

Зміна з картки – типи прийому (`visit_type`). Версія N – коміт `0b90550` (образи `v1`), N+1 – поточний код (`v2`).

| Пункт | Де реалізовано | Перевірка |
|---|---|---|
| О6.1. Зміна й повернення N (Ядро) | [011](migrations/011_visit_types_expand.sql), [012](migrations/012_booking_visit_type_missing.notx.sql), [013](migrations/013_visit_types_contract.sql), [down 013](migrations/down/013_visit_types_contract.down.sql); [visit_types.py](web/server/app/visit_types.py), [flags.py](web/server/app/flags.py), [backfill.py](web/server/app/backfill.py) | 7.38: 25/25 |
| О6.2. Сумісність | [client-v1.json](web/docs/client-v1.json), [таблиця сумісності](web/docs/compat-table.md); `upgrade()` у [worker.py](web/server/app/worker.py) | 7.39: 8/8 |
| О6.3. Готовність і завершення (Ядро) | [serve.py](web/server/app/serve.py), [lifecycle.py](web/server/app/lifecycle.py), `drain()` у [gateway.py](web/server/app/gateway.py) | 7.40: 11/11 |
| О6.4. Поступове оновлення | [rolling-update.sh](web/tools/rolling-update.sh), [rolling_check.py](web/experiments/lab6/rolling_check.py) | 7.41: 0 технічних помилок |
| Д6.1. Архітектурне рішення | [ADR-001](web/docs/adr-001-notification-routing.md): сповіщення лише шлюзам адресата | 7.56 |
| Д6.2. Канаркове оновлення | [canary.py](web/tools/canary.py): кроки 10, 50 %, рішення за часткою 5xx і p95; `split_clients` за токеном у [nginx.conf](web/configs/nginx/nginx.conf) | 7.60: 6/6 |
| Д6.3. Сервіс прапорців | flagd, [flags.json](web/configs/flags/flags.json), клієнт читає `GET /v1/client-config` – [client_config.py](web/server/app/client_config.py) | 7.61: 5/5 |
| Д6.4. Кілька вузлів | Docker Swarm: [stack.yaml](web/configs/swarm/stack.yaml), [опис](#docker-swarm-web-д64-dpc-д64) | 7.62: дослід ще не завершено |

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
| 7.38 | Зміна схеми й повернення N (О6.1) | `python web/experiments/lab6/upgrade_check.py` | 25/25: 10 676 рядків за 54 порції; N повертається до 013, після – з down-скриптом; клієнт 4/4 – [upgrade](web/results/lab6/upgrade/summary.json) |
| 7.39 | Сумісність (О6.2) | `python web/experiments/lab6/compat_check.py` | 8/8: клієнт N 16/16 кроків; подія схеми 1 – новим обробником, схеми 3 – карантин – [compat](web/results/lab6/compat/summary.json) |
| 7.40 | Коректне завершення (О6.3) | `python web/experiments/lab6/shutdown_check.py` | 11/11: `/ready` 503 за 0,33 с; довгий запит 200; 185 запитів через nginx – 0 помилок – [shutdown](web/results/lab6/shutdown/summary.json) |
| 7.41 | Поступове оновлення (О6.4) | `python web/experiments/lab6/rolling_check.py` | 10 568 і 13 138 запитів – 0 технічних помилок (межа 0,5 %); сповіщення без пропусків – [rolling](web/results/lab6/rolling/summary.json) |
| 7.60 | Канаркове оновлення (Д6.2) | `python web/experiments/lab6/canary_check.py` | Справна: 3,3 і 43,3 % запитів за ваги 10 і 50 %, 0 помилок. Несправна: відхилено на першому кроці, помилки бачили 6 із 40 користувачів – [canary](web/results/lab6/canary/summary.json) |
| 7.61 | Сервіс прапорців (Д6.3) | `python web/experiments/lab6/flag_service_check.py` | частка 30 % – 21 із 60, однаково на `app-a` й `app-b`; зміна діє за 1,6 с; без flagd – останнє відоме значення – [flag-service](web/results/lab6/flag-service/summary.json) |
| 7.62 | Кілька вузлів, оновлення оркестратором (Д6.4) | `python web/experiments/lab6/swarm_update.py` | Скрипт і стек готові, дослід ще не завершено |

### 6.2. DPC

#### ЛР1. Сервіс із чергою та модель виконання

| Пункт | Де реалізовано | Перевірка |
|---|---|---|
| О1.1–О1.3. Приймання, черга, пул (Ядро) | [booking.py](DPC/api/app/booking.py): `asyncio.Queue(maxsize=50)`, 4 обробники; повна черга – `429` до запису в базу | 7.9 |
| О1.4. Спільний ресурс (Ядро) | `_book_locked`: поліс поза транзакцією, слоти й запис усередині | 7.10: 20 із 20 |
| О1.5. Час і метрики | `Timing`, `/metrics`: чотири моменти за монотонним годинником | 7.9: p95 `/health` 3,79 мс |
| Д1.1. Дві моделі виконання | `WORKER_MODEL=asyncio \| threads` (`EXECUTION=local`): корутини або потоки ОС – [thread_workers.py](DPC/api/app/thread_workers.py) | 7.44 |
| Д1.2. Закон Літтла | [littles_law.py](DPC/experiments/lab1/littles_law.py): L – з `/metrics`, W – з позначок часу | 7.45: розбіжність ≤ 0,3 %, крім майже порожньої черги |
| Д1.3. Власна черга | [boundedqueue.py](DPC/api/app/boundedqueue.py): м'ютекс і дві умовні змінні; її використовує `WORKER_MODEL=threads` | 7.46: 10/10 |
| Д1.4. Коректне завершення | [serve.py](DPC/api/app/serve.py): після SIGTERM нові запити – `503`, черга доробляється, лише потім закривається слухач | 7.47: 12/12 |

**Досліди**

| № | Дослід | Команда | Результат |
|---|---|---|---|
| 7.9 | Заповнена черга (О1.1–О1.3, О1.5) | `python DPC/experiments/lab1/queue_full.py --clients 16 --seconds 30` (`EXECUTION=local`) | 10 265 запитів: 288 × 202, 9 977 × 429; черга ≤ 50; `/health` p95 3,79 мс – `DPC/results/lab1/queue-full/` |
| 7.10 | Гонка за слоти (О1.4) | `python DPC/experiments/lab1/race.py --doctor-day race-locked` (після `reset.sql`) | 40 запитів на 20 слотів: `locked` – 20; `unprotected`, пауза 50 мс – 32 – `DPC/results/lab1/race-*/` |
| 7.44 | Дві моделі виконання (Д1.1) | `python DPC/experiments/lab1/models.py --workers 4,64` | Таблиця під списком – [models](DPC/results/lab1/models/summary.json) |
| 7.45 | Закон Літтла (Д1.2) | `python DPC/experiments/lab1/littles_law.py --rates 4,7,14` (`EXECUTION=local`) | Система: L = 2,08 / 7,78 / 41,6; λW = 2,09 / 7,79 / 41,6; за 14 запитів/с λ – лише прийняті 7,5 – [littles-law](DPC/results/lab1/littles-law/summary.json) |
| 7.46 | Власна черга (Д1.3) | `python DPC/experiments/lab1/queue_check.py` (без Docker) | 160 000 елементів, 8 × 8 потоків: втрат і повторів 0; очікування без витрат процесора – [own-queue](DPC/results/lab1/own-queue/summary.json) |
| 7.47 | Завершення після SIGTERM (Д1.4) | `python DPC/experiments/lab1/shutdown_check.py` | 12/12 для обох моделей: 40 прийнятих – 40 `done`, нові – `503`, код виходу 0 – [shutdown](DPC/results/lab1/shutdown/summary.json) |

**7.44. Корутини й потоки**: 16 клієнтів по 20 с, повільний виклик 200–800 мс, пул бази – 10 з'єднань.

| Модель | Обробників | Запитів/с | Оброблення p95, мс | `/health` p95, мс | Потоків ОС | Пам'ять, МБ |
|---|---|---|---|---|---|---|
| `asyncio` | 4 | 7,6 | 777 | 8,4 | 5 | 78 |
| `threads` | 4 | 7,7 | 788 | 6,7 | 13 | 80 |
| `asyncio` | 64 | 120,1 | 804 | 12,4 | 5 | 80 |
| `threads` | 64 | 119,7 | 802 | 24,2 | 73 | 83 |

Обробник майже весь час чекає страхову, тому пропускна здатність однакова й залежить лише від кількості обробників.
За 64 потоків `/health` повільніший: цикл подій ділить GIL із потоками. Типовою лишено модель `asyncio`. Попередній
прогін по 15 с дав для 64 обробників 112 і 96 запитів/с, тож різницю до ~15 % на цьому стенді слід вважати шумом.

#### ЛР2. Паралельний чисельний розрахунок

| Пункт | Де реалізовано | Перевірка |
|---|---|---|
| О2.1. Паралельне інтегрування (Ядро) | [compute.py](DPC/api/app/compute.py), [integrate.py](DPC/api/app/integrate.py): p суцільних діапазонів сітки, 1/2/4 процеси | 7.11: похибка ≤ 10⁻¹² |
| Д2.1. Інший метод: Монте-Карло | `POST /v1/overbooking`, [montecarlo.py](DPC/api/app/montecarlo.py): неявки для вибору овербукінгу, еталон – біноміальна формула; зерно – за блоком вибірок, а не процесом | 7.50: усі k у межах 4σ; похибка ∝ 1/√n проти 1/n² в інтегрування |
| О2.2, Д2.2, Д2.4. Точність, Річардсон, порядок сумування | `method_error_bound`, `richardson`, `order=naive \| pairwise \| kahan` | 7.11 |
| О2.3. Прискорення (Ядро) | Поле `timing` у відповіді | 7.12: 3,04 на 4 процесах |
| О2.4. Спільна сума (Ядро) | `mode=none \| lock \| local` | 7.13: без блокування втрачено 1,3–1,4 % |
| Д2.3. Динамічний і статичний розподіл | `schedule=static \| dynamic`, `skew`: `run_part_dynamic` у [integrate.py](DPC/api/app/integrate.py) – порції зі спільного лічильника | 7.51: за перекосу динамічний у 2,1 раза швидший |
| Д2.5–Д2.6. Гістограма, скасування | `GET /v1/histogram`, `DELETE /v1/compute/{id}` | 7.14 |

**Досліди**

| № | Дослід | Команда | Результат |
|---|---|---|---|
| 7.11 | Правильність і точність (О2.1, О2.2, Д2.2, Д2.4) | `python DPC/experiments/lab2/correctness.py`; `accuracy.py` | Похибка ≤ 10⁻¹²; e(n)/e(2n) = 4,0 і 16,0 (Сімпсон); `kahan`/`pairwise` – 0 проти 2,5·10⁻¹⁴ – [correctness](DPC/results/lab2/correctness/summary.json), [accuracy](DPC/results/lab2/accuracy/summary.json) |
| 7.12 | Прискорення (О2.3) | `python DPC/experiments/lab2/speedup.py` | Таблиця під списком – `DPC/results/lab2/speedup*/`, профіль `DPC/results/lab2/profile/` |
| 7.13 | Спільна сума (О2.4) | `python DPC/experiments/lab2/shared_sum.py` | `none` – похибка 1,3–1,4 %; `lock`, `local` – 3·10⁻¹⁴ – [shared-sum](DPC/results/lab2/shared-sum/summary.json) |
| 7.14 | Гістограма й скасування (Д2.5, Д2.6) | `python DPC/experiments/lab2/extras.py` | Гістограма = послідовній, 0,75 с замість 2,34 с; зупинка за 0,009 с – [extras](DPC/results/lab2/extras/summary.json) |
| 7.50 | Монте-Карло неявок (Д2.1) | `python DPC/experiments/lab2/montecarlo.py` | 24 слоти, 15 % неявок: рекомендовано 25 записів (ризик 1,7 %); 1/2/4 процеси – однакові оцінки – [montecarlo](DPC/results/lab2/montecarlo/summary.json) |
| 7.51 | Динамічний розподіл (Д2.3) | `python DPC/experiments/lab2/schedule.py` | Таблиця під списком – [schedule](DPC/results/lab2/schedule/summary.json) |

**7.12. Прискорення.** n = 2·10⁷, середні прямокутники, медіана з 5 вимірів.

| Процеси | Медіана, с | Розкид, с | Прискорення | Ефективність |
|---|---|---|---|---|
| 1 | 2,259 | 2,182–2,448 | 1,00 | 1,00 |
| 2 | 1,223 | 1,199–1,282 | 1,85 | 0,92 |
| 4 | 0,742 | 0,684–0,764 | 3,04 | 0,76 |

За py-spy, 99,3 % часу частин іде на сам розрахунок, а запуск і збирання займають близько 0,02 с. Прив'язка частин
до ядер (`affinity=spread`) дала 3,14 – у межах розкиду, тож гіпотезу про спільні ядра не підтверджено.

**7.50. Монте-Карло проти інтегрування.** Похибка частки P(S > 24) для k = 26, середня за 5 зерен:
n = 2·10⁴ / 8·10⁴ / 3,2·10⁵ / 1,28·10⁶ – 2,2·10⁻² / 1,7·10⁻² / 6,0·10⁻³ / 2,5·10⁻³. У 64 рази більше вибірок дають
у 8,7 раза меншу похибку (1/√n). Серединні прямокутники: учетверо більше вузлів – похибка в 16 разів менша (1/n²).
Для інтеграла Монте-Карло невигідний; для ймовірностей овербукінгу він дає відповідь без формули й переноситься на
складніші моделі (неявки, що залежать від лікаря чи дня), де біноміальної формули немає.

**7.51. Розподіл частин.** n = 2·10⁷, 4 процеси, медіана з 3 вимірів.

| Навантаження | static | dynamic, порція 2·10³ | 5·10⁴ | 2·10⁵ | 10⁶ |
|---|---|---|---|---|---|
| рівномірне (`skew=1`), с | 1,64 | 1,39 | 1,42 | 1,33 | 1,50 |
| перша чверть ×8 (`skew=8`), с | 6,69 (дисбаланс 2,84) | 3,05 | 2,87 | 3,14 | 3,35 (дисбаланс 1,17) |

За рівномірної вартості різниця в межах розкиду (0,3 с). За перекосу статичний розподіл віддає дорогу чверть одному
процесу, а динамічний вирівнює навантаження. Найбільша порція (10⁶) знову погіршує баланс у кінці.

#### ЛР3. Розподілена обробка в Ray і відновлення

| Пункт | Де реалізовано | Перевірка |
|---|---|---|
| О3.1. Задачі Ray (Ядро) | [ray_tasks.py](DPC/api/app/ray_tasks.py): `max_retries=3`, задача лише публікує ефект | 7.15 |
| О3.2, Д3.4. Межа задач, повільний приймач | `_ray_dispatcher`: `ray.wait`, `IN_FLIGHT_LIMIT`; `RECEIVER_DELAY_MS` | 7.17: не більше 8 задач |
| Д3.1. Актори проти задач | `RAY_MODE=tasks \| actors`: `RequestProcessor` у [ray_tasks.py](DPC/api/app/ray_tasks.py) – пул IN_FLIGHT_LIMIT акторів із постійним з'єднанням; `max_restarts`, `max_task_retries` | 7.52: однакова пропускна здатність; після відмови актор перезапущено, ефект один |
| Д3.2. ЛР2 через Ray на вузлах | `backend=ray`: [ray_compute.py](DPC/api/app/ray_compute.py), задачі SPREAD, лише `mode=local` | 7.53: 4 частини на 4 вузлах, прискорення 3,8 |
| Д3.3. Ідемпотентність API | Заголовок `Idempotency-Key`: ключ і відбиток тіла в `dpc_idempotency` ([016](migrations/016_dpc_idempotency.sql)) тією самою транзакцією, що й запит – `_persist` у [booking.py](DPC/api/app/booking.py) | 7.54: 4/4 |
| О3.3. Атомарний приймач (Ядро) | [receiver.py](DPC/api/app/receiver.py), [004_effects.sql](migrations/004_effects.sql) | 7.16: 3/3 |
| О3.4. Відмова після ефекту (Ядро) | `after_effect_before_ack` | 7.15: ефект один |

**Досліди**

| № | Дослід | Команда | Результат |
|---|---|---|---|
| 7.15 | Відмова після ефекту (О3.1, О3.4) | `python DPC/experiments/lab3/fault.py` | 2 доставки – 1 запис; 30 запитів на 20 слотів – 20 `done` – [fault](DPC/results/lab3/fault/summary.json) |
| 7.16 | Атомарний приймач (О3.3) | `python DPC/experiments/lab3/receiver_check.py` | 3/3: 12 одночасних доставок – 1 запис – [receiver](DPC/results/lab3/receiver/summary.json) |
| 7.17 | Зворотний тиск (О3.2, Д3.4) | `python DPC/experiments/lab3/backpressure.py --delays 200,1000` | Незавершених ≤ 8; приймач 1000 мс – 5,1 запиту/с, 96,9 % × 429 – [backpressure](DPC/results/lab3/backpressure/summary.json) |
| 7.52 | Актори й задачі Ray (Д3.1) | `python DPC/experiments/lab3/actors_vs_tasks.py` | Задачі 14,3 / актори 15,1 запиту/с, p95 4,3 / 4,1 с; відмова: 2 доставки, 1 бронювання в обох – [actors-vs-tasks](DPC/results/lab3/actors-vs-tasks/summary.json) |
| 7.53 | ЛР2 через Ray (Д3.2) | `python DPC/experiments/lab3/ray_compute.py` | Таблиця під списком – [ray-compute](DPC/results/lab3/ray-compute/summary.json) |
| 7.54 | Ідемпотентність API кол-центру (Д3.3) | `python DPC/experiments/lab3/idempotency_check.py` | 4/4: повтор – 202 з тим самим `id` і `Idempotent-Replayed: true`; інше тіло – 409; 20 одночасних – 1 запит, слот зайнято один раз – [idempotency](DPC/results/lab3/idempotency/summary.json) |

**7.53. ЛР2 на вузлах Ray.** n = 4·10⁷, медіана з 3 вимірів.

| Частин | Ray, с | Прискорення | Вузлів | Процеси одного контейнера, с | Прискорення |
|---|---|---|---|---|---|
| 1 | 6,78 | 1,00 | 1 | 6,41 | 1,00 |
| 2 | 3,21 | 2,11 | 2 | 3,76 | 1,71 |
| 4 | 1,77 | 3,84 | 4 | 2,39 | 2,69 |
| 6 | 1,39 | 4,88 | 4 | 2,02 | 3,17 |

Перший виклик p = 1 має 0,7 с накладних витрат (запуск процесу-виконавця Ray), далі – соті частки секунди. Вузли не
мають спільної пам'яті, тому підтримується лише `mode=local`.

#### ЛР4. Пакетний звіт у Spark

| Пункт | Де реалізовано | Перевірка |
|---|---|---|
| О4.1. Дані | [clinic.spec.json](DPC/tools/generator/clinic.spec.json), [dataset.py](DPC/tools/generator/dataset.py): гарячий ключ `doc-1` – 35 % | 7.22: 10⁵ і 10⁷ рядків, побайтово відтворюються |
| О4.2. Звіт через API (Ядро) | [report.py](DPC/spark/jobs/report.py), [reports.py](DPC/api/app/reports.py) | 7.23: 5/5 |
| О4.3. Незалежний еталон (Ядро) | [reference.py](DPC/spark/jobs/reference.py): pyarrow + словники Python | 7.23: 0 розбіжностей |
| О4.4, Д4.1, Д4.2. План, перекіс, broadcast | `skew=aqe \| salt`, `join=broadcast \| shuffle` | 7.24: найбільша частина 0,95 млн замість 3,63 млн |
| О4.5. Втрата виконавця | Відновлення засобами Spark | 7.25: 3/3, звіт = еталону |
| Д4.4. Вплив одного фактора | [partitions.py](DPC/experiments/lab4/partitions.py): кількість частин від 4 до 1024 | 7.63 |
| Д4.3. Атомарна публікація | `runs/<run>/` + `os.replace` вказівника `CURRENT` | 7.23: часткових читань 0 |

AQE ділить перекошену частину лише з `forceOptimizeSkewedJoin`. Групування використовує розподіл з'єднання, і без
примусу AQE не додає `Exchange`.

**Досліди**

| № | Дослід | Команда | Результат |
|---|---|---|---|
| 7.22 | Набори Parquet (О4.1) | `python DPC/experiments/lab4/data_check.py` | `small` 10⁵ / `big` 10⁷ рядків, частка `doc-1` 0,351 / 0,350, SHA-256 збігаються – [dataset](DPC/results/lab4/dataset/summary.json) |
| 7.23 | Звіт, еталон, публікація (О4.2, О4.3, Д4.2, Д4.3) | `python DPC/experiments/lab4/report_check.py` | 5/5: 1 400 груп = еталону; 29 читань під час оновлення – часткових 0 – [report](DPC/results/lab4/report/summary.json) |
| 7.24 | План і перекіс (О4.4, Д4.1, Д4.2) | `python DPC/experiments/lab4/skew.py --rounds 3` | Таблиця під списком; плани `DPC/results/lab4/skew/plan-*.txt` – [skew](DPC/results/lab4/skew/summary.json) |
| 7.25 | Втрата виконавця (О4.5) | `python DPC/experiments/lab4/executor_loss.py` | Відмова в трьох фазах: звіт `done`, = еталону; `ExecutorLostFailure`, `FetchFailed`, стадії повторено – [executor-loss](DPC/results/lab4/executor-loss/summary.json) |
| 7.63 | Кількість частин (Д4.4) | `python DPC/experiments/lab4/partitions.py` | Вимірювання без об'єднання частин ще не завершено. З об'єднанням (AQE) 64–1024 частини зводяться до 10–12 задач, і час майже не змінюється: 9,2–10,3 с – [with-coalesce](DPC/results/lab4/partitions/with-coalesce.json) |

**7.24. Перекіс.** Набір `big`, 64 частини, медіана з 3 раундів.

| Варіант | Звіт, с | Стадія з'єднання, с | Записів у задачі: медіана / максимум | = еталону |
|---|---|---|---|---|
| `base` (shuffle) | 7,94 | 4,09 | 587 135 / 3 628 697 | 3/3 |
| `aqe` | 6,42 | 2,69 | 588 069 / 952 615 | 3/3 |
| `salt` (8 солей) | 7,29 | 3,15 | 432 608 / 997 935 | 3/3 |
| `broadcast` | 4,66 | – | – | 3/3 |

AQE вирівняв частини найкраще. Broadcast найшвидший, бо довідник на 200 рядків розсилається виконавцям і історія не
перетасовується.

#### ЛР5. Потокова обробка, запізнення й відновлення

| Пункт | Де реалізовано | Перевірка |
|---|---|---|
| О5.1. Сценарії й дублікати | [arrivals.spec.json](DPC/tools/generator/arrivals.spec.json) (`normal`, `duplicates`, `late`), `dropDuplicatesWithinWatermark` | 7.33: 5/5 |
| О5.2. Вікна за часом події (Ядро) | [stream.py](DPC/spark/jobs/stream.py): режим append – лише фіналізовані вікна; [panel.py](DPC/api/app/panel.py) | 7.33: 160 вікон |
| О5.3. Допустиме запізнення | `WATERMARK_MINUTES`, [lateness.py](DPC/experiments/lab5/lateness.py) | 7.34 |
| О5.4. Відновлення (Ядро) | `write_batch`: облік `(query, batch_id)` + upsert в одній транзакції | 7.35: повтор пакета розпізнано |
| О5.5. Пакетний розрахунок (Ядро) | [arrivals_batch.py](DPC/api/app/arrivals_batch.py): весь топік без Spark | 7.33, 7.35: панель = пакету |
| Д5.1. Другий профіль вікна | `STREAM_PROFILE=sliding`: 30 хв із кроком 10 хв | 7.64: 4/4 |
| Д5.2. Власний стан із тайм-аутом | `STREAM_PROFILE=session`: [sessions.py](DPC/spark/jobs/sessions.py), `applyInPandasWithState`; `GET /v1/panel/sessions` | 7.65: 4/4 |

Топік має одну партицію, бо watermark Spark – максимум за партиціями. З кількома партиціями події тієї, що відстає,
ставали запізнілими.

**Досліди**

| № | Дослід | Команда | Результат |
|---|---|---|---|
| 7.33 | Вікна, дублікати, пакет (О5.1, О5.2, О5.5) | `python DPC/experiments/lab5/stream_check.py` | 5/5: 160 вікон = пакету; без усунення дублів +130 прибуттів – [stream](DPC/results/lab5/stream/summary.json) |
| 7.34 | Допустиме запізнення (О5.3) | `python DPC/experiments/lab5/lateness.py` | Δ = 2 хв: відкинуто 3 з 5 запізнілих, результат за 2,9 с; Δ = 10: 1 з 5, за 7,3 с – [lateness](DPC/results/lab5/lateness/summary.json) |
| 7.35 | Відновлення з checkpoint (О5.4) | `python DPC/experiments/lab5/recovery.py` | Пакет 1 повторено (`replays = 1`), результат = без відмови; `naive` подвоїв 8 вікон – [recovery](DPC/results/lab5/recovery/summary.json) |
| 7.64 | Ковзне вікно (Д5.1) | `python DPC/experiments/lab5/sliding_check.py` | 1 242 події: 162 фіксовані й 495 ковзних вікон, кожна подія – у трьох. Сплеск на межі 11:00 бачить лише ковзне – [sliding](DPC/results/lab5/sliding/summary.json) |
| 7.65 | Сеанси з тайм-аутом (Д5.2) | `python DPC/experiments/lab5/session_check.py` | 43 сеанси = розрахунку без Spark; запізніла подія злила два сеанси після `kill`; наприкінці в стані 1 ключ – [session](DPC/results/lab5/session/summary.json) |

#### ЛР6. Координація виконавців

| Пункт | Де реалізовано | Перевірка |
|---|---|---|
| О6.1. Роль через оренду (Ядро) | [role.py](DPC/coordinator/role.py), [main.py](DPC/coordinator/main.py): CAS на `version = 0`, TTL 5 с, продовження кожні TTL/3 | 7.36: 3/3 |
| О6.2. Перевірка покоління (Ядро) | [coordination.py](DPC/api/app/coordination.py), [waitlist.py](DPC/api/app/waitlist.py): рядок ролі `FOR UPDATE` / `FOR SHARE`, дедуплікація `(покоління, operation_id)` | 7.37 |
| О6.3. Старий власник, історія | `GET /v1/history`, [history_check.py](DPC/experiments/lab6/history_check.py) | 7.37: 6/6 |
| Д6.1. Лінеаризовність регістра | [linearize.py](DPC/experiments/lab6/linearize.py): пошук Вінга–Гонга з відсіканням Лоу, операції без відповіді – «невідомо» | 7.66: 4/4 |
| Д6.2. Годинники Лемпорта | [clock.py](DPC/coordinator/clock.py), заголовок `Lamport-Time`, `coord_clock` ([018](migrations/018_dpc_profiles_lamport.sql)) | 7.67: 5/5 |
| Д6.3. Архітектурне рішення | [ADR-001](DPC/docs/adr-001-role-lease-and-fencing.md): роль за відмови цілого вузла | 7.68 |
| Д6.4. Кілька вузлів | Docker Swarm: [stack.yaml](DPC/configs/swarm/stack.yaml), [опис](#docker-swarm-web-д64-dpc-д64) | 7.68: дослід ще не завершено |

Ресурс відповідає `OK` / `REPLAY` (200), `STALE` / `UNREGISTERED` / `CONFLICT` (409). Відмови пишуться в
`coord_history` тією самою транзакцією. Координатор, що отримав `STALE`, віддає роль.

**Досліди**

| № | Дослід | Команда | Результат |
|---|---|---|---|
| 7.36 | Перехід ролі (О6.1) | `python DPC/experiments/lab6/takeover.py --rounds 5` | `stop` – медіана 0,30 с, `kill` – 4,70 с (TTL 5 с); покоління +2 щоразу – [takeover](DPC/results/lab6/takeover/summary.json) |
| 7.37 | Старий власник після паузи (О6.2, О6.3) | `python DPC/experiments/lab6/stale_owner.py [--mode unprotected]` | Із захистом запис A – `409 STALE`, 6/6; без захисту слот отримали 2 пацієнти – [fenced](DPC/results/lab6/stale-owner-fenced/summary.json), [unprotected](DPC/results/lab6/stale-owner-unprotected/summary.json) |
| 7.66 | Лінеаризовність (Д6.1) | `python DPC/experiments/lab6/linearizability.py` | Кластер із 3 etcd: смерть лідера – лінеаризовно (45 операцій без відповіді); `serializable` на відрізаному вузлі – ні, контрприклад із 3 операцій – [linearizability](DPC/results/lab6/linearizability/summary.json) |
| 7.67 | Годинники Лемпорта (Д6.2) | `python DPC/experiments/lab6/lamport.py` | Час зростає вздовж кожного повідомлення й передачі ролі; події B під час паузи A пізніші, але мають менший час – [timeline](DPC/results/lab6/lamport/timeline.txt) |
| 7.68 | Відмова цілого вузла (Д6.4) | `python DPC/experiments/lab6/node_failure.py` | Скрипт і стек готові, дослід ще не завершено |

### 6.3. Спільні досліди Web і DPC

| № | Дослід | Команда | Результат |
|---|---|---|---|
| 7.18 | Два канали на один день (спільний) | `python experiments/joint/both_channels.py` (після `reset.sql`) | 5 запитів сайту + 20 кол-центру на 10 слотів – зайнято рівно 10 – [joint](experiments/joint/results/summary.json) |
| 7.42 | Часові правила картки (Web + DPC) | `python web/experiments/visit_time_check.py` | 22/22: минулий день, межа 2 год з точністю до секунди, одна подія `doctor.delayed` – [visit-time](web/results/visit-time/summary.json) |

## 7. Досліди

Усі перевірки однією командою (**скидає дані сайту й тестові дні**):

```bash
python experiments/check_all.py --reset     # --only web | dpc | swarm | joint
```

Порівняльні режими працюють лише на окремих тестових днях:

| Дослід | Режим і команда | Що видно |
|---|---|---|
| Останній слот (Web) | `python web/experiments/lab2/race.py --mode protected` | 20 запитів на 1 слот: 1 запис |
| | `… --mode unprotected --gap-ms 50` | Без захисту: 20 записів |
| Гонка за слоти (DPC) | `python DPC/experiments/lab1/race.py --doctor-day race-locked` | 40 запитів на 20 слотів: 20 записів; без блокування – 32 |
| Старий власник ролі (DPC) | `python DPC/experiments/lab6/stale_owner.py` | Запізнілий запис відхилено |
| | `… --mode unprotected` | Без перевірки покоління слот запропоновано двом |
| Попередня версія (Web) | `python web/experiments/lab6/rolling_check.py` | Коміт `0b90550` і поточний код поруч, 0 помилок |

Решта дослідів із командами, умовами й числами – у [розділі 6](#6-лабораторні-роботи).

## 8. Межі гарантій і керовані відмови

Номери 7.N – досліди з [розділу 6](#6-лабораторні-роботи).

**Що досліди не охоплюють.** Усе перевірено на одній машині, по одній відмові за раз; вузли Swarm – це контейнери
(`docker:dind`), тож мережа між ними справжніх затримок не має. Не досліджувалися відмови брокера чи бази під час
обробки, відмова `ray-head`, вузла з базою та координатора Spark. Розділення мережі перевірено лише для окремого
кластера etcd (7.66); etcd проєкту – один вузол. Інваріант 1 перевірено на 20 запитах на 1 слот і 100 запитах на 50 слотів.

**Web**

- Пацієнт записується на день, а не на годину: «момент прийому» – початок прийому лікаря (`opens_at` + затримка). Штраф
  лише нараховується, оплати в системі немає.
- Ключ ідемпотентності діє 24 год і лише для створення запису. Зміну захищає `If-Match`. Якщо бюджет запиту
  вичерпався під час `COMMIT`, `503` не означає, що запису немає: справжній результат дасть повтор із тим самим ключем.
- Outbox доставляє «не менше одного разу», дублікати відсіює `processed_event`. Якщо страхова погодила покриття, а
  утримання тим часом сплило, резервування у страховій лишається: компенсації в симулятора немає.
- Обробник один і працює послідовно, тож повтори (до ~70 с на подію) затримують інші події розділу. Карантин
  розбирають вручну.
- Канал WebSocket доставляє за принципом «найкраща спроба». Гарантію «без пропусків» дає стрічка в базі разом із
  протоколом межі. Типово кожен шлюз читає всі сповіщення; `DELIVERY_MODE=routed` надсилає лише шлюзам адресата, але
  `router` один, а після загибелі шлюзу маршрут і присутність до 15 с застарілі.
- SSE не має pong: зниклого клієнта шлюз помічає лише за невдалим записом.
- Канарка: користувача закріплено за версією за токеном, тож частка запитів (3,3 % за ваги 10 %) залежить від
  активності тих, хто в неї потрапив. На малій кількості користувачів вона помітно відхиляється від ваги.
- Якщо Redis недоступний, ліміти не діють: на правильність це не впливає, підбір пароля стримує лише bcrypt.
  З'єднання без TLS. Прямі порти 8001/8002 потрібні лише для дослідів.
- ЛР6: перевірку перед прапорцем роблять лише `flags enable` і досліди, список писачів задано вручну. Коректне
  завершення діє тільки для SIGTERM. Повернення через кілька версій (N-1) не перевірялося.

**DPC**

- Черга й незавершені задачі живуть у пам'яті `api`. SIGTERM їх не втрачає (Д1.4), але після аварії запити в черзі лишаються незавершеними.
  Стан запусків звіту живе в пам'яті `spark-runner`.
- Прискорення й перекіс виміряно на 6 ядрах і 10⁷ рядках, результати не переносяться на інше залізо й обсяги.
- Потік: «рівно один раз» у результаті тримають checkpoint, повторне читання з Kafka й облік `batch_id`.
  Видалення checkpoint означає новий прохід. Дублікат відкидається лише в межах watermark. Подія після закриття вікна
  відкидається мовчки, її видно лише в `dropped_by_watermark`.
- Роль: запис старого власника між захопленням у etcd і реєстрацією покоління буде прийнято (у вимірах проміжок
  ≤ 0,08 с). Ресурс довіряє поколінню з токеном API. Пропозиція не резервує слот.
- Перевірка лінеаризовності не знайшла порушень у записаних історіях, а не довела їх відсутність. Менший час Лемпорта
  не означає, що подія була причиною. Годинник координатора починається з нуля після перезапуску.
- Сеанс, що триває, видно лише після його завершення. Кількість сеансів за дні з малою кількістю подій залежить від
  вибраної паузи (15 хв).

**Керовані відмови.** Відмова вмикається файлом-прапорцем (`docker compose exec <служба> touch /faults/<назва>`).
Спрацювання видно в журналі як `fault.hit`, файл прибирається сам, Docker перезапускає процес. Скрипти дослідів
роблять це самі.

| Відмова | Місце | Дослід |
|---|---|---|
| `after_commit_before_response` | Web: після `COMMIT`, до відповіді | 7.4 |
| `publisher_before_send` | Web: публікатор узяв порцію outbox, до надсилання | 7.27 |
| `after_external_before_commit` | Web: відповідь страхової отримано, до транзакції результату | 7.27 |
| `after_effect_before_ack` | DPC: після відповіді приймача, до завершення задачі Ray | 7.15 |
| `stream_after_sink_before_commit` | DPC: вікна записано в базу, `commits/<batch>` ще ні | 7.35 |
| Втрата виконавця Spark | `docker compose exec spark-worker-1 pkill -9 -f CoarseGrainedExecutorBackend` | 7.25 |
| Пауза / зупинка власника ролі | `docker compose pause \| stop \| kill coordinator-a`; відновлення – `unpause` / `up -d` | 7.36, 7.37 |
| Зупинка шлюзу, SIGTERM під час запиту чи події | `docker compose stop gateway-a \| app-a \| worker`; відновлення – `start` / `up -d` | 7.30, 7.40 |

Тестові дані скидають `web/experiments/reset_web.sql`, `DPC/experiments/lab1/reset.sql`,
`experiments/joint/reset.sql` і `POST /admin/reset` симулятора.

## 9. Внесок учасників

Шабалов – усі роботи й досліди обох курсів.

### Використані бібліотеки

Точні версії зафіксовано у `web/server/uv.lock` і `DPC/api/uv.lock`.

| Бібліотека | Для чого | Де |
|---|---|---|
| FastAPI, Pydantic, uvicorn | HTTP-маршрути, перевірка даних, WebSocket | `web/server/app/`, `DPC/api/app/` |
| psycopg 3 | PostgreSQL 17, транзакції | `db.py` обох серверів; правила – у коді й міграціях |
| redis | Спільні лічильники частоти й спроб входу | `web/server/app/ratelimit.py`, `auth/attempts.py` |
| aiokafka / confluent-kafka | Kafka Web (outbox, обробник, шлюзи) / Kafka DPC (пакетне читання, подавання подій) | `broker.py`, `publisher.py`; `DPC/api/app/arrivals_batch.py`, `DPC/tools/jsonl_to_kafka.py` |
| httpx | Виклик страхової з обмеженим часом | `web/server/app/insurer.py` |
| pgcrypto (розширення PostgreSQL) | Хеші паролів bcrypt у базі | `web/server/app/auth/passwords.py` |
| Ray | Розподілені задачі | `DPC/api/app/ray_tasks.py` |
| py-spy | Профіль розрахунку ЛР2 | `DPC/experiments/lab2/profile_summary.py` |
| PySpark 4.2 | Пакетний звіт і потокова обробка | `DPC/spark/jobs/` |
| pyarrow | Генерування Parquet, еталон без Spark | `DPC/tools/generator/`, `DPC/spark/jobs/reference.py` |
| Playwright | Браузерні досліди (`client_*.py`) | `web/experiments/` |
