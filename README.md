# C02 «Запис до клініки»

Спільний навчальний проєкт із дисциплін:

- «Обмін даними у Web-застосунках» (**Web**);
- «Розподілені та паралельні обчислення» (**DPC**).

Пацієнти записуються до лікарів поліклініки на 15-хвилинні слоти - через сайт або телефоном через кол-центр.
Обидва канали займають ті самі слоти. Головна складність - популярний лікар, до якого слоти розходяться за хвилини.

**Стан проєкту:** виконано Web ЛР1-ЛР6 і DPC ЛР1-ЛР6.

## 1. Курс і тема

| Параметр | Значення |
|---|---|
| Ідентифікатор теми | C02 |
| Назва теми | Запис до клініки |
| Тип проєкту | Спільний Web + DPC |
| Команда | Шабалов |
| Мова розробки | Python |

## 2. Проєкт

### 2.1. Призначення системи

- **Сайт (Web)** показує каталог лікарів, приймає записи й веде список записів пацієнта.
- **Кол-центр (DPC)** приймає записи телефоном через обмежену чергу. Обробник перевіряє поліс і займає слоти.

### 2.2. Ролі користувачів

- **Пацієнт** (`patient`) - переглядає каталог, створює і скасовує власні записи.
- **Реєстратор** (`staff`) - закриває день лікаря.
- **Кол-центр** - подає запити до DPC з токеном API.

### 2.3. Основний сценарій

Через сайт:

1. Пацієнт вибирає лікаря, день і 1-2 слоти.
2. `POST /v1/bookings` утримує слоти; запис отримує стан `held` на 15 хвилин.
3. `POST /v1/bookings/{id}/coverage-checks` запускає перевірку поліса - довгу операцію (`202`).
4. Обробник звертається до страхової. Покриття підтверджено - запис `confirmed`; відмова - запис `cancelled`,
   слоти повертаються. Клієнт дізнається результат, опитуючи `GET /v1/operations/{op}`.
5. Якщо утримання сплило раніше, запис стає `expired`, слоти повертаються.

Через кол-центр:

1. Оператор подає `POST /v1/booking-requests`; запит потрапляє в чергу (`202`).
2. Обробник перевіряє поліс (200-800 мс).
3. Слоти зайнято, запис одразу `confirmed`.

### 2.4. Стани

Запис пацієнта (`booking`):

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

- Слоти займають стани `held`, `confirmed`, `visited`, `no_show`.
- Стани `expired` і `cancelled` слоти звільняють.
- `held → confirmed` виконує лише обробник перевірки поліса, `held → expired` - фонове прибирання або обробник.

Перевірка поліса (`operation`, Web ЛР4):

```mermaid
stateDiagram-v2
    [*] --> pending: 202
    pending --> running: обробник узяв подію
    running --> succeeded: покриття є
    running --> failed: відмова або утримання вже не діє
    running --> pending: страхова недоступна, подію в карантин
```

Версія операції зростає з кожним переходом. На один запис - не більше однієї незавершеної чи успішної перевірки.

Запит кол-центру (`booking_request`): `queued → processing → done | rejected | failed`.

### 2.5. Інваріанти

1. **Місткість дня.** Зайнятих слотів не більше, ніж є: `slots_taken ≤ slots_total`, і `slots_taken` дорівнює сумі
   слотів активних записів обох каналів.
2. **Один активний запис.** Пацієнт має не більше одного запису `held` або `confirmed` до одного лікаря на день.
3. **Повтор без повторного ефекту.** Запит із тим самим ключем не створює другого запису.
4. **Один пацієнт на звільнений слот (DPC ЛР6).** Звільнений слот пропонує пацієнтові черги очікування лише
   власник ролі «розподільник» із поточним зареєстрованим поколінням; після реєстрації покоління g ресурс не
   приймає записів із поколінням, меншим за g.

Перші два правила перевіряє база даних, тож вони однакові для обох каналів. Поле `invariant_ok` у відповіді
`GET /v1/doctor-day/{id}` (DPC) показує, чи виконано інваріант 1, а `GET /v1/waitlist?doctor_day_id=` -
інваріант 4.

### 2.6. Предметні дані

| Сутність | Призначення |
|---|---|
| `doctor` | Лікар і його спеціальність |
| `doctor_day` | День прийому: кількість слотів, зайняті слоти, ціна |
| `booking` | Запис на 1-2 слоти; канал `web` або `call-center`; тип прийому `visit_type` (Web ЛР6) |
| `visit_type` | Довідник типів прийому: консультація - 1 слот, огляд - 2 (Web ЛР6) |
| `feature_flag` | Прапорці функцій; `visit-types` вмикає вибір типу прийому (Web ЛР6) |
| `booking_request` | Запит кол-центру в черзі DPC |
| `operation` | Довга операція «перевірка поліса»: стан, версія, результат |
| `outbox` | Вихідні події (CloudEvents) до публікації в Kafka |
| `processed_event` | Пара «обробник, id події» - доказ обробки |
| `notification` | Стрічка сповіщень користувача з позиціями (читання - ЛР5) |
| `app_user` | Пацієнт або реєстратор |
| `waitlist_entry`, `freed_slot` | Черга очікування (терміновий пріоритет першим) і звільнені слоти: їх створює тригер скасування або спливу запису (DPC ЛР6) |
| `coord_role`, `coord_history` | Зареєстроване покоління ролі й історія її операцій з результатом перевірки (DPC ЛР6) |
| `visits`, `doctors` (Parquet, DPC ЛР4) | Історія візитів і довідник лікарів для пакетного звіту |

- **Спільні ідентифікатори:** `doctor_day_id`, `patient_id`.
- **Гроші:** цілі копійки (`price_minor`) і валюта (`UAH`). Вартість = ціна слоту × кількість слотів.
- **Час:** день прийому - дата в зоні клініки (`Europe/Kyiv`), моменти - `timestamptz`, у JSON - RFC 3339.

**Навчальні припущення:** слот - 15 хв; утримання - 15 хв; день - 16-32 слоти; ціна слоту - 500-900 грн.
Тестові дні відрізняються: `dd-main` має 100 000 слотів для навантаження, `dd-one` - 1 слот для гонки.

### 2.7. Предметна частина лабораторних робіт

| Робота | Зміст |
|---|---|
| Web ЛР4 | Симулятор «страхова компанія»: `POST /coverage`, 1-6 с, 15 % відмов |
| Web ЛР6 | Типи прийому: консультація - 1 слот, огляд - 2; запит без типу - консультація |
| DPC ЛР2 | Інтеграл Q(t) = a·t²·(T − t) на [0; T] - людино-години очікування за день; еталон a·T⁴/12 |
| DPC ЛР4 | Частка неявок за лікарями й днями тижня |
| DPC ЛР5 | Потік `arrivals`: вікно 30 хв за `doctor_id`, кількість прибуттів із `late_min > 0`; понад 3 - сигнал затримок |
| DPC ЛР6 | Розподільник скасованих слотів: роль через оренду etcd, захищений запис - пропозиція слоту пацієнтові з черги очікування |

## 3. Архітектура

```mermaid
flowchart LR
    client["Клієнт :8081<br/>сайт і кол-центр"] --> nginx["nginx :8080"]

    subgraph Web
        appA["app-a"]
        appB["app-b"]
        redis[("Redis<br/>ліміти")]
        publisher["publisher<br/>outbox → Kafka"]
        worker["worker<br/>обробник подій"]
        kafka[["Kafka<br/>domain-events, .dlq,<br/>notifications"]]
        sim["external-sim<br/>страхова POST /coverage"]
        gwA["gateway-a"]
        gwB["gateway-b"]
    end

    subgraph DPC
        api["api :8000<br/>черга на 50 запитів"]
        ray["Ray<br/>перевірка поліса"]
        runner["spark-runner<br/>запускач задач"]
        spark["Spark: master + 2 workers<br/>звіт ЛР4"]
        data[("том /data<br/>Parquet, звіти, checkpoint")]
        dkafka[["Kafka DPC<br/>arrivals"]]
        stream["stream<br/>Spark Structured Streaming"]
        etcd[("etcd<br/>/roles/assigner")]
        coordA["coordinator-a"]
        coordB["coordinator-b"]
    end

    nginx -- "/v1/" --> appA & appB
    nginx -- "/v1/ws<br/>least_conn" --> gwA & gwB
    kafka -- "notifications<br/>(група кожного шлюзу)" --> gwA & gwB
    gwA & gwB -- "квиток, сесія" --> pg
    nginx -- "/dpc/" --> api
    appA & appB --> redis
    appA & appB -- "операція + подія<br/>в одній транзакції" --> pg
    publisher -- "SKIP LOCKED" --> pg
    publisher -- "acks=all" --> kafka
    kafka -- "coverage.requested" --> worker
    worker -- "Idempotency-Key = op" --> sim
    worker -- "результат, сповіщення" --> pg
    api -- "задача" --> ray
    ray -- "ефект" --> api
    appA & appB -- "take_slots()" --> pg[("PostgreSQL")]
    api -- "take_slots()" --> pg
    api -- "refresh" --> runner
    runner -- "spark-submit" --> spark
    spark <--> data
    api -- "читає звіт і еталон" --> data
    kiosk["генератор подій<br/>(кіоски філій)"] -- "arrivals" --> dkafka
    dkafka --> stream
    stream -- "фіналізовані вікна<br/>foreachBatch" --> pg
    stream <--> data
    api -- "/v1/panel/batch" --> dkafka
    coordA & coordB -- "lease, txn, watch" --> etcd
    coordA & coordB -- "покоління + пропозиція слоту" --> api
    api -- "GET /v1/coordinator" --> etcd
```

### 3.1. Web

Запис через сайт:

1. nginx передає запит на `app-a` або `app-b`. Стан лише в базі, тому вибір екземпляра не важливий.
2. Одна транзакція займає ключ ідемпотентності, викликає `take_slots()` і додає запис.
3. Після `COMMIT` клієнт отримує `201` і `Location`.

| Відмова | Код |
|---|---|
| Пошкоджений JSON, немає ключа ідемпотентності | 400 |
| Немає токена або сесія минула | 401 |
| Запит зі стороннього Origin; функція персоналу без ролі `staff` | 403 |
| Дня немає; запис чужий або відсутній | 404 |
| Немає слотів, день закрито, уже є активний запис | 409 |
| Неправильні дані; той самий ключ з іншим тілом | 422 |
| Перевищено ліміт частоти або спроб входу | 429 |
| Немає вільного з'єднання, вичерпано час запиту | 503 |

Перевірка поліса (довга операція, Web ЛР4):

```mermaid
sequenceDiagram
    participant C as Клієнт
    participant A as app-a / app-b
    participant DB as PostgreSQL
    participant P as publisher
    participant K as Kafka
    participant W as worker
    participant S as страхова
    C->>A: POST /v1/bookings/{id}/coverage-checks
    A->>DB: ключ + operation(pending) + outbox(coverage.requested), COMMIT
    A-->>C: 202, Location, Retry-After
    P->>DB: порція outbox FOR UPDATE SKIP LOCKED
    P->>K: send, acks=all
    P->>DB: published_at, COMMIT
    K->>W: coverage.requested
    W->>DB: pending → running
    W->>S: POST /coverage, Idempotency-Key = id операції
    S-->>W: accepted / rejected / 503
    W->>DB: processed_event + операція + запис + сповіщення + outbox, COMMIT
    W->>K: фіксація позиції
    C->>A: GET /v1/operations/{op} (не частіше Retry-After)
```

- **Запит не чекає страхову.** Він лише фіксує намір: операцію й подію. Відповідь `202` означає «прийнято».
- **Публікатор** позначає подію опублікованою лише після підтвердження брокера. Падіння між надсиланням і позначкою
  дасть повторну публікацію з тим самим `id`.
- **Обробник** розрізняє три відповіді страхової: успіх, відмову за правилом (остаточна) і тимчасову
  недоступність (503, тайм-аут, обрив). Останню повторює тим самим ключем, далі - карантин.
- **Одна транзакція результату** містить позначку `processed_event`, стан операції, стан запису, повернення слотів,
  сповіщення й подію результату. Позиція в Kafka фіксується лише після `COMMIT`.

Сповіщення (Web ЛР5):

```mermaid
sequenceDiagram
    participant C as Клієнт
    participant A as app-a / app-b
    participant G as gateway-a / gateway-b
    participant DB as PostgreSQL
    participant K as Kafka (notifications)
    C->>A: POST /v1/ws-tickets (токен)
    A-->>C: 201 квиток (30 с, один раз)
    C->>G: GET /v1/ws?ticket=… (Origin клієнта)
    G->>DB: DELETE квиток RETURNING сесія
    G-->>C: 101, кадр ready (з'єднання вже в таблиці шлюзу)
    C->>A: GET /v1/me/notifications/head → межа H
    C->>A: GET /v1/me/notifications?after=курсор … до H
    Note over DB,K: обробник: notification + outbox в одній транзакції; publisher → Kafka
    K->>G: сповіщення (кожен шлюз читає все)
    G-->>C: notification {position}
    C->>C: позиція ≤ курсора - повтор; > курсор+1 - дочитати історію
```

- **Квиток, а не токен в адресі.** `new WebSocket()` не передає `Authorization`; довгий токен в адресі потрапив би
  в журнали. Квиток - одноразовий, 30 с, прив'язаний до сесії; Origin і квиток перевіряються до `accept()`.
- **Кожен шлюз читає всі сповіщення** власною групою споживачів і пише лише своїм з'єднанням: сокет - ресурс
  процесу, інший шлюз у нього не запише.
- **Історія - у базі, канал - лише швидкий шлях.** Позиції суцільні й видаються під блокуванням рядка користувача,
  тож межа `head` - остання зафіксована позиція. Клієнт підписується ДО читання межі, тому сповіщення між читанням
  і підпискою не губиться; повтори відкидаються за позицією, прогалини дочитуються.
- **Вихід** у тій самій транзакції пише подію `session.revoked`; шлюзи закривають з'єднання цієї сесії кодом 1008.

### 3.2. DPC

Запис через кол-центр:

1. `api` ставить запит у чергу. Якщо вона повна - одразу `429` з `Retry-After`.
2. Диспетчер подає задачу в Ray; одночасно незавершених задач не більше `IN_FLIGHT_LIMIT` (4).
3. Задача перевіряє поліс і надсилає ефект приймачу.
4. Приймач в одній транзакції викликає `take_slots()`, додає запис і зберігає рішення.

У режимі `EXECUTION=local` (досліди ЛР1) замість Ray працюють 4 обробники `asyncio` всередині `api`. Типово
`IN_FLIGHT_LIMIT` дорівнює `WORKERS`, тож в обох режимах одночасно обробляється не більше 4 запитів.

Пакетний звіт (ЛР4):

1. `POST /v1/reports/main/refresh` - `api` просить `spark-runner` запустити `report.py` і відповідає `202`.
2. Координатор Spark (driver) працює в `spark-runner`, задачі виконують виконавці на `spark-worker-1` і `-2`.
   Вони читають Parquet зі спільного тому `/data` і пишуть результат у новий каталог.
3. Координатор атомарно замінює вказівник `CURRENT` на цей каталог; `GET /v1/reports/main` читає звіт за ним.
4. Еталон рахує окрема задача `reference.py` без Spark: той самий запускач, звичайний процес Python.

Потокова обробка (ЛР5):

```mermaid
sequenceDiagram
    participant G as Генератор (кіоски)
    participant K as Kafka arrivals
    participant S as stream (Spark)
    participant DB as PostgreSQL
    participant A as api
    G->>K: подія {event_id, doctor_id, late_min, event_time}
    S->>K: мікропакет: offsets N..M (запис у checkpoint/offsets)
    S->>S: watermark → усунення дублів → вікна 30 хв
    S->>DB: вікна, кінець яких ≤ watermark: облік batch_id + upsert, COMMIT
    S->>S: checkpoint/commits/<batch>
    A->>DB: GET /v1/panel - фіналізовані вікна
    A->>K: GET /v1/panel/batch - увесь топік, ті самі правила без Spark
```

1. Генератор надсилає події в топік `arrivals` (одна партиція), ключ повідомлення - `doctor_id`.
2. Сервіс `stream` - драйвер Spark; виконавці працюють на `spark-worker-1` і `-2`. Запит читає Kafka мікропакетами
   й зберігає в checkpoint `/data/checkpoints/<STREAM_QUERY>` offsets, стан вікон і стан усунення дублів.
3. Режим append: приймач `foreachBatch` отримує вікно один раз - коли watermark пройшов його кінець - і пише його
   в базу разом з обліком номера мікропакета в одній транзакції.
4. `api` лише читає: панель - з бази, пакетний розрахунок - прямо з Kafka.

Координація (ЛР6):

```mermaid
sequenceDiagram
    participant A as coordinator-a
    participant B as coordinator-b
    participant E as etcd
    participant R as api + PostgreSQL
    A->>E: lease grant (TTL 5 с); txn: якщо version(/roles/assigner) = 0 - put з орендою
    E-->>A: succeeded, revision 4 = create_revision = покоління
    A->>R: POST /v1/coordinator/generations {generation: 4}
    B->>E: txn - ключ зайнято; watch /roles/assigner
    loop кожні TTL/3
        A->>E: keepalive
    end
    A->>R: POST /v1/assignments {generation: 4, operation_id, slot_id, waitlist_id}
    Note over A: пауза довше TTL
    E-->>B: DELETE (оренда сплила)
    B->>E: txn → покоління 6
    B->>R: реєстрація 6; пропозиції з поколінням 6
    Note over A: продовжує з того самого місця
    A->>R: запис із поколінням 4
    R-->>A: 409 STALE (і рядок історії в тій самій транзакції)
```

1. Обидва координатори пробують захопити роль однією транзакцією etcd: ключ `/roles/assigner` створюється з орендою,
   лише якщо його немає. Покоління - `create_revision` ключа: кожне захоплення створює ключ заново, тож воно строго
   зростає. Програвший спостерігає (watch) за ключем від ревізії своєї спроби й пробує знову після його видалення.
2. Власник продовжує оренду кожну третину TTL. Штатна зупинка відкликає оренду - ключ зникає одразу; аварія чи
   пауза - ключ зникає, коли оренда спливе.
3. Передача ролі завершується реєстрацією покоління на ресурсі. Далі власник читає роботу
   (`GET /v1/waitlist/work`) і пропонує звільнені слоти пацієнтам у порядку черги з поколінням у кожному записі.
4. Ресурс в одній транзакції: блокує рядок ролі (`FOR SHARE`; реєстрація бере його `FOR UPDATE`), перевіряє
   покоління, дедуплікує `(покоління, operation_id)`, змінює слот і запис черги та пише рядок `coord_history`.

### 3.3. Технології

| Технологія | Призначення |
|---|---|
| Python, FastAPI | Сервери обох частин |
| PostgreSQL 17, psycopg 3 | Спільна база, транзакції, інваріанти |
| nginx | Балансування `least_conn` між `app-a` і `app-b`, з'єднань WebSocket - між `gateway-a` і `gateway-b` |
| Redis | Спільні лічильники: частота запитів, спроби входу |
| Apache Kafka 4 (KRaft, один вузол), aiokafka | Події `domain-events`, карантин `domain-events.dlq`, `notifications` |
| CloudEvents 1.0, AsyncAPI 3.0 | Конверт подій і опис каналів ([asyncapi.yaml](web/asyncapi.yaml)) |
| httpx | Виклик страхової з обмеженим часом очікування |
| WebSocket (uvicorn, websockets) | Канал сповіщень через шлюзи; кадри описано в [asyncapi.yaml](web/asyncapi.yaml) |
| Ray | Розподілені задачі DPC |
| Apache Spark 4.2 (PySpark), режим standalone | Пакетний звіт DPC: з'єднання й групування DataFrame, AQE |
| Spark Structured Streaming, конектор Kafka | Потік DPC: вікна за часом події, watermark, `dropDuplicatesWithinWatermark`, checkpoint, `foreachBatch` |
| Apache Kafka 4 (KRaft) - окремий брокер DPC, confluent-kafka | Топік `arrivals`; пакетне читання топіка в `api` і подавання подій у дослідах |
| Parquet, pyarrow | Історія для звіту; читання Parquet в еталоні без Spark |
| etcd 3.7 (JSON-шлюз v3) | Роль DPC ЛР6: оренда з TTL, транзакція CAS на `version = 0`, `create_revision` як покоління, watch |
| Docker Compose | Запуск системи |

### 3.4. Розподіл відповідальності

| Питання | Рішення |
|---|---|
| Хто створює записи | Web - записи каналу `web`; DPC - записи каналу `call-center` |
| Хто змінює слоти | Обидві частини зі спільним правилом у базі: займання - `take_slots()` |
| Як частини бачать зміни | Через спільну базу; синхронно одна одну не викликають |
| Якщо одна частина недоступна | Друга продовжує працювати |
| Ключ повтору Web | `Idempotency-Key` |
| Ключ повтору DPC | `request_id`; повторне подання - `409` |
| Контракти | [web/openapi.yaml](web/openapi.yaml), [DPC/openapi.yaml](DPC/openapi.yaml) |
| Спільна схема | [migrations/](migrations/) |

**Спільне правило `take_slots()`** блокує рядок дня, перевіряє, що день є, не закритий і має досить слотів, та
збільшує `slots_taken`. Усе відбувається атомарно в транзакції того, хто викликав функцію.

**Наскрізний приклад:**

1. Пацієнт `p-1001` записується через сайт: `201`, зайнято 1 слот.
2. Кол-центр подає запит для нього на той самий день: `202`.
3. Спрацьовує інваріант 2, транзакцію відкочено: `rejected / patient-already-booked`.
4. Зайнято, як і раніше, 1 слот; пацієнт має один запис.

Сценарій для автоматичної перевірки описано в [checks.yaml](checks.yaml).

## 4. Структура репозиторію

| Шлях | Призначення |
|---|---|
| `compose.yaml` | Спільний запуск обох частин |
| `checks.yaml` | Налаштування засобу перевірки |
| `migrations/` | Спільна схема бази й демодані |
| `frontend/` | Фронтенд - єдиний клієнт: `src/core/` - спільне, `src/site/` - сайт (`notifications.js` - ЛР5), `src/callcenter/` - кол-центр |
| `web/server/app/` | Сервер Web; той самий образ запускає `publisher`, `worker` (ЛР4) і шлюзи (ЛР5) |
| `web/server/app/operations.py` | ЛР4: запуск перевірки поліса (`202`) і стан операції |
| `web/server/app/outbox.py`, `publisher.py` | ЛР4: таблиця вихідних подій, конверт CloudEvents, публікатор |
| `web/server/app/worker.py`, `coverage.py`, `insurer.py` | ЛР4: обробник подій, кінцева транзакція, клієнт страхової |
| `web/server/app/dlq.py` | ЛР4: перегляд і повторне оброблення карантину |
| `web/server/app/notifications.py`, `expiry.py` | ЛР4: стрічка сповіщень; `held → expired` після строку |
| `web/server/app/gateway.py`, `connections.py` | ЛР5: шлюз WebSocket (`python -m app.gateway`), з'єднання, heartbeat, буфер |
| `web/server/app/tickets.py`, `feed.py` | ЛР5: квитки й сигнал виходу; стрічка `?after=`, межа `/head`, строк зберігання |
| `web/server/app/feedtool.py` | ЛР5: генерування сповіщень і прибирання стрічки для дослідів |
| `web/server/app/visit_types.py`, `flags.py`, `backfill.py` | ЛР6: типи прийому й розбір тіла запису; прапорці з перевіркою перед увімкненням; заповнення порціями |
| `web/server/app/serve.py`, `lifecycle.py` | ЛР6: запуск HTTP-процесу з фазою завершення (SIGTERM → `/ready` 503 → закриття слухача → розпочаті запити) |
| `migrations/011-013_*`, `migrations/down/` | ЛР6: розширення, допоміжний індекс, скорочення; down-скрипт скорочення |
| `web/docs/client-v1.json`, `web/docs/compat-table.md` | ЛР6: збережені запити клієнта N; формат файлу (з комплекту) |
| `web/openapi.yaml` | Контракт Web |
| `web/asyncapi.yaml` | Канали й повідомлення Kafka і кадри WebSocket (AsyncAPI 3.0) |
| `web/tools/external-sim/` | Симулятор страхової (з комплекту, налаштування - `SIM_*`) |
| `web/experiments/`, `web/results/` | Досліди Web та їхні результати |
| `web/configs/`, `web/tools/` | Налаштування сервісів і допоміжні засоби Web |
| `DPC/api/app/` | Сервер DPC |
| `DPC/openapi.yaml` | Контракт DPC |
| `DPC/experiments/`, `DPC/results/` | Досліди DPC та їхні результати |
| `DPC/spark/jobs/` | Задачі ЛР4: звіт Spark `report.py`, еталон `reference.py`; ЛР5: потокова задача `stream.py` |
| `DPC/api/app/panel.py`, `arrivals_batch.py` | ЛР5: `GET /v1/panel` (фіналізовані вікна) і `/v1/panel/batch` (пакетний розрахунок без Spark) |
| `DPC/spark/runner.py` | Запускач задач Spark і Python за запитом `api` |
| `DPC/tools/generator/` | Генератори: історія ЛР4 (`clinic.spec.json`, `dataset.py`), події ЛР5 (`arrivals.spec.json`, `arrivals_columns.py`) |
| `DPC/tools/jsonl_to_kafka.py` | Подавання файлу подій у Kafka (з комплекту) |
| `DPC/coordinator/` | ЛР6: координатор - `role.py` (оренда, захоплення, продовження), `main.py` (цикл розподільника), `etcd.py`, `api_client.py` |
| `DPC/api/app/coordination.py`, `waitlist.py` | ЛР6: `GET /v1/coordinator`, реєстрація покоління, `GET /v1/history`; черга очікування й захищений запис `POST /v1/assignments` |
| `DPC/configs/`, `DPC/tools/` | Налаштування сервісів і допоміжні засоби DPC |
| `experiments/joint/` | Спільний дослід «Два канали на один день» |

## 5. Збирання й запуск

Усі команди виконуються **з кореня репозиторію**.

### 5.1. Вимоги

Перевірено в такому середовищі:

- Docker Desktop (Engine 29.9, Compose v5.7);
- Python 3.14 - для клієнта й дослідів;
- пакет `confluent-kafka` (`pip install confluent-kafka`) - лише для дослідів DPC ЛР5 (подавання подій у Kafka);
- Playwright і Microsoft Edge - лише для браузерних дослідів (`client_*.py`);
- Node.js 22 - лише для лінтера контракту.

Уся платформа потребує близько 14-16 ГБ пам'яті.

### 5.2. Запуск

1. Створити файли налаштувань:

   ```bash
   cp web/.env.example web/.env
   cp DPC/.env.example DPC/.env
   ```

2. Запустити систему; міграції застосуються автоматично:

   ```bash
   docker compose up -d --build nginx api publisher worker external-sim
   ```

   `publisher`, `worker` і `external-sim` (страхова) потрібні з Web ЛР4; Kafka і `broker-init` (створює топіки)
   запускаються як залежності. Шлюзи `gateway-a` і `gateway-b` (Web ЛР5) запускаються разом із `nginx`.

   Для DPC ЛР4 потрібен ще кластер Spark; малий набір `small` створить служба `spark-data`:

   ```bash
   docker compose up -d --build spark-runner spark-worker-1 spark-worker-2 spark-history
   ```

   Для DPC ЛР5 - потокова задача (разом із нею стартують Kafka DPC і `kafka-init`, що створює топік `arrivals`):

   ```bash
   docker compose up -d --build api spark-worker-1 spark-worker-2 stream
   ```

   Для DPC ЛР6 - координатори (разом із ними стартує `etcd`):

   ```bash
   docker compose up -d --build api coordinator-a coordinator-b
   ```

3. Запустити клієнт:

   ```bash
   python -m http.server 8081 --bind 127.0.0.1 --directory frontend
   ```

   На Windows, якщо `python` відкриває Microsoft Store (псевдонім `WindowsApps\python.exe`), - `py` замість `python`.

### 5.3. Адреси

| Що | Адреса |
|---|---|
| Сайт пацієнта | http://localhost:8081/#site |
| Кол-центр | http://localhost:8081/#call-center |
| API Web (через nginx) | http://localhost:8080 |
| API Web напряму | http://localhost:8001, http://localhost:8002 |
| API DPC (через nginx) | http://localhost:8080/dpc |
| API DPC напряму | http://localhost:8000 |
| PostgreSQL | `localhost:5432`, база `app`, `app` / `app` |
| Симулятор страхової | http://localhost:8090 (`GET /effects`, `POST /admin/unavailable?seconds=N`) |
| Канал сповіщень (через nginx) | `ws://localhost:8080/v1/ws?ticket=…` |
| Шлюзи напряму | http://localhost:8091, http://localhost:8092 (`GET /v1/connections` - скільки з'єднань) |
| Kafka UI | http://localhost:8085 (з `docker compose up -d kafka-ui`) |
| Kafka ззовні | `localhost:9094` |
| Spark master | http://localhost:8280 |
| Координатор задачі Spark (лише під час виконання) | http://localhost:4040 |
| Сервер історії Spark | http://localhost:18080 |
| Kafka DPC ззовні (топік `arrivals`) | `localhost:9095` |
| Потокова задача Spark (UI) | http://localhost:4041 |
| etcd (JSON-шлюз v3) | http://localhost:2379 |

### 5.4. Облікові записи демоданих

| Хто | Логін | Пароль |
|---|---|---|
| Пацієнти `p-1001` … `p-1005` | `patient1` … `patient5` | `patient-pass` |
| Реєстратор `u-registrar` | `registrar` | `registrar-pass` |

Токен API DPC - `dev-token`. Користувача Web визначає лише токен входу.

### 5.5. Основні параметри

| Параметр | Типово | Призначення |
|---|---|---|
| **Web** | | |
| `HOLD_MINUTES` | 15 | Строк утримання запису, хв |
| `INVARIANT_MODE` | `protected` | Спосіб захисту: `protected`, `conditional`, `unprotected` |
| `INVARIANT_GAP_MS` | 0 | Пауза в режимі `unprotected` |
| `IDEMPOTENCY_TTL_HOURS` | 24 | Строк зберігання ключа, год |
| `IDEMPOTENCY_WAIT_MS` | 200 | Скільки дублікат чекає на перший запит |
| `RATE_LIMIT_PER_MIN` | 120 | Ліміт змінювальних запитів користувача |
| `SESSION_HOURS` | 12 | Строк сесії, год |
| `LOGIN_ATTEMPTS` | 10 | Спроб входу на логін з однієї адреси |
| `LOGIN_ATTEMPTS_TOTAL` | 50 | Спроб входу на логін з усіх адрес |
| `LOGIN_WINDOW_S` | 300 | Вікно лічильників спроб, с |
| `POOL_SIZE` | 10 | Пул з'єднань екземпляра |
| `POOL_TIMEOUT_S` | 2 | Очікування з'єднання, с |
| `STATEMENT_TIMEOUT_MS` | 2000 | Тайм-аут інструкції |
| `REQUEST_BUDGET_S` | 5 | Бюджет усього запиту, с |
| `OPERATION_RETRY_AFTER_S` | 2 | `Retry-After` відповіді `202` і незавершеної операції |
| `EXTERNAL_TIMEOUT_S` | 10 | Очікування відповіді страхової, с (симулятор відповідає за 1-6 с) |
| `WORKER_ATTEMPTS` | 5 | Звернень до страхової до карантину |
| `WORKER_BACKOFF_S` | 1 | Перша пауза; далі подвоюється до 8 с, з розсіюванням, не менша за `Retry-After` |
| `EXPIRY_S` | 15 | Як часто прострочені утримання стають `expired`, с |
| `SIM_DELAY_MS` | 1000-6000 | Затримка страхової (картка: 1-6 с) |
| `SIM_REJECT_SHARE` | 0.15 | Частка «поліс не покриває» |
| `SIM_ERROR_SHARE` | 0.05 | Частка тимчасових `503` |
| `TICKET_TTL_S` | 30 | Строк квитка WebSocket, с |
| `HEARTBEAT_S` | 20 | Період ping шлюзу, с (менше за `proxy_read_timeout` 60 с) |
| `HEARTBEAT_TIMEOUT_S` | 45 | Без pong стільки - з'єднання розірване (код 4000) |
| `SEND_BUFFER` | 64 | Кадрів у черзі одного з'єднання; більше - закриття 1013 |
| `NOTIFICATION_RETENTION_H` | 720 | Строк зберігання стрічки, год; старіший курсор - 410 |
| `APP_TAG` | `dev` | Тег образів `project-web` і `project-dpc-api` (ЛР6: `v1` - версія N, `v2` - N+1) |
| `MIGRATE_TO` | порожньо | Застосувати міграції лише до цієї версії (ЛР6: `012` - розширення без скорочення) |
| `FLAG_CACHE_S` | 2 | Скільки екземпляр довіряє прочитаному значенню прапорця, с |
| `DRAIN_DELAY_S` | 2 | Після SIGTERM: `/ready` = 503, запити ще обслуговуються; далі слухача закрито |
| `SHUTDOWN_TIMEOUT_S` | 20 | Межа для розпочатих запитів після закриття слухача, с |
| `GATEWAY_DRAIN_S` | 5 | Вікно, за яке шлюз порціями закриває з'єднання кодом 1012, с |
| `WORKER_DRAIN_S` | 20 | Скільки обробник доводить подію в руках; не встиг - без підтвердження, с |
| **DPC** | | |
| `EXECUTION` | `ray` | Де виконуються запити: `ray` або `local` |
| `QUEUE_CAPACITY` | 50 | Місткість черги |
| `WORKERS` | 4 | Кількість обробників (`local`) |
| `RESOURCE_MODE` | `locked` | Захист ресурсу (`local`): `locked` або `unprotected` |
| `CS_GAP_MS` | 0 | Пауза в критичній секції |
| `SLOW_MIN_MS`, `SLOW_MAX_MS` | 200, 800 | Тривалість перевірки поліса |
| `RETRY_AFTER_S` | 1 | Значення `Retry-After` при повній черзі |
| `IN_FLIGHT_LIMIT` | 4 | Межа незавершених задач Ray |
| `RAY_TASK_MAX_RETRIES` | 3 | Повтори задачі після відмови виконавця |
| `RECEIVER_DELAY_MS` | 0 | Пауза в приймачі ефектів |
| `EVENTS_TOPIC`, `EVENTS_PARTITIONS` | `arrivals`, 1 | Топік потоку ЛР5 і кількість його партицій (створює `kafka-init`) |
| `STREAM_QUERY` | `main` | Ім'я потокового запиту = каталог checkpoint; той самий запит з іншими параметрами не стартує |
| `WINDOW_MINUTES` | 30 | Довжина фіксованого вікна |
| `WATERMARK_MINUTES` | 10 | Допустиме запізнення (затримка watermark) |
| `DEDUP` | `on` | Усунення дублів за `event_id` у межах watermark |
| `SINK` | `idempotent` | Приймач: `idempotent` або `naive` («додати до підсумку», лише для досліду О5.4) |
| `MAX_OFFSETS_PER_TRIGGER` | 0 | Повідомлень на мікропакет (0 - без межі) |
| `STATE_PARTITIONS` | 4 | Частини стану (`spark.sql.shuffle.partitions`); фіксуються в checkpoint |
| `PANEL_QUERY` | `main` | Запит, який типово показує `GET /v1/panel` |
| `COORD_ROLE` | `assigner` | Роль координаторів (ключ `/roles/<роль>`) і та, яку типово показують `GET /v1/coordinator`, `/v1/history` |
| `LEASE_TTL_S` | 5 | Строк оренди ролі; продовження кожні TTL/3 |
| `WORK_DAYS` | порожньо | Дні, які обслуговують координатори; порожньо - усі, крім тестових `unprotected_test` |
| `WRITE_DELAY_MS` | 0 | Пауза координатора між локальною перевіркою права й записом: вікно досліду О6.3 |
| `FENCING` | `on` | `off` вимикає перевірку покоління - і лише на днях `unprotected_test` (дослід О6.3 без захисту) |

Режими звіту ЛР4 задаються не змінними середовища, а тілом `POST /v1/reports/main/refresh`, тож кожен запуск
самодостатній: `dataset` (`small`), `join` (`auto` / `broadcast` / `shuffle`), `skew` (`none` / `aqe` / `salt`),
`salt_buckets` (8), `partitions` (64), `split_size` (`8m`).

Зміна режиму на прикладі DPC:

```bash
EXECUTION=local RESOURCE_MODE=unprotected CS_GAP_MS=50 docker compose up -d api
```

```powershell
$env:EXECUTION='local'; $env:RESOURCE_MODE='unprotected'; $env:CS_GAP_MS='50'
docker compose up -d api
# повернення до типового режиму
Remove-Item Env:EXECUTION, Env:RESOURCE_MODE, Env:CS_GAP_MS
docker compose up -d api
```

### 5.6. Інші команди

| Дія | Команда |
|---|---|
| Уся платформа | `docker compose up -d --build` |
| Список міграцій | `docker compose run --rm migrate sh /migrate/migrate.sh --list` |
| Карантин: перегляд | `docker compose exec worker python -m app.dlq list` |
| Карантин: повторне оброблення | `docker compose exec worker python -m app.dlq replay` |
| Ефекти страхової | `curl "localhost:8090/effects?key=<id операції>"` |
| Сповіщення без предметної дії (досліди) | `docker compose exec app-a python -m app.feedtool send <user_id> <n>` |
| Після пересоздання контейнера шлюзу | `docker compose exec nginx nginx -s reload` (див. Д5.7) |
| Скидання бази | `docker compose down -v`, потім знову `up` |
| Лише Web | `cd web && docker compose up -d --build nginx` |
| Лише DPC | `cd DPC && docker compose up -d --build api` |
| Великий набір ЛР4 (10⁷ рядків) | `docker compose exec spark-runner python /generator/dataset.py big --rows 10000000 --jobs 6` |
| Події ЛР5 (сценарії `normal`, `duplicates`, `late`) | `python DPC/tools/generator/generate_events.py DPC/tools/generator/arrivals.spec.json --scenario normal --extend DPC/tools/generator/arrivals_columns.py --out arrivals.jsonl` |
| Подати події в `arrivals` | `python DPC/tools/jsonl_to_kafka.py arrivals.jsonl arrivals --key doctor_id` (потрібен `pip install confluent-kafka`) |
| Перезапуск потоку з тим самим checkpoint | `docker compose kill stream && docker compose up -d stream` |
| Власник ролі ЛР6 наживо | `python DPC/tools/etcd_watch.py /roles/assigner` |
| Пауза власника довше TTL | `docker compose pause coordinator-a && sleep 9 && docker compose unpause coordinator-a` |
| Історія ролі й інваріант | `python DPC/experiments/lab6/history_check.py --role assigner --day wl-fenced` |
| Образи версії N (Web ЛР6) | `git archive 0b90550:web/server \| docker build -t project-web:v1 -` (так само `DPC/api` → `project-dpc-api:v1`) |
| Розширення без скорочення | `MIGRATE_TO=012 docker compose run --rm migrate` |
| Прапорець: стан, увімкнути, вимкнути | `docker compose exec app-a python -m app.flags status` \| `enable visit-types` \| `disable visit-types` |
| Заповнення типу прийому | `docker compose exec app-a python -m app.backfill visit-types` (`--check` - лише порахувати) |
| Скорочення / його down-скрипт | `docker compose run --rm migrate`; `docker compose exec -T postgres psql -U app -d app < migrations/down/013_visit_types_contract.down.sql` |
| Поступове оновлення | `APP_TAG=v2 sh web/tools/rolling-update.sh app-a app-b worker publisher gateway-a gateway-b` (PowerShell - `rolling-update.ps1`) |

Якщо DPC запущено окремо, у консолі браузера треба вказати його адресу:
`localStorage.setItem("api.dpc", "http://localhost:8000")`.

### 5.7. Перевірка однією командою

```bash
python experiments/check_all.py --reset
```

Запускає всі перевірки «так/ні» обох курсів (`--only web`, `dpc` або `joint` - частину) і займає кілька хвилин.
**Скидає дані сайту** й тестові дні; результати пише в тимчасовий каталог. Вимірювальні досліди запускаються окремо
(розділ 7).

## 6. Лабораторні роботи

Позначка **Ядро** - обов'язковий мінімум. Числові результати наведено в розділі 7.

| Робота | Web | DPC |
|---|---|---|
| ЛР1 | Контракт, модель і перша операція - **виконано** | Сервіс із чергою - **виконано** |
| ЛР2 | Конкуренція та повторення запитів - **виконано** | Паралельний чисельний розрахунок - **виконано** |
| ЛР3 | Вхід і доступ - **виконано** | Розподілена обробка в Ray - **виконано** |
| ЛР4 | Довгі операції та події - **виконано** | Пакетний звіт у Spark - **виконано** |
| ЛР5 | Сповіщення через WebSocket - **виконано** | Потокова обробка - **виконано** |
| ЛР6 | Зміна системи та поступове оновлення - **виконано** | Координація виконавців - **виконано** |

### 6.1. Web ЛР1. Контракт, модель і перша операція

| Пункт | Де реалізовано | Перевірка |
|---|---|---|
| О1.1. Модель області (Ядро) | Розділи 2.4-2.6 | Цей README |
| О1.2. Схема бази даних (Ядро) | [001_clinic.sql](migrations/001_clinic.sql) | Міграції застосовує `migrate` |
| О1.3. Контракт API (Ядро) | [openapi.yaml](web/openapi.yaml) | Redocly: 0 помилок, 7 попереджень |
| О1.4. Головна операція (Ядро) | `create_booking` у [clinic.py](web/server/app/clinic.py) | `lab1_check.py` |
| О1.5. Список із курсором | `list_bookings` у [clinic.py](web/server/app/clinic.py) | `lab1_check.py` |
| О1.6. Система, `/health`, журнал | [middleware.py](web/server/app/middleware.py), [jsonlog.py](web/server/app/jsonlog.py), [service.py](web/server/app/service.py) | `lab1_check.py` |
| О1.7. Клієнт (Ядро) | [frontend/src/site/](frontend/src/site/) | Перевірено в браузері |
| Д1.2. Клієнт іншою мовою | Клієнт - JavaScript, сервер - Python | Дослід 7.5 |

Ключові рішення:

- **Схема.** Інваріанти задано в базі: `CHECK` для слотів, станів і грошей, частковий унікальний індекс для
  інваріанту 2.
- **Головна операція.** Слоти й запис змінюються в одній транзакції; `201` надсилається лише після фіксації.
- **Курсор.** Непрозорий, за парою `(created_at, id)`. Пошкоджений курсор - `400`, `limit` поза 1-50 - `422`.
- **Журнал.** Один рядок JSON на запит, без тіл, паролів і токенів. `X-Request-ID` є в кожній відповіді сервера, зокрема на `OPTIONS`.
- **Клієнт.** Показує Problem Details, читає всі сторінки списку й ігнорує невідомі поля відповіді.

Лінтер контракту: `npx @redocly/cli@1.34.5 lint web/openapi.yaml`. Усі попередження є і в прикладі комплекту.
AsyncAPI: `npx @asyncapi/cli validate web/asyncapi.yaml` - 0 помилок.

### 6.2. Web ЛР2. Конкуренція та повторення запитів

| Пункт | Де реалізовано | Перевірка |
|---|---|---|
| О2.1. Інваріант за одночасних запитів (Ядро) | `_take_slots()` у [clinic.py](web/server/app/clinic.py) | Дослід 7.2 |
| О2.2. Ідемпотентність (Ядро) | [idempotency.py](web/server/app/idempotency.py), [003_idempotency.sql](migrations/003_idempotency.sql) | Дослід 7.3 |
| О2.3. Повтор після втраченої відповіді | `create_booking` у [clinic.py](web/server/app/clinic.py) | Дослід 7.4 |
| О2.4. Повторні спроби в клієнті | [api.js](frontend/src/site/api.js), [catalog.js](frontend/src/site/catalog.js) | Дослід 7.5 |
| Д2.1. Ліміт частоти | [ratelimit.py](web/server/app/ratelimit.py) | Дослід 7.3 |
| Д2.2. Порівняння двох способів захисту | `INVARIANT_MODE` | Дослід 7.6 |
| Д2.3. Другий інваріант | Індекс `booking_one_active_per_patient_day` | Другий запис - `409 already-booked` |
| Д2.4. Умовна зміна | `PATCH /v1/bookings/{id}` | `card_routes_check.py` |
| Д2.5. Повторне скасування | `POST /v1/bookings/{id}/cancel` | `card_routes_check.py` |
| Д2.6. Межі ресурсів | [resilience.py](web/server/app/resilience.py), [problems.py](web/server/app/problems.py) | Дослід 7.21 |
| Д2.7. План запиту | Індекс `booking_patient_newest` | Дослід 7.7 |

Ключові рішення:

- **Захист слотів.** Режим `protected` блокує рядок дня, `conditional` виконує один умовний `UPDATE`.
- **Чому обрано блокування рядка.** Одна функція бази перевіряє всі умови правила (день є, не закритий, слотів досить)
  і однаково викликається сайтом та кол-центром. Умовний `UPDATE` не повідомляє причину відмови без другого запиту.
  Серіалізовна транзакція потребувала б повторів, хоча конфлікт стосується одного рядка. Локальний м'ютекс не діє
  між екземплярами.
- **Ключ ідемпотентності.** Займається в тій самій транзакції, що й запис, і там же зберігає відповідь.
  Тіло порівнюється за відбитком SHA-256.
- **Дублікат під час обробки.** Чекає до 200 мс, потім отримує `409` з `Retry-After`.
- **Прибирання.** Прострочені ключі видаляє фонова задача порціями по 500.
- **Повтори клієнта.** Один ключ на дію користувача, до 5 спроб і до 15 с. Повтор - при обриві, 429, 502-504 і
  `409` «ключ обробляється»; пауза випадкова й зростає, але не менша за `Retry-After`. Якщо відповіді немає -
  «Результат невідомий» і перевірка тим самим ключем.
- **Умовна зміна.** Без `If-Match` - `428`, застаріла версія - `412`.
- **Скасування.** Слоти повертаються лише при першому переході в `cancelled`.
- **Межі ресурсів.** Очікування з'єднання - 2 с, інструкція - 2 с, увесь запит - 5 с, nginx - 30 с. Вичерпання
  дає `503` з `Retry-After`, а незавершена транзакція відкочується.

Розрахунок з'єднань (Д2.6):

| Процес | Екземпляри × пул | З'єднань |
|---|---|---|
| `app-a`, `app-b`, `app-canary` | 3 × 10 | 30 |
| `gateway-a`, `gateway-b` | 2 × 4 | 8 |
| `publisher`, `worker` (ЛР4) | 2 × 2 | 4 |
| `api` (DPC) | 1 × 10 | 10 |
| **Разом** | | **52** |

Межа бази - 100 з'єднань, з них 3 зарезервовано для адміністратора. 52 < 97, тож запасу вистачає й для міграцій та
дослідів.

### 6.3. Web ЛР3. Вхід і доступ

| Пункт | Де реалізовано | Перевірка |
|---|---|---|
| О3.1. Вхід (Ядро) | [auth/](web/server/app/auth/), [006_session_destroy.sql](migrations/006_session_destroy.sql) | Дослід 7.19 |
| О3.2. Доступ до об'єктів і функції персоналу (Ядро) | [clinic.py](web/server/app/clinic.py), [dependencies.py](web/server/app/auth/dependencies.py) | Дослід 7.19 |
| О3.3. Захист браузерних запитів | [origin_guard.py](web/server/app/origin_guard.py), CORS у [main.py](web/server/app/main.py) | Досліди 7.19, 7.20 |
| О3.4. Сценарії входу й доступу в клієнті | [auth.js](frontend/src/site/auth.js), [access.js](frontend/src/site/access.js), вкладка «Доступ» | Дослід 7.20 |
| Д3.3. Обмеження спроб входу | [attempts.py](web/server/app/auth/attempts.py) | Дослід 7.19 |

Ключові рішення:

- **Вхід.** Непрозорий токен у заголовку `Authorization`. Сесія в базі спільна для обох екземплярів, зберігається лише
  SHA-256 токена. Вихід видаляє рядок сесії, тому токен одразу не діє. Заголовок `X-User-Id` більше не приймається.
- **Паролі.** bcrypt із вартістю 10. Для невідомого логіна виконується така сама перевірка, тому відповідь і її час
  не видають, чи існує обліковий запис.
- **Ролі.** `user` з методички тут - `patient`, персонал - `staff`. Роль читається з бази на кожен запит, тож її зміна
  діє без нового входу. Реєстрація створює лише пацієнтів.
- **Доступ до об'єктів.** Власника перевіряє сам запит до бази. Чужий і відсутній запис дають однаковий `404`.
- **Поля.** Зміна власника, стану чи версії - `422`.
- **CORS.** Дозволено одне походження (`CLIENT_ORIGIN`), без `*`. Він лише керує читанням відповіді, тому змінювальний
  запит зі стороннього `Origin` (або `Sec-Fetch-Site: cross-site`) сервер відхиляє з `403` ще до виконання.
- **Токен у клієнті.** Лежить у `sessionStorage`: доступний лише цій вкладці й походженню. Браузер не надсилає його сам,
  як cookie. Від XSS `sessionStorage` не захищає, тому клієнт екранує всі дані.
- **Спроби входу.** Лічильники в Redis спільні для екземплярів. Спроба рахується до перевірки пароля, тож паралельні
  запити межі не обходять; успішний вхід обнуляє лічильники.

### 6.4. Web ЛР4. Довгі операції, події й зовнішня система

| Пункт | Де реалізовано | Перевірка |
|---|---|---|
| О4.1. Асинхронна операція (Ядро) | [operations.py](web/server/app/operations.py), [007_operations_outbox.sql](migrations/007_operations_outbox.sql) | Дослід 7.26 |
| О4.2. Outbox і публікатор (Ядро) | [outbox.py](web/server/app/outbox.py), [publisher.py](web/server/app/publisher.py) | Досліди 7.26, 7.27 |
| О4.3. Обробник події (Ядро) | [worker.py](web/server/app/worker.py), [coverage.py](web/server/app/coverage.py), [insurer.py](web/server/app/insurer.py) | Досліди 7.26, 7.27 |
| О4.4. Відновлення після керованих відмов | `fault()` у `publisher.py` і `worker.py` | Дослід 7.27 |
| О4.5. Клієнт асинхронної операції | [coverage.js](frontend/src/site/coverage.js), кнопка «Перевірити поліс» у «Моїх записах» | Дослід 7.29 |
| Д4.1. CloudEvents 1.0 | `envelope()` в [outbox.py](web/server/app/outbox.py) | Дослід 7.26 |
| Д4.2. AsyncAPI 3.0 | [asyncapi.yaml](web/asyncapi.yaml) | `npx @asyncapi/cli validate web/asyncapi.yaml` |
| Д4.4. Проблемні повідомлення | `Worker.quarantine()` у [worker.py](web/server/app/worker.py), [dlq.py](web/server/app/dlq.py) | Дослід 7.28 |

Д4.3 (наскрізна траса) не виконано.

Ключові рішення:

- **Таблиці.** `operation` (стан, версія, результат), `outbox` (подія до публікації), `processed_event` (пара
  «обробник, id події»), `notification` (стрічка з позиціями). Карантин - топік `domain-events.dlq`, не таблиця.
- **Запуск.** Ключ ідемпотентності, перевірка запису, `operation` і подія `coverage.requested` - одна транзакція.
  Повтор із тим самим ключем повертає збережену відповідь `202` з тим самим `id`. Відбиток включає id запису зі шляху,
  тож той самий ключ для іншого запису - `422`.
- **Одна перевірка на запис.** Частковий унікальний індекс `operation_one_live_per_booking` (стан не `failed`):
  друга перевірка іншим ключем - `409 coverage-check-exists` з адресою вже наявної операції. Так на запис буде не
  більше одного резервування покриття навіть без ключа страхової.
- **Стан операції.** Лише власнику; чужа й відсутня - однаковий `404`. `pending → running → succeeded | failed`,
  версія зростає на кожному переході. Незавершена має `Retry-After: 2`; `ETag` = версія, `If-None-Match` - `304`.
- **Подія.** Конверт CloudEvents будується під час запису в outbox і зберігається цілком, тож повторна публікація
  надсилає ті самі байти. `id` - UUIDv7, `subject` - ідентифікатор сутності, `entityversion` - її версія, `time` -
  момент факту. Ключ повідомлення Kafka = `subject`. Типи - з картки: `booking.created`, `coverage.requested`,
  `coverage.approved`, `coverage.rejected`.
- **Публікатор.** Порція до 100 рядків `FOR UPDATE SKIP LOCKED`, кожен рядок `send_and_wait` з `acks=all`, потім
  `published_at` і `COMMIT`. Порядок подій однієї сутності гарантовано з одним публікатором (так у Compose).
  Опубліковані рядки старші за 7 діб прибираються порціями.
- **Обробник.** Ключ страхової = id операції; очікування - 10 с. Перед викликом перевіряє, що запис ще утримується:
  якщо ні - завершує операцію без виклику. Після виклику - одна транзакція результату (див. 3.1).
  Блокування в порядку «день → запис → операція → користувач», як у скасуванні й закритті дня.
- **Три результати страхової.** Успіх - запис `confirmed`, `coverage_id` = `effect_id`. Відмова «поліс не покриває» -
  операція `failed` з причиною, запис `cancelled` (`coverage-rejected`), слоти повертаються: утримання популярного
  лікаря не має чекати до кінця строку. 503, тайм-аут, обрив - повтор тим самим ключем.
- **Часова умова.** «Підтвердити можна лише утримання до `expires_at`»: запуск для простроченого утримання - `409
  hold-expired`; якщо строк сплив, поки страхова думала, операція `failed hold-expired`, запис `expired`.
  Фонова задача кожні 15 с переводить прострочені `held` в `expired` і повертає слоти.
- **Карантин (Д4.4).** До 5 звернень; пауза випадкова, подвоюється від 1 до 8 с і не менша за `Retry-After`
  страхової. Далі подія з тим самим ключем і значенням іде в `domain-events.dlq` з заголовками причини й кількості
  спроб, позиція фіксується, читання триває. Операція повертається в `pending` з `error.code: quarantined`.
  Пошкоджене повідомлення (не JSON, немає полів) - одразу в карантин (`malformed`). `python -m app.dlq replay`
  повертає повідомлення в `domain-events` без змін, тож `id` події зберігається.
- **Сповіщення.** У тій самій транзакції результату: рядок `notification` і подія в outbox для топіка
  `notifications`. Позицію видає лічильник `app_user.notification_seq` під блокуванням рядка користувача, тож
  пізніше зафіксоване сповіщення не отримає меншої позиції (знадобиться для О5.3). Закриття дня реєстратором тепер
  теж створює сповіщення `booking.cancelled` (картка: «активні скасовуються з повідомленням»).
- **Клієнт.** Запуск - з повторами й тим самим ключем (як О2.4). Опитування не частіше за `Retry-After`, пауза
  зростає з розсіюванням, загальний ліміт 90 с - далі «операція ще виконується» і кнопка «Перевірити стан».
  Кінцевий стан показує результат або причину, таблиця записів оновлюється.

### 6.5. Web ЛР5. Сповіщення через WebSocket

| Пункт | Де реалізовано | Перевірка |
|---|---|---|
| О5.1. Авторизоване підключення (Ядро) | [tickets.py](web/server/app/tickets.py), `channel()` у [gateway.py](web/server/app/gateway.py), [008_ws_feed.sql](migrations/008_ws_feed.sql) | Дослід 7.30 |
| О5.2. Доставка через два шлюзи (Ядро) | [gateway.py](web/server/app/gateway.py), [connections.py](web/server/app/connections.py) | Дослід 7.30 |
| О5.3. Стрічка й відновлення | [feed.py](web/server/app/feed.py), [notifications.py](web/server/app/notifications.py) | Досліди 7.30, 7.32 |
| О5.4. Клієнт сповіщень | [notifications.js](frontend/src/site/notifications.js), панель «Сповіщення» після входу | Дослід 7.32 |
| Д5.5. Контроль з'єднання | `_heartbeat()` у [connections.py](web/server/app/connections.py), [nginx.conf](web/configs/nginx/nginx.conf) | Дослід 7.31 |
| Д5.6. Повільний клієнт | черга `SEND_BUFFER` у [connections.py](web/server/app/connections.py) | Дослід 7.31 |
| Д5.7. Балансування з'єднань | `upstream gateways` у [nginx.conf](web/configs/nginx/nginx.conf) | Дослід 7.31 |
| Д5.8. Застарілий курсор | `trim_once()` і 410 у [feed.py](web/server/app/feed.py) | Дослід 7.30 |

Д5.1-Д5.4 не виконано (адресна маршрутизація, присутність, SSE, 100 з'єднань).

Ключові рішення:

- **Квиток (О5.1).** `POST /v1/ws-tickets` дає 256 випадкових біт; у базі - `sha256` квитка, сесія й строк 30 с.
  Шлюз до `accept()` перевіряє `Origin` (лише `CLIENT_ORIGIN`, бо WebSocket не підпорядковується CORS) і погашає
  квиток одним `DELETE … RETURNING`: двічі його не використати. Будь-яка відмова - `403` на рукостисканні.
  Особа з'єднання - сесія квитка, а не дані від клієнта.
- **Сесія і з'єднання.** Квиток зберігає сесію входу, з'єднання - теж. Вихід видаляє сесію (разом із невикористаними
  квитками, `ON DELETE CASCADE`) і в тій самій транзакції пише подію `session.revoked` у `notifications` через
  outbox. Обидва шлюзи отримують її й закривають з'єднання ЛИШЕ цієї сесії кодом 1008; інший браузер того самого
  користувача працює далі. Вихід між погашенням квитка й реєстрацією з'єднання закриває друга перевірка сесії після
  реєстрації. Строк сесії теж закриває з'єднання (1008), бо перевірка під час підключення не діє вічно.
- **Доставка (О5.2).** Кожен шлюз читає топік `notifications` власною групою (`gateway-a`, `gateway-b`), тож отримує
  все й пише своїм з'єднанням адресата. Історія - у базі, тому шлюз читає з кінця топіка: після призначення розділів
  позиція читання визначається одразу, і лише тоді шлюз приймає з'єднання. Сповіщення ЛР4 (результат перевірки
  поліса, закриття дня) вже пишуться в outbox тією самою транзакцією, що й рядок стрічки, - публікатор передає їх
  у `notifications`.
- **Межа (О5.3).** Позиції суцільні: `notification_seq` збільшується під блокуванням рядка користувача, відкат
  транзакції відкочує й лічильник. Тому `head` = остання зафіксована позиція, і все до неї вже в історії. Подія
  потрапляє в Kafka лише після фіксації, тож сповіщення з позицією > `head` дійде до шлюзу після реєстрації
  з'єднання. Шлюз надсилає `ready` ПІСЛЯ реєстрації, клієнт читає межу ПІСЛЯ `ready`.
- **Клієнт (О5.3, О5.4).** Курсор - остання застосована позиція. Живі кадри накопичуються, поки читається історія
  до межі; далі застосовуються з позицією `курсор + 1`; меншу відкидає (повтор), більшу вважає прогалиною й дочитує
  зі стрічки - курсор ніколи не перестрибує прогалину. Після розриву - нове підключення з паузою й розсіюванням і
  дочитування від курсора. 1008 - без повторного підключення.
- **Контроль з'єднання (Д5.5).** Шлюз надсилає `{"type":"ping"}` кожні 20 с, клієнт відповідає `pong`; без `pong`
  45 с шлюз закриває з'єднання (код 4000). Клієнт сам рахує мовчання шлюзу (2,25 × 20 с) і перепідключається.
  Протокольні ping-кадри uvicorn вимкнено: браузерний JavaScript їх не бачить, а два механізми з різними строками
  заплутали б дослід. Налаштування nginx:

  ```nginx
  location = /v1/ws {
    proxy_pass http://gateways;
    proxy_http_version 1.1;
    proxy_set_header Upgrade $http_upgrade;
    proxy_set_header Connection $connection_upgrade;   # map: "upgrade" або "close"
    proxy_read_timeout 60s;                           # > HEARTBEAT_S 20 с і > HEARTBEAT_TIMEOUT_S 45 с
    proxy_send_timeout 60s;
  }
  ```

- **Повільний клієнт (Д5.6).** Кадри з'єднання чекають у черзі на 64 кадри; лише задача відправлення пише в сокет
  і чекає, поки транспорт прийме дані. Читач брокера кадр лише ставить у чергу, не чекаючи: один клієнт не
  гальмує інших. Переповнення - закриття 1013; історія лишається, клієнт дочитує з неї.
- **Балансування (Д5.7).** `least_conn` для шлюзів, але без `max_fails` і без `resolve`. Обидва висновки зроблено
  з досліду 7.31. Позначка невдачі nginx знімається, лише коли запит до сервера ЗАВЕРШИВСЯ успішно; з'єднання
  WebSocket триває хвилинами, тож після перезапуску шлюз довго лишався «пробним» і отримував одне нове з'єднання з двадцяти.
  `resolve` прибирав зупинений шлюз з upstream і повертав його надто пізно. `stop`/`start` зберігають адресу
  контейнера; після пересоздання контейнера шлюзу - `nginx -s reload`.
- **Строк зберігання (Д5.8).** Фонова задача порціями видаляє сповіщення старші за 30 діб і тією самою командою
  піднімає `app_user.notification_trimmed` до найбільшої видаленої позиції. `after` < `trimmed` - `410` з межею:
  мовчки віддати решту означало б прогалину. Клієнт тоді перечитує записи й продовжує з `trimmed`.

### 6.6. Web ЛР6. Зміна системи та поступове оновлення

| Пункт | Де реалізовано | Перевірка |
|---|---|---|
| О6.1. Запланована зміна й повернення попередньої версії (Ядро) | [011](migrations/011_visit_types_expand.sql), [012](migrations/012_booking_visit_type_missing.notx.sql), [013](migrations/013_visit_types_contract.sql), [down 013](migrations/down/013_visit_types_contract.down.sql); [visit_types.py](web/server/app/visit_types.py), [flags.py](web/server/app/flags.py), [backfill.py](web/server/app/backfill.py); `INSERT_BOOKING` у [DPC booking.py](DPC/api/app/booking.py); клієнт - [catalog.js](frontend/src/site/catalog.js) | Дослід 7.38 |
| О6.2. Сумісність | [client-v1.json](web/docs/client-v1.json), [compat_check.py](web/experiments/lab6/compat_check.py); `upgrade()` у [worker.py](web/server/app/worker.py); таблиця нижче | Дослід 7.39 |
| О6.3. Готовність і коректне завершення (Ядро) | [serve.py](web/server/app/serve.py), [lifecycle.py](web/server/app/lifecycle.py), `drain()` у [gateway.py](web/server/app/gateway.py), `main()` у [worker.py](web/server/app/worker.py), `consume()` у [broker.py](web/server/app/broker.py), [nginx.conf](web/configs/nginx/nginx.conf) | Дослід 7.40 |
| О6.4. Поступове оновлення під навантаженням | [rolling_check.py](web/experiments/lab6/rolling_check.py), [rolling-update.sh](web/tools/rolling-update.sh) | Дослід 7.41 |

Д6.1-Д6.4 не виконано (запис архітектурного рішення, canary, окремий сервіс прапорців, кілька вузлів).

**Зміна з картки.** Типи прийому різної тривалості: консультація - 1 слот, огляд - 2; запит без типу - консультація.
Тривалість задає довідник `visit_type`, а не клієнт. Версія N - коміт `0b90550` (образи `project-web:v1`,
`project-dpc-api:v1`), N+1 - поточний код (`v2`, `/health` віддає `"version": "2"`).

Хто читає й пише змінене: сервери `app-a`/`app-b` (Web), `api` DPC (кол-центр теж створює записи), обробник
`worker` (подія `coverage.requested`), клієнт у браузері (стара вкладка живе годинами), збережені події в Kafka
й карантині.

**План «розширення - міграція - скорочення»:**

| Крок | Що | Команда | Повернути N |
|---|---|---|---|
| 1. Розширення | 011: довідник `visit_type`, `feature_flag`, колонка `booking.visit_type` без значення за замовчуванням (лише опис таблиці), зовнішній ключ `NOT VALID`; 012: частковий індекс `WHERE visit_type IS NULL` - `CREATE INDEX CONCURRENTLY` (файл `.notx.sql`) | `MIGRATE_TO=012 docker compose run --rm migrate` | так - N колонки не знає |
| 2. Перехідний режим | N+1 пише тип у кожен новий рядок (подвійний запис: `slots` + `visit_type`), читає з запасним правилом `coalesce(visit_type, за slots)`; прапорець `visit-types` вимкнено - API поводиться як N | поступове оновлення `app-a`, `app-b`, `api` | так |
| 3. Заповнення | порціями по 500, кожна - окрема транзакція `UPDATE ... WHERE id IN (SELECT ... FOR UPDATE SKIP LOCKED)`; заповнені рядки не перетираються; `version` не змінюється (представлення те саме) | `python -m app.backfill visit-types` | так |
| 4. Виведення старих писачів | усі писачі записів - v2 | - | так |
| 5. Перевірка й прапорець | `--check` = 0; `flags enable` сам перевіряє: 011-012 застосовано, рядків без типу 0, усі писачі (`FLAG_WRITERS`: app-a, app-b, api) відповідають версією 2 - інакше відмова | `python -m app.flags enable visit-types` | так, спершу `flags disable`; рядки, записані N, потім дозаповнити |
| 6. Скорочення | 013: `VALIDATE` ключа; `CHECK (visit_type IS NOT NULL) NOT VALID` → `VALIDATE` → `SET NOT NULL` (без повторного перегляду); складений ключ `(visit_type, slots) → visit_type(code, slots)` - тривалість відповідає типу; індекс заповнення видалено. `lock_timeout = 3s` | `docker compose run --rm migrate` | **межа**: N на створенні запису - 500 (`NOT NULL`); повернення лише разом із down-скриптом 013 |
| 7. Наступний випуск (N+2) | прибрати запасне правило читання й розбір схеми 1 в обробнику - не раніше, ніж подій схеми 1 не лишиться в брокері (строк зберігання топіка) і в карантині | - | - |

Прапорець - рядок `feature_flag` у спільній базі: однаковий для всіх екземплярів, змінюється без перезапуску,
кеш 2 с. Вимкнений або непрочитаний прапорець = поведінка N. Поки працює хоч один екземпляр N, нову поведінку
вмикати не можна: N відхиляє `visit_type` (422), і відповідь залежала б від того, куди потрапив запит.

**Як сервер розуміє тіло `POST /v1/bookings`:**

| Тіло | Прапорець вимкнено | Прапорець увімкнено |
|---|---|---|
| `{slots}` - клієнт N | як N; тип за кількістю слотів | так само: 1 - консультація, 2 - огляд |
| `{visit_type}` | 422, як у N | тривалість - з довідника |
| `{}` | 422, як у N (`slots` обов'язкове) | консультація, 1 слот |
| `{visit_type, slots}`, не збігаються | 422 | 422 `slots-mismatch` |
| невідомий тип | 422 | 422 `unknown-visit-type` |

`slots` клієнта N - не «запит без типу»: старий клієнт явно просить 2 слоти. Якби сервер прочитав це як
консультацію, він мовчки скоротив би прийом удвічі - семантична зміна без помилки розбору.

**Межа повернення.** Незворотного кроку в цій зміні немає: жоден рядок не видаляється й не переписується так, щоб
N не зміг його прочитати. `slots` лишається джерелом тривалості для всіх версій, `visit_type` лише додає зміст. Тому:

- **до кроку 6** N повертається простим запуском старого образу - і до, і після прапорця (спершу `flags disable`).
  Записи, створені N+1, N читає й обслуговує: скасування огляду повертає 2 слоти. N пише рядки без типу - перед
  кроком 6 їх треба дозаповнити (без цього `VALIDATE` у 013 упаде, і файл відкотиться цілком);
- **після кроку 6** запуск старого образу - не повернення: кожне створення запису - 500. Потрібен
  [down-скрипт 013](migrations/down/013_visit_types_contract.down.sql): він лише знімає `NOT NULL` і складений ключ,
  даних не змінює. Повернення вперед: v2, дозаповнення, знову 013.

Чого повернення N не відновлює: пацієнти, які записалися на огляд через N+1, лишаються з оглядом (2 слоти) - N
показує їх як записи на 2 слоти; вибору типу в N немає.

**Таблиця сумісності** (рядок - хто надсилає або що записано, стовпець - хто приймає; перевірено в дослідах 7.38 і 7.39):

| Клієнт \ сервер | N | N+1, прапорець вимкнено | N+1, прапорець увімкнено |
|---|---|---|---|
| N | так | так: 16/16 кроків `client-v1.json`; нове поле `visit_type` клієнт пропускає | так: 16/16; `{slots: 2}` - огляд |
| N+1 | так: `GET /v1/visit-types` - 404, клієнт лишає вибір слотів | так: `enabled: false` - вибір слотів | так: вибір типу (тест у браузері) |

| Подія \ обробник | N | N+1 |
|---|---|---|
| `coverage.requested` схеми 1 (без `schemaversion`) | так | так: адаптер - тип за `slots`, той самий `id` події; страхова отримала `visit_type: examination` |
| схема 2 (`visit_type`) | так: нове поле пропущено, операцію завершено | так |
| схема 3 (невідома) | ні (з коду, не перевірялося): N версію не читає й обробив би її як схему 1 - схему ≥ 3 не публікувати, поки працює N | карантин `unknown-schema:3`, операцію не змінено |

| Дані \ читач | N | N+1 |
|---|---|---|
| рядок без `visit_type` (записав N) | так | так: тип за `slots` |
| рядок з `visit_type` (записав N+1) | так: колонку не читає, `slots` чинне | так |
| `Idempotency-Key`: перша спроба на N, повтор на N+1 | - | так: той самий запис. Відбиток тіла не містить відсутніх `visit_type`/`slots` - інакше повтор отримав би 422 «інше тіло» |

Висновки для порядку: розширення - до N+1; спершу всі писачі (app-a, app-b, api DPC), потім прапорець; клієнт N+1
можна віддавати будь-коли - без прапорця він поводиться як N; скорочення - лише після виведення N і дозаповнення.

**Коректне завершення (О6.3).**

```mermaid
sequenceDiagram
    participant D as docker compose stop
    participant P as app-a (serve.py)
    participant N as nginx
    D->>P: SIGTERM
    P->>P: /ready = 503 (draining), журнал process.draining
    Note over P: DRAIN_DELAY_S = 2 с: запити ще обслуговуються
    P->>P: закрити слухача (process.stop_accepting)
    N->>P: новий запит - з'єднання відхилено
    N->>N: proxy_next_upstream error → app-b (запит ще не надіслано - безпечно і для POST)
    P->>P: розпочаті запити - до SHUTDOWN_TIMEOUT_S = 20 с (process.inflight_done)
    P->>P: lifespan: фонові задачі, пул бази (app.stopped), вихід
```

- **API.** `CMD ["python", "-m", "app.serve"]` - форма масиву: сигнал отримує Python. `serve.py` перехоплює перший
  SIGTERM замість uvicorn: `/ready` одразу 503, 2 с обслуговування (балансувальник і сценарій оновлення встигають
  побачити 503), далі uvicorn закриває слухача й чекає розпочатих запитів. Сам прапорець готовності нового запиту
  не зупиняє: nginx `/ready` не опитує - припиняє приймання саме закритий слухач. Повторний сигнал - вихід без
  очікування.
- **Шлюз.** Після SIGTERM нові рукостискання - HTTP 503 ще до погашення квитка (`location = /v1/ws` має
  `proxy_next_upstream error timeout http_503`: рукостискання - GET, nginx передає його іншому шлюзу). Наявні
  з'єднання закриваються кодом 1012 п'ятьма порціями за `GATEWAY_DRAIN_S` = 5 с - клієнти перепідключаються не всі
  разом; клієнт (`notifications.js`) - з розсіюванням і дочитуванням від курсора (О5.3). Лише потім слухача закрито.
- **Обробник.** Після SIGTERM нових повідомлень не бере; подію в обробці доводить і підтверджує (до
  `WORKER_DRAIN_S` = 20 с), інакше скасовує без підтвердження - вона прийде знову з тим самим ключем страхової.
  Підтвердження - точне зміщення саме цього повідомлення: `commit()` без аргументів після `getmany()` підтвердив би
  й необроблену решту порції.
- **Публікатор.** Виходить лише між порціями: порцію надіслано й позначено або транзакцію відкочено цілком.
- `stop_grace_period: 30s` у Compose довший за кожну межу; після нього - SIGKILL, і тоді діють ідемпотентні повтори.

**Поступове оновлення (О6.4).** Порядок: `app-a`, `app-b`, `worker`, `publisher`, `gateway-a`, `gateway-b` - по
одному, наступний лише після `/ready` нового; після шлюзу - `nginx -s reload` (upstream шлюзів без `resolve`, Д5.7).
`api` DPC оновлюється окремо (дослід 7.38). Кожен запит рахується один раз, без повторів клієнта: технічна помилка -
немає відповіді або 5xx; 409/422/429 - окремо.


### 6.7. DPC ЛР1. Сервіс із чергою та модель виконання

| Пункт | Де реалізовано | Перевірка |
|---|---|---|
| О1.1. Приймання запитів (Ядро) | `create_booking_request` у [booking.py](DPC/api/app/booking.py) | Дослід 7.9 |
| О1.2. Обмежена черга (Ядро) | `asyncio.Queue` у [booking.py](DPC/api/app/booking.py) | Дослід 7.9 |
| О1.3. Пул обробників (Ядро) | `start()` у [booking.py](DPC/api/app/booking.py) | Дослід 7.9 |
| О1.4. Захист спільного ресурсу (Ядро) | `_book_locked` у [booking.py](DPC/api/app/booking.py) | Дослід 7.10 |
| О1.5. Час виконання й метрики | `Timing` у [booking.py](DPC/api/app/booking.py), `/metrics` | Дослід 7.9 |

Ключові рішення:

- **Приймання.** `202` і `Location`; стан читається через `GET /v1/booking-requests/{id}`.
- **Черга.** Примітив - `asyncio.Queue(maxsize=QUEUE_CAPACITY)`. Якщо вона порожня, обробник спить у
  `await queue.get()`, доки `put_nowait` його не розбудить: активного очікування немає, цикл подій вільний.
- **Перевантаження.** Повна черга дає `429` одразу, до запису в базу. Перевірка місця й постановка - одна дія без
  `await`, тож гонки між ними немає.
- **Критична секція.** Поліс перевіряється поза транзакцією, слоти й запис змінюються всередині неї.
- **Відмови.** `policy-invalid`, `no-free-slots`, `patient-already-booked`.
- **Час.** Чотири моменти за монотонним годинником; порядок позначок перевіряється для кожного запиту.

### 6.8. DPC ЛР2. Паралельний чисельний розрахунок

| Пункт | Де реалізовано | Перевірка |
|---|---|---|
| О2.1. Паралельне інтегрування (Ядро) | [compute.py](DPC/api/app/compute.py), [integrate.py](DPC/api/app/integrate.py) | Дослід 7.11 |
| О2.2. Дослідження точності | `method_error_bound`, `rounding_error_bound` | Дослід 7.11 |
| О2.3. Прискорення (Ядро) | Поле `timing` у відповіді | Дослід 7.12 |
| О2.4. Спільна сума (Ядро) | Параметр `mode`: `none`, `lock`, `local` | Дослід 7.13 |
| Д2.2. Екстраполяція Річардсона | Параметр `richardson` | Дослід 7.11 |
| Д2.4. Порядок сумування | Параметр `order`: `naive`, `pairwise`, `kahan` | Дослід 7.11 |
| Д2.5. Паралельна гістограма | `GET /v1/histogram` | Дослід 7.14 |
| Д2.6. Скасування розрахунку | `DELETE /v1/compute/{id}` | Дослід 7.14 |

Ключові рішення:

- **Методи.** Середні прямокутники, трапеції та Сімпсон; розрахунок у 1, 2 або 4 процесах.
- **Послідовна частина.** Перевірка параметрів, створення процесів, збирання результатів із черги, об'єднання сум,
  еталон і межі похибки. Це близько 0,02 с проти 2,2 с обчислення одним процесом (близько 1 %).
- **Межі похибки.** Похибка методу: середні прямокутники (b−a)h²·max|f''|/24, трапеції (b−a)h²·max|f''|/12,
  Сімпсон (b−a)h⁴·max|f⁽⁴⁾|/180. Округлення: (кількість доданків)·ε·Σ|доданків|.
- **Гістограма.** Запізнення залежить від номера пацієнта, а не процесу, тому результат однаковий для будь-якого поділу.
- **Скасування.** Частини перевіряють `Event` між порціями.

Схема розрахунку (О2.1):

```mermaid
flowchart LR
    req["POST /v1/compute"] --> split["поділ сітки на p<br/>суцільних діапазонів"]
    split --> p0["процес 0<br/>локальна сума"]
    split --> p1["процес 1<br/>локальна сума"]
    split --> pn["процес p-1<br/>локальна сума"]
    p0 & p1 & pn --> merge["об'єднання сум,<br/>еталон, похибка"]
```

Діапазони [k·U/p, (k+1)·U/p) не мають пропусків і перекриття. Одиниця сітки U - відрізок, а для Сімпсона - пара
відрізків.

### 6.9. DPC ЛР3. Розподілена обробка в Ray і відновлення

| Пункт | Де реалізовано | Перевірка |
|---|---|---|
| О3.1. Задачі Ray (Ядро) | [ray_tasks.py](DPC/api/app/ray_tasks.py) | Дослід 7.15 |
| О3.2. Межа незавершених задач | `_ray_dispatcher` у [booking.py](DPC/api/app/booking.py) | Дослід 7.17 |
| О3.3. Атомарне приймання ефекту (Ядро) | [receiver.py](DPC/api/app/receiver.py), [004_effects.sql](migrations/004_effects.sql) | Дослід 7.16 |
| О3.4. Відмова після запису ефекту (Ядро) | `fault("after_effect_before_ack")` | Дослід 7.15 |
| Д3.4. Повільний приймач | `RECEIVER_DELAY_MS` | Дослід 7.17 |

Ключові рішення:

- **Повтор.** Ray повторює задачу лише після системної відмови виконавця (`max_retries=3`).
- **Ключ ефекту.** `request_id` - аргумент задачі, тому він однаковий у всіх спробах.
- **Задача не змінює ресурс.** Вона лише публікує ефект; слоти займає приймач.
- **Приймач.** Перша доставка змінює ресурс, повторна повертає збережене рішення.
- **Диспетчер.** Обробляє перший готовий результат (`ray.wait`), а не в порядку подання.
- **Блокування.** `take_slots()` використовує `FOR NO KEY UPDATE`, щоб одночасні доставки не взаємоблокувалися
  ([005](migrations/005_take_slots_no_key_lock.sql)).

### 6.10. DPC ЛР4. Пакетний звіт у Spark

Звіт картки: **частка неявок за лікарями й днями тижня**. Історія `visits` (`visit_id`, `doctor_id`, `patient_id`,
`day`, `came`, `late_min`) з'єднується з довідником `doctors` (`doctor_id`, `specialty`) і групується за
`(doctor_id, specialty, weekday)`. Поля рядка звіту: `visits`, `no_shows`, `attended`, `late_sum` - цілі;
`no_show_share = no_shows / visits`, `avg_late_min = late_sum / attended`. `weekday` - ISO, 1 - понеділок.

| Пункт | Де реалізовано | Перевірка |
|---|---|---|
| О4.1. Дані для дослідження продуктивності | [clinic.spec.json](DPC/tools/generator/clinic.spec.json), [clinic_columns.py](DPC/tools/generator/clinic_columns.py), [dataset.py](DPC/tools/generator/dataset.py) | Дослід 7.22 |
| О4.2. Пакетний звіт через API (Ядро) | [report.py](DPC/spark/jobs/report.py), [reports.py](DPC/api/app/reports.py) | Дослід 7.23 |
| О4.3. Незалежний еталон (Ядро) | [reference.py](DPC/spark/jobs/reference.py), `GET /v1/reports/main/reference` | Дослід 7.23 |
| О4.4. План виконання та перекіс даних | `skew: aqe` у [report.py](DPC/spark/jobs/report.py), метрики `collect_metrics` | Дослід 7.24 |
| О4.5. Втрата виконавця Spark | Відновлення засобами Spark | Дослід 7.25 |
| Д4.1. Обидва способи усунення перекосу | `skew: aqe` і `skew: salt` | Дослід 7.24 |
| Д4.2. Broadcast join і shuffle join | `join: broadcast` / `shuffle` | Досліди 7.23, 7.24 |
| Д4.3. Атомарна публікація звіту | `publish` у [report.py](DPC/spark/jobs/report.py) | Дослід 7.23 |

Ключові рішення:

- **Набори.** `small` (10⁵ рядків) створює служба `spark-data` під час запуску, `big` (10⁷) - дослід 7.22.
  Гарячий ключ - лікар `doc-1` (35 % рядків, як у картці). Набір збирається в тимчасовому каталозі й підміняється
  перейменуванням; `manifest.json` містить його ідентифікатор, і звіт та еталон посилаються на той самий набір.
- **Без збирання в координаторі.** Групування й запис JSON виконують виконавці; `api` лише читає готові файли.
- **Цілі числа.** Лічильники й суми - `long` у Spark і `int` у Python; частки й середні - одне ділення загальної суми
  на загальну кількість. Тому цілі поля збігаються точно, а частки - з точністю до останнього біта.
- **Еталон.** Спільні в нього зі звітом лише вхідні файли: pyarrow читає Parquet, а з'єднання й групування - словники
  Python. Еталон дійсний, поки його `dataset_id` збігається з набором; інакше `api` перераховує його й відповідає `503`
  з `Retry-After`.
- **Публікація (Д4.3).** Кожен запуск пише в `runs/<run>/`, потім вказівник `CURRENT` замінюється через `os.replace`.
  Під час оновлення `GET` повертає попередній цілий звіт. Невдалий запуск лишає старий звіт опублікованим.
- **Перекіс.** З'єднання за `doctor_id` збирає всі рядки `doc-1` в одну частину. AQE ділить її за розміром
  (`split_size`); сіль ділить ключ на 8 частин, а рядок довідника повторюється для кожного значення солі.
- **Чому AQE потребує примусу.** Групування за `(doctor_id, …)` використовує розподіл з'єднання за `doctor_id`, тож
  окремого `Exchange` перед ним немає. Поділ перекошеної частини цей розподіл ламає, і AQE без
  `spark.sql.adaptive.forceOptimizeSkewedJoin` відмовляється від поділу, щоб не додавати `Exchange` (перевірено на
  `big`: план лишається `SortMergeJoin` без `skew=true`). З примусом `Exchange` після часткової агрегації
  з'являється, але через нього йде лише ≈ 1,5 тис. агрегованих рядків.

### 6.11. DPC ЛР5. Потокова обробка, запізнення й відновлення

Потік картки: топік `arrivals` - відмітки прибуття пацієнтів із кіосків філій. **Фіксоване вікно 30 хв за часом
події, ключ `doctor_id`, показник - кількість прибуттів із `late_min > 0`; понад 3 такі прибуття - сигнал затримок
прийому** (`delay_signal`). Кіоск без інтернету надсилає відмітки до 5 хв пізніше, тому допустиме запізнення
типово 10 хв.

Подія (JSON, ключ повідомлення Kafka - `doctor_id`):

| Поле | Тип | Зміст |
|---|---|---|
| `event_id` | рядок | Стабільний ідентифікатор відмітки; повторна доставка має той самий `event_id` |
| `visit_id` | рядок | Візит, до якого належить прибуття |
| `doctor_id` | рядок | Лікар - ключ агрегування; `tick` - службова подія |
| `late_min` | ціле | Наскільки пацієнт запізнився до лікаря, хв (0 - вчасно). Це предметна величина, а не запізнення доставки |
| `event_time` | рядок | Час прибуття, UTC, ISO 8601 з мілісекундами й `Z` (`2026-12-07T06:00:21.569Z`) |

| Пункт | Де реалізовано | Перевірка |
|---|---|---|
| О5.1. Сценарії джерела та дублікати | [arrivals.spec.json](DPC/tools/generator/arrivals.spec.json) (`normal`, `duplicates`, `late`), `dropDuplicatesWithinWatermark` у [stream.py](DPC/spark/jobs/stream.py) | Дослід 7.33 |
| О5.2. Агрегування за часом події (Ядро) | `arrivals_windows` у [stream.py](DPC/spark/jobs/stream.py), `GET /v1/panel` у [panel.py](DPC/api/app/panel.py) | Дослід 7.33 |
| О5.3. Вплив допустимого запізнення | `WATERMARK_MINUTES`, керована послідовність [lateness.py](DPC/experiments/lab5/lateness.py) | Дослід 7.34 |
| О5.4. Відновлення без повторного результату (Ядро) | `write_batch` у [stream.py](DPC/spark/jobs/stream.py), таблиці [009_dpc_stream.sql](migrations/009_dpc_stream.sql) | Дослід 7.35 |
| О5.5. Порівняння з пакетним розрахунком (Ядро) | `GET /v1/panel/batch`: [arrivals_batch.py](DPC/api/app/arrivals_batch.py) | Досліди 7.33, 7.35 |

Ключові рішення:

- **Вікна.** `window(event_time, "30 minutes")` - інтервали `[початок, кінець)`, вирівняні від 00:00 UTC. Подія точно
  на межі належить наступному вікну: генератор додає пари «межа − 1 мс» і «межа» (38 подій), і вони потрапляють у
  різні вікна.
- **Лише фіналізовані результати.** Режим append: Spark віддає вікно приймачу один раз, коли watermark
  (`max(event_time) − 10 хв`) досягає кінця вікна, і після цього стан вікна видаляє. Тому таблиця `arrival_window`
  містить тільки вікна, які більше не зміняться, а `GET /v1/panel` просто читає її.
- **Подія, що фіналізує останній результат.** Базовий набір закінчується о 15:59:58.917Z; останнє вікно
  `[15:30, 16:00)` закривається, коли watermark ≥ 16:00, тобто потрібна подія з часом ≥ 16:10. Це службова подія
  генератора **`tick-2026-12-07T17:00:00.000Z`** (`doctor_id = tick`): після неї watermark = 16:50. Вікно tick
  приймач не записує, а пакетний розрахунок tick не рахує.
- **Одна партиція.** Watermark Spark - максимум за всіма партиціями. Під час першого запуску з трьома партиціями
  перший мікропакет прочитав 500 подій однієї партиції з часом до 15:59, і watermark одразу став 15:49 - події
  інших партицій опинилися «запізнілими». Результат тоді вцілів лише тому, що фільтр запізнілих подій у пакеті N
  використовує watermark пакета N − 1 (у пакеті 1 його ще не було). Щоб правильність не залежала від того, як
  ляжуть мікропакети, топік `arrivals` має одну партицію: порядок у Kafka = порядок подавання.
- **Дублікати (О5.1).** `withWatermark` → `dropDuplicatesWithinWatermark(["event_id"])` → вікна. Ідентифікатор
  пам'ятається, доки watermark не пройде час події + 10 хв, тому стан обмежений, але дублікат, що прийде пізніше
  за цей горизонт, пройде як нова подія. Повтор кіоску приходить через 1-30 с - з великим запасом.
- **Приймач (О5.4).** `foreachBatch(write_batch)` в одній транзакції: `INSERT INTO stream_batch (query, batch_id)
  ON CONFLICT DO NOTHING` і upsert вікон за `(query, doctor_id, window_start)`. Spark записує `commits/<batch>`
  лише після повернення з `foreachBatch`. Якщо процес загинув між `COMMIT` бази й цим записом, після перезапуску
  той самий пакет виконується вдруге з тими самими offsets (вони вже в `offsets/<batch>`) і тим самим `batch_id`.
  Облік бачить, що пакет уже записаний, збільшує `replays` і нічого не змінює. Навіть без обліку upsert
  записав би ті самі значення за тим самим ключем, бо в режимі append вікно видається один раз і остаточно.
- **Пакетний розрахунок (О5.5)** - незалежна реалізація без Spark: `api` читає весь топік через confluent-kafka
  і рахує вікна звичайним Python. Видає ті вікна, які потік фіналізував би після всього топіка, й застосовує те
  саме правило дублів.
- **Параметри запиту.** `stream_query` зберігає топік, вікно, запізнення, режим дублів і приймача. Той самий
  `STREAM_QUERY` з іншими параметрами не стартує: стан у checkpoint належить старому запиту (зміна вікна чи ключа
  несумісна з checkpoint). Досліди запускають власні запити й топіки, панель читає їх через `?query=`.
- **Швидкодія.** Типові 200 частин стану давали ≈ 11 с на мікропакет для кількох десятків ключів; 4 частини
  (`STATE_PARTITIONS`) - 1-2,6 с.

### 6.12. DPC ЛР6. Координація виконавців

Роль картки - **розподільник скасованих слотів**: один процес у кожен момент пропонує звільнені слоти пацієнтам
черги очікування (терміновий пріоритет першим, далі за часом постановки). Захищений запис - пропозиція слоту.
Звільнений слот з'являється, коли запис будь-якого каналу скасовано чи сплив (тригер `booking_frees_slots`).

| Пункт | Де реалізовано | Перевірка |
|---|---|---|
| О6.1. Отримання ролі через оренду (Ядро) | [role.py](DPC/coordinator/role.py), [main.py](DPC/coordinator/main.py); `GET /v1/coordinator` у [coordination.py](DPC/api/app/coordination.py) | Дослід 7.36 |
| О6.2. Захист ресурсу перевіркою покоління (Ядро) | `check_generation`, реєстрація в [coordination.py](DPC/api/app/coordination.py); транзакція `POST /v1/assignments` у [waitlist.py](DPC/api/app/waitlist.py); таблиці [010_dpc_coordination.sql](migrations/010_dpc_coordination.sql) | Дослід 7.37 |
| О6.3. Старий власник після паузи, історія | `GET /v1/history`; [history_check.py](DPC/experiments/lab6/history_check.py) - одна команда перевірки; [stale_owner.py](DPC/experiments/lab6/stale_owner.py) | Дослід 7.37 |

Відповіді ресурсу (протокол лекції 14):

| Результат | Коли | HTTP |
|---|---|---|
| `OK` | покоління = зареєстрованому, операцію виконано | 200 |
| `REPLAY` | той самий `operation_id` у тому самому поколінні з тими самими даними - без повторного ефекту | 200 |
| `STALE` | покоління менше за зареєстроване; реєстрація меншого покоління - теж `STALE` | 409 |
| `UNREGISTERED` | покоління більше за зареєстроване (власник ще не зареєструвався) або роль без покоління | 409 |
| `CONFLICT` | той самий `operation_id` у тому самому поколінні, але інший слот чи пацієнт | 409 |

Ключові рішення:

- **Покоління - `create_revision` ключа ролі**, а не `mod_revision`, `version`, час чи випадкове число. Між
  власниками воно зростає на 2: ревізію займає видалення ключа (сплив чи відкликання оренди), потім створення.
- **Перевірка на ресурсі, а не в координаторі.** Координатор теж перевіряє право (локальна оцінка строку оренди),
  але це лише оптимізація: у досліді A записав `role.lost` за 4 мс до відповіді `STALE` на свій запізнілий
  запис - запис уже був у дорозі, бо пауза настала після перевірки.
- **Серіалізація реєстрації й запису** - рядок ролі `coord_role`: реєстрація бере його `FOR UPDATE`, запис -
  `FOR SHARE`. Запис зі старим поколінням не може зафіксуватися після реєстрації нового, а записи одного
  покоління не заважають один одному. Тому порядок `seq` в історії відповідає порядку фіксації.
- **Відмова теж в історії.** `STALE`, `UNREGISTERED`, `CONFLICT` записуються в `coord_history` у тій самій
  транзакції, тож `GET /v1/history` показує й спроби старого власника; відповідь `409` повертається після `COMMIT`.
- **Покоління й дедуплікація - різні перевірки.** Покоління питає «чи має відправник право зараз», `operation_id` -
  «чи не виконано цю операцію раніше». Перевірка покоління йде першою: повтор операції старого покоління після
  реєстрації нового отримує `STALE`, а не `REPLAY`.
- **Ресурс довіряє рішенню чинного власника** й не перевіряє, чи слот уже запропоновано: роль-одинак і є способом
  мати одного записувача. Від застарілого записувача захищає лише покоління - тому без нього дослід і показує
  порушення.
- **`STALE` - сигнал віддати роль.** Координатор, що отримав `STALE`, відкликає свою оренду й переходить у резерв.
- **Режим без захисту обмежено тестовими днями.** `FENCING=off` діє лише на днях `unprotected_test` (як
  `RESOURCE_MODE=unprotected` у О1.4), тож випадковий запуск з ним не відкриває звичайних даних.

## 7. Досліди

Спільні умови: середовище з розділу 5, одна машина, демодані з міграцій. Числа взято з файлів `summary.json`.

| № | Дослід | Пункти | Підсумок |
|---|---|---|---|
| 7.1 | Функціональні перевірки Web | ЛР1, Д2.4, Д2.5 | 24/24 і 24/24 |
| 7.2 | Останній слот | Web О2.1 | Із захистом - 1 запис із 20 |
| 7.3 | Ідемпотентність і ліміт частоти | Web О2.2, Д2.1 | 10/10 |
| 7.4 | Втрачена відповідь | Web О2.3 | Запис один |
| 7.5 | Повтори в клієнті | Web О2.4 | Запис один |
| 7.6 | Два способи захисту | Web Д2.2 | Різниці немає |
| 7.7 | План запиту | Web Д2.7 | 8,0 → 0,19 мс |
| 7.8 | Скасування і закриття дня | Web | 0 взаємоблокувань |
| 7.9 | Заповнена черга | DPC О1.1-О1.3, О1.5 | p95 `/health` 3,79 мс |
| 7.10 | Гонка за слоти | DPC О1.4 | Із захистом - 20 із 20 |
| 7.11 | Правильність і точність | DPC О2.1, О2.2, Д2.2, Д2.4 | Похибка ≤ 10⁻¹² |
| 7.12 | Прискорення | DPC О2.3 | 3,04 на 4 процесах |
| 7.13 | Спільна сума | DPC О2.4 | Без блокування втрачено 1,3-1,4 % |
| 7.14 | Гістограма й скасування | DPC Д2.5, Д2.6 | Збіг точний; зупинка за 0,009 с |
| 7.15 | Відмова після запису ефекту | DPC О3.1, О3.4 | Ефект один |
| 7.16 | Атомарний приймач | DPC О3.3 | 3/3 |
| 7.17 | Зворотний тиск | DPC О3.2, Д3.4 | Не більше 8 задач |
| 7.18 | Два канали на один день | Спільний | Зайнято рівно 10 із 10 |
| 7.19 | Вхід і доступ | Web О3.1-О3.3, Д3.3 | 46/46 |
| 7.20 | Вхід і доступ у браузері | Web О3.3, О3.4 | 17/17 |
| 7.21 | Межі ресурсів | Web Д2.6 | 40 з 40 - 503 |
| 7.22 | Набори Parquet | DPC О4.1 | 10⁵ і 10⁷ рядків, відтворюються побайтно |
| 7.23 | Звіт, еталон, публікація | DPC О4.2, О4.3, Д4.2, Д4.3 | 5/5 |
| 7.24 | План і перекіс | DPC О4.4, Д4.1, Д4.2 | Найбільша частина 3,63 → 0,95 млн записів |
| 7.25 | Втрата виконавця Spark | DPC О4.5 | 3/3, звіт = еталону |
| 7.26 | Довга операція, outbox, обробник | Web О4.1-О4.3, Д4.1 | 16/16; 12 операцій - 10 успіхів, 2 відмови, ефектів 10 |
| 7.27 | Керовані відмови ЛР4 | Web О4.4 | 4/4; ефект і сповіщення по одному |
| 7.28 | Карантин | Web Д4.4 | 6/6; повтор із тим самим id, ефект один |
| 7.29 | Клієнт довгої операції | Web О4.5 | 4/4; опитування раз на 2 с |
| 7.30 | Підключення, два шлюзи, стрічка | Web О5.1-О5.3, Д5.8 | 17/17; 36 сповіщень через зупинку шлюзу - без пропусків і повторів |
| 7.31 | Heartbeat, повільний клієнт, балансування | Web Д5.5-Д5.7 | 7/7; черга ≤ 64, закриття 1013; 10/10 → 20/0 → 20/20 |
| 7.32 | Клієнт сповіщень | Web О5.4 | 5/5 у браузері Edge |
| 7.33 | Вікна, дублікати, пакетний розрахунок | DPC О5.1, О5.2, О5.5 | 5/5; 160 вікон = пакету; без усунення +130 прибуттів |
| 7.34 | Вплив допустимого запізнення | DPC О5.3 | Δ = 2: відкинуто 3 з 5, результат за 2,9 с; Δ = 10: 1 з 5, за 7,3 с |
| 7.35 | Відновлення з checkpoint | DPC О5.4 | 5/5; повтор пакета 1 розпізнано, результат = без відмови; `naive` подвоїв 8 вікон |
| 7.36 | Перехід ролі | DPC О6.1 | 3/3; stop - медіана 0,30 с, kill - 4,70 с (TTL 5 с) |
| 7.37 | Старий власник після паузи | DPC О6.2, О6.3 | Із захистом 6/6 - запис A `STALE`; без захисту слот отримали 2 пацієнти |
| 7.38 | Зміна схеми й повернення N | Web О6.1 | 25/25; заповнено 10 676 рядків за 54 порції; N повертається до 013, після - лише з down-скриптом; клієнт 4/4 |
| 7.39 | Сумісність версій | Web О6.2 | 8/8; клієнт N 16/16 кроків; подія схеми 1 - новим обробником, схеми 3 - у карантин |
| 7.40 | Коректне завершення | Web О6.3 | 11/11; `/ready` 503 за 0,33 с; довгий запит завершено; 10 закриттів 1012 за 4 с |
| 7.41 | Поступове оновлення | Web О6.4 | 10 568 і 13 138 запитів - 0 технічних помилок; сповіщення без пропусків |

### 7.1. Функціональні перевірки Web

| Команда | Результат | Свідчення |
|---|---|---|
| `python web/experiments/lab1_check.py` | 24/24 | [lab1](web/results/lab1/summary.json) |
| `python web/experiments/card_routes_check.py` | 24/24 | [card-routes](web/results/card-routes/summary.json) |

### 7.2. Останній слот (Web О2.1)

**Твердження:** з 20 одночасних запитів на 1 слот успішний лише один, хоча запити йдуть на обидва екземпляри.

| Режим | Команда | 201 | 409 | Записів | Інваріант |
|---|---|---|---|---|---|
| `protected` | `python web/experiments/lab2/race.py --mode protected` | 1 | 19 | 1 | виконано |
| `conditional` | `python web/experiments/lab2/race.py --mode conditional` | 1 | 19 | 1 | виконано |
| `unprotected` | `python web/experiments/lab2/race.py --mode unprotected --gap-ms 50` | 20 | 0 | 20 | **порушено** |

Кількість зайвих записів без захисту залежить від прогону: в одному з попередніх (коміт `f4d03f3`) їх було 4.
Режим `unprotected` працює лише на окремому тестовому дні.

Свідчення: `web/results/lab2/race-*/`.

### 7.3. Ідемпотентність і ліміт частоти (Web О2.2, Д2.1)

```bash
python web/experiments/lab2/idempotency_check.py
python web/experiments/lab2/in_progress.py
```

| Ситуація | Результат |
|---|---|
| Немає ключа | 400 |
| Повтор через інший екземпляр | Та сама відповідь 201, той самий `id` |
| Той самий ключ, інше тіло | 422 |
| Той самий ключ іншого користувача | Окрема операція |
| Повтор після відмови 409 | Та сама збережена відмова |
| 12 одночасних дублікатів | 1 запис, 12 однакових відповідей |
| Дублікат під час обробки | 409, `Retry-After: 1`; після фіксації - збережений 201 |
| 1 200 прострочених ключів | Усі прибрано порціями |
| 130 запитів за хвилину на два екземпляри | 120 пропущено, 10 відхилено з 429 |

Свідчення: `web/results/lab2/idempotency/`, `web/results/lab2/in-progress/`.

### 7.4. Втрачена відповідь (Web О2.3)

**Твердження:** якщо процес упав після фіксації, повтор із тим самим ключем повертає збережений результат.

**Команда:** `python web/experiments/lab2/lost_response.py`

| Спроба | Результат |
|---|---|
| 1. `app-a`, процес падає після `COMMIT` | З'єднання обірвано; запис у базі вже є |
| 2. `app-b`, той самий ключ | 201, `Idempotent-Replayed: true` |
| 3. `app-a` після перезапуску | 201, той самий `id` |

**Висновок:** запис пацієнта один, `slots_taken` зріс на 2 рівно один раз.

**Відновлення:** файл відмови прибирається під час спрацювання, Docker перезапускає `app-a`, тестовий день
скидає скрипт або `web/experiments/reset_web.sql`.

Свідчення: [lost-response](web/results/lab2/lost-response/summary.json).

### 7.5. Повтори в клієнті (Web О2.4)

**Команда:** `python web/experiments/lab2/client_retry.py` (реальний браузер Edge).

| Ситуація | Що бачить користувач | Записів |
|---|---|---|
| Відповідь втрачено | «Спроба 2; сервер повернув збережений результат» | 1 |
| Обидва екземпляри зупинено | Після 5 спроб - «Результат невідомий» | 0 |
| Екземпляри запущено, повторна перевірка | 201 | 1 |

Свідчення: [client-retry](web/results/lab2/client-retry/summary.json).

### 7.6. Два способи захисту (Web Д2.2)

**Команда:** `python web/experiments/lab2/compare.py --rounds 5` - 100 пацієнтів на 50 слотів.

| Режим | Тривалість раунду (медіана) | p95 відповіді (медіана) | Інваріант |
|---|---|---|---|
| `protected` | 312 мс | 292 мс | виконано |
| `conditional` | 308 мс | 293 мс | виконано |

**Висновок:** різниця в межах шуму.

Свідчення: [compare](web/results/lab2/compare/summary.json).

### 7.7. План запиту (Web Д2.7)

**Команда:** `python web/experiments/lab2/explain.py` - близько 100 000 записів.

| Показник | Без індексу | З індексом |
|---|---|---|
| Спосіб читання | `Seq Scan` і сортування | `Index Scan` без сортування |
| Буфери | 1 560 | 28 |
| Час | 8,0 мс | 0,19 мс |

Свідчення: `web/results/lab2/explain/`.

### 7.8. Одночасне скасування і закриття дня (Web)

**Команда:** `python web/experiments/cancel_close_race.py` - 20 раундів, у кожному 16 скасувань і закриття дня.

| Показник | До впорядкування блокувань | Після |
|---|---|---|
| Взаємоблокування | 69 | 0 |
| Відповіді 500 | 105 | 0 |

**Висновок:** після впорядкування блокувань «день → запис» усі 340 відповідей - 200, інваріант виконано.
Збережений файл стосується стану «після».

Свідчення: [cancel-close](web/results/cancel-close/summary.json).

### 7.9. Заповнена черга (DPC О1.1-О1.3, О1.5)

**Твердження:** переповнення черги не блокує `/health`, а відхилені запити не потрапляють у систему.

**Умови:** `EXECUTION=local`, `RESOURCE_MODE=locked`, черга 50, 4 обробники, 16 клієнтів, 30 с без пауз.

```bash
python DPC/experiments/lab1/queue_full.py --clients 16 --seconds 30 --out DPC/results/lab1/queue-full
```

**Прогноз:** 7,5-8 запитів/с; очікування в черзі близько 6,4 с; p95 `/health` значно менше 100 мс.

| Показник | Значення |
|---|---|
| Подано запитів | 10 265 |
| Прийнято (202) | 288, усі `done` |
| Відхилено (429) | 9 977, усі з `Retry-After` |
| Перевірено відхилених | 500, жодного в системі |
| Найбільша довжина черги | 50 |
| Найбільше одночасно в обробленні | 4 |
| `/health` p50 / p95 / p99 | 1,38 / **3,79** / 6,4 мс |

Інтервали прийнятих запитів, мс:

| Інтервал | p50 | p95 | p99 |
|---|---|---|---|
| Очікування в черзі | 6 240 | 6 829 | 7 036 |
| Оброблення | 530 | 768 | 795 |
| Повне виконання | 6 742 | 7 471 | 7 632 |
| Очікування видачі | 20 212 | 35 700 | 37 026 |

Очікування видачі велике, бо клієнти читали результат лише після навантаження. Порушень порядку часових позначок
немає (`timing_order_violations = 0`).

**Висновок:** черга не перевищує місткості, перевантаження одразу дає 429.

Свідчення: `DPC/results/lab1/queue-full/`.

### 7.10. Гонка за слоти (DPC О1.4)

**Твердження:** блокування рядка дня не дає записати більше пацієнтів, ніж є слотів.

**Умови:** `EXECUTION=local`, 40 одночасних запитів на 20 слотів, 4 обробники. Режим `unprotected` працює лише на
тестовому дні `race-unprotected`.

| `RESOURCE_MODE` | `CS_GAP_MS` | `done` | Записів | Інваріант |
|---|---|---|---|---|
| `locked` | 50 | 20 | 20 | виконано |
| `unprotected` | 50 | 32 | 32 | **порушено** |
| `unprotected` | 0 | 20-22 | 20-22 | **порушено** в 3 з 5 прогонів |

Скидання перед кожним прогоном і запуск:

```bash
docker compose exec -T postgres psql -U app -d app < DPC/experiments/lab1/reset.sql
python DPC/experiments/lab1/race.py --doctor-day race-locked --out DPC/results/lab1/race-locked
```

```powershell
Get-Content DPC/experiments/lab1/reset.sql | docker compose exec -T postgres psql -U app -d app
```

Для режиму без захисту - `--doctor-day race-unprotected` і відповідний `--out`.

**Висновок:** окремі перевірка й запис призводять до втрачених оновлень. Пауза лише робить гонку відтворюваною.

Свідчення: `DPC/results/lab1/race-*/`.

### 7.11. Правильність і точність (DPC О2.1, О2.2, Д2.2, Д2.4)

```bash
python DPC/experiments/lab2/correctness.py
python DPC/experiments/lab2/accuracy.py
```

| Що перевірено | Результат |
|---|---|
| 1, 2, 4 процеси, три методи, n = 10⁶ | Відносна похибка близько 10⁻¹² або менша (допуск 10⁻⁶) |
| Розкид між кількістю процесів | 3·10⁻¹⁶ |
| Порядок прямокутників і трапецій | e(n)/e(2n) = 4,0, похибка в межах оцінки |
| Порядок Сімпсона на sin(t) | e(n)/e(2n) = 16,0 |
| Сімпсон на Q(t) | Лише похибка округлення, бо Q кубічна |
| Річардсон на Q(t), прямокутники | Похибка близько 10⁻¹³ уже за n = 8 |
| Річардсон на sin(t), Сімпсон | 1,7·10⁻⁵ → 1,3·10⁻¹⁵ |

Порядок сумування (Д2.4), Сімпсон на Q(t), відносна похибка:

| n | `naive` | `pairwise` | `kahan` |
|---|---|---|---|
| 2·10⁶ | 2,5·10⁻¹⁴ | 0 | 0 |
| 4·10⁶ | 3,2·10⁻¹⁴ | 1,6·10⁻¹⁶ | 0 |
| 8·10⁶ | 2,5·10⁻¹⁴ | 0 | 0 |
| 1,6·10⁷ | 9,2·10⁻¹⁵ | 0 | 0 |

Похибка методу тут нульова, тому видно лише округлення: для n і 2n воно не зменшується вчетверо, як похибка методу.

Свідчення: `DPC/results/lab2/correctness/`, `DPC/results/lab2/accuracy/`.

### 7.12. Прискорення (DPC О2.3)

**Умови:** n = 2·10⁷, середні прямокутники, 5 вимірів, медіана; прогрівальний запуск не враховано.

**Середовище:** Intel Core i5-12400F, 6 фізичних ядер (12 логічних), Docker Desktop на WSL2.

**Що входить у час:** створення й запуск процесів, обчислення, передавання результатів через чергу, об'єднання. На вхід
передаються лише параметри.

```bash
python DPC/experiments/lab2/speedup.py
python DPC/experiments/lab2/speedup.py --affinity spread --out DPC/results/lab2/speedup-spread
```

| Процеси | Медіана, с | Розкид, с | Запуск / обчислення / збирання, с | Прискорення | Ефективність |
|---|---|---|---|---|---|
| 1 | 2,259 | 2,182-2,448 | 0,012 / 2,245 / 0,002 | 1,00 | 1,00 |
| 2 | 1,223 | 1,199-1,282 | 0,013 / 1,208 / 0,002 | 1,85 | 0,92 |
| 4 | 0,742 | 0,684-0,764 | 0,019 / 0,722 / 0,001 | 3,04 | 0,76 |

**Профіль** py-spy: 99,3 % зразків процесів-частин - у `portion_sum`, тобто в самому розрахунку. Запуск і збирання
(близько 0,02 с) втрат не пояснюють: кожна з 4 частин рахує 0,72 с замість 2,259 / 4 = 0,56 с.

**Гіпотеза:** планувальник ставить частини на два логічні потоки одного ядра, і вони ділять його блоки. Змінено один
параметр: `affinity = spread` закріплює кожну частину за окремим ядром.

| Вимір | Прискорення на 4 процесах |
|---|---|
| Основний | 3,04 |
| Повторний без прив'язки | 3,09 |
| З прив'язкою `spread` | 3,14 |

**Висновок:** гіпотезу не підтверджено - різниця мала порівняно з розкидом вимірів. Прив'язка всередині WSL2 не закріплює
процес за ядром хоста. Імовірні причини (не перевірено): нижча частота за навантаження кількох ядер та інші контейнери.

Свідчення: `DPC/results/lab2/speedup*/`, `DPC/results/lab2/profile/`.

### 7.13. Спільна сума (DPC О2.4)

**Команда:** `python DPC/experiments/lab2/shared_sum.py` - 4 процеси, 40 000 додавань.

| Режим | Відносна похибка | У межах допуску |
|---|---|---|
| `none` - без блокування | 1,3-1,4 % (втрачені оновлення) | **ні** |
| `lock` - під блокуванням | 3·10⁻¹⁴ | так |
| `local` - локальні суми | 3·10⁻¹⁴ | так |

Свідчення: [shared-sum](DPC/results/lab2/shared-sum/summary.json).

### 7.14. Гістограма й скасування (DPC Д2.5, Д2.6)

**Команда:** `python DPC/experiments/lab2/extras.py`

- **Гістограма**, 2·10⁶ пацієнтів: для 1, 2 і 4 процесів точно збігається з послідовною; час 2,34 → 0,75 с.
- **Скасування**, n = 3·10⁸: після `DELETE` активних частин немає через 0,009 с, стан `cancelled`.

Свідчення: [extras](DPC/results/lab2/extras/summary.json).

### 7.15. Відмова після запису ефекту (DPC О3.1, О3.4)

**Твердження:** якщо процес задачі загинув після публікації ефекту, повтор не займає слоти вдруге.

**Команда:** `python DPC/experiments/lab3/fault.py` (`EXECUTION=ray`).

| Сценарій | Результат |
|---|---|
| А. Один запит | Повтор на іншому процесі; 2 доставки, 1 запис, +2 слоти один раз |
| Б. 30 запитів на 20 слотів під час відмови | 20 `done`, 10 `rejected`; один ефект доставлено двічі |

**Висновок:** в обох сценаріях інваріант виконано.

Свідчення: [fault](DPC/results/lab3/fault/summary.json).

### 7.16. Атомарний приймач (DPC О3.3)

**Команда:** `python DPC/experiments/lab3/receiver_check.py` - 3/3.

| Ситуація | Результат |
|---|---|
| 12 одночасних доставок одного ефекту | 1 запис, +2 слоти, одна перша доставка |
| Повторна доставка | Збережене рішення, ресурс без змін |
| Недійсний поліс | `rejected`; при повторі - те саме |

Свідчення: [receiver](DPC/results/lab3/receiver/summary.json).

### 7.17. Межа задач і зворотний тиск (DPC О3.2, Д3.4)

**Команда:** `python DPC/experiments/lab3/backpressure.py --delays 200,1000` - 12 клієнтів, 20 с,
`IN_FLIGHT_LIMIT=8` (скрипт задає сам).

| Показник | Пауза приймача 200 мс | Пауза приймача 1000 мс |
|---|---|---|
| Незавершених задач, максимум | 8 | 8 |
| Довжина черги, максимум | 50 | 50 |
| Прийнято запитів (усі `done`) | 270 | 159 |
| Пропускна здатність, запитів/с | 10,6 | 5,1 |
| Повне виконання p95, с | 5,7 | 11,4 |
| Частка 429 | 94,7 % | 96,9 % |

**Висновок:** повільний приймач не накопичує задач понад межу; надлишок відхиляє черга.

Свідчення: [backpressure](DPC/results/lab3/backpressure/summary.json).

### 7.18. Два канали на один день (спільний дослід)

**Твердження:** сайт і кол-центр разом не займають більше слотів, ніж є.

**Умови:** день `dd-joint` на 10 слотів; 5 пацієнтів сайту й 20 запитів кол-центру стартують одночасно.

```bash
docker compose exec -T postgres psql -U app -d app < experiments/joint/reset.sql
python experiments/joint/both_channels.py
```

| Прогін | Сайт | Кол-центр | Зайнято | Інваріант |
|---|---|---|---|---|
| Поточний файл результатів | 5 × 201 | 5 `done`, 14 `no-free-slots`, 1 `patient-already-booked` | 10 | виконано |
| Коміт `f4d03f3` | 5 × 409 | 10 `done`, 10 `no-free-slots` | 10 | виконано |

**Висновок:** зайнято рівно 10 слотів. Розподіл між каналами залежить від порядку надходження й не гарантується.

Свідчення: [joint](experiments/joint/results/summary.json).

### 7.19. Вхід і доступ (Web О3.1-О3.3, Д3.3)

**Твердження:** сервер сам визначає користувача і його права; недозволений запит не змінює стану.

**Умови:** 15 нових пацієнтів, реєстратор, тестовий день `web-retry`; типові параметри з розділу 5.5.

**Команда:** `python web/experiments/lab3/access_check.py` - 46/46, до двох хвилин.

| Пункт | Ситуація | Результат |
|---|---|---|
| О3.1 | Вхід на `app-a` | Токен діє на `app-b` |
| О3.1 | Вихід на `app-b` | Рядок сесії знищено, 401 на обох екземплярах |
| О3.1 | Строк сесії минув | 401, згодом рядок прибрано |
| О3.1 | `X-User-Id` без токена | 401 |
| О3.1 | Токени й паролі | У базі лише хеші, у журналі немає |
| О3.2 | Чужий і відсутній запис (GET, PATCH, cancel) | Однаковий 404, запис без змін |
| О3.2 | Зміна власника, стану, версії | 422, запис без змін |
| О3.2 | Пацієнт закриває день | 403, день без змін |
| О3.2 | Роль змінено в базі | Діє з наступного запиту |
| О3.3 | OPTIONS зі свого й стороннього Origin | Дозволено; 400 без дозволу |
| О3.3 | Зміна зі стороннього Origin, `null` або cross-site | 403, записів не додалося |
| Д3.3 | 10 хибних спроб через обидва екземпляри | Далі 429, навіть із правильним паролем |
| Д3.3 | 20 одночасних спроб | Перевірено рівно 10 |
| Д3.3 | Спроби з 55 адрес | Перевірено 50 |
| Д3.3 | 60 спроб з однієї адреси | Перевірено 10; власник з іншої адреси входить |
| Д3.3 | Час відповіді: відомий і невідомий логін | 56,1 і 53,6 мс |

**Контроль:** якщо вимкнути `origin_guard`, шість перевірок О3.3 не проходять: CORS сам не зупиняє зміну.

Свідчення: [access](web/results/lab3/access/summary.json).

### 7.20. Вхід і доступ у браузері (Web О3.3, О3.4)

**Команда:** `python web/experiments/lab3/client_access.py` - 17/17 (реальний браузер Edge).

| Ситуація | Результат |
|---|---|
| Вхід, перезавантаження сторінки | Сесія відновлюється; токен лише в `sessionStorage` |
| Вихід | Токен видалено в клієнті й на сервері |
| Чужий і відсутній запис | 404 |
| Зміна власника й стану | 422 |
| Пацієнт закриває день | 403 |
| Стороння сторінка `:8082`, `fetch` | Браузер не дає прочитати відповідь, записів не додалося |
| Стороння сторінка `:8082`, HTML-форма | 403, записів не додалося |
| Сесію завершено на сервері | Клієнт просить увійти знову |
| Пізній 401 попередньої сесії | Нову сесію не завершує |

Сторонню сторінку можна відкрити вручну:

```bash
python -m http.server 8082 --bind 127.0.0.1 --directory web/tools/evil-origin
```

Свідчення: [client-access](web/results/lab3/client-access/summary.json).

### 7.21. Межі ресурсів (Web Д2.6)

**Твердження:** вичерпання з'єднань дає 503 з `Retry-After`, а не 500, і не блокує `/health`.

**Умови:** таблицю каталогу на 8 с блокує інша транзакція; 40 одночасних запитів на `app-a`, пул - 10 з'єднань.

**Команда:** `python web/experiments/lab2/limits.py`

| Показник | Значення |
|---|---|
| Відповіді | 40 × 503, усі з `Retry-After` |
| Найдовша відповідь | 4,05 с (бюджет 5 с) |
| `/health` під час навантаження | 200, 18,5 мс |
| Після зняття блокування | 200 |

Свідчення: [limits](web/results/lab2/limits/summary.json).

### 7.22. Набори Parquet (DPC О4.1)

**Команда:** `python DPC/experiments/lab4/data_check.py`. Скрипт створює набори (якщо їх немає), бере частку
гарячого ключа з еталону й ще раз генерує кожен набір в інший каталог, порівнюючи SHA-256 усіх файлів Parquet.

| Набір | Рядків | Розмір | Файлів | Seed | Частка `doc-1` (задано 0,35) | Генерація | Відтворюється |
|---|---|---|---|---|---|---|---|
| `small` | 100 000 | 1,3 МБ | 1 | 2026 | 0,3510 | 2,6 с | так |
| `big` | 10 000 000 | 116 МБ | 49 | 2026 | 0,3498 | 9,0 с | так |

Довідник - 200 лікарів, 8 спеціальностей. Частка неявок задана за днем тижня: від 10 % (середа) до 22 % (неділя).
Набір 1-2 ГБ не будувався: перекіс видно вже на 10⁷ рядках, а машина та сама, що для решти дослідів.

Свідчення: [dataset](DPC/results/lab4/dataset/summary.json).

### 7.23. Звіт, еталон і атомарна публікація (DPC О4.2, О4.3, Д4.2, Д4.3)

**Команда:** `python DPC/experiments/lab4/report_check.py` - набір `small`.

| Перевірка | Результат |
|---|---|
| Без токена; неправильне тіло; невідомий набір | `401`; `400`; `404 dataset-not-found` |
| Запуск; повторний запуск під час виконання | `202` + `Location`; `409 report-running` |
| Звіт і еталон за ключем `(doctor_id, weekday)` | 1 400 груп в обох; розбіжностей 0; найбільша різниця часток 0,0 |
| Сума `visits` | 100 000 = рядків набору |
| Читання під час оновлення (29 разів) | 28 - цілий старий звіт, 1 - цілий новий; часткових 0 |
| `broadcast` і `shuffle` | Обидва = еталону; `BroadcastHashJoin` і `SortMergeJoin` |

Звіт на `small` - 3,4 с, еталон - 0,5 с; на `big` еталон - 20,6 с.

Свідчення: [report](DPC/results/lab4/report/summary.json).

### 7.24. План виконання і перекіс даних (DPC О4.4, Д4.1, Д4.2)

**Команда:** `python DPC/experiments/lab4/skew.py --rounds 3` - набір `big`, 64 частини, `split_size` 8m;
у межах раунду варіанти чергуються. Плани: [plan-base](DPC/results/lab4/skew/plan-base.txt),
[plan-aqe](DPC/results/lab4/skew/plan-aqe.txt), [plan-salt](DPC/results/lab4/skew/plan-salt.txt),
[plan-broadcast](DPC/results/lab4/skew/plan-broadcast.txt).

**План `base` (з'єднання з перетасуванням):**

```text
HashAggregate (final) ← HashAggregate (partial) ← SortMergeJoin
    ├─ Sort ← AQEShuffleRead ← Exchange hashpartitioning(doctor_id, 64) ← Scan parquet visits  (10⁷ рядків, 458 МБ)
    └─ Sort ← AQEShuffleRead ← Exchange hashpartitioning(doctor_id, 64) ← Scan parquet doctors  (200 рядків)
```

- **Exchange** - перетасування: кожна задача читання ділить свої рядки за хешем `doctor_id` на 64 частини й пише їх
  на диск, а задачі наступної стадії забирають свою частину з усіх виконавців. Тут стадії розділяються.
- **Часткова агрегація.** `HashAggregate (partial)` рахує суми всередині частини. Після з'єднання дані вже
  розподілені за `doctor_id`, і цього досить для групування за `(doctor_id, specialty, weekday)`. Тому другого
  `Exchange` немає, і обидва агрегування працюють у тій самій перекошеній стадії. У варіантах `salt` і `broadcast`
  часткова агрегація стоїть перед `Exchange` і зменшує 10⁷ рядків до тисяч.

**Очікування до запуску:** у `base` найбільша задача з'єднання читає ≈ 3,5 млн рядків `doc-1` плюс частку звичайних
ключів, медіана ≈ 0,6 млн; AQE і сіль зменшують максимум до ≈ 1 млн; `broadcast` прибирає перетасування історії.

| Варіант | Звіт, с (медіана) | Стадія з'єднання, с | Задача: медіана / максимум, мс | Записів: медіана / максимум | max/median | = еталону |
|---|---|---|---|---|---|---|
| `base` (shuffle) | 7,94 | 4,09 | 504 / 2 640 | 587 135 / 3 628 697 | 6,2 | 3/3 |
| `aqe` (shuffle + skewJoin) | 6,42 | 2,69 | 476 / 1 071 | 588 069 / 952 615 | 1,6 | 3/3 |
| `salt` (shuffle + 8 солей) | 7,29 | 3,15 | 331 / 1 634 | 432 608 / 997 935 | 2,3 | 3/3 |
| `broadcast` | 4,66 | - | - | - | - | 3/3 |

- **Перекіс є.** У `base` одна задача читає 3,63 млн записів (36 % усіх) і триває у 5 разів довше за медіанну.
  Вона визначає тривалість стадії.
- **AQE** (`SortMergeJoin(skew=true)`, `AQEShuffleRead coalesced and skewed`) поділив цю частину: максимум записів
  упав у 3,8 раза, стадія скоротилася з 4,1 до 2,7 с, увесь звіт - на 19 %.
- **Сіль** вирівняла частини гірше: дві солі гарячого ключа можуть потрапити в одну частину (≈ 1 млн), і додався
  `Exchange` після часткової агрегації. Звіт швидший за `base` на 8 %.
- **Broadcast (Д4.2)** найшвидший: довідник на 200 рядків розсилається виконавцям, історія не перетасовується, перекосу
  на з'єднанні немає взагалі. Для малого довідника це найкращий спосіб. Обидва способи усунення перекосу потрібні,
  коли довідник великий.
- Абсолютний виграш невеликий: на 4 ядрах перекошена задача триває лише ≈ 2,6 с.

Свідчення: [skew](DPC/results/lab4/skew/summary.json).

### 7.25. Втрата виконавця Spark (DPC О4.5)

**Команда:** `python DPC/experiments/lab4/executor_loss.py` - набір `big`, `join: shuffle`. Спостерігач усередині
`spark-worker-1` читає стадії з REST API координатора і в потрібній фазі завершує процес виконавця
(`pkill -9 -f CoarseGrainedExecutorBackend`). Worker запускає новий виконавець сам.

| Момент відмови | Звіт | = еталону | Що сталося (журнал подій Spark) |
|---|---|---|---|
| Читання історії (стадія 2, 5 задач виконуються) | `done`, 8,6 с | так | `ExecutorLostFailure` - по 1 задачі стадій 2 і 3; ще 2 вже завершені задачі стадії 2 подано знову (`Resubmitted`), бо їхні виходи зникли разом із виконавцем |
| Між читанням і з'єднанням | `done`, 9,0 с | так | Невдалих задач немає: Spark заздалегідь перерахував втрачені виходи перетасування |
| З'єднання (стадія 6, 5 задач виконуються) | `done`, 9,4 с | так | `ExecutorLostFailure` - 2, `FetchFailed` - 4; батьківська стадія повторена, стадія 6 подана вдруге |

Без відмови той самий звіт триває 7,9 с. В усіх трьох випадках виконавець `0` видалено з причиною
`Command exited with code 137`, і додано новий.

Свідчення: [executor-loss](DPC/results/lab4/executor-loss/summary.json).

### 7.26. Довга операція, outbox, обробник (Web О4.1-О4.3, Д4.1)

**Твердження:** запуск повертає `202` і ту саму операцію на повтор; кінцевий стан операції, запису й зовнішнього
ефекту узгоджений; кожна подія опублікована в CloudEvents.

**Умови:** тестовий день `web-coverage` (1 000 слотів), нові пацієнти; симулятор із частками картки (15 % відмов,
5 % `503`, 1-6 с). **Команда:** `python web/experiments/lab4/operation_check.py --ops 12` - 16/16, до двох хвилин.

| Ситуація | Результат |
|---|---|
| Без `Idempotency-Key` | 400 |
| Запуск на `app-a` | 202, `Location: /v1/operations/op-…`, `Retry-After: 2`, `pending`, версія 1 |
| Повтор тим самим ключем на `app-b` | 202, той самий `id`, `Idempotent-Replayed: true` |
| Той самий ключ для іншого запису | 422 |
| Друга перевірка запису іншим ключем | 409 `coverage-check-exists` з `operation_id` |
| Чужа й відсутня операція | Однаковий 404 |
| `If-None-Match` з поточною версією | 304 |
| Кінцевий стан | `pending → running → succeeded`, версія 3 |
| 12 одночасних операцій | 10 `succeeded` → запис `confirmed`, 2 `failed policy-rejected` → `cancelled`; 40 с |
| Ефекти страхової (`GET /effects`) | 10 - рівно по одному на успішну операцію, дублікатів немає |
| На кожну операцію | 1 сповіщення, 1 позначка `processed_event` |
| Outbox | `booking.created`, `coverage.requested`, результат - усі опубліковані; конверт CloudEvents 1.0 |
| Слоти дня | `slots_taken` = сума активних записів (відхилені повернули слоти) |
| Страхова «лежить» 3 с | 2 повтори з `503` тим самим ключем, операція завершилась |
| Утримання сплило | Запуск - 409 `hold-expired`; фонова задача перевела запис у `expired`, слот повернувся |

**Висновок:** 12 операцій обробляються послідовно одним обробником (~3,4 с на операцію, як і затримка страхової);
частка відмов у прогоні (2 з 12) залежить від випадку.

Свідчення: [operation](web/results/lab4/operation/summary.json).

### 7.27. Керовані відмови ЛР4 (Web О4.4)

**Твердження:** подія, зафіксована в outbox, буде опублікована після падіння публікатора; повторна доставка
після падіння обробника не створює другого резервування покриття й другого сповіщення.

**Умови:** щоб результат страхової був відомий наперед, симулятор перезапускається з часткою відмов 0 або 1 і без
`503`; наприкінці - типові частки. **Команда:** `python web/experiments/lab4/faults_check.py` - 4/4.

| Відмова | Результат страхової | Що видно | Ефектів | Сповіщень |
|---|---|---|---|---|
| `publisher_before_send` | успіх | Одразу після 202 подія неопублікована; `fault.hit` 13:55:30.508 → перезапуск .909 → `published_at` .922; запис `confirmed` | 1 | 1 |
| `publisher_before_send` | відмова | Те саме; запис `cancelled`, слот повернувся | 0 | 1 |
| `after_external_before_commit` | успіх | Страхова виконала дію, обробник упав; після перезапуску - той самий ключ, у симуляторі `repeat`, `final` один | 1 | 1 |
| `after_external_before_commit` | відмова | Те саме; запис `cancelled` | 0 | 1 |

**Відновлення:** файл відмови прибирається під час спрацювання, Docker перезапускає процес; позиція Kafka не
зафіксована, тож подія приходить знову. Тестовий день скидає `web/experiments/reset_web.sql`, симулятор -
`POST /admin/reset`.

Свідчення: [faults](web/results/lab4/faults/summary.json).

### 7.28. Карантин (Web Д4.4)

**Команда:** `python web/experiments/lab4/quarantine_check.py` - 6/6, близько хвилини.

| Ситуація | Результат |
|---|---|
| Страхова недоступна 120 с | 5 звернень, паузи 2,0 / 2,0 / 2,0 / 2,9 с (не менше `Retry-After: 2`), за 10 с - карантин |
| Операція | `pending`, `error.code: quarantined`, `attempts: 5` |
| `domain-events.dlq` | Той самий id події, `dlq-reason: insurer-unavailable:http-503`, `dlq-attempts: 5`, джерело |
| Повідомлення не JSON | Одразу в карантин (`malformed`), наступна операція обробляється як звичайно |
| Страхова знову доступна, `app.dlq replay` | Операція `succeeded`; у `processed_event` - початковий id події; ефект 1 |
| Повтор отруйного повідомлення | Знову в карантині: такі повідомлення розбирають вручну |

Свідчення: [quarantine](web/results/lab4/quarantine/summary.json).

### 7.29. Клієнт довгої операції (Web О4.5)

**Команда:** `python web/experiments/lab4/client_operation.py` - 4/4 (реальний браузер Edge).

| Сценарій | Що бачить користувач | Запитів стану, паузи |
|---|---|---|
| Страхова погоджує | «покриття підтверджено · версія 3 … резервування покриття ins-…»; у таблиці «підтверджено, поліс: ins-…» | 3, по 2,01 с |
| Страхова відмовляє | «відмова … Причина: страхова відмовила - поліс не покриває цей вид прийому»; у таблиці «скасовано» | 3, по 2,01 с |

Свідчення: [client-operation](web/results/lab4/client-operation/summary.json).

### 7.30. Підключення, два шлюзи, стрічка (Web О5.1-О5.3, Д5.8)

**Твердження:** з'єднання приймається лише з чинним квитком і Origin клієнта; кожен отримує лише свої сповіщення;
вихід закриває з'єднання своєї сесії; сповіщення доходить на обидва шлюзи; клієнт за протоколом межі не пропускає
й не дублює сповіщень - ні на межі історії, ні після розриву, ні після зупинки шлюзу.

**Умови:** нові пацієнти; сповіщення `demo.message` створює `python -m app.feedtool send` тим самим шляхом, що й
предметні (позиція, рядок стрічки, outbox - одна транзакція). Клієнт досліду ([lab5common.py](web/experiments/lab5/lab5common.py),
клас `Feed`) повторює протокол `notifications.js`; WebSocket - власний клієнт на stdlib ([wsclient.py](web/experiments/lab5/wsclient.py)),
щоб бачити відповідь рукостискання й коди закриття. **Команда:** `python web/experiments/lab5/ws_check.py` - 17/17,
близько хвилини.

| Ситуація | Результат |
|---|---|
| Без квитка; повторний квиток; прострочений квиток | 403 на рукостисканні |
| Чужий Origin або без Origin, квиток чинний | 403; той самий квиток потім підключає - Origin перевіряється до погашення |
| Строк квитка | 30,0 с |
| Сповіщення іншого користувача | Власник отримав 1, 2; інший - нічого |
| Вихід сесії з з'єднаннями на gateway-a і gateway-b | Обидва закрито `1008 session-ended`; друга сесія того самого користувача отримала наступне сповіщення; невикористаний квиток завершеної сесії - 403 |
| Один користувач на gateway-a і gateway-b | Обидва отримали те саме сповіщення (той самий id) |
| Повторна публікація тієї самої події (`published_at = NULL`) | Дійшла вдруге з тим самим id; клієнт відкинув (повторів 1, застосовано [1]) |
| Сповіщення між `ready` і читанням межі | Прийшло і наживо, і в історії: застосовано один раз, позиції 1-4 |
| 10 сповіщень під час читання історії сторінками по 2 | 24 позиції поспіль, повторів 0 |
| Розрив, 5 сповіщень, нове підключення | Дочитано від курсора: 29 поспіль |
| Зупинка шлюзу, до якого підключено клієнта (`docker compose stop`) | Закриття 1012; 5 сповіщень під час розриву; клієнт на іншому шлюзі; 36 поспіль, повторів 0 |
| Позиції 1-6 старші за строк зберігання, `app.feedtool trim` | `head.trimmed = 6`; `after=3` - 410 `stale-cursor` з `trimmed: 6`; `after=6` - 7-10 |
| Клієнт із курсором 3 | Отримав 410, продовжив із 6: застосовано 7-10 і нове 11 |

Свідчення: [ws](web/results/lab5/ws/summary.json).

### 7.31. Heartbeat, повільний клієнт, балансування (Web Д5.5-Д5.7)

**Команда:** `python web/experiments/lab5/resilience_check.py` - 7/7, близько 2,5 хв.

**Д5.5.** Два з'єднання через nginx (`proxy_read_timeout 60s`) без сповіщень. Живе відповідає `pong`: ping прийшли на
20, 40, 60, 80 с, з'єднання відкрите 80 с - довше за тайм-аут проксі. Мовчазне не відповідає: шлюз закрив його
кодом 4000 `heartbeat-timeout` через 60 с (перевірка раз на 20 с, межа 45 с).

**Д5.6.** Повільний клієнт працює в мережі Docker (python у контейнері `app-a`,
[slow_reader.py](web/experiments/lab5/slow_reader.py)) з буфером прийому 4 КБ і 20 с не читає сокет; для нього
створюється 400 сповіщень по 4 КБ. Перший прогін із клієнтом на хості переповнення не дав: проксі портів Docker
Desktop на Windows буферизує мегабайти і ховає зворотний тиск, тож усі 400 дійшли.

| Що | Результат |
|---|---|
| Шлюз надіслав у сокет до переповнення | 30 кадрів (далі транспорт не приймав) |
| Черга з'єднання в момент переповнення | 64 = `SEND_BUFFER`, більше не буває (`peak_queue` ≤ 64) |
| Закриття | 1013 `slow-consumer` |
| Нове підключення клієнта | Дочитано з історії всі 400 позицій поспіль |

**Д5.7.** 20 клієнтів, які постійно читають сокет і після закриття одразу підключаються знову.

| Крок | gateway-a | gateway-b |
|---|---|---|
| 20 з'єднань через nginx | 10 | 10 |
| `stop gateway-b`: 10 з'єднань закрито 1012, клієнти підключились знову; `start gateway-b` | 20 | 0 |
| Ще 20 нових з'єднань | +0 (усього 20) | +20 (усього 20) |

Наявні з'єднання назад не переносяться; вирівнюють розподіл лише нові підключення. Перші прогони дали 19 з 20 нових
на зайнятий шлюз (через `max_fails`) і 0 з 20 (через `resolve`) - див. 6.5.

Свідчення: [resilience](web/results/lab5/resilience/summary.json).

### 7.32. Клієнт сповіщень (Web О5.4)

**Команда:** `python web/experiments/lab5/client_notifications.py` - 5/5 (реальний браузер Edge).

| Сценарій | Що бачить користувач |
|---|---|
| Вхід пацієнта з 3 сповіщеннями | Панель «Сповіщення»: «наживо gateway-a», історія 1-3 |
| «Перевірити поліс» (ЛР4) | Сповіщення №4 «Поліс підтверджено: запис … підтверджено» наживо; «Мої записи» оновились |
| 2 нові сповіщення | З'явилися без перезавантаження |
| Зупинка gateway-a під відкритою сторінкою, 3 сповіщення | «наживо gateway-b»; позиції 1-9, повторів 0, перепідключень 1 |
| Вихід | «1008 з'єднання закрито: session-ended»; нового підключення немає |

Свідчення: [client](web/results/lab5/client/summary.json).

### 7.33. Вікна, дублікати, пакетний розрахунок (DPC О5.1, О5.2, О5.5)

**Команда:** `python DPC/experiments/lab5/stream_check.py`. Дані - генератор комплекту зі специфікацією
[arrivals.spec.json](DPC/tools/generator/arrivals.spec.json), seed 2026: 1 200 прибуттів за 10 год (06:00-16:00 UTC,
2 на хвилину), 8 лікарів (`doc-0001` - утричі частіше), плюс 38 подій на межах вікон. Сценарії мають ті самі події
й різняться лише доставкою. Кожен прогін - новий топік з однією партицією й новий запит, Δ = 10 хв.

| Прогін | Подано | Результат |
|---|---|---|
| `normal` до tick | 1 238 | watermark 15:49:58.917; на панелі 152 вікна, остання межа 15:30; 8 вікон `[15:30, 16:00)` відкриті й відсутні; панель = пакету |
| `normal` + tick 17:00 | 1 239 | watermark 16:50; 160 вікон, враховано 1 238 з 1 238; панель = пакету за ключем; сигнал у 55 вікнах |
| `duplicates`, усунення увімк. | 1 369 (130 дублів) | = `normal` і = пакету (той теж прибрав 130 дублів); стан усунення - не більше 143 рядків при 1 238 подіях (пакети по 100 повідомлень), наприкінці 1 |
| `duplicates`, усунення вимк. | 1 369 | +130 прибуттів, змінено 81 клітинку з 160, сигналів 59 замість 55 |

Без токена - `401`; невідомий запит - `404 stream-query-not-found` на обох маршрутах.

Свідчення: [stream](DPC/results/lab5/stream/summary.json).

### 7.34. Вплив допустимого запізнення (DPC О5.3)

**Команда:** `python DPC/experiments/lab5/lateness.py` (`--no-dedup-runs` - лише основне порівняння).
Послідовність однакова в усіх прогонах: 3 лікарі × 150 хв (08:00-10:29, одна подія на хвилину о hh:mm:30), подаються
хвилина за хвилиною з паузою 0,5 с; п'ять запізнілих відміток, кожна - окремий ключ `late-N`; tick 11:00. Одна
партиція. Перед кожною запізнілою подією скрипт чекає мікропакета з watermark = max(подано) − Δ, тож її оцінено
за відомим watermark незалежно від того, як Kafka-повідомлення розподілилися по пакетах.

**Очікування** (правило Spark для вікон: подію відкидає закрите вікно, кінець ≤ watermark):

| Подія | Час | Подано після | Δ = 2: watermark, вікно | Δ = 10: watermark, вікно |
|---|---|---|---|---|
| L1 | 08:29 | 08:33 | 08:31:30, `[8:00, 8:30)` закрите | 08:23:30, відкрите |
| L2 | 08:31 | 08:34 | 08:32:30, `[8:30, 9:00)` відкрите - час < watermark, але врахується | 08:24:30, відкрите |
| L3 | 08:58 | 09:03 | 09:01:30, `[8:30, 9:00)` закрите | 08:53:30, відкрите |
| L4 | 09:05 | 09:17 | 09:15:30, `[9:00, 9:30)` відкрите - 12 хв запізнення, але врахується | 09:07:30, відкрите |
| L5 | 08:10 | 09:40 | закрите | закрите |

**Результат** (DEDUP вимкнено - чисте правило вікон):

| Δ | Враховано | Відкинуто | Частка відкинутих (запізнілих / усіх 455) | `dropped_by_watermark` Spark | Затримка результату вікна, с |
|---|---|---|---|---|---|
| 2 хв | L2, L4 | L1, L3, L5 | 60 % / 0,66 % | 3 | 2,89 і 2,98 |
| 10 хв | L1-L4 | L5 | 20 % / 0,22 % | 1 | 7,33 і 7,21 |

- Збіглося з очікуванням подія в подію. Більше Δ - менше втрат, але вікно фіналізується пізніше: watermark має
  пройти Δ хвилин часу подій після кінця вікна. При 0,5 с на хвилину це 1 і 5 с подавання плюс ≈ 2 с на мікропакети
  (медіана пакета 0,55 с: пакет із даними, потім порожній пакет, що закриває вікно). Затримка - від надсилання
  останньої події вікна до першої появи вікна на `/v1/panel` (вікна 09:00 і 09:30).
- **Чому подію поблизу межі враховано.** Watermark - лише межа видалення стану. Віконне агрегування відкидає
  подію, тільки коли вже закрите її вікно. L2 при Δ = 2 має час 08:31 < watermark 08:32:30, але вікно
  `[08:30, 09:00)` ще відкрите. L4 запізнилася на 12 хв - більше за обидва Δ - і теж врахована.
- **З усуненням дублів правило жорсткіше.** Додаткові прогони з `DEDUP=on`: Δ = 2 - відкинуто всі 5, Δ = 10 - L4 і
  L5, як і передбачено. Оператор `dropDuplicatesWithinWatermark` стоїть перед вікнами й відкидає рядок за часом
  події ≤ watermark, хоч вікно ще відкрите. Отже, з увімкненим О5.1 гарантія - «подія з часом ≥ watermark».

Свідчення: [lateness](DPC/results/lab5/lateness/summary.json).

### 7.35. Відновлення з checkpoint (DPC О5.4)

**Команда:** `python DPC/experiments/lab5/recovery.py`. Сценарій `late` генератора: 10 % подій доставлено на
1-5 хв пізніше (у межах Δ = 10 хв) + tick, усе заздалегідь записано в один топік. `MAX_OFFSETS_PER_TRIGGER=100`:
≈ 14 мікропакетів, межі яких задають offsets і однакові в усіх прогонах.

| Прогін | Що відбувалося | Результат |
|---|---|---|
| `clean` | Без відмов | 160 вікон = пакетному розрахунку; повторів 0 |
| `fault` | `stream_after_sink_before_commit`: пакет 1 записав 8 вікон у базу, процес упав до `commits/1` (`fault.hit` у журналі); Docker перезапустив контейнер | Новий процес почав із пакета 1 (offsets з `offsets/1`), облік: `batch 1, replays = 1`, вікна не змінено |
| | Потім `docker compose kill stream` після пакета 8, `docker compose up -d stream` | Третій процес почав із пакета 9; `offsets` і `commits` закінчуються на 13 |
| | Підсумок | Процеси: пакети 0; 1-8; 9-13. Результат = `clean` за ключем (лікар, вікно), рядків 160 |
| `naive` | Та сама керована відмова, приймач «додати до підсумку» | Повтор пакета 1 подвоїв рівно його 8 вікон (`doc-0001`, 06:00: 17 → 34 прибуття) |

**Як приймач обробляє повторну доставку.** Spark спочатку записує діапазон offsets пакета в `offsets/N`, виконує
пакет, викликає `foreachBatch(df, N)` і лише потім пише `commits/N`. Після перезапуску пакет без `commits/N`
виконується знову з тими самими offsets і тим самим `N`. Приймач у транзакції вставляє `(query, N)` в
`stream_batch`: якщо рядок уже є, пакет записано раніше - приймач лише збільшує `replays`. Сам запис вікон -
upsert за `(query, doctor_id, window_start)` зі встановленням значень, тож навіть без обліку повтор не змінив би
результат. Приймач `naive` (`arrivals = arrivals + EXCLUDED.arrivals`) показує, що трапляється без цього.

Свідчення: [recovery](DPC/results/lab5/recovery/summary.json).

### 7.36. Перехід ролі (DPC О6.1)

**Команда:** `python DPC/experiments/lab6/takeover.py --rounds 5`. Два координатори, `LEASE_TTL_S=5`. У кожному
раунді поточний власник зупиняється, резерв перебирає роль; зупинений повертається резервом, тож власники
чергуються. Час - за годинником хоста, опитування `GET /v1/coordinator` кожні 50 мс:

- **від** моменту перед командою зупинки власника (`docker compose stop` | `kill`);
- **до** (1) появи в etcd ключа ролі з іншим власником і більшим `create_revision`; (2) реєстрації цього покоління
  на ресурсі (`handover_complete`) - лише після неї ресурс приймає записи нового власника.

| Зупинка | Що відбувається з орендою | До нового власника, с (мін / медіана / макс) | До реєстрації, с |
|---|---|---|---|
| `stop` (SIGTERM) | координатор відкликає оренду, ключ зникає одразу | 0,29 / 0,30 / 0,39 | 0,29 / 0,30 / 0,39 |
| `kill` (SIGKILL) | оренда спливає через TTL після останнього продовження | 4,38 / 4,70 / 4,82 | 4,38 / 4,70 / 4,82 |

Покоління за 10 раундів: 54 → 56 → … → 74, щоразу +2 (видалення ключа + створення). Після `kill` перехід
займає від 2/3 TTL (продовження кожні TTL/3) до TTL; у вимірах ≈ 4,4-4,8 с, з них ~0,3 с - сама команда
`docker compose kill`. Реєстрація на ресурсі додає ≤ 0,08 с: новий власник реєструється одразу після захоплення.

Свідчення: [takeover](DPC/results/lab6/takeover/summary.json).

### 7.37. Старий власник після паузи (DPC О6.2, О6.3)

**Команди:** `python DPC/experiments/lab6/stale_owner.py` (із захистом) і
`python DPC/experiments/lab6/stale_owner.py --mode unprotected` (без нього). Перевірка історії окремо:
`python DPC/experiments/lab6/history_check.py --role assigner --day wl-fenced`.

Початкові дані: тестовий день (`wl-fenced` / `wl-unprotected`), у черзі пацієнт P1. Параметри: TTL 5 с,
`WRITE_DELAY_MS=2000` - пауза між локальною перевіркою права й записом (розширює вікно, як `CS_GAP_MS` у О1.4).

1. A - власник (покоління g_A), B - резерв. Звільняється слот S; A вирішує «S → P1» (`assign.prepared`) і в цю
   мить `docker compose pause coordinator-a`.
2. Під час паузи в чергу стає терміновий пацієнт P0. Оренда A спливає, B бере роль (g_B), реєструє g_B і
   пропонує S пацієнтові P0.
3. `docker compose unpause coordinator-a`: A продовжує з того самого місця й надсилає «S → P1» з g_A.

| Режим | Пауза A | Покоління | Запис A | Стан дня | Перевірка історії |
|---|---|---|---|---|---|
| Із захистом (`wl-fenced`, роль `assigner`) | 6,0 с | g_A = 42, g_B = 44 | `409 STALE`, `current_generation = 44`; A віддав роль, далі не пише | S у P0, P1 чекає; `invariant_ok = true` | 6/6, код 0 |
| Без захисту (`wl-unprotected`, роль `assigner-unsafe`, `FENCING=off`) | 5,6 с | g_A = 48, g_B = 50 | `200 OK`, `fenced = false` | S запропоновано P0 і P1: `offered_entries = 2`, `offered_slots = 1`, `invariant_ok = false` | `no_stale_accepted_after_registration`, `one_patient_per_slot`, `invariant_ok` - FAIL, код 1 |

Очікувано й фактично: із захистом запис A з покоління 42 після реєстрації 44 відхилено в одній транзакції з
рядком історії; без захисту той самий запис прийнято - двоє пацієнтів отримали пропозицію того самого слоту.

Свідчення: [fenced](DPC/results/lab6/stale-owner-fenced/summary.json),
[unprotected](DPC/results/lab6/stale-owner-unprotected/summary.json).

### 7.38. Зміна схеми й повернення попередньої версії (Web О6.1)

**Команда:** `python web/experiments/lab6/upgrade_check.py`. Образи N (`v1`, коміт `0b90550`) збирає сам скрипт,
якщо їх немає. Стенд спершу повертається до схеми N (`reset_n.sql` - лише для досліду), далі - кроки 1-10 плану
з розділу 6.6 на живих сервісах `app-a`, `app-b`, `api` DPC. **Результат: 25/25.**

| Крок | Що перевірено | Результат |
|---|---|---|
| Розширення під N | 011-012 застосовано, N створює й читає записи | 201 / 200 |
| Змішаний стан (app-a = N+1) | N+1 пише тип; N+1 читає рядок N (тип за `slots`); N читає рядок N+1 | так |
| | `{visit_type}` за вимкненого прапорця: N+1 і N | однакові 422 з тими самими двома помилками |
| | Той самий `Idempotency-Key`: N, потім N+1 | той самий запис |
| Прапорець у змішаному стані | `flags enable` | відмова: 10 675 рядків без типу, писачі `app-b`, `api` версії 1 |
| Повернення N (до прапорця) | N створює й читає рядки N+1 | так |
| Заповнення | 10 676 рядків, 54 порції по 500; `--check` | без типу 0; тип відповідає `slots` |
| Прапорець | перевірку пройдено → увімкнено | огляд - 2 слоти; `{}` - консультація; `{slots: 2}` - огляд; невідповідність і невідомий тип - 422 |
| Повернення N після прапорця | N скасовує огляд, створений N+1; N пише рядок без типу | повернуто 2 слоти; рядок дозаповнено перед 013 |
| Скорочення 013 | база відхиляє огляд на 1 слот; N за межею | складений ключ спрацював; N - 500 на створенні |
| Down-скрипт 013 | N знову створює записи; дані не змінено | 201 |
| Кінцевий стан | усі писачі v2, 013, прапорець увімкнено; інваріант дня `dd-main` | так |

Свідчення: [upgrade](web/results/lab6/upgrade/summary.json). Вибір типу в браузері (Edge): за вимкненого
прапорця - кнопки «1 слот / 2 слоти» й тіло `{slots}`, за ввімкненого - «Консультація / Огляд», тіло
`{visit_type}`, огляд у «Моїх записах» - 4/4, [client](web/results/lab6/client/summary.json)
(`python web/experiments/lab6/client_visit_types.py`).

### 7.39. Сумісність версій (Web О6.2)

**Команда:** `python web/experiments/lab6/compat_check.py`. Стан: 013 застосовано, усі сервіси - N+1.
**Результат: 8/8.**

- [client-v1.json](web/docs/client-v1.json) - 16 збережених кроків клієнта N (вхід, каталог, запис 1 і 2 слоти,
  повтор із ключем, читання, `If-Match`, 409, 422, скасування) - 16/16 через nginx за вимкненого й увімкненого
  прапорця і 16/16 напряму на `app-a` і `app-b`.
- `GET /v1/visit-types`: N - 404 (клієнт N+1 лишає вибір слотів), N+1 - перелік і стан прапорця.
- `coverage.requested` схеми 1, записана в outbox так, як її пише N, - обробник N+1 завершив операцію, страхова
  отримала `visit_type: examination` (2 слоти).
- Подія схеми 2 - обробник N (`worker` на `v1`) завершив операцію, поле `visit_type` пропустив.
- Схема 3 - карантин `domain-events.dlq` (`unknown-schema:3`), операція лишилась `pending`, страхову не викликано.

Свідчення: [compat](web/results/lab6/compat/summary.json).

### 7.40. Готовність і коректне завершення (Web О6.3)

**Команда:** `python web/experiments/lab6/shutdown_check.py`. Час - від команди `docker compose stop`.
**Результат: 11/11.**

| Процес | Під час SIGTERM | Результат |
|---|---|---|
| `app-a` | довгий запит 4,5 с напряму + потік запитів через nginx | `/ready` 503 через 0,33 с; `/health` ще 200; слухача закрито на 2,35 с; довгий запит - 200 (`draining: true`); через nginx 185 запитів (54 на app-a, 131 на app-b) - 0 помилок; журнал draining → stop_accepting → inflight_done (1 запит) → app.stopped |
| `worker` | перевірка поліса `running` | подію доведено й підтверджено, потім вихід (4,9 с); після запуску повтору немає |
| `worker`, `WORKER_DRAIN_S=0.2` | те саме | `worker.drain_timeout`; подія без підтвердження прийшла знову; той самий ключ страхової - 1 ефект |
| `gateway-a` | 10 відкритих з'єднань | `/ready` 503 через 0,33 с; рукостискання напряму - 503, через nginx - на gateway-b; 10 закриттів 1012 по 2 на 0,34 / 1,34 / 2,34 / 3,34 / 4,34 с |
| `publisher` | 72 неопубліковані події | `publisher.drained` між порціями; решту надіслано після запуску |

Свідчення: [shutdown](web/results/lab6/shutdown/summary.json).

### 7.41. Поступове оновлення під навантаженням (Web О6.4)

**Команда:** `python web/experiments/lab6/rolling_check.py`. Два проходи: **оновлення** N → N+1 (перед ним стенд
повернуто до межі: down 013, усі сервіси v1; після - дозаповнення й знову 013) і **повторне розгортання** N+1 → N+1.
Порядок: `app-a`, `app-b`, `worker`, `publisher`, `gateway-a`, `gateway-b`; наступний - після `/ready` попереднього.

**Навантаження** через nginx (`:8080`), 8 потоків без пауз: дні лікаря → `POST /v1/bookings` (`{slots: 1}` - тіло
клієнта N, чинне для обох версій) → `GET` запису → скасування; потік перевірок поліса раз на 3 с; 4 клієнти
сповіщень через nginx (`/v1/ws`), генератор - 1 сповіщення на клієнта раз на ~1 с.

**Правило лічби:** кожен HTTP-запит - один раз, повторів у клієнті немає. Технічна помилка - немає відповіді
(з'єднання, тайм-аут) або статус ≥ 500. Відмови за правилом (409 - уже є запис до лікаря цього дня, 422, 429) - окремо.
Межа - ≤ 0,5 % технічних помилок.

| Прохід | Запитів | Тривалість, с | Технічних помилок | Відмов за правилом | app-a / app-b |
|---|---|---|---|---|---|
| Оновлення v1 → v2 | 10 568 | 49,5 | 0 (0 %) | 4 (409) | 5273 / 5295 |
| Повторне розгортання v2 → v2 | 13 138 | 61,8 | 0 (0 %) | 10 (409) | 6554 / 6584 |

Заміна одного сервісу - 1,1-10,4 с (шлюз довший: 5 с закриття порціями). Перевірки поліса: 12 і 10 операцій -
усі завершені, жоден ключ страхової не має більше одного ефекту. Сповіщення: 6 закриттів 1012 за прохід; кожен
з 4 клієнтів перепідключився 1-2 рази й отримав усі позиції по порядку (10 і 13) без пропусків; один повтор
відкинуто за позицією. Інваріант дня `dd-main` - виконано.

Свідчення: [rolling](web/results/lab6/rolling/summary.json).

## 8. Межі гарантій і керовані відмови

### 8.1. Web

- Утримання стає `expired` фоновою задачею з затримкою до `EXPIRY_S` (15 с); у цьому проміжку запуск перевірки
  вже відхиляється (`hold-expired`), але слоти ще зайняті.
- **ЛР4.** Outbox дає «не менше одного разу»: дублікати подій можливі, їх відсіює `processed_event`. Позначки не
  прибираються, тож повтор із карантину безпечний у будь-який момент.
- **ЛР4.** Якщо страхова погодила покриття, а утримання тим часом сплило або запис скасовано, операція `failed`, а
  резервування у страховій лишається (`result.coverage_id`). Скасування в симулятора немає - потрібна була б компенсація.
- **ЛР4.** Обробник один і працює послідовно: перевірки йдуть одна за одною (~1-6 с кожна); повтори з паузою
  (до ~70 с на подію) затримують інші події того самого розділу.
- **ЛР4.** Карантин не має сповіщення про непорожню чергу; розбір і `replay` запускаються вручну.
- **ЛР4.** Пам'ять симулятора про ключі - у файлі на томі; після `docker compose down -v` повтор старої операції
  створив би новий ефект.
- **ЛР4.** Досліджено падіння публікатора й обробника; відмову брокера чи бази під час обробки - ні (процеси
  перепідключаються, подія лишається неопублікованою або непідтвердженою).
- **ЛР5.** Доставка каналом - «найкраща спроба»: запис у сокет не доводить отримання. Гарантію «без пропусків»
  дає стрічка в базі разом із протоколом межі; закриття 1013 чи розрив нічого не видаляють.
- **ЛР5.** Кожен шлюз читає всі сповіщення (без адресної маршрутизації Д5.1): з ростом кількості шлюзів кожен
  читатиме чужі повідомлення.
- **ЛР5.** Вихід доходить до шлюзів через outbox і публікатор - зазвичай за десятки мілісекунд. Поки публікатор
  недоступний, з'єднання завершеної сесії лишаються відкритими, але й нових сповіщень не отримують: ті йдуть тим
  самим шляхом і розділом (ключ - id користувача). Порядок публікації - за часом початку транзакції, тож сповіщення,
  транзакцію якого почато до виходу, а зафіксовано після, може дійти раніше за `session.revoked`.
  Строк сесії закриває з'єднання незалежно від цього.
- **ЛР5.** Сповіщення приходять тільки тим, у кого є обліковий запис сайту; пацієнти лише кол-центру їх не мають.
- **ЛР5.** Досліджено зупинку шлюзу, розрив, повільного й мовчазного клієнта; відмову брокера під час доставки - ні
  (клієнт дочитає з історії після повторного підключення, але живих сповіщень до відновлення читача не буде).
- **ЛР6.** Перевірку перед прапорцем роблять лише `flags enable` і досліди: прямий `UPDATE feature_flag` її оминає.
  Список писачів (`FLAG_WRITERS`) задано вручну: новий писач, якого в ньому немає, перевірку не зупинить.
- **ЛР6.** Версія N - лише коміт `0b90550` та його образи; повернення через кілька кроків (N-1) не перевірялося.
- **ЛР6.** Після скорочення (013) повернення N можливе лише з down-скриптом; повернення клієнта N браузер робить
  сам (кеш сторінки), окремого механізму немає.
- **ЛР6.** Коректне завершення діє лише для `docker compose stop` (SIGTERM). Після SIGKILL або `stop_grace_period`
  (30 с) розпочаті запити обриваються; правильність тоді тримають ключ ідемпотентності й повторна доставка подій.
- **ЛР6.** nginx не повторює запит, уже надісланий екземпляру, який завершується (так за замовчуванням і для POST):
  такий запит екземпляр має встигнути завершити (`SHUTDOWN_TIMEOUT_S`). Довший запит (> 20 с) завершиться 5xx.
- **ЛР6.** Поступове оновлення перевірено на одній машині, без зміни схеми під час проходу й без `api` DPC у ньому;
  клієнти сповіщень у досліді - програмні, не браузер.
- Інваріант перевірено для 20 запитів на 1 слот і 100 запитів на 50 слотів, на одній машині.
- Ідемпотентність діє 24 години; пізніший повтор виконає операцію знову.
- `Idempotency-Key` стосується лише створення запису. Зміну захищає `If-Match`, скасування - стан запису.
- Якщо Redis недоступний, ліміт частоти й обмеження спроб входу не діють. На правильність це не впливає, але підбір
  пароля тоді стримує лише вартість bcrypt.
- Обмеження спроб дає змогу заблокувати вхід за чужим логіном на час вікна, але лише з кількох адрес (50 спроб).
- Адресу клієнта визначає nginx. Прямі порти `8001` і `8002` потрібні для дослідів; назовні їх відкривати не слід.
- Після одночасного перезапуску контейнерів nginx кілька секунд може звертатися за старою адресою, яку Docker уже віддав
  іншому сервісу. Далі адреси оновлюються самі.
- З'єднання тут без TLS: токен і пароль захищені лише в межах локальної машини.
- Реєстрація не обмежена за частотою й повідомляє, що логін зайнято.
- Якщо бюджет запиту вичерпано саме під час `COMMIT`, відповідь 503 не означає, що запису немає. Повтор із тим самим
  `Idempotency-Key` повертає справжній результат.

### 8.2. DPC

- Черга й незавершені задачі живуть у пам'яті `api`. Після його аварії запити в черзі лишаються незавершеними.
- Задачі Ray після аварії `api` доробляються й публікують ефекти, але облік часу втрачається.
- Якщо всі спроби задачі загинули після публікації ефекту, рішення вже записано; якщо до неї - запит `failed`.
- Перевірено відмову одного виконавця за раз. Відмова цілого вузла або `ray-head` не досліджувалась.
- Розрахунок ЛР2 виконується в процесах `api`, по одному за раз; асинхронні завдання зникають після перезапуску.
- Прискорення виміряно на одній машині (6 ядер) у Docker Desktop і не переноситься на інше залізо.
- Звіт ЛР4 відновлюється після втрати одного виконавця за раз. Втрату координатора (`spark-runner`) Spark не
  переживає: задача завершується з `failed`, а опублікованим лишається попередній звіт.
- Стан запусків звіту живе в пам'яті `spark-runner`; після його перезапуску `GET` показує лише опублікований звіт.
- Перекіс досліджено на 10⁷ рядках і 4 ядрах; на 1-2 ГБ і більшому кластері виграш AQE й солі буде іншим.
- Еталон рахує один процес Python: на 10⁷ рядках - 21 с, на значно більших наборах він стане вузьким місцем.
- **Потік ЛР5.** «Рівно один раз» у результаті тримається на трьох частинах: offsets і стан у checkpoint, повторне
  читання діапазону з Kafka і приймач з обліком `batch_id` + upsert. Видалення checkpoint - це новий прохід із
  початку топіка, а не відновлення. Перевірено керовану відмову між `COMMIT` бази й `commits/<batch>` і
  `docker compose kill` посеред потоку, по одній за раз. Втрату виконавця під час потоку, відмову брокера чи бази
  не досліджували.
- Дублікат відкидається лише в межах watermark (≈ 10 хв часу подій). Повтор, що прийде пізніше, буде
  враховано як нова подія.
- Подія, яка прийшла після закриття її вікна, відкидається мовчки. Її видно лише в лічильнику
  `dropped_by_watermark` (`stream_progress`), у результат вона не потрапляє. Перед агрегуванням стоїть усунення
  дублів, а воно відкидає рядок уже тоді, коли час події ≤ watermark (дослід 7.34).
- Watermark - максимум за всіма партиціями, тому топік має одну партицію. З кількома партиціями й нерівномірним
  подаванням події партиції, що відстає, можуть стати запізнілими.
- `GET /v1/panel/batch` читає весь топік у пам'ять `api` (межа `PANEL_BATCH_MAX` = 10⁶ повідомлень).
- Прогрес мікропакета (`stream_progress`) пише асинхронний слухач. Після `kill` запис останнього пакета може
  загубитися, хоча пакет зафіксовано. Облік `stream_batch` пишеться транзакцією приймача й не губиться.
- Задача не стартує, якщо checkpoint зник, а в базі вже є записані пакети цього запиту: новий checkpoint почав би
  `batch_id` з 0, і облік прийняв би нові пакети за повтори. Топіки Kafka DPC лежать у томі `kafka-data` і
  переживають перестворення брокера разом із checkpoint у томі `data`.

- **Роль ЛР6.** Перевірка покоління не закриває проміжок між захопленням ролі в etcd і реєстрацією покоління на
  ресурсі: запис старого власника, що прийде в цей проміжок, буде прийнято (ресурс ще не знає нового покоління).
  Тому передача вважається завершеною лише після реєстрації (`handover_complete`); у вимірах проміжок ≤ 0,08 с.
- Ресурс довіряє переданому поколінню: автентифікація - лише спільний токен API. Клієнт із токеном може назвати
  велике покоління й заблокувати власника (у справжній системі покоління мав би підписувати сервіс координації).
- etcd - один вузол: його відмова зупиняє передачу ролі (чинний власник пише, доки не спливе локальна оцінка
  оренди). Кластер etcd, розділення мережі й відмову цілої машини (Д6.4) не досліджували.
- Порядок записів одного покоління не перевіряється: два повтори одного рішення з різними `operation_id`
  обидва будуть прийняті. Для порядку потрібен був би номер операції або умова на версію слоту.
- TTL 5 с: пауза власника, довша за TTL, - втрата ролі, коротша - ні. Аварія власника затримує розподіл до 5 с.
- Пропозиція не резервує слот: скасування повертає місткість дню, і сайт може зайняти її раніше за пацієнта з
  черги. Перебронювання неможливе - запис і далі йде через `take_slots()`, - але пропозиція тоді застаріває.
  Розподільник пропонує слоти лише днів, що ще мають вільну місткість.

### 8.3. Спільна частина

Спільний дослід охоплює 25 одночасних запитів і не охоплює відмов бази чи мережі.

### 8.4. Керовані відмови

| Відмова | Місце | Дослід |
|---|---|---|
| `after_commit_before_response` | Web: після `COMMIT`, до відповіді | 7.4 |
| `after_effect_before_ack` | DPC: після відповіді приймача, до завершення задачі | 7.15 |
| `publisher_before_send` | Web: публікатор узяв порцію outbox (транзакцію відкрито), до надсилання в Kafka | 7.27 |
| `after_external_before_commit` | Web: обробник отримав відповідь страхової, до транзакції результату | 7.27 |
| Втрата виконавця Spark | DPC: процес виконавця на `spark-worker-1` під час звіту; запис - `ExecutorRemoved` у журналі подій Spark | 7.25 |
| `stream_after_sink_before_commit` | DPC: потокова задача записала вікна мікропакета в базу (`COMMIT`), але Spark ще не записав `commits/<batch>`; Docker перезапускає контейнер, пакет повторюється з тим самим `batch_id` (`replays` у `stream_batch`) | 7.35 |
| Завершення потокової задачі | DPC: `docker compose kill stream` посеред потоку; відновлення - `docker compose up -d stream` з тим самим `STREAM_QUERY` (той самий checkpoint) | 7.35 |
| Пауза координатора довше TTL | DPC: `docker compose pause coordinator-a` після `assign.prepared`; новий власник реєструє покоління; запис - `role.lost` і `assign.result` зі `STALE` у журналі A, рядок `STALE` в `coord_history`; відновлення - `docker compose unpause coordinator-a` | 7.37 |
| Зупинка власника ролі | DPC: `docker compose stop` або `kill coordinator-a`; запис - `role.acquired` і `generation.registered` у журналі резерву; відновлення - `docker compose up -d coordinator-a` (повертається резервом) | 7.36 |
| Зупинка шлюзу | Web: `docker compose stop gateway-a` під відкритими з'єднаннями; запис - `gateway.stopped`, у клієнта закриття 1012; відновлення - `docker compose start gateway-a` | 7.30, 7.32 |
| SIGTERM під час довгого запиту | Web: `GET /debug/sleep?seconds=4.5` (лише `FAULTS=on`) на `app-a`, потім `docker compose stop app-a`; запис - `process.draining`, `process.stop_accepting`, `process.inflight_done`; відновлення - `docker compose up -d app-a` | 7.40 |
| SIGTERM під час обробки події | Web: `docker compose stop worker`, поки операція `running` (обробник чекає страхову); з `WORKER_DRAIN_S=0.2` - подія не встигає; запис - `worker.draining`, `worker.drained` або `worker.drain_timeout`; подія без підтвердження доставляється знову | 7.40 |
| Повернення версії N | Web: `APP_TAG=v1 docker compose up -d --no-deps app-a`; після 013 - разом із down-скриптом | 7.38 |

Приклад увімкнення (скрипти дослідів роблять це самі):

```bash
docker compose exec app-a touch /faults/after_commit_before_response
docker compose exec publisher touch /faults/publisher_before_send
docker compose exec worker touch /faults/after_external_before_commit
docker compose exec api touch /faults/stream_after_sink_before_commit   # том dpc-faults спільний зі stream
```

Спрацювання видно в журналі як `fault.hit`. Один файл - одна відмова.

Відмова виконавця Spark - окрема дія, а не прапорець: процес JVM завершується ззовні.

```bash
docker compose exec spark-worker-1 pkill -9 -f CoarseGrainedExecutorBackend
```

Відновлювати нічого не треба: worker сам запускає новий виконавець для того самого застосунку.

## 9. Внесок учасників

| Учасник | Реалізовані пункти й виконані досліди |
|---|---|
| Шабалов | Web ЛР1, Web ЛР2, Web ЛР3, Web ЛР4, Web ЛР5, Web ЛР6, DPC ЛР1, DPC ЛР2, DPC ЛР3, DPC ЛР4, DPC ЛР5, DPC ЛР6 |

