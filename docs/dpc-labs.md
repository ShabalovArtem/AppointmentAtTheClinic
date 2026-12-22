# DPC: лабораторні роботи й досліди

**Ядро** – обов'язковий мінімум. Число 7.N у стовпці «Перевірка» – номер досліду зі списку під таблицею.
Спільні умови: Intel Core i5-12400F (6 ядер), Docker Desktop на WSL2, демодані з міграцій. Команди виконуються з кореня
проєкту; числа взято з `summary.json` за посиланнями.

## ЛР1. Сервіс із чергою та модель виконання

| Пункт | Де реалізовано | Перевірка |
|---|---|---|
| О1.1–О1.3. Приймання, черга, пул (Ядро) | [booking.py](../DPC/api/app/booking.py): `asyncio.Queue(maxsize=50)`, 4 обробники; повна черга – `429` до запису в базу | 7.9 |
| О1.4. Спільний ресурс (Ядро) | `_book_locked`: поліс поза транзакцією, слоти й запис усередині | 7.10: 20 із 20 |
| О1.5. Час і метрики | `Timing`, `/metrics`: чотири моменти за монотонним годинником | 7.9: p95 `/health` 3,79 мс |
| Д1.1. Дві моделі виконання | `WORKER_MODEL=asyncio \| threads` (`EXECUTION=local`): корутини або потоки ОС – [thread_workers.py](../DPC/api/app/thread_workers.py) | 7.44 |
| Д1.2. Закон Літтла | [littles_law.py](../DPC/experiments/lab1/littles_law.py): L – з `/metrics`, W – з позначок часу | 7.45: розбіжність ≤ 0,3 %, крім майже порожньої черги |
| Д1.3. Власна черга | [boundedqueue.py](../DPC/api/app/boundedqueue.py): м'ютекс і дві умовні змінні; її використовує `WORKER_MODEL=threads` | 7.46: 10/10 |
| Д1.4. Коректне завершення | [serve.py](../DPC/api/app/serve.py): SIGTERM → нові запити `503`, черга доробляється, лише потім закривається слухач | 7.47: 12/12 |

**Досліди**

| № | Дослід | Команда | Результат |
|---|---|---|---|
| 7.9 | Заповнена черга (О1.1–О1.3, О1.5) | `python DPC/experiments/lab1/queue_full.py --clients 16 --seconds 30` (`EXECUTION=local`) | 10 265 запитів: 288 × 202, 9 977 × 429; черга ≤ 50; `/health` p95 3,79 мс – `DPC/results/lab1/queue-full/` |
| 7.10 | Гонка за слоти (О1.4) | `python DPC/experiments/lab1/race.py --doctor-day race-locked` (після `reset.sql`) | 40 запитів на 20 слотів: `locked` – 20; `unprotected`, пауза 50 мс – 32 – `DPC/results/lab1/race-*/` |
| 7.44 | Дві моделі виконання (Д1.1) | `python DPC/experiments/lab1/models.py --workers 4,64` | Таблиця під списком – [models](../DPC/results/lab1/models/summary.json) |
| 7.45 | Закон Літтла (Д1.2) | `python DPC/experiments/lab1/littles_law.py --rates 4,7,14` (`EXECUTION=local`) | Система: L = 2,08 / 7,78 / 41,6; λW = 2,09 / 7,79 / 41,6; за 14 запитів/с λ – лише прийняті 7,5 – [littles-law](../DPC/results/lab1/littles-law/summary.json) |
| 7.46 | Власна черга (Д1.3) | `python DPC/experiments/lab1/queue_check.py` (без Docker) | 160 000 елементів, 8 × 8 потоків: втрат і повторів 0; очікування без витрат процесора – [own-queue](../DPC/results/lab1/own-queue/summary.json) |
| 7.47 | Завершення після SIGTERM (Д1.4) | `python DPC/experiments/lab1/shutdown_check.py` | 12/12 для обох моделей: 40 прийнятих – 40 `done`, нові – `503`, код виходу 0 – [shutdown](../DPC/results/lab1/shutdown/summary.json) |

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

## ЛР2. Паралельний чисельний розрахунок

| Пункт | Де реалізовано | Перевірка |
|---|---|---|
| О2.1. Паралельне інтегрування (Ядро) | [compute.py](../DPC/api/app/compute.py), [integrate.py](../DPC/api/app/integrate.py): p суцільних діапазонів сітки, 1/2/4 процеси | 7.11: похибка ≤ 10⁻¹² |
| Д2.1. Інший метод: Монте-Карло | `POST /v1/overbooking`, [montecarlo.py](../DPC/api/app/montecarlo.py): неявки для вибору овербукінгу, еталон – біноміальна формула; зерно – за блоком вибірок, а не процесом | 7.50: усі k у межах 4σ; похибка ∝ 1/√n проти 1/n² в інтегрування |
| О2.2, Д2.2, Д2.4. Точність, Річардсон, порядок сумування | `method_error_bound`, `richardson`, `order=naive \| pairwise \| kahan` | 7.11 |
| О2.3. Прискорення (Ядро) | Поле `timing` у відповіді | 7.12: 3,04 на 4 процесах |
| О2.4. Спільна сума (Ядро) | `mode=none \| lock \| local` | 7.13: без блокування втрачено 1,3–1,4 % |
| Д2.3. Динамічний і статичний розподіл | `schedule=static \| dynamic`, `skew`: `run_part_dynamic` у [integrate.py](../DPC/api/app/integrate.py) – порції зі спільного лічильника | 7.51: за перекосу динамічний у 2,1 раза швидший |
| Д2.5–Д2.6. Гістограма, скасування | `GET /v1/histogram`, `DELETE /v1/compute/{id}` | 7.14 |

**Досліди**

| № | Дослід | Команда | Результат |
|---|---|---|---|
| 7.11 | Правильність і точність (О2.1, О2.2, Д2.2, Д2.4) | `python DPC/experiments/lab2/correctness.py`; `accuracy.py` | Похибка ≤ 10⁻¹²; e(n)/e(2n) = 4,0 і 16,0 (Сімпсон); `kahan`/`pairwise` – 0 проти 2,5·10⁻¹⁴ – [correctness](../DPC/results/lab2/correctness/summary.json), [accuracy](../DPC/results/lab2/accuracy/summary.json) |
| 7.12 | Прискорення (О2.3) | `python DPC/experiments/lab2/speedup.py` | Таблиця під списком – `DPC/results/lab2/speedup*/`, профіль `DPC/results/lab2/profile/` |
| 7.13 | Спільна сума (О2.4) | `python DPC/experiments/lab2/shared_sum.py` | `none` – похибка 1,3–1,4 %; `lock`, `local` – 3·10⁻¹⁴ – [shared-sum](../DPC/results/lab2/shared-sum/summary.json) |
| 7.14 | Гістограма й скасування (Д2.5, Д2.6) | `python DPC/experiments/lab2/extras.py` | Гістограма = послідовній, 2,34 → 0,75 с; зупинка за 0,009 с – [extras](../DPC/results/lab2/extras/summary.json) |
| 7.50 | Монте-Карло неявок (Д2.1) | `python DPC/experiments/lab2/montecarlo.py` | 24 слоти, 15 % неявок: рекомендовано 25 записів (ризик 1,7 %); 1/2/4 процеси – однакові оцінки – [montecarlo](../DPC/results/lab2/montecarlo/summary.json) |
| 7.51 | Динамічний розподіл (Д2.3) | `python DPC/experiments/lab2/schedule.py` | Таблиця під списком – [schedule](../DPC/results/lab2/schedule/summary.json) |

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

## ЛР3. Розподілена обробка в Ray і відновлення

| Пункт | Де реалізовано | Перевірка |
|---|---|---|
| О3.1. Задачі Ray (Ядро) | [ray_tasks.py](../DPC/api/app/ray_tasks.py): `max_retries=3`, задача лише публікує ефект | 7.15 |
| О3.2, Д3.4. Межа задач, повільний приймач | `_ray_dispatcher`: `ray.wait`, `IN_FLIGHT_LIMIT`; `RECEIVER_DELAY_MS` | 7.17: не більше 8 задач |
| Д3.1. Актори проти задач | `RAY_MODE=tasks \| actors`: `RequestProcessor` у [ray_tasks.py](../DPC/api/app/ray_tasks.py) – пул IN_FLIGHT_LIMIT акторів із постійним з'єднанням; `max_restarts`, `max_task_retries` | 7.52: однакова пропускна здатність; після відмови актор перезапущено, ефект один |
| Д3.2. ЛР2 через Ray на вузлах | `backend=ray`: [ray_compute.py](../DPC/api/app/ray_compute.py), задачі SPREAD, лише `mode=local` | 7.53: 4 частини на 4 вузлах, прискорення 3,8 |
| Д3.3. Ідемпотентність API | Заголовок `Idempotency-Key`: ключ і відбиток тіла в `dpc_idempotency` ([016](../migrations/016_dpc_idempotency.sql)) тією самою транзакцією, що й запит – `_persist` у [booking.py](../DPC/api/app/booking.py) | 7.54: 4/4 |
| О3.3. Атомарний приймач (Ядро) | [receiver.py](../DPC/api/app/receiver.py), [004_effects.sql](../migrations/004_effects.sql) | 7.16: 3/3 |
| О3.4. Відмова після ефекту (Ядро) | `after_effect_before_ack` | 7.15: ефект один |

**Досліди**

| № | Дослід | Команда | Результат |
|---|---|---|---|
| 7.15 | Відмова після ефекту (О3.1, О3.4) | `python DPC/experiments/lab3/fault.py` | 2 доставки – 1 запис; 30 запитів на 20 слотів – 20 `done` – [fault](../DPC/results/lab3/fault/summary.json) |
| 7.16 | Атомарний приймач (О3.3) | `python DPC/experiments/lab3/receiver_check.py` | 3/3: 12 одночасних доставок – 1 запис – [receiver](../DPC/results/lab3/receiver/summary.json) |
| 7.17 | Зворотний тиск (О3.2, Д3.4) | `python DPC/experiments/lab3/backpressure.py --delays 200,1000` | Незавершених ≤ 8; приймач 1000 мс – 5,1 запиту/с, 96,9 % × 429 – [backpressure](../DPC/results/lab3/backpressure/summary.json) |
| 7.52 | Актори й задачі Ray (Д3.1) | `python DPC/experiments/lab3/actors_vs_tasks.py` | Задачі 14,3 / актори 15,1 запиту/с, p95 4,3 / 4,1 с; відмова: 2 доставки, 1 бронювання в обох – [actors-vs-tasks](../DPC/results/lab3/actors-vs-tasks/summary.json) |
| 7.53 | ЛР2 через Ray (Д3.2) | `python DPC/experiments/lab3/ray_compute.py` | Таблиця під списком – [ray-compute](../DPC/results/lab3/ray-compute/summary.json) |
| 7.54 | Ідемпотентність API кол-центру (Д3.3) | `python DPC/experiments/lab3/idempotency_check.py` | 4/4: повтор – 202 з тим самим `id` і `Idempotent-Replayed: true`; інше тіло – 409; 20 одночасних – 1 запит, слот зайнято один раз – [idempotency](../DPC/results/lab3/idempotency/summary.json) |

**7.53. ЛР2 на вузлах Ray.** n = 4·10⁷, медіана з 3 вимірів.

| Частин | Ray, с | Прискорення | Вузлів | Процеси одного контейнера, с | Прискорення |
|---|---|---|---|---|---|
| 1 | 6,78 | 1,00 | 1 | 6,41 | 1,00 |
| 2 | 3,21 | 2,11 | 2 | 3,76 | 1,71 |
| 4 | 1,77 | 3,84 | 4 | 2,39 | 2,69 |
| 6 | 1,39 | 4,88 | 4 | 2,02 | 3,17 |

Перший виклик p = 1 має 0,7 с накладних витрат (запуск процесу-виконавця Ray), далі – соті частки секунди. Вузли не
мають спільної пам'яті, тому підтримується лише `mode=local`.

## ЛР4. Пакетний звіт у Spark

| Пункт | Де реалізовано | Перевірка |
|---|---|---|
| О4.1. Дані | [clinic.spec.json](../DPC/tools/generator/clinic.spec.json), [dataset.py](../DPC/tools/generator/dataset.py): гарячий ключ `doc-1` – 35 % | 7.22: 10⁵ і 10⁷ рядків, побайтово відтворюються |
| О4.2. Звіт через API (Ядро) | [report.py](../DPC/spark/jobs/report.py), [reports.py](../DPC/api/app/reports.py) | 7.23: 5/5 |
| О4.3. Незалежний еталон (Ядро) | [reference.py](../DPC/spark/jobs/reference.py): pyarrow + словники Python | 7.23: 0 розбіжностей |
| О4.4, Д4.1, Д4.2. План, перекіс, broadcast | `skew=aqe \| salt`, `join=broadcast \| shuffle` | 7.24: найбільша частина 3,63 → 0,95 млн |
| О4.5. Втрата виконавця | Відновлення засобами Spark | 7.25: 3/3, звіт = еталону |
| Д4.4. Вплив одного фактора | [partitions.py](../DPC/experiments/lab4/partitions.py): кількість частин від 4 до 1024 | 7.63 |
| Д4.3. Атомарна публікація | `runs/<run>/` + `os.replace` вказівника `CURRENT` | 7.23: часткових читань 0 |

AQE ділить перекошену частину лише з `forceOptimizeSkewedJoin`. Групування використовує розподіл з'єднання, і без
примусу AQE не додає `Exchange`.

**Досліди**

| № | Дослід | Команда | Результат |
|---|---|---|---|
| 7.22 | Набори Parquet (О4.1) | `python DPC/experiments/lab4/data_check.py` | `small` 10⁵ / `big` 10⁷ рядків, частка `doc-1` 0,351 / 0,350, SHA-256 збігаються – [dataset](../DPC/results/lab4/dataset/summary.json) |
| 7.23 | Звіт, еталон, публікація (О4.2, О4.3, Д4.2, Д4.3) | `python DPC/experiments/lab4/report_check.py` | 5/5: 1 400 груп = еталону; 29 читань під час оновлення – часткових 0 – [report](../DPC/results/lab4/report/summary.json) |
| 7.24 | План і перекіс (О4.4, Д4.1, Д4.2) | `python DPC/experiments/lab4/skew.py --rounds 3` | Таблиця під списком; плани `DPC/results/lab4/skew/plan-*.txt` – [skew](../DPC/results/lab4/skew/summary.json) |
| 7.25 | Втрата виконавця (О4.5) | `python DPC/experiments/lab4/executor_loss.py` | Відмова в трьох фазах: звіт `done`, = еталону; `ExecutorLostFailure`, `FetchFailed`, стадії повторено – [executor-loss](../DPC/results/lab4/executor-loss/summary.json) |
| 7.63 | Кількість частин (Д4.4) | `python DPC/experiments/lab4/partitions.py` | Вимірювання без об'єднання частин ще не завершено. З об'єднанням (AQE) 64–1024 частини зводяться до 10–12 задач, і час майже не змінюється: 9,2–10,3 с – [with-coalesce](../DPC/results/lab4/partitions/with-coalesce.json) |

**7.24. Перекіс.** Набір `big`, 64 частини, медіана з 3 раундів.

| Варіант | Звіт, с | Стадія з'єднання, с | Записів у задачі: медіана / максимум | = еталону |
|---|---|---|---|---|
| `base` (shuffle) | 7,94 | 4,09 | 587 135 / 3 628 697 | 3/3 |
| `aqe` | 6,42 | 2,69 | 588 069 / 952 615 | 3/3 |
| `salt` (8 солей) | 7,29 | 3,15 | 432 608 / 997 935 | 3/3 |
| `broadcast` | 4,66 | – | – | 3/3 |

AQE вирівняв частини найкраще. Broadcast найшвидший, бо довідник на 200 рядків розсилається виконавцям і історія не
перетасовується.

## ЛР5. Потокова обробка, запізнення й відновлення

| Пункт | Де реалізовано | Перевірка |
|---|---|---|
| О5.1. Сценарії й дублікати | [arrivals.spec.json](../DPC/tools/generator/arrivals.spec.json) (`normal`, `duplicates`, `late`), `dropDuplicatesWithinWatermark` | 7.33: 5/5 |
| О5.2. Вікна за часом події (Ядро) | [stream.py](../DPC/spark/jobs/stream.py): режим append – лише фіналізовані вікна; [panel.py](../DPC/api/app/panel.py) | 7.33: 160 вікон |
| О5.3. Допустиме запізнення | `WATERMARK_MINUTES`, [lateness.py](../DPC/experiments/lab5/lateness.py) | 7.34 |
| О5.4. Відновлення (Ядро) | `write_batch`: облік `(query, batch_id)` + upsert в одній транзакції | 7.35: повтор пакета розпізнано |
| О5.5. Пакетний розрахунок (Ядро) | [arrivals_batch.py](../DPC/api/app/arrivals_batch.py): весь топік без Spark | 7.33, 7.35: панель = пакету |
| Д5.1. Другий профіль вікна | `STREAM_PROFILE=sliding`: 30 хв із кроком 10 хв | 7.64: 4/4 |
| Д5.2. Власний стан із тайм-аутом | `STREAM_PROFILE=session`: [sessions.py](../DPC/spark/jobs/sessions.py), `applyInPandasWithState`; `GET /v1/panel/sessions` | 7.65: 4/4 |

Топік має одну партицію, бо watermark Spark – максимум за партиціями. З кількома партиціями події тієї, що відстає,
ставали запізнілими.

**Досліди**

| № | Дослід | Команда | Результат |
|---|---|---|---|
| 7.33 | Вікна, дублікати, пакет (О5.1, О5.2, О5.5) | `python DPC/experiments/lab5/stream_check.py` | 5/5: 160 вікон = пакету; без усунення дублів +130 прибуттів – [stream](../DPC/results/lab5/stream/summary.json) |
| 7.34 | Допустиме запізнення (О5.3) | `python DPC/experiments/lab5/lateness.py` | Δ = 2 хв: відкинуто 3 з 5 запізнілих, результат за 2,9 с; Δ = 10: 1 з 5, за 7,3 с – [lateness](../DPC/results/lab5/lateness/summary.json) |
| 7.35 | Відновлення з checkpoint (О5.4) | `python DPC/experiments/lab5/recovery.py` | Пакет 1 повторено (`replays = 1`), результат = без відмови; `naive` подвоїв 8 вікон – [recovery](../DPC/results/lab5/recovery/summary.json) |
| 7.64 | Ковзне вікно (Д5.1) | `python DPC/experiments/lab5/sliding_check.py` | 1 242 події: 162 фіксовані й 495 ковзних вікон, кожна подія – у трьох. Сплеск на межі 11:00 бачить лише ковзне – [sliding](../DPC/results/lab5/sliding/summary.json) |
| 7.65 | Сеанси з тайм-аутом (Д5.2) | `python DPC/experiments/lab5/session_check.py` | 43 сеанси = розрахунку без Spark; запізніла подія злила два сеанси після `kill`; наприкінці в стані 1 ключ – [session](../DPC/results/lab5/session/summary.json) |

## ЛР6. Координація виконавців

| Пункт | Де реалізовано | Перевірка |
|---|---|---|
| О6.1. Роль через оренду (Ядро) | [role.py](../DPC/coordinator/role.py), [main.py](../DPC/coordinator/main.py): CAS на `version = 0`, TTL 5 с, продовження кожні TTL/3 | 7.36: 3/3 |
| О6.2. Перевірка покоління (Ядро) | [coordination.py](../DPC/api/app/coordination.py), [waitlist.py](../DPC/api/app/waitlist.py): рядок ролі `FOR UPDATE` / `FOR SHARE`, дедуплікація `(покоління, operation_id)` | 7.37 |
| О6.3. Старий власник, історія | `GET /v1/history`, [history_check.py](../DPC/experiments/lab6/history_check.py) | 7.37: 6/6 |
| Д6.1. Лінеаризовність регістра | [linearize.py](../DPC/experiments/lab6/linearize.py): пошук Вінга–Гонга з відсіканням Лоу, операції без відповіді – «невідомо» | 7.66: 4/4 |
| Д6.2. Годинники Лемпорта | [clock.py](../DPC/coordinator/clock.py), заголовок `Lamport-Time`, `coord_clock` ([018](../migrations/018_dpc_profiles_lamport.sql)) | 7.67: 5/5 |
| Д6.3. Архітектурне рішення | [ADR-001](../DPC/docs/adr-001-role-lease-and-fencing.md): роль за відмови цілого вузла | 7.68 |
| Д6.4. Кілька вузлів | Docker Swarm: [stack.yaml](../DPC/configs/swarm/stack.yaml), [опис](../DPC/configs/swarm/README.md) | 7.68: дослід ще не завершено |

Ресурс відповідає `OK` / `REPLAY` (200), `STALE` / `UNREGISTERED` / `CONFLICT` (409). Відмови пишуться в
`coord_history` тією самою транзакцією. Координатор, що отримав `STALE`, віддає роль.

**Досліди**

| № | Дослід | Команда | Результат |
|---|---|---|---|
| 7.36 | Перехід ролі (О6.1) | `python DPC/experiments/lab6/takeover.py --rounds 5` | `stop` – медіана 0,30 с, `kill` – 4,70 с (TTL 5 с); покоління +2 щоразу – [takeover](../DPC/results/lab6/takeover/summary.json) |
| 7.37 | Старий власник після паузи (О6.2, О6.3) | `python DPC/experiments/lab6/stale_owner.py [--mode unprotected]` | Із захистом запис A – `409 STALE`, 6/6; без захисту слот отримали 2 пацієнти – [fenced](../DPC/results/lab6/stale-owner-fenced/summary.json), [unprotected](../DPC/results/lab6/stale-owner-unprotected/summary.json) |
| 7.66 | Лінеаризовність (Д6.1) | `python DPC/experiments/lab6/linearizability.py` | Кластер із 3 etcd: смерть лідера – лінеаризовно (45 операцій без відповіді); `serializable` на відрізаному вузлі – ні, контрприклад із 3 операцій – [linearizability](../DPC/results/lab6/linearizability/summary.json) |
| 7.67 | Годинники Лемпорта (Д6.2) | `python DPC/experiments/lab6/lamport.py` | Час зростає вздовж кожного повідомлення й передачі ролі; події B під час паузи A пізніші, але мають менший час – [timeline](../DPC/results/lab6/lamport/timeline.txt) |
| 7.68 | Відмова цілого вузла (Д6.4) | `python DPC/experiments/lab6/node_failure.py` | Скрипт і стек готові, дослід ще не завершено |
