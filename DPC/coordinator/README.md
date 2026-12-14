# Координатор (ЛР6)

Сервіси `coordinator-a` і `coordinator-b` збираються з цього каталогу. Роль `assigner` - «розподільник скасованих
слотів»: власник пропонує звільнені слоти пацієнтам черги очікування.

| Модуль | Що робить |
|---|---|
| `main.py` | Цикл: захоплення ролі → реєстрація покоління на ресурсі → пропозиції слотів; `STALE` - віддати роль |
| `role.py` | Оренда etcd: CAS `version = 0`, покоління = `create_revision`, продовження кожні TTL/3, watch до видалення ключа |
| `etcd.py` | Тонкий клієнт JSON-шлюзу etcd v3 (з комплекту; додано `start_revision` у watch) |
| `api_client.py` | Клієнт ресурсу: `POST /v1/coordinator/generations`, `GET /v1/waitlist/work`, `POST /v1/assignments` |
| `log.py` | Журнал JSON: `role.acquired`, `generation.registered`, `assign.prepared`, `assign.result`, `role.lost` |

Параметри - у шапці `main.py` (`ROLE`, `LEASE_TTL_S`, `WORK_DAYS`, `POLL_S`, `WRITE_DELAY_MS`).

Команди виконуються з кореня проєкту:

```sh
python DPC/tools/etcd_watch.py /roles/assigner
docker compose pause coordinator-a && sleep 9 && docker compose unpause coordinator-a
python DPC/experiments/lab6/history_check.py --role assigner
```
