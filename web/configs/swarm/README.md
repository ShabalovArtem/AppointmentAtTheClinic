# Docker Swarm (Web Д6.4)

Три вузли. `lab-1` (мітка `db=true`) тримає все, що має том: PostgreSQL, Kafka, Redis, flagd, симулятор страхової.
`app` і `gateway` – по два завдання, не більше одного на вузол. nginx працює на кожному вузлі.

## На одній машині

Вузол – окремий демон Docker у контейнері `docker:dind` ([cluster.py](../../../experiments/swarm/cluster.py)). Власний
Docker комп'ютера до кластера не входить, стек проєкту не зачіпається.

```sh
python web/experiments/lab6/swarm_update.py          # створює кластер, перевіряє, прибирає; --keep - залишити
docker exec lab-1 docker service ps web_app          # за --keep; сайт - http://localhost:28080
python experiments/swarm/cluster.py down
```

## На справжніх машинах

Із кореня спільного проєкту на першому вузлі:

```sh
docker swarm init --advertise-addr <IP>              # на інших вузлах - надрукована команда join
docker node update --label-add db=true <вузол>
docker service create --name registry --publish 5000:5000 registry:2

R=localhost:5000
docker build -t $R/project-web:dev web/server
docker build -t $R/project-external-sim:dev web/tools/external-sim
docker build -f web/configs/swarm/Dockerfile.migrate -t $R/project-migrate:dev .
for i in web external-sim migrate; do docker push $R/project-$i:dev; done

docker stack deploy -c web/configs/swarm/stack.yaml web
APP_TAG=v2 docker stack deploy -c web/configs/swarm/stack.yaml web   # поступове оновлення (образи :v2 - у реєстрі)
```

`docker stack deploy` не читає `.env`: змінні (`REGISTRY`, `APP_TAG`, `JWT_SECRET`, `CLIENT_ORIGIN`) експортують в оболонці.

Конфігурації Swarm незмінні: після правки `flags.json` чи `nginx-swarm.conf` розгортайте з наступним
`CONFIG_VERSION` (`CONFIG_VERSION=2 docker stack deploy …`). Прапорець тут змінюється перезапуском flagd, а не наживо.

## Як працює оновлення

- `stop-first`, по одному завданню: старе отримує SIGTERM, доводить запити, тоді на його місці стартує нове.
- Завдання вважається справним за `healthcheck`: `/ready` для `app`, `reader_ready` для `gateway`.
- `failure_action: rollback` (`app`): несправна версія повертається до попередньої сама. Решта сервісів відкату не має.
- nginx бере адреси завдань із `tasks.app` і сам переходить до живого, якщо з'єднатися не вдалося.

## Межі

Втрата вузла `db=true` зупиняє систему: локальний том не переноситься. Менеджер один, кворуму немає.
Керовані відмови ([faults.yaml](faults.yaml)) потребують спільної файлової системи за одним шляхом `FAULTS_DIR` на всіх
вузлах; типово вони вимкнені.
