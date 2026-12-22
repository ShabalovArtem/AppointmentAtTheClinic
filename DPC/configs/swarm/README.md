# Docker Swarm (DPC Д6.4)

Три вузли. `lab-1` (мітка `db=true`) тримає PostgreSQL, etcd, `api` і `ray-head` без обчислень. `ray-worker` і
`coordinator` – по одному на кожному іншому вузлі, тож такий вузол можна втратити цілком. Spark і Kafka до стека не входять.

## На одній машині

Вузол – окремий демон Docker у контейнері `docker:dind` ([cluster.py](../../../experiments/swarm/cluster.py)). Власний
Docker комп'ютера до кластера не входить, стек проєкту не зачіпається.

```sh
python DPC/experiments/lab6/node_failure.py          # створює кластер, убиває вузли, прибирає; --keep - залишити
docker exec lab-1 docker service ps dpc_ray-worker   # за --keep; api - http://localhost:28000
python experiments/swarm/cluster.py down
```

## На справжніх машинах

Із кореня спільного проєкту на першому вузлі:

```sh
docker swarm init --advertise-addr <IP>              # на інших вузлах - надрукована команда join
docker node update --label-add db=true <перший вузол>
docker service create --name registry --publish 5000:5000 registry:2

R=localhost:5000
docker build -t $R/project-dpc-api:dev DPC/api
docker build -t $R/project-dpc-coordinator:dev DPC/coordinator
docker build -f DPC/configs/swarm/Dockerfile.migrate -t $R/project-dpc-migrate:dev .
for i in api coordinator migrate; do docker push $R/project-dpc-$i:dev; done

docker stack deploy -c DPC/configs/swarm/stack.yaml dpc
```

Відмова вузла – вимкнути машину. `docker node update --availability drain` – не те саме: завдання отримують SIGTERM,
координатор відкликає оренду, і роль переходить одразу.

`docker stack deploy` не читає `.env`: змінні (`REGISTRY`, `APP_TAG`, `RECEIVER_DELAY_MS`, `WORK_DAYS`) експортують в оболонці.

## Межі

Вузол `db=true` – єдина точка відмови: база, etcd і `ray-head` по одному. Керовані відмови
([faults.yaml](faults.yaml)) потребують спільної файлової системи за одним шляхом `FAULTS_DIR` на всіх вузлах; типово
вони вимкнені.
