# Практическая работа 5. Debezium Connector + мониторинг (CDC PostgreSQL → Kafka)

Решение добавлено в общий `docker-compose.yml` (ветка `debezium`) и использует
тот же кластер Kafka (`kafka-1`, `kafka-2`, `kafka-3`), что и остальная часть проекта.

## 1. Состав решения и назначение компонентов

| Компонент       | Образ                          | Назначение                                                                 |
|-----------------|--------------------------------|----------------------------------------------------------------------------|
| `kafka-1..3`    | `confluentinc/cp-kafka:8.2.0`  | Брокеры Kafka (KRaft-кластер), принимают CDC-события из Kafka Connect      |
| `postgres`      | `debezium/postgres:16`         | СУБД-источник с включённой логической репликацией (`wal_level=logical`)    |
| `kafka-connect` | `debezium/connect:2.7.3.Final` | Kafka Connect воркер со встроенным Debezium PostgreSQL connector           |
| `prometheus`    | `prom/prometheus:v2.55.1`      | Сбор метрик Kafka Connect (через JMX-экспортер на порту `9404`)            |
| `grafana`       | `grafana/grafana:11.3.0`       | Визуализация метрик из Prometheus (дашборд `Kafka Connect / Debezium`)     |
| `kafka-ui`      | `provectuslabs/kafka-ui`       | Просмотр топиков/сообщений/коннекторов через веб-интерфейс                 |

Связи между компонентами:
1. `postgres` пишет изменения таблиц `users` и `orders` в WAL (write-ahead log) в логическом формате.
2. `kafka-connect` (Debezium PostgreSQL connector) подключается к WAL через слот логической репликации
   и публикацию `dbz_publication`, читает изменения и отправляет их в топики Kafka `shop.public.users`
   и `shop.public.orders`.
3. `kafka-1..3` хранят и реплицируют эти топики.
4. Потребители (например, скрипт из `debezium-consumer/`, либо `kafka-ui`) читают события из топиков.
5. JMX-экспортер, встроенный в образ `debezium/connect` (`ENABLE_JMX_EXPORTER=true`), отдаёт метрики
   Kafka Connect в формате Prometheus на порту `9404`.
6. `prometheus` опрашивает `kafka-connect:9404` (см. `infra/monitoring/prometheus/prometheus.yml`)
   и хранит временные ряды метрик.
7. `grafana` подключена к `prometheus` как источнику данных (провижининг —
   `infra/monitoring/grafana/provisioning/`) и показывает дашборд `Kafka Connect / Debezium Overview`.

## 2. Запуск решения

```bash
docker compose up -d --build
```

Проверка, что все сервисы поднялись и здоровы:

```bash
docker compose ps
```

Таблицы `users` и `orders` (и тестовые данные из примера ТЗ) создаются автоматически при первом
старте контейнера `postgres` — через `infra/postgres/init/01-init.sql`, смонтированный в
`/docker-entrypoint-initdb.d`. Также создаётся публикация `dbz_publication` только для этих
двух таблиц — она используется коннектором для логической репликации (Debezium не должен видеть
изменения в других таблицах).

Проверить содержимое таблиц можно через `psql` внутри контейнера:

```bash
docker exec -it postgres psql -U postgres-user -d shop -c "SELECT * FROM users;"
docker exec -it postgres psql -U postgres-user -d shop -c "SELECT * FROM orders;"
```

## 4. Настройка и регистрация Debezium-коннектора

Убедитесь, что Kafka Connect поднялся и в кластере доступен плагин `PostgresConnector`
(он идёт «из коробки» в образе `debezium/connect`):

```bash
curl -s localhost:8083 | jq
curl -s localhost:8083/connector-plugins | jq '.[] | select(.class | contains("postgresql"))'
```

> Если вы на Windows и нет `jq` — используйте PowerShell (`curl` там алиас `Invoke-WebRequest`
> и не понимает флаг `-s`/пайпы в `jq`, поэтому нужен `curl.exe` и встроенный JSON-парсер):
> ```powershell
curl.exe -s http://localhost:8083
(Invoke-RestMethod http://localhost:8083/connector-plugins) | Where-Object { $_.class -match "postgresql" } | Format-List
> ```

Зарегистрируйте коннектор конфигурацией из `infra/kafka-connect/pg-connector.json`:

```bash
curl -X POST -H 'Content-Type: application/json' --data @infra/kafka-connect/pg-connector.json http://localhost:8083/connectors
```

> PowerShell: используйте `curl.exe` (не алиас `curl`→`Invoke-WebRequest`, у него другой синтаксис флагов):
> ```powershell
curl.exe -s -X POST -H "Content-Type: application/json" --data "@infra/kafka-connect/pg-connector.json" http://localhost:8083/connectors
> ```

### Ключевые параметры конфигурации (`infra/kafka-connect/pg-connector.json`)

| Параметр                             | Значение                          | Назначение                                                            |
|--------------------------------------|-----------------------------------|------------------------------------------------------------------------|
| `connector.class`                     | `io.debezium.connector.postgresql.PostgresConnector` | используемый коннектор                       |
| `database.hostname/port/user/password/dbname` | `postgres` / `5432` / `postgres-user` / `postgres-pw` / `shop` | подключение к источнику |
| `topic.prefix`                        | `shop`                            | префикс топиков Kafka, например `shop.public.users`                   |
| `table.include.list`                  | `public.users,public.orders`      | отслеживаются **только** таблицы `users` и `orders` (п.3 задания 1)   |
| `plugin.name`                         | `pgoutput`                        | встроенный в PostgreSQL 10+ плагин логического декодирования          |
| `publication.name`                    | `dbz_publication`                 | публикация, созданная в `01-init.sql`, ограничивает реплицируемые таблицы |
| `slot.name`                           | `debezium_shop_slot`              | слот логической репликации                                            |
| `transforms` / `unwrap.*`             | `ExtractNewRecordState`           | "разворачивает" Debezium-конверт в плоский JSON с состоянием строки   |
| `transforms.unwrap.add.fields`        | `op,table,source.ts_ms`           | добавляет в плоское сообщение поля `__op` (`c`/`u`/`d`/`r` — тип операции), `__table`, `__source_ts_ms` |
| `heartbeat.interval.ms`               | `10000`                           | события «сердцебиения» — фиксация смещения, даже если изменений нет   |
| `snapshot.mode`                       | `initial`                         | при первом запуске снимается снимок текущего состояния таблиц         |
| `topic.creation.enable`               | `true`                            | топики `shop.public.users` / `shop.public.orders` создаются автоматически с фактором репликации 3 |

## 5. Проверка статуса коннектора

```bash
curl -s localhost:8083/connectors | jq
curl -s localhost:8083/connectors/pg-connector/status | jq
```

> PowerShell (без `jq` — форматируем через встроенные средства):
> ```powershell
> curl.exe -s http://localhost:8083/connectors
> (Invoke-RestMethod http://localhost:8083/connectors/pg-connector/status) | ConvertTo-Json -Depth 5
> ```

Ожидаемый ответ — коннектор и его задача в состоянии `RUNNING`:

```json
{
  "name":"pg-connector",
  "connector":{"state":"RUNNING",
  "worker_id":"kafka-connect:8083"},
  "tasks":[{"id":0,"state":"RUNNING",
  "worker_id":"kafka-connect:8083"}],"type":"source"
}
```

В Kafka UI (http://localhost:8888) появятся топики `shop.public.users` и `shop.public.orders`
со снимком текущих данных таблиц.

## 6. Чтение данных из топиков (задание 1, п.5)

Скрипт на Python (`debezium-consumer/consumer.py`, библиотека `confluent-kafka` —
обёртка над `librdkafka`, в отличие от заброшенного `kafka-python` совместима
с актуальными версиями Python 3.12+/3.13) подключается к топикам Debezium
и печатает поступающие CDC-события (вставки/обновления/удаления) в терминал:

```bash
cd debezium-consumer
pip install -r requirements.txt
python consumer.py --bootstrap-servers localhost:19092
```

Пример вывода (снимок исходных данных + одна вставленная строка):

```
Слушаю топики ['shop.public.users', 'shop.public.orders'] на localhost:19092 ...
[shop.public.users] partition=0 offset=0 key={'id': 1} op=r
    value={'id': 1, 'name': 'John Doe', 'email': 'john@example.com', 'created_at': 1780857544413229, '__deleted': 'false'}
[shop.public.users] partition=0 offset=4 key={'id': 5} op=c
    value={'id': 5, 'name': 'Mike Newman', 'email': 'mike@example.com', 'created_at': 1780859164483339, '__deleted': 'false', '__op': 'c', '__table': 'users', '__source_ts_ms': 1780859164485}
[shop.public.orders] partition=0 offset=0 key={'id': 1} op=r
    value={'id': 1, 'user_id': 1, 'product_name': 'Product A', 'quantity': 2, 'order_date': 1780857544429490, '__deleted': 'false'}
```

> Поле `op` показывает тип операции: `r` — чтение снимка (snapshot read), `c` — вставка (create),
> `u` — обновление (update), `d` — удаление (delete). Оно берётся из `__op`, которое добавляет
> в сообщение трансформация `transforms.unwrap.add.fields=op,table,source.ts_ms` (см. раздел 4);
> для записей самого первого снимка, сделанных до включения этой настройки, `__op` отсутствует —
> консьюмер в этом случае показывает `op=r`.

Чтобы увидеть события об изменениях (`op=c`/`u`/`d`), измените данные в PostgreSQL:

```bash
docker exec -it postgres psql -U postgres-user -d shop -c \
  "INSERT INTO users (name, email) VALUES ('Mike Newman', 'mike@example.com');"
```

Новое сообщение появится в топике `shop.public.users` с `op=c` (create) — пример выше получен
именно так.

> PowerShell:
> ```powershell
> docker exec postgres psql -U postgres-user -d shop -c "INSERT INTO users (name, email) VALUES ('Mike Newman', 'mike@example.com');"
> ```

> **Важно про consumer group**: если консьюмер уже запускался ранее под тем же `--group-id` и
> успел закоммитить смещения (например, после сбоя на старте), повторный запуск с
> `auto.offset.reset=earliest` может не перечитать уже подтверждённые сообщения — Kafka продолжит
> с сохранённого смещения. В этом случае запустите консьюмер с новым `--group-id`
> (`python consumer.py --group-id my-fresh-group ...`) либо сбросьте смещения группы.

## 7. Мониторинг и метрики (задание 2)

* **Prometheus**: http://localhost:9090 — раздел *Status → Targets* должен показывать
  `kafka-connect (1/1 up)`. Метрики собираются с `kafka-connect:9404`, который отдаёт
  JMX-экспортер `jmx_prometheus_javaagent` (файл `infra/monitoring/jmx-exporter/jmx_prometheus_javaagent.jar`,
  скачан с Maven Central, т.к. в образе `debezium/connect:2.7.3.Final` он не предустановлен).
  Агент подключается флагом JVM `-javaagent:...` через переменную `KAFKA_OPTS`, правила
  преобразования JMX → Prometheus — `infra/monitoring/jmx-exporter/kafka-connect-metrics.yaml`.
* **Grafana**: http://localhost:3000 (логин/пароль `admin`/`admin`, либо анонимный доступ
  с ролью Viewer). Источник данных Prometheus и дашборд `Kafka Connect / Debezium Overview`
  провижинятся автоматически (`infra/monitoring/grafana/provisioning/`).

Дашборд содержит панели:
* доступность таргета `kafka-connect` (`up{job="kafka-connect"}`);
* скорость опроса/записи записей коннектором (`source_record_poll_rate` / `source_record_write_rate`);
* среднее время обработки батча (`poll_batch_avg_time_ms`);
* количество ошибок задачи (`task_error_total_error_logged`);
* число попыток запуска коннектора (`connector_startup_attempts_total`).

Проверить «сырые» метрики можно напрямую:

```bash
curl -s localhost:9404/metrics | grep kafka_connect_source_task_source_record
```

## 8. Пошаговая проверка работоспособности решения

1. `docker compose up -d --build`, дождаться `docker compose ps` → все сервисы `healthy`.
2. Проверить, что таблицы созданы и наполнены: см. раздел 3.
3. Зарегистрировать и проверить статус коннектора: см. разделы 4–5 (`status: RUNNING`).
4. В Kafka UI убедиться, что топики `shop.public.users` и `shop.public.orders` содержат сообщения
   со снимком данных (5 пользователей, 5 заказов из тестового набора).
5. Запустить `consumer.py` и убедиться, что события печатаются в терминал.
6. Изменить/добавить строку в `users` или `orders` через `psql` и убедиться, что:
   * новое CDC-событие появляется в соответствующем топике (через Kafka UI и/или `consumer.py`);
   * в Prometheus (`Status → Targets`) таргет `kafka-connect` в состоянии `UP`;
   * в Grafana на дашборде `Kafka Connect / Debezium Overview` отображаются ненулевые значения
     `source record poll/write rate`.

## 9. Лог запуска Debezium PostgresConnector

Получен командой:

```bash
docker compose logs kafka-connect | grep -i "PostgresConnectorTask\|pg-connector\|Postgres|shop"
```

```
INFO   ||  Creating connector pg-connector of type io.debezium.connector.postgresql.PostgresConnector   [org.apache.kafka.connect.runtime.Worker]
INFO   ||  Instantiated connector pg-connector with version 2.7.3.Final of type class io.debezium.connector.postgresql.PostgresConnector   [org.apache.kafka.connect.runtime.Worker]
INFO   ||  Starting PostgresConnectorTask with configuration:   [io.debezium.connector.common.BaseSourceTask]
INFO   Postgres|shop|postgres-connector-task  Found previous offset PostgresOffsetContext [... lsn=LSN{0/1A295E8}, txId=755, snapshot=FALSE ...]   [io.debezium.connector.postgresql.PostgresConnectorTask]
INFO   Postgres|shop|postgres-connector-task  user 'postgres-user' connected to database 'shop' on PostgreSQL 16.4 (Debian 16.4-1.pgdg110+2) ...
INFO   Postgres|shop|postgres-connector-task  Obtained valid replication slot ReplicationSlot [active=false, latestFlushedLsn=LSN{0/1A295E8}, catalogXmin=755]   [io.debezium.connector.postgresql.connection.PostgresConnection]
INFO   Postgres|shop|snapshot  A previous offset indicating a completed snapshot has been found.   [io.debezium.connector.postgresql.PostgresSnapshotChangeEventSource]
INFO   Postgres|shop|snapshot  According to the connector configuration no snapshot will be executed   [io.debezium.connector.postgresql.PostgresSnapshotChangeEventSource]
INFO   Postgres|shop|snapshot  Snapshot ended with SnapshotResult [status=SKIPPED, ...]   [io.debezium.pipeline.ChangeEventSourceCoordinator]
INFO   Postgres|shop|streaming  REPLICA IDENTITY for 'public.users' is 'DEFAULT'; UPDATE and DELETE events will contain previous values only for PK columns   [io.debezium.connector.postgresql.PostgresSchema]
INFO   Postgres|shop|streaming  REPLICA IDENTITY for 'public.orders' is 'DEFAULT'; UPDATE and DELETE events will contain previous values only for PK columns   [io.debezium.connector.postgresql.PostgresSchema]
INFO   Postgres|shop|streaming  Starting streaming   [io.debezium.pipeline.ChangeEventSourceCoordinator]
INFO   Postgres|shop|streaming  Retrieved latest position from stored offset 'LSN{0/1A295E8}'   [io.debezium.connector.postgresql.PostgresStreamingChangeEventSource]
INFO   Postgres|shop|streaming  Initializing PgOutput logical decoder publication   [io.debezium.connector.postgresql.connection.PostgresReplicationConnection]
INFO   Postgres|shop|streaming  Updating Publication with statement 'ALTER PUBLICATION dbz_publication SET TABLE "public"."orders", "public"."users";'   [io.debezium.connector.postgresql.connection.PostgresReplicationConnection]
INFO   Postgres|shop|streaming  Obtained valid replication slot ReplicationSlot [active=false, latestFlushedLsn=LSN{0/1A295E8}, catalogXmin=755]   [io.debezium.connector.postgresql.connection.PostgresConnection]
INFO   Postgres|shop|streaming  Processing messages   [io.debezium.connector.postgresql.PostgresStreamingChangeEventSource]
INFO   ||  WorkerSourceTask{id=pg-connector-0} Committing offsets for 6 acknowledged messages   [org.apache.kafka.connect.runtime.WorkerSourceTask]
```

Ключевые моменты лога:
* `user 'postgres-user' connected to database 'shop' on PostgreSQL 16.4 ...` — успешное подключение
  коннектора к источнику;
* `Obtained valid replication slot ReplicationSlot [...]` — слот логической репликации
  `debezium_shop_slot` создан/найден и валиден;
* `A previous offset indicating a completed snapshot has been found` /
  `Snapshot ended with SnapshotResult [status=SKIPPED, ...]` — при первом запуске (с «чистой» БД)
  здесь вместо `SKIPPED` был бы `COMPLETED` после прохода `Exporting data from table 'public.users'`/
  `'public.orders'`; при последующих перезапусках снимок не повторяется — используется сохранённое
  смещение (LSN);
* `REPLICA IDENTITY for 'public.users'/'public.orders' is 'DEFAULT'` — Debezium предупреждает,
  что для UPDATE/DELETE событий в `before`-секции будут только PK-колонки (для полноты можно
  выставить `REPLICA IDENTITY FULL`, в данном решении не требуется);
* `Updating Publication with statement 'ALTER PUBLICATION dbz_publication SET TABLE ...'` —
  подтверждение, что публикация ограничена именно таблицами `users` и `orders`;
* `Starting streaming` / `Processing messages` — коннектор перешёл в режим непрерывного чтения
  изменений из WAL и публикации их в топики Kafka.

## Остановка

```bash
docker compose down -v   # остановить и удалить данные (полный сброс)
```
