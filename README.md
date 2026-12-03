# Smart Warehouse

Домашнее задание № 6 по Cassandra и Kafka. Производитель передаёт складские события в Kafka в Avro. Consumer сохраняет остатки и статусы заказов в Cassandra. Prometheus собирает метрики, Grafana показывает их на готовом дашборде.

## Запуск

Нужны Docker и Docker Compose V2. Для Docker Desktop можно выделить 6 ГБ памяти. Первый запуск скачивает образы и последовательно запускает три узла Cassandra. Сервис `init` применяет CQL-миграции, создаёт топики и регистрирует обе Avro-схемы. Consumer запускается после завершения `init`.

```bash
docker compose up -d --build
docker compose ps -a
docker compose logs -f init consumer
```

| Сервис | Адрес |
| --- | --- |
| Health | http://localhost:8000/health |
| Метрики | http://localhost:8000/metrics |
| Schema Registry | http://localhost:8081/subjects/warehouse-events-value/versions |
| Prometheus | http://localhost:9090/alerts |
| Grafana | http://localhost:3000/d/smart-warehouse/smart-warehouse |

Если порт занят, задай `CONSUMER_PORT`, `REGISTRY_PORT`, `PROMETHEUS_PORT` или `GRAFANA_PORT` в `.env` рядом с Compose. Для скрипта защиты при изменённом порте consumer также экспортируй переменную, например `CONSUMER_PORT=8010 bash demo.sh`. Kafka доступна внутри Compose-сети. Команда `docker compose down` останавливает сервисы, сохраняя volumes.

## Проверка и защита

```bash
bash demo.sh
```

Скрипт проверяет результаты запросами в Cassandra, ждёт фиксации Kafka offset и проверяет состояние алерта через API Prometheus. Для повторных запусков он создаёт уникальные SKU. Удалять содержимое кластера перед запуском не требуется. Он останавливает `cassandra-2` и consumer в соответствующих сценариях и запускает их обратно. Последняя строка успешного запуска — `PASS all eight assignment scenarios`.

| Сценарий | Что проверить |
| --- | --- |
| 1. Склад | Приёмка, резерв, перемещение и отгрузка. Заказ резервирует несколько позиций, завершение снимает их с резерва. Пересчёт и снятие отдельного резерва тоже проверяются. |
| 2. Дубликат | Повтор события с тем же `event_id` оставляет остаток 50. |
| 3. Проекции | Все три таблицы возвращают остаток 100 для одного SKU. |
| 4. Запоздалое событие | После 100 − 20 запоздалая приёмка 50 и приёмка 5 с тем же timestamp, что и у отгрузки, получают статус `STALE`. Остаток остаётся 80. |
| 5. DLQ | Отгрузка −5 попадает в DLQ вместе с исходным событием и причиной. Следующее событие обрабатывается. |
| 6. Cassandra | `nodetool status` показывает 3 узла `UN`. После остановки одного узла отгрузка 50 из 200 проходит, `ONE` и `QUORUM` читают 150, `ALL` возвращает `Unavailable`. |
| 7. Мониторинг | Health возвращает 200, Grafana загружает дашборд. После остановки consumer 10 сообщений поднимают lag выше 5, через 10 секунд срабатывает алерт. После запуска lag падает до нуля. |
| 8. Avro | Последовательность V1 → V2 → V1 проходит в одном топике. Для V2 сохраняется `SUP-001`, для V1 сохраняется `null`. |

Проверка расчёта остатков без Docker и дополнительных пакетов

```bash
python3 -m unittest -v tests.test_state
```

### Ручная демонстрация

```bash
docker compose run --rm producer '{"event_type":"PRODUCT_RECEIVED","product_id":"SKU-DEMO","zone_id":"ZONE-A","quantity":100}'
docker compose run --rm producer --version 2 '{"event_type":"PRODUCT_RECEIVED","product_id":"SKU-DEMO","zone_id":"ZONE-B","quantity":25,"supplier_id":"SUP-001"}'
docker exec cassandra-1 cqlsh -e "CONSISTENCY QUORUM; SELECT * FROM warehouse.inventory_by_product WHERE product_id='SKU-DEMO';"
docker exec cassandra-1 cqlsh -e "CONSISTENCY QUORUM; SELECT * FROM warehouse.inventory_by_product_zone WHERE product_id='SKU-DEMO' AND zone_id='ZONE-B';"
docker compose logs consumer
```

Producer автоматически ставит UUID и UTC timestamp. Чтобы повторить событие или отправить запоздалое, передай `event_id` и `timestamp` явно. Для `PRODUCT_MOVED` передавай `from_zone`, `to_zone` и `quantity`. Для `INVENTORY_COUNTED` передавай `counted_quantity`. Для `ORDER_CREATED` передавай `order_id` и массив `items`, где у каждой позиции есть `product_id`, `zone_id`, `quantity`. Для завершения достаточно `order_id`. Положительная отгрузка без резерва списывается из доступного остатка. Завершение заказа списывает количество из резерва.

## Cassandra и доставка событий

| Таблица | Partition key | Clustering key | Запрос |
| --- | --- | --- | --- |
| `inventory_by_product_zone` | `product_id` | `zone_id` | Остаток SKU в конкретной зоне и поставщик последней приёмки в ней |
| `inventory_by_product` | `product_id` | `zone_id` | Все зоны SKU. Статические колонки содержат суммарные остатки и время последнего принятого события для SKU. |
| `inventory_by_zone` | `zone_id` | `product_id` | Все SKU в указанной зоне |
| `orders_by_id` | `order_id` | — | Статус и позиции одного заказа |
| `processed_events` | `event_id` | — | Дедупликация, статус обработки и данные для повторной записи |

Каждый запрос использует partition key. Типы запросов обслуживаются денормализованными таблицами без JOIN и `ALLOW FILTERING`. SKU и зоны задаются идентификаторами в событиях. Сервис проверяет неотрицательность остатков. Справочник зон и их вместимость в этой реализации не ведутся.

- Записи состояния и управляющие чтения идут с `QUORUM`. В одном DC с RF=3 операции используют две реплики. Кворумы чтения и записи пересекаются, поэтому consumer читает свежую запись для расчёта следующего остатка. `ONE` может ответить быстрее и пережить потерю двух реплик, но одиночная реплика может отставать. `ALL` требует три доступные реплики.
- У топика одна партиция и один активный обработчик. Перемещения и заказы с несколькими SKU записываются тем же обработчиком, поэтому два события не рассчитывают остаток параллельно. Это ограничивает пропускную способность. Состояние Cassandra и журналы Kafka сохраняются вместе.
- Сначала consumer проверяет `event_id` и сохраняет в `processed_events` план с абсолютными значениями и статусом `PENDING`. Затем один logged batch обновляет все затронутые проекции и заказ. После подтверждения записи consumer ставит `APPLIED` и коммитит следующий Kafka offset. Если происходит сбой между операциями, pending-план применяется с прежним timestamp и значениями. После `APPLIED` повтор того же `event_id` пропускается.
- Logged batch гарантирует доведение всех его мутаций до применения. Изоляция Cassandra действует внутри одной партиции. Независимый читатель разных партиций во время записи может кратковременно увидеть разные версии проекций.
- Порядок проверяется по UTC timestamp на уровне SKU. Если timestamp события меньше или равен сохранённому, всё событие получает `STALE`. Для заказа с несколькими SKU проверяются все позиции до первой записи.
- Ошибка валидации, декодирования или бизнес-правил отправляется в `warehouse-events-dlq` с подтверждением Kafka перед коммитом. DLQ также сохраняет исходные байты, причину и координаты сообщения. Временный сбой инфраструктуры приводит к повтору без коммита следующего offset. При сбое между подтверждением DLQ и коммитом возможен повтор записи DLQ с тем же ключом `topic:partition:offset`.

## Версионирование Avro

Subject `warehouse-events-value` использует стратегию `BACKWARD`. V1 содержит общие поля события и его параметры. V2 добавляет `supplier_id` с типом `["null","string"]` и значением по умолчанию `null`. Миграция 002 добавляет столбец для поставщика. Producer выбирает зарегистрированную версию. Consumer читает ID схемы из заголовка сообщения и загружает writer schema, поэтому V1 и V2 обрабатываются вперемешку. Поставщик приёмки сохраняется в проекции зоны и в журнале события.

1. Добавь поле с допустимым значением по умолчанию в новую версию `avro_schema` в `warehouse/events.py`.
2. При необходимости добавь CQL-миграцию и обработку поля в consumer. Сначала разверни миграцию и reader.
3. Проверь совместимость через `POST /compatibility/subjects/warehouse-events-value/versions/latest`, передав JSON с полем `schema`, содержащим строковое представление новой схемы.
4. Зарегистрируй схему через `POST /subjects/warehouse-events-value/versions`. Добавь версию в bootstrap и producer, затем проверь чередование старых и новых сообщений.

## Что показывают метрики

`consumer_lag` равен разнице между последним доступным offset и следующим закоммиченным offset отдельно по партициям. Пока группа ещё ничего не закоммитила, берётся начальный доступный offset. Отдельный exporter запрашивает эти данные у брокера без вступления в consumer group и сохраняет мониторинг при остановке consumer. `events_processed_total` считает применённые события по типу. `event_processing_duration_seconds` измеряет время обработки, включая повторы. `cassandra_write_errors_total` считает неудачные попытки записи. `/health` проверяет метаданные Kafka, назначение партиции `warehouse-events` текущему consumer и чтение из Cassandra с `QUORUM`. Если какая-либо проверка не проходит, он возвращает 503.

Документация: [Cassandra CQL](https://cassandra.apache.org/doc/stable/cassandra/developing/cql/cql_singlefile.html), [Apache Kafka Docker](https://kafka.apache.org/38/getting-started/docker/), [Confluent Schema Evolution](https://docs.confluent.io/platform/current/schema-registry/fundamentals/schema-evolution.html).
