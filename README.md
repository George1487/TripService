# Trip service

Сервис поездок с HTTP и gRPC API. Хранит поездки и маршруты в PostgreSQL,
принимает команды из Kafka и публикует событие при завершении поездки.

## Локальный запуск

Нужны Go 1.26, GNU Make, `tripgoctl` и запущенный кластер курса.

```bash
tripgoctl cluster start
tripgoctl environment start
tripgoctl connect
make migrate
make run
```

Проверка готовности: `curl -i localhost:8080/ready`.

Основные команды: `make migrate`, `make migrate-down`, `make generate`,
`make build`, `make run`.

## Тесты

`make test` запускает все unit-тесты.

`make test-integration-kafka` запускает сценарии лабораторной 4 с `dockertest`.
Нужен запущенный Docker: тесты сами поднимают PostgreSQL и Redpanda, применяют
миграции и удаляют контейнеры после завершения. Проверяются создание поездки из
топика, повтор команды, DLQ и обработка следующего сообщения, откат неуспешной
команды, событие завершения и HTTP `200` при ошибке публикации.

Без Make: `go test ./...` и
`go test -tags=integration -count=1 ./internal/consumer/tripcommands`.
Существующий `make test-integration` также запускает тесты репозиториев,
которым нужна БД из `DATABASE_URL` с применёнными миграциями.

## Переменные окружения

| Переменная | Назначение |
|---|---|
| `HTTP_ADDR` | адрес HTTP-сервера |
| `LOG_LEVEL` | уровень логирования |
| `SHUTDOWN_TIMEOUT` | общий таймаут остановки |
| `IDEMPOTENCY_TTL` | срок хранения ключа идемпотентности |
| `DATABASE_URL` | строка подключения PostgreSQL |
| `DATABASE_MAX_CONNS` / `DATABASE_MIN_CONNS` | границы пула |
| `DATABASE_MAX_CONN_LIFETIME` | срок жизни соединения |
| `DATABASE_CONNECT_TIMEOUT` | таймаут подключения |
| `DATABASE_QUERY_TIMEOUT` | таймаут запроса к БД |

## Архитектура

Проект построен по слоистой архитектуре с изоляцией домена и соблюдением принципа инверсии зависимостей (Dependency Inversion):

1. **Доменный слой (`internal/domain`)**:
   - Содержит бизнес-сущность `Trip`, статусы и методы переходов (`Finish(time.Time)`).
   - Инкапсулирует доменные ошибки (`ErrTripNotFound`, `ErrTripCompleted`, `ErrDriverBusy`, `ErrInvalidRequest`, `ErrIdempotencyConflict`, `ValidationError`).
   - Полностью изолирован от внешних инфраструктурных пакетов (`net/http`, `pgx`, `chi` и т.д.).

2. **Слой бизнес-логики / сценариев (`internal/usecase`)**:
   - Организован по паттерну «package per action»: `create`, `get`, `finish`.
   - Определяет интерфейсы потребителя (consumer-defined interfaces) для доступа к данным (`tripRepository`, `tripHistoryRepository`, `txManager`, `metricsRecorder`).
   - Управляет выполнением бизнес-правил, вызовом метрик и фиксацией транзакций.

3. **Слой репозиториев (`internal/repository`)**:
   - Реализует хранение данных в PostgreSQL (`trip`, `idempotency`).
   - Использует `pgxpool` и построитель запросов `squirrel`.
   - Поддерживает прозрачную работу с транзакциями через `TxFromContext(ctx)`.

4. **HTTP-транспорт (`internal/http`)**:
   - Хендлеры действий: `create`, `get`, `finish`.
   - Единый обработчик и маппер доменных ошибок `domainerror` в формат RFC 7807 (`api.Problem`).
   - Middleware: `Recover`, `Tracing`, `Logging`, `Metrics`, `Timeout`, `Idempotency`.
   - Порядок middleware строго фиксирован: `Recover -> Tracing -> Logging -> Metrics -> router`.

5. **Инфраструктура и Observability (`internal/infra`)**:
   - `internal/infra/telemetry`: настройка OpenTelemetry SDK (OTLP экспортеры трейсов и метрик, W3C Trace Context).
   - Сбор 5 обязательных метрик: `http.server.request.duration`, `http.server.active_requests`, `db.client.operation.duration`, `tripgo.trips.created`, `tripgo.trips.completed`.
   - `slog` JSON в stdout с автоматической корреляцией трейсов (`trace_id`, `span_id`).
   - Трейсинг базы данных через `otelpgx`.

6. **Контейнер зависимостей (`internal/container`)**:
   - Ручное внедрение зависимостей (manual DI) без использования сторонних DI-фреймворков.

## Опрос устаревших поездок

Компонент фонового опроса предназначен для асинхронного запроса координат у водителей, чьи устройства давно не присылали точек.

### Архитектурная схема

```text
[PostgreSQL] (выборка активных поездок порциями через keyset pagination)
      │
      ▼
   [Сканер] (одна горутина, time.Ticker: POSITION_CHECK_INTERVAL)
      │
      ├── (дедупликация + вытеснение свежих задач при переполнении)
      ▼
   [Очередь] (приоритетная очередь min-heap на базе container/heap)
      │
      ├── (вычитка задач начиная с самых давно молчащих)
      ▼
 [Worker Pool] (POSITION_WORKERS горутин)
      │
      ├── (проверка отмены: если координата пришла, задача дропается)
      ▼
[Push Gateway] ──gRPC SendPush──> [Push Service]
```

### Параметры конфигурации

| Переменная | Описание | Значение по умолчанию |
|---|---|---|
| `POSITION_CHECK_INTERVAL` | Интервал тика сканера для опроса устаревших поездок | `30s` |
| `POSITION_STALE_AFTER` | Время молчания, после которого поездка считается устаревшей | `60s` |
| `POSITION_WORKERS` | Число параллельных воркеров-обработчиков очереди | `4` |
| `POSITION_QUEUE_SIZE` | Размер буфера очереди задач | `100` |
| `POSITION_SCAN_BATCH_SIZE` | Размер порции при батчевом чтении выборки из БД | `100` |
| `PUSH_HTTP_URL` | Базовый URL сервиса Push-уведомлений | генерируется tripgoctl |
| `PUSH_REQUEST_TIMEOUT` | Таймаут одного вызова Push Service | `1s` |

## Лабораторная работа 4

`tripgoctl environment start` поднимает PostgreSQL, Push Service, Redpanda и Console
и записывает адреса в `.env`. После `make migrate` и `make run` сервис принимает HTTP
на `HTTP_ADDR` и gRPC на `GRPC_ADDR` (по умолчанию `:9091`). Команда
`grpcurl -plaintext localhost:9091 list tripgo.trip.v1.TripService` выводит методы.
Зарегистрированы reflection и стандартная служба gRPC Health.

| Метод TripService | Операция |
|---|---|
| CreateTrip | Создать поездку |
| GetTrip | Получить поездку по UUID |
| FinishTrip | Завершить активную поездку |
| AddPosition | Записать координаты с временем фиксации |
| ListPositions | Получить маршрут в порядке фиксации. Можно задать включительные границы `from`, `to` и ограничение `limit` |

| Доменная ошибка | Код gRPC |
|---|---|
| Некорректный запрос или ошибка валидации | INVALID_ARGUMENT |
| ErrTripNotFound | NOT_FOUND |
| ErrTripCompleted | FAILED_PRECONDITION |
| ErrDriverBusy | ALREADY_EXISTS |
| Внутренняя ошибка | INTERNAL |

Исходные контракты лежат в `contracts/proto`. Для генерации нужен `protoc`
с системными protobuf-типами. `make generate-proto` собирает плагины версий из
`go.mod` и обновляет файлы в `internal/generated/{trip,push}/v1`.
`make generate` также обновляет HTTP API и моки. Оба транспорта используют одни и те же сценарии.
Воркеры переиспользуют одно gRPC-соединение с `PUSH_GRPC_ADDR`. Для старой HTTP-заглушки
можно задать `PUSH_TRANSPORT=http` и `PUSH_HTTP_URL`.

| Топик | Ключ | Содержимое |
|---|---|---|
| `trip.commands.v1` | `driver_id` | JSON-команда создания поездки, заголовок `content-type: application/json` |
| `trip.events.v1` | `trip_id` | JSON-событие завершения. Заголовки `event_type=trip.completed`, `event_id` (UUID из тела), `content-type: application/json` |
| `trip.commands.v1.dlq` | Исходный ключ | Исходные байты и заголовки команды плюс `dlq.reason`, `dlq.error`, `dlq.original_topic`, `dlq.original_partition`, `dlq.original_offset`, `dlq.occurred_at` |

Примеры сообщений для Console приведены в [контрактах событий](contracts/events/README.md).
В Redpanda Console видны [исходная команда с отрицательной ценой](docs/lab04-dlq-value.png)
и [заголовки DLQ с причиной `invalid_command`](docs/lab04-dlq.png).
Адреса брокеров задаёт `BROKER_BROKERS` через запятую, имена топиков —
`TRIP_COMMANDS_TOPIC`, `TRIP_EVENTS_TOPIC` и `TRIP_COMMANDS_DLQ_TOPIC`.

Группа `CONSUMER_GROUP` (по умолчанию `trip-service`) обрабатывает команды
одного водителя по порядку внутри партиции. `CONSUMER_WORKERS` ограничивает число
одновременно обрабатываемых партиций. Для валидной команды сервис вставляет
`command_id` в `processed_commands` и создаёт поездку с историей в той же транзакции.
Внешний ключ на поездку проверяется при коммите. При совпадении `command_id`
вставка пропускается, повтор учитывается как `duplicate`.

Ошибка разбора, валидации или транзакции отправляет команду сразу в DLQ.
Оффсет продвигается только после коммита БД, распознанного дубля или подтверждения
записи в DLQ. Если брокер не подтвердил запись или коммит оффсета, при повторном
чтении сообщение может прийти ещё раз. Поэтому доставка команд и записей в DLQ — at-least-once.

Оба варианта `FinishTrip` сначала фиксируют завершение в PostgreSQL, затем
отправляют событие с ключом поездки. Если процесс остановится между коммитом БД
и публикацией или брокер вернёт ошибку, событие может потеряться. Завершение
остаётся в БД, клиент получает успешный ответ при ошибке публикации. Сервис
пишет ошибку в лог и увеличивает `tripgo.events.published{result="error"}`.

Длительность RPC видна в `rpc.server.duration` и `rpc.client.duration` с кодом
ответа, публикации — в `messaging.publish.duration`. Результаты команд отражает
`tripgo.commands.consumed`, отставание группы — `tripgo.consumer.lag`.
Интервал измерения задаёт `CONSUMER_LAG_INTERVAL`, таймаут брокера — `BROKER_TIMEOUT`.

### Поведение при исчерпании очереди

Сканер никогда не блокируется на записи в очередь:
1. Если буфер очереди заполнен (`len == cap`), проверяется приоритет: если новая задача молчит дольше самой свежей задачи в очереди, она вытесняет её, а вытесненная помечается как `dropped`. Если новая задача свежее всех в очереди — дропается она сама.
2. При выпадении задачи инкрементируется метрика `tripgo.stale_checks{result="dropped"}` и пишется структурированный лог `Warn`.
3. Первый `dropped` на тике сигнализирует сканеру о перегрузке очереди (backpressure) и останавливает дальнейшие запросы батчей к БД на текущем тике. Поездка при этом не теряется: она по-прежнему остаётся без свежих координат в БД и будет отобрана на следующем тике.

### Реализованные задания со звёздочкой

#### 1. Выборка батчами (Keyset Pagination)
- Вместо одного тяжёлого запроса на всю таблицу сканер читает подходящие поездки порциями `POSITION_SCAN_BATCH_SIZE` (по умолчанию `100`).
- Пагинация реализована без использования `OFFSET` по составному ключу `(coalesce(last_position_at, started_at), id)`. Добавление `id` гарантирует строгий порядок: при совпадении времени у нескольких поездок ни одна строка не теряется и не вычитывается повторно.
- Под запрос создан составной индекс `trip_survey_index` на `((CASE WHEN last_position_at IS NOT NULL THEN last_position_at ELSE started_at END) ASC, id ASC) WHERE status = 'active'`, дающий чистый `Index Scan`.
- Сканер прерывает вычитку последующих батчей на тике при получении первого `dropped` или при возврате порции меньше `POSITION_SCAN_BATCH_SIZE`.

#### 2. Приоритетная очередь с вытеснением
- Реализована собственная потокобезопасная приоритетная очередь на базе `container/heap` (min-heap по эффективному времени последней точки: `last_position_at`, а при его отсутствии — `started_at`).
- Воркер всегда забирает первой ту поездку, которая молчит дольше всех, независимо от того, на каком тике она поступила в очередь. При одинаковом времени сохраняется порядок поступления (`seq`).
- **Вытеснение**: при полной очереди более старая поездка вытесняет самую свежую из очереди (вытесненная учитывается как `dropped` с логом `Warn`), а если новая поездка свежее всех — дропается она сама.
- Ожидание воркеров в `Dequeue` синхронизировано без использования `time.Sleep`, корректно завершается по отмене контекста и не оставляет горутин.

## Решения

- Транзакции используют `Read Committed`: уникальные ограничения и блокировка
  строки обеспечивают нужную конкурентную корректность без более строгой
  изоляции. Менеджер кладёт `pgx.Tx` в `context`, откатывает её при ошибке или
  панике и переиспользует при вложенном `Do`.
- Две активные поездки одного водителя запрещены частичным уникальным индексом
  `trips_one_active_per_driver_idx`. Завершение сериализуется через
  `SELECT ... FOR UPDATE`.
- `Idempotency-Key` хранится 24 часа по умолчанию. Middleware берёт
  транзакционную advisory lock, сравнивает SHA-256 тела и сохраняет HTTP-ответ в
  той же транзакции, что поездку и историю. Повтор возвращает ту же поездку с
  `200`, другое тело — `409 idempotency_conflict`.

## Docker

```bash
docker compose -f deploy/compose.yaml up --build
curl -i localhost:8080/ready
docker compose -f deploy/compose.yaml down
```

Runtime-образ основан на distroless, содержит только бинарник и запускается от
пользователя `65532`. Размер собранного образа по `docker image ls` — 21,1 МБ.
