# Прогон стека

## W3 Day 3, шаг 1 — retry с backoff, DLT

```bash
scripts/acceptance-w3d3.sh                 # все сценарии (up пересобирает образы)
scripts/acceptance-w3d3.sh unknown-result  # отдельный сценарий
```

Отладка: `scripts/kafka.sh -t requested-dlt consume`, `scripts/kafka.sh -t result-dlt consume` —
записи DLT с заголовками (причина, исходный топик/партиция/оффсет).

| Сценарий | Что доказывает | Результат |
|---|---|---|
| `up` | `transfer.requested.v1.DLT` и `transfer.result.v1.DLT` созданы консьюмерами, по 3 партиции | ✅ |
| `poison` | не-JSON → DLT сразу, без повторов; значение — исходные байты, не base64; `Parked in DLT` в логе | ✅ |
| `malformed-request` | `TransferRequested` без `transferId` → DLT, `cause-fqcn` = `MalformedMessageException`, без повторов | ✅ |
| `unknown-result` | результат по несуществующему переводу → `transfer.result.v1.DLT`, `TransferNotFoundException`, без повторов | ✅ |
| `retry-recovers` | transfer-db остановлена → результат повторяется с паузой → БД вернулась → `COMPLETED`, в DLT пусто | ✅ |

### Фактический вывод (2026-12-04)

```
==> poison: не-JSON в transfer.requested.v1
    Partition:2 Offset:1 kafka_dlt-exception-fqcn:…DeserializationException kafka_dlt-exception-cause-fqcn:…DeserializationException kafka_dlt-original-topic:transfer.requested.v1
    ✔ не-ретраемая ошибка: ни одного повтора (0)
    ✔ в логе account-service — 'Parked in DLT' (1)
    ✔ значение в DLT — исходные байты (not-json-1796362282733408800), не base64
==> malformed-request: TransferRequested без transferId
    Partition:2 Offset:2 kafka_dlt-exception-fqcn:…ListenerExecutionFailedException kafka_dlt-exception-cause-fqcn:com.myapp.account_service.exception.MalformedMessageException …
==> unknown-result: TransferResult по несуществующему переводу
    Partition:2 Offset:0 kafka_dlt-exception-fqcn:…ListenerExecutionFailedException kafka_dlt-exception-cause-fqcn:com.myapp.transfer_service.exception.TransferNotFoundException …
==> retry-recovers: transfer-db лежит, результат повторяется и применяется после её возврата
    Delivery failed transfer.result.v1-1@43 attempt=1 cause=java.net.UnknownHostException: transfer-db
    Delivery failed transfer.result.v1-1@43 attempt=2 cause=java.net.UnknownHostException: transfer-db
    ✔ transfer cffcbd11-… → COMPLETED
    ✔ результат применился повтором, в transfer.result.v1.DLT его нет (0)
==> готово: up poison malformed-request unknown-result retry-recovers
```

Регрессия: `scripts/acceptance-w3d2.sh happy result-message result-durability failed-replay
result-replay duplicate-result` на том же стеке — ✅. `./mvnw verify -Pintegration` — ✅.

Что увидели по ходу (в защиту):

- `RetryListener.failedDelivery` вызывается на **каждую** неудачную доставку, включая первую попытку
  не-ретраемой ошибки. Поэтому лог — `Delivery failed … attempt=N`, повтор — это `attempt ≥ 2`, а
  парковка — отдельный `Parked in DLT`. Причина в логе — самая глубокая: верхнее исключение —
  обёртка `ListenerExecutionFailedException` с сообщением «Listener failed».
- Ошибка десериализации приходит в DLT без обёртки (`fqcn` = `DeserializationException`): её
  бросает контейнер до вызова листенера. Ошибки из листенера — обёрнуты, класс причины — в
  `kafka_dlt-exception-cause-fqcn`.
- Каждая попытка при лежащей БД длится до Hikari `connectionTimeout` (30 с): между attempt=1 и
  attempt=2 прошло ~30 с + 1 с паузы, а не 1 с.

## W3 Day 2 — result-путь на Kafka, исход фиксируется один раз

```bash
cp .env.example .env                       # один раз
scripts/acceptance-w3d2.sh                 # все сценарии
scripts/acceptance-w3d2.sh failed-replay   # отдельный сценарий
```

Отладка: `scripts/kafka.sh -t result consume`, `scripts/kafka.sh -t result group`
(группа по умолчанию — потребитель выбранного топика), kafka-ui на http://localhost:8090.

| Сценарий | Что доказывает | Результат |
|---|---|---|
| `up` | `docker compose config --services` = БД, kafka, kafka-ui и два сервиса; стек поднимается | ✅ |
| `happy` | `POST /transfers` → 202 PENDING → COMPLETED; плательщик −10, получатель +10, сумма та же | ✅ |
| `result-message` | событие в `transfer.result.v1`: ключ = `transferId`, `outcome` = COMPLETED, видны партиция и оффсет | ✅ |
| `result-durability` | transfer-service остановлен → account-service обработал 3 запроса, деньги ушли, lag группы `transfer-service` = 3 → старт → все COMPLETED | ✅ |
| `failed-replay` | отказ по нехватке денег → пополнение → replay запросов → перевод FAILED, баланс плательщика не уменьшился, в логе «already decided» | ✅ |
| `result-replay` | сброс оффсетов группы `transfer-service` → статусы переводов прогона не изменились, по ним ни одного WARN/ERROR, только info no-op | ✅ |
| `duplicate-result` | тот же `TransferResult` (key + value) ещё дважды → статус тот же, два info no-op, ни одного WARN/ERROR | ✅ |

### Что видел клиент в result-durability

Пока transfer-service лежал, `GET /transfers/{id}` не отвечал вовсе (connection refused): статус
спросить негде. До остановки и сразу после старта, пока группа `transfer-service` не дочитала
`transfer.result.v1`, клиент видел `PENDING`, хотя деньги в account-service уже сдвинулись и решение
COMPLETED сохранено в `processed_transfer`. Это не нарушение консистентности, а её eventual-форма:
решение принято один раз и уже лежит в логе Kafka; статус в transfer-service догоняет его, как
только консьюмер прочитает результат. Гарантия — «если account-service записал исход и брокер
подтвердил результат, transfer-service рано или поздно покажет тот же исход», а не «в любой момент
обе базы совпадают».

### Фактический вывод (2026-11-10)

```
==> up: стек только на Kafka
    ✔ docker compose config --services: лишних брокеров нет (account-db account-service kafka kafka-ui transfer-db transfer-service )
==> result-message: событие в transfer.result.v1
    Partition:0	Offset:6	14a4f833-…	{"eventId":"3e20da59-…","transferId":"14a4f833-…","outcome":"COMPLETED","failureReason":null,"occurredAt":1794315791.996007164}
==> result-durability: transfer-service остановлен, результаты копятся в топике
    ✔ деньги ушли, пока transfer-service лежит (960.0000)
    ✔ 3 результата ждут в transfer.result.v1 (lag группы transfer-service) (3)
    ✔ consumer group transfer-service lag on transfer.result.v1 = 0
==> failed-replay: отказ записан один раз и переигрывается как FAILED
    ✔ перевод остался FAILED (FAILED)
    ✔ баланс плательщика не уменьшился (1.0000)
    ✔ получатель ничего не получил (0.0000)
    ✔ повтор вернул сохранённый исход (1 раз)
==> result-replay: сброс оффсетов группы transfer-service на начало
    ✔ по переводам прогона нет WARN/ERROR (0)
    ✔ переиграно 10 результатов, все — no-op
==> duplicate-result: одно и то же TransferResult дважды
    ✔ статус не изменился (COMPLETED)
    ✔ ни WARN, ни ERROR (0)
    ✔ оба дубля — info no-op (2)
==> готово: up happy result-message result-durability failed-replay result-replay duplicate-result
```

Регрессия: `scripts/acceptance-w3d1.sh happy message durability duplicate replay` на том же стеке — ✅.

## W3 Day 1 — путь `transfer.requested` на Kafka

Приёмка автоматизирована: каждый сценарий сам проверяет результат и падает с `exit 1`.

```bash
cp .env.example .env                       # один раз
scripts/acceptance-w3d1.sh                 # все: up happy message durability duplicate replay
scripts/acceptance-w3d1.sh duplicate       # отдельный сценарий
# failed-replay (демонстрация gap Day 1) с W3 Day 2 — в acceptance-w3d2.sh, с обратной проверкой
```

Отладка руками — `scripts/kafka.sh topics | describe | consume | group | reset-earliest | produce`,
глазами — kafka-ui на http://localhost:8090.

| # | Сценарий | Что проверяется | Результат |
|---|---|---|---|
| 1 | `up` | `docker compose up --build --wait`: все контейнеры healthy/running, сервисы отвечают | ✅ |
| 2 | `happy` | `POST /transfers` → 202 + PENDING → COMPLETED; Alice −10, Bob +10, `balance_sum` не изменилась | ✅ |
| 3 | `message` | запись в `transfer.requested.v1`: ключ = `fromAccountId`, видны партиция и оффсет | ✅ |
| 4 | `durability` | account-service остановлен → 3 перевода PENDING, lag = 3 → старт → все COMPLETED, lag = 0 | ✅ |
| 5 | `duplicate` | та же запись (key + value) отправлена дважды → деньги сдвинулись один раз, в логе один `already committed` | ✅ |
| 6 | `replay` | `--reset-offsets --to-earliest` → все сообщения переиграны, балансы и сумма не изменились | ✅ |
| — | `failed-replay` | FAILED-перевод при replay исполняется, если денег стало хватать (known gap Day 1; закрыт в Day 2, сценарий переехал в w3d2) | ✅ gap воспроизведён |

### Почему это работает (впиши своими словами после прогона)

- **Durability:** где лежали сообщения, пока консьюмер был остановлен, и откуда он узнал, с какого
  места читать после старта (лог топика на диске брокера + закоммиченный оффсет группы в
  `__consumer_offsets`).
- **Duplicate / replay:** почему повтор не двигает деньги (insert маркера `ProcessedTransfer` по PK
  `transferId` в той же транзакции, что и движение денег → `DuplicateTransferMessageException` →
  переиздаём COMPLETED → transfer-service: гвард, no-op).

### Фактический вывод (2026-11-10, `0512d2c` + фиксы ревью)

```
==> durability: консьюмер остановлен, сообщения ждут в логе
    ✔ lag группы account-service при остановленном сервисе (3)
    ✔ consumer group account-service lag = 0
    ✔ payer debited ×3 (960.0000)
==> duplicate: одно TransferRequested дважды
    ✔ payer debited ровно один раз (950.0000)
    ✔ дубль распознан дедупом (лог 'already committed') (1)
==> replay: сброс оффсетов группы account-service на начало
    ✔ payer не изменился (950.0000)
    ✔ переиграно и отсечено дедупом: 6 сообщений
==> failed-replay: воспроизвести known gap Day 1
    ✔ статус в transfer-service остался FAILED (гвард F4) (FAILED)
    ✔ gap воспроизведён: при replay деньги ушли по FAILED-переводу (0.0000)
==> готово: up happy message durability duplicate replay failed-replay
```

---

## Архив: W1 Day 5 — синхронная версия (неактуально после W2 Day 2)

Проверяем, что весь стек поднимается одной командой и перевод проходит **через контейнеры**:
`transfer-service` → `account-service` → две отдельные БД.

| Компонент | В сети compose | На хосте |
|---|---|---|
| account-service | `account-service:8081` | `localhost:8081` |
| transfer-service | `transfer-service:8082` | `localhost:8082` |
| account-db | `account-db:5432` | `localhost:5435` / `account_db` |
| transfer-db | `transfer-db:5432` | `localhost:5436` / `transfer_db` |

> На Windows вызывай `curl.exe`, а не `curl` (последнее — алиас `Invoke-WebRequest`).

## Шаг 1. Поднять весь стек

Из корня `java-prep`:

```bash
docker compose up --build
docker compose ps        # 4 сервиса; обе БД — healthy, оба приложения — running
```

Приложения стартуют только после healthcheck своих БД (`depends_on: service_healthy`).
Первый старт создаёт таблицы (`ddl-auto=update`).

## Шаг 2. Засеять данные

```bash
# bash / git-bash
docker exec -i account-db  psql -U postgres -d account_db  < seed/account_seed.sql
docker exec -i transfer-db psql -U postgres -d transfer_db < seed/transfer_seed.sql
```

```powershell
# PowerShell (нет <-редиректа — через pipe)
Get-Content seed/account_seed.sql  | docker exec -i account-db  psql -U postgres -d account_db
Get-Content seed/transfer_seed.sql | docker exec -i transfer-db psql -U postgres -d transfer_db
```

Сид: Alice `1111…1111` (баланс 1000), Bob `2222…2222` (баланс 0).

Проверка, что счёт виден напрямую в account-service:

```bash
curl.exe -i http://localhost:8081/api/v1/accounts/11111111-1111-1111-1111-111111111111
```

## Шаг 3. Сценарии перевода (через transfer-service)

### ✅ Сценарий 1 — успешный перевод (200 → COMPLETED)
Alice → Bob, 100. Денег хватает, оба сервиса живы.

```bash
curl.exe -i -X POST http://localhost:8082/api/v1/transfers \
  -H "Content-Type: application/json" \
  -d '{ "fromAccountId":"11111111-1111-1111-1111-111111111111", "toAccountId":"22222222-2222-2222-2222-222222222222", "amount":100.00 }'
```

Ожидаем: `200 OK`, статус `COMPLETED`. Проверь балансы: у Alice 900, у Bob 100.
Статус перевода: `GET http://localhost:8082/api/v1/transfers/{transferId}`.

### ✅ Сценарий 2 — нехватка средств (422 → FAILED)
Bob (баланс 0) → Alice, 100. `withdraw` падает на стороне account-service.

```bash
curl.exe -i -X POST http://localhost:8082/api/v1/transfers \
  -H "Content-Type: application/json" \
  -d '{ "fromAccountId":"22222222-2222-2222-2222-222222222222", "toAccountId":"11111111-1111-1111-1111-111111111111", "amount":100.00 }'
```

Ожидаем: `422 Unprocessable Entity`, перевод `FAILED` (`failureReason = Insufficient funds`),
`deposit` НЕ вызван, балансы не тронуты.

### ✅ Сценарий 3 — account-service недоступен (503 → FAILED)
Останавливаем account-service контейнером (НЕ Ctrl+C — стек крутится в compose):

```bash
docker compose stop account-service
curl.exe -i -X POST http://localhost:8082/api/v1/transfers \
  -H "Content-Type: application/json" \
  -d '{ "fromAccountId":"11111111-1111-1111-1111-111111111111", "toAccountId":"22222222-2222-2222-2222-222222222222", "amount":10.00 }'
docker compose start account-service     # вернуть назад
```

Ожидаем: `503 Service Unavailable` (connection refused → `ResourceAccessException` →
`AccountClientResourceAccessException`), перевод `FAILED`.

### Прочие исходы
- `404 Not Found` — несуществующий `fromAccountId`/`toAccountId`.
- `400 Bad Request` — `fromAccountId == toAccountId`.
- `502 Bad Gateway` — account-service вернул 5xx (нужен искусственный 5xx; на штатном пути не возникает).

Диагностический эндпоинт (только GET к account-service, без записи в таблицу transfer):
`GET http://localhost:8082/api/v1/transfers/check/{accountId}`.

## Шаг 4. Персистентность

```bash
docker compose down        # данные в named-volume остаются
docker compose up          # балансы после сценариев 1-3 на месте
```

`docker compose down -v` — снести вместе с данными БД (вернуться к чистому состоянию).

## Что зафиксировать
- Все три сценария прошли через контейнеры (200 / 422 / 503).
- Данные пережили `down`/`up`.
- Реальные тела ответов (200/404/422/503) вписать в таблицу исходов в `transfer_service/README.md`
  (там сейчас плейсхолдеры `TODO`).
