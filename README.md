# java-prep — событийная версия (Неделя 3)

Учебная двухсервисная система перевода денег под собес в финтех.

- **account-service** (`:8081`) — счета: создание, баланс, `withdraw`/`deposit`, атомарный
  перевод между двумя счетами одной БД. Своя БД `account_db`.
- **transfer-service** (`:8082`) — оркестрация перевода: принимает запрос, ведёт статус,
  общается с account-service **через события Kafka**. Своя БД `transfer_db`.

> Статус: **Неделя 3, День 2 — оба пути на Kafka, второго брокера в проекте нет.** Решение по
> переводу (COMPLETED или FAILED) принимается один раз, сохраняется и на любую повторную доставку
> воспроизводится, а не пересчитывается. Retry/DLT — Day 3, outbox — Day 4–5. См. «Известный долг».

## Событийный поток перевода

```
POST /transfers
  └─ transfer-service: Transfer=PENDING (коммит), 202 + transferId
     └─ send TransferRequested ──► transfer.requested.v1 (key = fromAccountId)        [асинхронно]
        account-service (группа account-service), ОДНА локальная @Transactional:
          INSERT processed_transfer … ON CONFLICT DO NOTHING
            ├─ строка уже есть → прочитать сохранённое решение (повтор)
            └─ вставили → правила → withdraw/deposit ИЛИ отказ → сохранить outcome + reason
          send TransferResult ──► transfer.result.v1 (key = transferId)               [синхронно]
          листенер вернулся → оффсет запроса коммитится
        transfer-service (группа transfer-service):
          markCompleted / markFailed (из терминального статуса не уходим, повтор — no-op)
```

Статус перевода клиент опрашивает через `GET /transfers/{id}` (202 + polling), т.к. обработка
асинхронная. Между `PENDING` и терминальным статусом система **eventual consistent** — это by design.

## Kafka design

| Решение | `transfer.requested.v1` | `transfer.result.v1` |
|---|---|---|
| Событие | `TransferRequested` | `TransferResult(outcome, failureReason)` |
| Продьюсер = владелец (`NewTopic` в `KafkaTopicConfig`) | transfer-service | account-service |
| Консьюмер / группа | account-service / `account-service` | transfer-service / `transfer-service` |
| Партиции / RF | 3 / 1 | 3 / 1 |
| Ключ | `fromAccountId` | `transferId` |
| Публикация | асинхронно, из HTTP-потока, `whenComplete` | синхронно, из листенера, ждём подтверждения |

Общее для обоих топиков:

- Суффикс версии `.v1` — задел на несовместимую эволюцию схемы (`v2` рядом, а не ломать `v1`).
- Один брокер → RF > 1 невозможен. 3 партиции = до 3 параллельных консьюмеров в группе.
- У брокера `auto.create.topics.enable=false`: топик создаёт владелец события. Опечатка в имени или
  ранний консьюмер не создадут молча топик с дефолтами брокера. `spring.kafka.admin.fail-fast=true`:
  нет брокера или топик не создать — сервис не стартует.
- Имена — в `KafkaNames` каждого сервиса; общего модуля нет намеренно (см. «Сериализация»).

### transfer.requested.v1: ключ `fromAccountId`

- **Порядок.** Kafka упорядочивает записи только внутри партиции. Один ключ → всегда одна партиция →
  в группе её читает ровно один консьюмер. Все списания с одного счёта обрабатываются
  **последовательно и в порядке отправки**.
- **`@Version` (optimistic locking).** Параллельные переводы *с одного счёта* не конкурируют за его
  версию. Конфликт остаётся по **счёту получателя**: `A→C` и `B→C` могут лежать в разных
  партициях. Ключ снижает число конфликтов, но не устраняет их; конфликт — инфраструктурная ошибка,
  она уходит в повтор.
- **Почему не `transferId`.** На один перевод в этом топике одно событие — упорядочивать по
  `transferId` нечего.
- **Рост числа партиций.** Партиция = `hash(key) % N`; при смене `N` ключ переезжает, и на
  переходе порядок по ключу нарушается. Партиции закладывают с запасом, расширяют при нулевом lag.
- **Цена.** «Горячий» счёт → перекос нагрузки на одну партицию.
- **Нюанс.** `@KafkaListener` по умолчанию `concurrency=1`: один инстанс читает все 3 партиции
  одним потоком. Встречные переводы `A→B` и `B→A` при нескольких консьюмерах не ловят deadlock:
  `hibernate.order_updates=true` упорядочивает UPDATE счетов по id.

### transfer.result.v1: ключ `transferId`

- **Что упорядочивать на стороне transfer-service.** События *одного перевода*: первый результат и
  его переиздания при повторах. Счёт transfer-service не хранит и не обновляет — порядок по счёту
  ему ничего не даёт.
- **Какую строку обновляет событие.** Ровно одну: `transfer` с `id = transferId`. Два события
  конкурируют за строку, только если это события одного перевода (повтор, replay). С ключом
  `transferId` они попадают в одну партицию и обрабатываются одним потоком по очереди — конфликта
  `@Version` между ними нет, второе видит терминальный статус и делает no-op.
- **Почему ключи топиков разные.** Ключ выбирают по состоянию, которое меняет консьюмер. Консьюмер
  запросов меняет счета — ключ счёта. Консьюмер результатов меняет перевод — ключ перевода. Плюс
  `transferId` равномерно распределяет результаты по партициям, без «горячих» счетов.

### Listeners

- `listeners` — где брокер **слушает** (bind): `INTERNAL://:9092`, `EXTERNAL://:29092`, `CONTROLLER://:9093`.
- `advertised.listeners` — какой адрес брокер **отдаёт клиенту в метаданных**; клиент использует
  bootstrap только для первого запроса, дальше ходит по адвертайзнутому адресу. Контейнерам —
  `kafka:9092`, сервисам из IDE — `localhost:29092`.
- Классика «подключается, но не получает сообщения»: если наружу адвертайзить `kafka:9092`, клиент
  из IDE подключится к `localhost:29092`, получит `kafka:9092` и не сможет его разрезолвить.

### Продьюсеры

- `StringSerializer` для ключа, `JsonSerializer` для значения, без type headers.
- `acks=all` + `enable.idempotence=true` (в kafka-clients 3.x+ это и так дефолт; явно — как документация).
- **Идемпотентный продьюсер** отбрасывает дубли от *внутренних ретраев клиента* (ack потерялся в
  сети) по `(PID, sequence)` — в пределах одной сессии продьюсера и одной партиции. После рестарта
  PID новый, повторный `send()` из приложения — новое сообщение. От этого защищает дедуп консьюмера,
  от потери между коммитом в БД и `send()` — outbox.
- Таймауты заданы явно в обоих сервисах: `max.block.ms` = 5 с (сколько `send()` ждёт метаданные,
  потом бросает сразу), `delivery.timeout.ms` = 10 с (сколько ждать подтверждения брокера, потом
  future с ошибкой), `request.timeout.ms` = 5 с (ограничение kafka-clients:
  `delivery.timeout.ms >= linger.ms + request.timeout.ms`).

**Почему `TransferRequested` асинхронно, а `TransferResult` синхронно.** Из HTTP-потока не ждём
брокер, чтобы не держать запрос клиента; из листенера ждём, потому что иначе контейнер закоммитит
оффсет запроса раньше, чем брокер подтвердит результат, и потерянный результат никто не
переотправит.

- **transfer-service** (HTTP-поток): синхронный отказ (нет метаданных за `max.block.ms`) — запись
  точно не ушла, перевод закрывается `FAILED`, клиент получает `503`. Асинхронный отказ (нет
  подтверждения за `delivery.timeout.ms`) — клиент уже получил `202`, запись могла дойти, статус не
  трогаем, лог error (dual write, см. долг).
- **account-service** (листенер): `send(...).get(app.kafka.publish-timeout)`, ошибка пробрасывается
  наружу. Порядок срабатывания: `max.block.ms` (5 с, `send()` бросает `KafkaException: Send failed`
  с причиной «Topic … not present in metadata»), затем `delivery.timeout.ms` (10 с, future
  завершается `TimeoutException: Expiring N record(s)`), и только потом `publish-timeout` (15 с) —
  страховка на случай, если продьюсер завис дольше своих таймаутов. В логе контейнера это
  `ListenerExecutionFailedException` → `ResultPublicationException` → причина от продьюсера.

### Консьюмеры

- `auto-offset-reset: earliest` срабатывает **только** когда у группы нет закоммиченного оффсета для
  партиции (новая группа/партиция) или оффсет вне диапазона (данные удалены retention).
- **AckMode по умолчанию — `BATCH`**, `enable.auto.commit=false`: оффсеты коммитятся после того, как
  листенер обработал все записи одного `poll()`. Исключение из листенера → `DefaultErrorHandler`
  (10 попыток без паузы, затем лог и пропуск с коммитом). Retry/DLT — Day 3.
- `ErrorHandlingDeserializer` поверх `JsonDeserializer` — битый JSON не зацикливает партицию. Цена:
  `DeserializationException` не ретраится, запись уходит в recoverer (лог ERROR), оффсет
  коммитится — **сообщение потеряно** до появления DLT.
- Битый контракт (нет `transferId`; результат без `outcome` или по неизвестному переводу) —
  логируется и пропускается: повтор не поможет.

### Сериализация: без type headers + тип по умолчанию

У DTO в сервисах разные пакеты (`com.myapp.transfer_service…` / `com.myapp.account_service…`). По
умолчанию `JsonSerializer` кладёт FQCN класса в заголовок `__TypeId__`, и консьюмер падает, не найдя
класс. Решение: продьюсер `spring.json.add.type.headers=false`, консьюмер
`spring.json.use.type.headers=false` + `spring.json.value.default.type=<свой DTO>`.

- **Почему не type mapping:** в каждом топике один тип события; контракт — имя топика + JSON-схема.
- **Почему не общий модуль с DTO:** это shared kernel — сервисы связываются версией артефакта и
  синхронными релизами. Каждый сервис владеет своей моделью события и читает толерантно.
- `occurredAt` (`Instant`) сериализуется числом секунд с дробной частью — так пишет `ObjectMapper`
  `JsonSerializer` по умолчанию; это часть контракта.

## Решение по переводу принимается один раз

Таблица `processed_transfer` — по смыслу Idempotency-Key платёжных API: сервер хранит ответ на первый
запрос и возвращает его на повтор, а не выполняет операцию снова.

| Колонка | Смысл |
|---|---|
| `transfer_id` (PK) | арбитр конкурентных дублей: второй `INSERT … ON CONFLICT DO NOTHING` ждёт на уникальном ключе, пока первая транзакция не закончится |
| `outcome` | `COMPLETED` / `FAILED` |
| `failure_reason` | причина отказа, та же на каждый повтор |

`AccountServiceImpl.transfer` в одной транзакции: занять `transferId` → проверить правила (нет
счёта, тот же счёт, разные валюты, неверная сумма, не хватает денег) → сдвинуть деньги **или**
записать отказ → сохранить исход. Бизнес-отказ возвращается значением (`TransferResolution`), а не
исключением — исключение откатило бы запись отказа. Инфраструктурная ошибка (БД, optimistic lock,
брокер результата) откатывает всё: исход не записан, будет повторная доставка.

**Миграция старых строк.** После `ddl-auto: update` у строк, записанных до W3 Day 2, `outcome = NULL`.
Они читаются как `COMPLETED`, и это фактически верно: раньше маркер переживал только успешный
перевод — при бизнес-отказе транзакция откатывала его вместе с деньгами. Значит, в таблице не могло
оказаться ни одного отказа. `down -v` не нужен.

## Стек

- Java 21, Spring Boot 3.5 (Web, Data JPA, Validation, **Spring for Apache Kafka**)
- PostgreSQL 16
- Apache Kafka 4.4 (KRaft, один узел), kafka-ui
- Docker (multi-stage) + docker-compose

## Карта портов

| Компонент | Внутри сети | На хосте |
|---|---|---|
| account-service | `account-service:8081` | `localhost:8081` |
| transfer-service | `transfer-service:8082` | `localhost:8082` |
| account-db (Postgres) | `account-db:5432` | `localhost:5435` |
| transfer-db (Postgres) | `transfer-db:5432` | `localhost:5436` |
| kafka | `kafka:9092` | `localhost:29092` |
| kafka-ui | `kafka-ui:8080` | `localhost:8090` |

Внутри docker-сети сервисы ходят друг к другу и к БД **по именам сервисов**, не по `localhost`.
Порты на хосте задаются в `.env`; если 5435 уже занят другим проектом, поменяй `ACCOUNT_DB_PORT`.

## Конфигурация (env)

Compose читает корневой `.env` и подставляет значения в `docker-compose.yaml`. Шаблон —
[.env.example](.env.example):

```bash
cp .env.example .env
```

Креды БД приходят в приложения **через env** (`DB_USER`/`DB_PASSWORD`), не зашиты в образ.
Kafka-переменные: теги образов (`KAFKA_IMAGE_TAG`, `KAFKA_UI_IMAGE_TAG`), `KAFKA_CLUSTER_ID`
(см. комментарий в шаблоне), порты `KAFKA_EXTERNAL_PORT` / `KAFKA_UI_PORT`.

Профиль в контейнерах переключается через `SPRING_PROFILES_ACTIVE=docker` (задаётся в compose).

## Запуск всего стека (одна команда)

```bash
docker compose up --build
```

Поднимутся `account-db`, `transfer-db`, `kafka`, `kafka-ui`, `account-service`, `transfer-service`.
Приложения стартуют **после** того, как их БД и `kafka` прошли healthcheck
(`depends_on: service_healthy`). Таблицы создаются на первом старте (`ddl-auto=update`), топики —
на старте своих владельцев.

Остановить / снести с данными:

```bash
docker compose down            # остановить, данные БД в volume сохранятся (топики Kafka — нет)
docker compose down -v         # снести вместе с данными БД
```

## Засев данных

После первого старта (таблицы уже созданы):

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

Сид заводит Alice (`1111…1111`, баланс 1000) и Bob (`2222…2222`, баланс 0).

## Скрипты

Всё, что прогоняется руками, лежит в [scripts/](scripts/) (bash; на Windows — Git Bash):

| Скрипт | Назначение |
|---|---|
| `scripts/acceptance-w3d2.sh [scenario…]` | приёмка W3 Day 2: `up happy result-message result-durability failed-replay result-replay duplicate-result` |
| `scripts/acceptance-w3d1.sh [scenario…]` | приёмка W3 Day 1 (путь запроса): `up happy message durability duplicate replay` |
| `scripts/kafka.sh [-t requested\|result] [-g account\|transfer] <cmd>` | отладка Kafka: `topics`, `describe`, `consume`, `group`, `reset-earliest`, `produce` |
| `scripts/lib.sh` | общие хелперы (подключается через `source`) |

Сценарии приёмки заводят свежие счета на каждый прогон, поэтому история топиков не влияет на
проверки балансов.

## Прогон сценариев

Шаги и результаты — в [TESTING.md](TESTING.md).

## Известный долг (норма на сейчас)

- **Dual write на стороне запроса.** `Transfer=PENDING` коммитится, затем `kafkaTemplate.send()`.
  Синхронный отказ продьюсера закрывается (`FAILED` + `503`), но остаются падение transfer-service
  между коммитом и `send()` и асинхронный отказ после `202` — перевод навсегда `PENDING`. В коде
  помечено `// known gap: dual write, see outbox`. Лечится **outbox** (W3 Day 4–5).
- **⚠️ Повторы без паузы, затем пропуск.** Дефолтный `DefaultErrorHandler` (`FixedBackOff(0, 9)`)
  делает 10 попыток подряд и пропускает запись, закоммитив оффсет. Что это значит после Day 2:
  - account-service, деньги закоммичены, но брокер не подтвердил результат дольше, чем длится серия
    попыток — исход сохранён, но результат не опубликован, запрос пропущен: деньги ушли, перевод
    `PENDING`. Раньше это окно было и при «успешной» публикации без подтверждения — оно закрыто
    синхронной публикацией;
  - account-service, инфраструктурная ошибка до решения (БД, optimistic lock) дольше серии попыток —
    денег не двигали, решения нет, перевод `PENDING`;
  - transfer-service, БД недоступна дольше серии попыток — результат пропущен, перевод `PENDING`,
    хотя в account-service решение уже есть.
  Лечится backoff + DLT (W3 Day 3) и reconciliation (сверка `PENDING` с `processed_transfer`).
- **Битые сообщения теряются.** Ошибки десериализации не ретраятся; сообщения без `transferId`,
  результаты без `outcome` или по неизвестному переводу логируются и пропускаются. DLT — W3 Day 3.
- **Retry/DLQ из W2 Day 4** в репозиторий не попал — заменяется Kafka-версией на Day 3.
- **Схема из Hibernate** (`ddl-auto: update`): версионированных миграций нет; Flyway/Liquibase — позже.
- **Компенсаций/саг нет.** В рамках одной БД account-service они не нужны (перевод атомарен одной
  локальной транзакцией); понадобятся, когда счета разъедутся по разным БД.

Закрыто на W3 Day 2: replay больше не переисполняет бизнес-отказы (исход сохраняется и
воспроизводится), результат не теряется из-за асинхронной публикации, второго брокера и его
старой очереди в проекте нет.

## Локальная разработка без контейнеров

Профиль `local` (БД и Kafka из compose, сами приложения через `mvnw`; Kafka — `localhost:29092`) —
см. README модулей: [account-service](account-service/README.md),
[transfer-service](transfer_service/README.md).
