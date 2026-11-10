# W3 / Day 1 — Findings: TransferRequested на Kafka

> Diff: `git diff 7cc8d69..HEAD` (HEAD = `0512d2c`). Ревью 2026-11-10.
> Проверено по факту: `./mvnw verify` — зелёный (account 18, transfer 17 тестов).
> `./mvnw verify -Pintegration` 2026-11-10 не прошёл по окружению: Docker Desktop выключен,
> Testcontainers не нашёл Docker; 2026-11-08 на `221589a` тот же прогон был зелёный.
> Поведение `KafkaTemplate` и `DefaultErrorHandler` сверено с байткодом spring-kafka 3.3.16 /
> kafka-clients 3.9.2 из `~/.m2`.

## 0. Статус после фиксов (2026-11-10)

| # | Статус | Что сделано |
|---|---|---|
| K1 | ✅ | `max.block.ms`=5 с, `request.timeout.ms`=5 с, `delivery.timeout.ms`=10 с. Синхронный отказ продьюсера → `TransferRequestNotPublishedException` → перевод `FAILED` + `503`; асинхронный — лог в `whenComplete`, статус не трогаем. README описывает оба пути. Тест `TransferServiceImplTest`. |
| K2 | ✅ | account: сообщение без `transferId` логируется и пропускается без публикации результата. transfer: результат без `transferId`/`outcome` или по неизвестному переводу логируется и пропускается, а не возвращается в очередь. В долге README. |
| K3 | ✅ | Комментарий в листенере переписан честно; синхронное подтверждение — в W3 Day 2. |
| K4 | ✅ | `TransferServiceContextIT`: контекст целиком + настройки продьюсера доходят до фабрики. |
| K5 | ⚠️ | `KafkaConsumerConfigIT` фиксирует конфиг десериализации; сквозной тест через брокер — W3 Day 3 (Testcontainers Kafka). |
| K6 | ✅ | Тесты на успех (`COMPLETED`), `AccountNotFound`, пропуск без `transferId`. |
| K7 | ✅ | `failed-replay` проверяет баланс (число, не пустая строка), статус `FAILED` и падает, если gap не воспроизвёлся. |
| K8 | ✅ | Сценарии работают на свежих счетах прогона (`ensure_accounts`), история топика не влияет. |
| K9 | ✅ | `spring.kafka.admin.fail-fast=true`; в тестах `auto-create=false`. |
| K10 | ✅ | `hibernate.order_updates=true`. |
| K11 | ✅ | Консьюмер проверяет `amount > 0` и масштаб ≤ 4 до маркера. |
| K12 | ✅ | Healthcheck — `kafka-topics.sh --list`. |
| K13 | ✅ | Оставлено с комментарием, зачем. |
| K14 | ✅ | Пометки `known gap` в `AccountServiceImpl` и листенерах. |
| K15 | ✅ | Комментарий в `.env.example`. |
| Код-стайл | ⚠️ | Сделано: суффиксы `Dto`, `TransferOutcome` → `messaging/dto`, `fetchAccount`, `KafkaNames` без чужой группы и партиций, `RabbitNames` без чужой очереди, `transfer-service` в `application.name`, порядок параметров `updateTransferStatus`, MDC без `"null"`, комментарии в листенерах на русском. Не сделано: переименование пакетов и каталога `transfer_service` (большой рефакторинг путей, отдельное решение), интерфейсы `*Service` + `*Impl` (оставлены). |
| Структура | ⏭ | Тонкий листенер и `ProcessedTransfer` вне `model/` — вместе с фиксацией исхода в W3 Day 2. |

## 1. Резюме

Путь `TransferRequested` на Kafka собран правильно: ключ, сериализация без type headers,
идемпотентный продьюсер, дедуп через `ON CONFLICT DO NOTHING` под `Propagation.MANDATORY`.
🔴-находок нет: деньги не дублируются и не теряются сверх того, что уже записано в известном долге.
Главный риск — **поведение на отказах брокеров не совпадает с тем, что написано в README и
комментариях**: при недоступной Kafka клиент получает `500` через 60 секунд, а не `202`
(K1); на result-стороне любое исключение крутится в RabbitMQ бесконечно (K2); комментарий
«ошибки публикации пробрасываются» верен только для обрыва соединения (K3). Приёмка
(`acceptance-w3d1.sh`) ещё не прогнана: в `TESTING.md` все строки ⬜, а сообщение ни в одном
автотесте не проходит через Kafka.

## 2. Таблица находок

| # | Приоритет | Где | Проблема | Почему | Направление фикса |
|---|---|---|---|---|---|
| K1 | 🟡 | `transfer_service/.../messaging/TransferRequestedPublisher.java:35-36`, `README.md:80-81` | `send()` ведёт себя по-разному в одной и той же аварии. Если метаданных топика нет (брокер недоступен с момента старта, топик не создан), `KafkaProducer.send()` ждёт их в HTTP-потоке до `max.block.ms` = 60 с, возвращает уже завершённый future, и `KafkaTemplate` бросает `KafkaException("Send failed")` **синхронно**. До `whenComplete` дело не доходит, клиент получает `500` от catch-all в `GlobalExceptionHandler`, а `Transfer=PENDING` уже в БД. Если метаданные закэшированы (брокер упал после старта), запись уходит в буфер, клиент получает `202`, а ошибка придёт в `whenComplete` через `delivery.timeout.ms` = 120 с. | Один и тот же отказ даёт клиенту два разных контракта (`500` через минуту или `202`). При `500` клиент повторит POST и создаст второй перевод, первый навсегда останется PENDING. Каждый запрос держит Tomcat-поток 60 с: при аварии брокера пул потоков кончается, и встаёт даже `GET /transfers/{id}`. README описывает только блокировку и обещает, что ошибку обработает `whenComplete`. | Явно задать `max.block.ms` и `delivery.timeout.ms` (секунды, не минуты). Решить контракт при недоступном брокере: `503` + перевод в терминальный статус ошибки публикации, либо всегда `202` и outbox. Описать в README оба пути (синхронное исключение и асинхронный callback). Сама дыра dual write — известный долг, его не трогать. |
| K2 | 🟡 | `transfer_service/.../messaging/AccountTransferResultListener.java:17-25`, `.../service/TransferStatusService.java:60-63`, `.../service/TransferServiceImpl.java:58-60`, `account-service/.../service/AccountServiceImpl.java:82-84`, `.../messaging/TransferRequestedListener.java:54-58` | Любое исключение в result-листенере (`TransferNotFoundException`, `findById(null)`, `outcome == null`) RabbitMQ по умолчанию возвращает в очередь, и оно повторяется бесконечно. Путь до этого реален: `TransferRequested` без `transferId` (console producer, баг продьюсера) → `InvalidAccountOperationException` в `AccountServiceImpl:82-84` → листенер считает это бизнес-отказом и публикует **FAILED с `transferId = null`** → `markFailed(null)` → `findById(null)` бросает → requeue → и так по кругу. | Poison message на result-пути: горячий цикл в логах и CPU, остальные результаты обрабатываются с задержкой. В README «Известный долг» этого нет. На W3 D2 вопрос переедет в Kafka без изменений. | На account-стороне сообщение без `transferId` — не бизнес-отказ, а битый контракт: залогировать и не публиковать результат (на Day 3 — в DLT). На result-стороне отделить не-retryable ошибки (`AmqpRejectAndDontRequeueException` или `default-requeue-rejected=false`). Внести в известный долг до Day 2. |
| K3 | 🟡 | `account-service/.../messaging/TransferRequestedListener.java:36-38`, `.../messaging/AccountTransferResultPublisher.java:15-16` | Комментарий «Publication errors must propagate so the container does not acknowledge a lost result» обещает больше, чем делает код. `RabbitTemplate.convertAndSend` без publisher confirms и `mandatory` бросает исключение только при обрыве соединения. Сообщение без маршрута (очередь `transfer.result.queue` ещё не объявлена) или потерянное брокером до записи на диск уходит «успешно», листенер возвращается, оффсет коммитится, результат пропадает молча. | Тот же класс ошибки повторится на Day 2: если result-событие в Kafka отправлять асинхронно, как `TransferRequestedPublisher`, оффсет закоммитится раньше, чем брокер подтвердит запись (`acks=all`), и это окно потери результата. | Переписать комментарий точно. На Day 2 в листенере дожидаться результата отправки (с таймаутом) до возврата из метода, чтобы оффсет коммитился только после подтверждения брокером. Если Rabbit-путь задержится — включить confirms + returns. |
| K4 | 🟡 | `transfer_service/src/test/...` (нет `@SpringBootTest`; `TransferServiceApplicationTests` удалён в `221589a`), `TransferConcurrencyIT.java:25` (`@DataJpaTest`) | Ни один тест transfer-service не поднимает контекст приложения. Внедрение `KafkaTemplate<String, TransferRequestedMessage>`, бин `NewTopic`, биндинг `spring.kafka.producer.properties` и профили в CI не проверяются. | Опечатка в `"[enable.idempotence]"` или поломка wiring проходит CI зелёной. Это ровно тот случай «тест врёт», за который спрашивают: CI зелёный, а сервис не стартует. | Минимум — context-load тест с выключенным автостартом брокерных компонентов. На Day 3 — IT с Testcontainers Kafka, который реально отправляет запись. |
| K5 | 🟡 | `account-service/.../AccountTransferIT.java:28`, `src/test/resources/application.properties:3`, `TransferRequestedListenerTest` (unit, моки) | Ни в одном автотесте сообщение не проходит через Kafka. Контракт сериализации (без type headers + `value.default.type`), `ErrorHandlingDeserializer`, ключ и коммит оффсета проверяются только ручной приёмкой, а она не прогнана (`TESTING.md`, все строки ⬜). | Главная ловушка дня — DTO в разных пакетах — сейчас закрыта только конфигом, который ничто не проверяет. Переименуешь поле в одном сервисе — CI останется зелёным. | Day 3: Testcontainers Kafka. Сериализатор продьюсера → конфиг консьюмера → проверка полей; отдельный тест на битый JSON (запись пропущена, оффсет сдвинулся). |
| K6 | 🟡 | `account-service/.../messaging/TransferRequestedListenerTest.java:43-91` | Не покрыты две ветки `process()`: успешный путь с проверкой `COMPLETED` (`publicationFailureIsNotConvertedToFailedResult` проходит по нему, но проверяет только исключение) и `AccountNotFoundException`. | Ветку `COMPLETED` можно сломать (например, вернуть FAILED), и тесты останутся зелёными. Мульти-catch из трёх исключений проверен на двух. | Добавить тест на успех с проверкой `outcome`. Бизнес-исключения прогнать параметризованным тестом. |
| K7 | 🟡 | `scripts/acceptance-w3d1.sh:147-170` (`failed-replay`) | Сценарий ничего не проверяет: обе ветки (`gap подтверждён` и `gap не воспроизвёлся`) завершаются с кодом 0. Проверка `a + 0 == 0` (стр. 164) срабатывает и на пустой строке, если `balance` ничего не вернул. Статус перевода только печатается (стр. 162), не сравнивается. | Нарушено правило из `CLAUDE.md`: скрипты сами проверяют результат и падают с `exit 1`. Сценарий выглядит как доказательство gap, а проходит при любом исходе. | Зафиксировать ожидаемый исход (gap воспроизводится, пока не закрыт на Day 3): проверить `bob == 0`, статус `FAILED` и что баланс — число, иначе `fail`. После фикса Day 3 ожидание инвертировать. |
| K8 | 🟡 | `scripts/acceptance-w3d1.sh:121-139` (`replay`) | Результат `replay` зависит от истории топика. Любой ранее отклонённый перевод (ручной сценарий «нехватка средств», прошлые эксперименты), у плательщика которого теперь есть деньги, при replay исполнится (известный gap). Проверки `alice/bob не изменились` упадут. Сценарий проходит только на чистом топике. | Ложное падение на демо. И обратная ловушка: проверка `balance_sum unchanged` (стр. 139) не доказывает отсутствие двойного списания — сумма балансов не меняется при любом переводе, даже повторном. Доказательство дают только балансы конкретных счетов. | Задокументировать предусловие (чистый стек / `down`) или проверять только переводы этого прогона. Убрать `balance_sum` из аргументов «дублей нет» — и в README/ТЗ тоже. |
| K9 | 🟡 | `transfer_service/.../messaging/KafkaTopicConfig.java:15-21`, `transfer_service/src/main/resources/application.yaml:11-18` | `KafkaAdmin` по умолчанию не fail-fast: если брокер недоступен при старте (профиль `local` без поднятой Kafka), сервис стартует **без топика**. При `auto.create.topics.enable=false` каждый POST дальше упирается в K1: 60 секунд ожидания и `500`. | Ошибка конфигурации всплывает не на старте, а на первом переводе и выглядит как авария брокера. | `spring.kafka.admin.fail-fast=true` (или readiness-проверка наличия топика): нет топика — сервис не стартует. |
| K10 | 🟢 | `account-service/.../service/AccountServiceImpl.java:90-103` | При двух и более консьюмерах (`concurrency > 1` или несколько инстансов) встречные переводы `A→B` и `B→A` обновляют строки в противоположном порядке (UPDATE идут в порядке загрузки: from, затем to). Postgres ловит deadlock, исключение уходит в ретрай. Сейчас `concurrency=1` — не воспроизводится. | Частый вопрос на интервью про переводы: «как избегаешь дедлока при встречных переводах». | Детерминированный порядок блокировок (загружать и обновлять счета по возрастанию id) или `hibernate.order_updates=true`; объяснить словами. |
| K11 | 🟢 | `account-service/.../service/AccountServiceImpl.java:102-103`, `model/Account.java` | Консьюмер доверяет масштабу `amount` из события. `@Digits(fraction = 4)` проверяется только в REST transfer-service; запись с `amount = 0.00005` из console producer спишется, а `NUMERIC(19,4)` при записи округлит баланс. | Граница доверия: консьюмер не валидирует контракт события. Копейки из воздуха или в никуда. | Проверять масштаб и знак на входе консьюмера; нарушение — битый контракт (как в K2), не перевод. |
| K12 | 🟢 | `docker-compose.yaml:134` | Healthcheck `kafka-broker-api-versions.sh` проверяет только, что брокер отвечает на ApiVersions, но не готовность метаданных и кворума контроллера. | На одном узле KRaft обычно хватает; на интервью спросят, чем liveness отличается от readiness. | Для readiness — `kafka-topics.sh --list` или `kafka-metadata-quorum.sh describe --status`. |
| K13 | 🟢 | `account-service/src/main/resources/application.yaml:20` | `spring.json.trusted.packages` ни на что не влияет при `use.type.headers=false`: доверенные пакеты проверяются только для типа из заголовка. | Мёртвая настройка путает при чтении («мы что-то ограничиваем?»). | Убрать или подписать, зачем оставлена на будущее (type mapping). |
| K14 | 🟢 | `account-service/.../service/IdempotencyService.java:17-21`, `AccountServiceImpl.java:88`, `TransferRequestedListener.java:60` | В коде нет пометок `// known gap:` для replay бизнес-отказов и для отсутствия retry/DLT, хотя у dual write пометка есть (`TransferRequestedPublisher.java:33`). | Непоследовательно: читатель кода не узнает про долг без README. | Короткие пометки со ссылкой на README и на день плана. |
| K15 | 🟢 | `.env.example:25` | `KAFKA_CLUSTER_ID=MkU3OEVBNTcwNTJENDM2Qk` — это пример из документации Kafka, а комментарий строкой выше говорит «генерируется один раз». | Для dev безвредно, но противоречит собственной инструкции. | Оставить с пометкой «пример из документации, для dev ок» или пустым с командой генерации. |

### 2.1. Точность известного долга в README

| Пункт README | Точно? | Что не так / чего не хватает | Пометка в коде |
|---|---|---|---|
| Dual write (`README.md:198-200`) | ⚠️ | Не сказано, что при недоступной Kafka клиент получает `500` после 60 с, а не `202` (см. K1). | ✅ `TransferRequestedPublisher.java:33-34` |
| Потеря result-события (`README.md:201-204`) | ⚠️ | Не хватает самого частого случая: деньги закоммичены, RabbitMQ недоступен дольше нескольких миллисекунд. 10 попыток `DefaultErrorHandler` идут без паузы и заканчиваются почти мгновенно, запись пропускается, деньги ушли, перевод PENDING навсегда. То же касается таблицы отказов в DEFENSE.md: «самовосстановление» верно, только если брокер вернулся за время этой серии попыток. | — |
| Replay бизнес-отказов (`README.md:205-210`) | ✅ | Описание и воспроизведение точные; но сценарий `failed-replay` не проверяет результат (K7). | ❌ (K14) |
| Retry/DLT (`README.md:211-213`) | ✅ | «10 быстрых попыток, затем пропуск» — точно: `FixedBackOff(0, 9)`. Добавить: `DeserializationException` по умолчанию не ретраится вообще, запись сразу уходит в recoverer (ERROR в лог) и пропускается. | ❌ (K14) |
| `ErrorHandlingDeserializer` (`README.md:92-93`) | ⚠️ | «Не зацикливает партицию» — верно, но надо дописать: битая запись **теряется** (лог ERROR, оффсет коммитится, DLT нет). | — |
| Result-листенер и poison message | ❌ | Не описано (K2). | — |

### 2.2. Фактические пути (ответы на обязательные вопросы ревью)

**Битый JSON.** `ErrorHandlingDeserializer` ловит ошибку делегата `JsonDeserializer`, отдаёт
запись с `null` и заголовком исключения. Контейнер передаёт `DeserializationException` в
`DefaultErrorHandler`; этот тип в списке не-retryable, поэтому без ретраев → recoverer по
умолчанию (лог ERROR) → оффсет коммитится → запись пропущена навсегда. Партиция не стоит,
сообщение потеряно. Валидный JSON с пропущенными полями проходит десериализацию и ломается дальше:
без `amount` → `InvalidAccountOperationException` после маркера → откат → FAILED; без
`transferId` → K2.

**account-service стартует раньше, чем создан топик.** Контейнер не падает
(`missing-topics-fatal` по умолчанию `false`), консьюмер подписывается на несуществующий топик,
пишет WARN `UNKNOWN_TOPIC_OR_PARTITION` и ждёт. Когда transfer-service создаст топик, клиент
подхватит его при обновлении метаданных, получит партиции, оффсетов у группы нет →
`earliest` → прочитает с начала. Потерь нет. Обратный случай опаснее: transfer-service без
топика (K9).

**Когда коммитится оффсет.** `AckMode.BATCH`, автокоммит Kafka выключен:
1. `poll()` вернул пачку записей;
2. для каждой: `accountService.transfer()` — маркер + деньги, коммит БД;
3. `publishTransferResult()` — запись в канал RabbitMQ;
4. листенер вернулся; после обработки всей пачки контейнер коммитит оффсеты.

Окна: падение между 2 и 4 → повтор записи → дубль → COMPLETED ещё раз (дубль безопасен).
Падение между 3 и 4 → то же. Потеря — только если шаг 3 «успешен», но результат не дошёл (K3),
или если шаг 3 падает дольше серии ретраев (2.1, потеря result-события).

**БД недоступна в листенере.** Исключение не попадает в catch-список и летит из листенера.
`DefaultErrorHandler`: `FixedBackOff(0, 9)` — 10 попыток подряд без паузы, затем recoverer
(лог ERROR) и коммит оффсета. Денег не двигали, перевод навсегда PENDING. README описывает это
точно (2.1).

**`ObjectOptimisticLockingFailureException`** (конфликт `@Version` по счёту получателя) — тот же
путь: исключение при коммите транзакции → проброс → повтор без паузы. Обычно вторая попытка
читает свежую версию и проходит; при исчерпании 10 попыток — пропуск и PENDING. Не ретраится
отдельно, не превращается в FAILED.

**Продьюсер.** `acks=all` и `enable.idempotence=true` заданы в одном месте
(`transfer_service/.../application.yaml:15-17`), не перебиты; `retries` и
`max.in.flight.requests.per.connection` не заданы — дефолты (`Integer.MAX_VALUE`, 5) совместимы с
идемпотентностью.

**listeners.** Контейнер → `kafka:9092` (INTERNAL); IDE → `localhost:${KAFKA_EXTERNAL_PORT}`
(EXTERNAL). Порт в `KAFKA_ADVERTISED_LISTENERS` и проброс `ports` берутся из одной переменной
(`docker-compose.yaml:115,122`), внутренний порт фиксирован 29092 — оба пути согласованы.
Оговорка: профиль `local` читает `KAFKA_EXTERNAL_PORT` из окружения процесса, а не из `.env`
(стр. 18/21 `application-local.yaml`): при смене порта в `.env` IDE продолжит ходить на 29092.

**`insertIfAbsent` + `MANDATORY`.** `MANDATORY` гарантирует, что маркер пишется только внутри
уже открытой транзакции. Вызов вне транзакции падает сразу (`IllegalTransactionStateException`),
а не коммитит маркер отдельно от денег («пометил, но не подвигал»). Маркер переживает только
успешный перевод: все исключения после `markProcessed` (`AccountServiceImpl.java:90-103`:
счёт не найден, разные валюты, сумма ≤ 0, нехватка средств) — `RuntimeException`, транзакция
откатывается вместе с маркером. Значит, «дубль → COMPLETED» верен во всех ветках.

## 3. Код-стайл (построчно)

- `account-service/src/main/java/com/myapp/account_service/**`, `transfer_service/.../com/myapp/transfer_service/**` — было `com.myapp.account_service` → как должно быть `com.myapp.accountservice` — Java-конвенция для пакетов: только строчные, без `_`; подчёркивание обычно ставят, только когда имя иначе невалидно.
- Каталоги модулей — было `account-service/` и `transfer_service/` → одинаково `transfer-service/` — один стиль имён модулей; сейчас ещё и `artifactId` `transfer_service` (`transfer_service/pom.xml`) против `account-service`.
- `transfer_service/src/main/resources/application.yaml:10` — было `name: transfer_service` → `transfer-service` — совпадает с именем сервиса в compose и с `account-service` (находка W1 D5, всё ещё открыта).
- `account-service/.../dto/request/AccountCreateRequestDTO.java`, `dto/response/AccountResponseDTO.java`, `BalanceSumResponseDTO.java` — было суффикс `DTO` рядом с `DepositRequestDto.java`, `WithdrawRequestDto.java` → один суффикс `Dto` (как в transfer-service) или без суффикса (`AccountCreateRequest`) — в одном пакете два стиля одного понятия.
- `AccountServiceImpl` / `AccountService`, `TransferServiceImpl` / `TransferService` — было интерфейс + единственная `*Impl` → класс без интерфейса, либо обоснование — Spring проксирует классы через CGLIB, Mockito мокает классы; интерфейс с одной реализацией — лишний слой и вопрос «зачем».
- `transfer_service/.../service/TransferServiceImpl.java:31` и `TransferService.java:11` — было `findById(UUID)`, возвращает `ExternalAccountResponse` из account-service → `fetchAccount(UUID)` / `checkAccount(UUID)` — имя обещает поиск перевода; контроллер `TransferController.java:44-46` (`getClientAccount` на `/transfers/check/{id}`) — диагностика под ресурсом перевода (находка W1 D4, открыта).
- `transfer_service/.../messaging/KafkaNames.java:9` — было `ACCOUNT_SERVICE_GROUP` в продьюсере → удалить — имя группы консьюмера продьюсеру не нужно; знание о потребителе течёт к производителю.
- `transfer_service/.../messaging/KafkaNames.java:8` — было `TRANSFER_REQUESTED_PARTITIONS = 3` в классе имён → в `KafkaTopicConfig` или в свойство — это параметр топика, а не имя.
- `account-service/.../messaging/RabbitNames.java:9` — было `TRANSFER_RESULT_QUEUE` → удалить — очередь принадлежит консьюмеру (transfer-service), account-service её не использует.
- `transfer_service/.../model/Status.java` и `.../messaging/status/TransferOutcome.java` — было пакет `status` с enum «исход» → `messaging/dto/TransferOutcome` (рядом с сообщением) — `Status` — жизненный цикл перевода (домен), `TransferOutcome` — поле контракта события; пакет `status` смешивает понятия.
- `transfer_service/.../service/TransferService.java:17` — было `updateTransferStatus(UUID transferId, String failureReason, TransferOutcome outcome)` → `outcome` перед `failureReason` или `applyResult(UUID, TransferOutcome, String)` — причина зависит от исхода; плюс сервисный API зависит от типа messaging-контракта.
- Логи: `TransferRequestedListener.java:52` (`info` на дубль), `:57` (`warn` на бизнес-отказ), `TransferRequestedPublisher.java:40-43` (`error`, исключение последним аргументом), `TransferStatusService.java:77,79` — уровни и плейсхолдеры `{}` соблюдены. Инфраструктурные ошибки листенер сам не логирует — это делает `DefaultErrorHandler` (ERROR после исчерпания попыток); так и надо, без двойного лога.
- `TransferRequestedListener.java:31,33` — было `String.valueOf(message.transferId())` → проверка на `null` до MDC — при `null` в каждой строке лога будет литерал `transferId:null`, неотличимый от настоящего значения при поиске (связано с K2).
- Язык комментариев — было английский в `TransferRequestedListener.java:36-37,60` и русский в `TransferRequestedPublisher.java:29-34`, `KafkaTopicConfig.java:8-11`, `RabbitTransferConfig.java:8-11` (account), `TransferStatusService.java:14-17,66-70` → один язык для кода (обычно английский; русский — в README) — смешение выглядит как код из двух источников.
- `TransferRequestedListener.java:60` — было комментарий после `try`-блока, на месте недостижимого кода → в javadoc метода `process()` — сейчас читается как забытый хвост.

## 4. Структура файлов и классов

- **Пакеты по слоям, одинаково в обоих сервисах**: `controller`, `dto`, `exception`, `messaging`, `model`, `repository`, `service`, `web` (+ `client` в transfer-service). `messaging/` в обоих содержит одно и то же: конфиг брокера, имена, адаптеры (listener/publisher), `dto/` контрактов и `status/` с `TransferOutcome`. Последовательно. Минус: в `messaging/` лежат и инфраструктура (configs), и адаптеры с бизнес-маппингом.
- **`account-service/.../messaging/RabbitTransferConfig.java`** объявляет только exchange — это нужно. Exchange — ресурс производителя result-события (account-service); отправка в несуществующий exchange закрывает канал асинхронно, без исключения у вызывающего, то есть молча теряет результат. Очередь и binding объявляет потребитель (transfer-service, `RabbitTransferConfig.java:20-30`) — владение разведено верно. Конфиг уйдёт целиком на Day 2.
- **SRP `TransferRequestedListener`**: MDC + вызов домена + классификация исключений в исход + сборка результата + публикация. Классификацию и сборку результата (`process()`, `result()`) стоит вынести в прикладной сервис (например, «обработчик запроса перевода»), который возвращает исход. Листенер останется тонким адаптером: MDC → делегировать → опубликовать. Выгода на Day 2 (меняется только публикация) и на Day 3 (классификация retryable/non-retryable переезжает в конфиг error handler, а не в catch-список).
- **`account-service/.../model/ProcessedTransfer.java`** рядом с `Account` — это не доменная сущность, а инфраструктура идемпотентности (inbox). После перехода на нативный `INSERT … ON CONFLICT` сущность используется, по сути, только для генерации таблицы через `ddl-auto`. Место — отдельный пакет `idempotency/` вместе с `IdempotencyService` и репозиторием; после Flyway сущность можно убрать.
- **Дублирование DTO сообщений** осознанное (`README.md:95-105`) и совпадает поле в поле и тип в тип: `TransferRequestedMessage` и `TransferResultMessage` в двух сервисах идентичны (сверено `diff` без package/import). Неявная часть контракта — формат `Instant` и `BigDecimal` в JSON задаёт `ObjectMapper` сериализатора по умолчанию. Посмотри `scripts/kafka.sh consume`: если `occurredAt` — число, а не ISO-8601, это нужно зафиксировать в README как часть контракта.

## 5. Что сделано хорошо (конкретно, с файлами)

- `account-service/.../service/IdempotencyService.java:17-21` + `ProcessedTransferRepository.java:12-18` — `ON CONFLICT DO NOTHING` вместо `saveAndFlush` + catch: дубль не порождает SQL-ошибку внутри транзакции (в Postgres она переводит транзакцию в aborted), а `Propagation.MANDATORY` не даёт записать маркер отдельно от денег.
- `account-service/.../service/AccountServiceImpl.java:82-88` — дешёвые проверки до маркера, маркер до чтения счетов, все последующие отказы откатывают маркер: инвариант «маркер = перевод выполнен» держится во всех ветках.
- `account-service/.../messaging/TransferRequestedListener.java:54-58` — явный список бизнес-исключений; всё остальное пробрасывается, включая программные ошибки (тест `programmingErrorIsNotReportedAsBusinessRejection`).
- `transfer_service/.../messaging/TransferRequestedPublisher.java:31,36` — ключ `fromAccountId`, обоснование в `README.md:42-59` включает честные оговорки: конфликт по получателю, рост партиций, `concurrency=1`.
- `transfer_service/src/main/resources/application.yaml:15-18` — `acks=all`, идемпотентность и `add.type.headers=false` в одном месте, без конфликтующих `retries`/`max.in.flight`.
- `account-service/src/main/resources/application.yaml:14-19` — `ErrorHandlingDeserializer` с делегатом, `use.type.headers=false`, `value.default.type` на свой DTO.
- `docker-compose.yaml:115,121-122,127` — порт EXTERNAL и проброс из одной переменной; `auto.create.topics.enable=false` + `NewTopic` у владельца (`KafkaTopicConfig.java`).
- `transfer_service/.../service/TransferStatusService.java:71-86` — гвард без исключения, повтор (`info`) отделён от аномалии (`warn`); `markCompleted` очищает `failureReason` (`:45`). `TransferConcurrencyIT` проверяет `@Version` на реальной БД двумя `EntityManager`.
- `account-service/.../AccountTransferIT.java` — `concurrentRedeliveryMovesMoneyOnlyOnce` (настоящая гонка двух потоков) и `rollbackRemovesIdempotencyMarker`, который документирует известный gap тестом, а не только словами.
- `account-service/src/test/resources/application.properties:2-3` — автостарт брокерных листенеров выключен в тестах: IT не зависят от брокеров.

## 6. Контрольные вопросы (ответить письменно)

1. **Log vs queue.** Чем Kafka (лог + оффсеты группы) отличается от RabbitMQ (очередь + ack)? Какой из сценариев durability, duplicate, replay в RabbitMQ работал бы иначе и почему?
2. **Ключ и порядок.** Что Kafka гарантирует про порядок и в каких границах? Почему `fromAccountId` снимает конфликты `@Version` на счёте отправителя, но не получателя?
3. **Consumer group.** 2 и 5 инстансов account-service при 3 партициях: кто что читает? Что такое rebalance и почему во время него возможны повторные доставки?
4. **Оффсет и at-least-once.** Опиши сценарий «деньги списаны, оффсет не закоммичен». Что произойдёт и почему у тебя это безопасно?
5. **Идемпотентный продьюсер ≠ exactly-once.** От чего защищает `enable.idempotence=true`, а от чего нет (сервис упал после `send()`, повторный POST)?
6. **Eventual consistency на твоём примере.** Точное определение и что конкретно может увидеть клиент между `202 PENDING` и `COMPLETED`.
7. **Poison message.** Чем битый JSON отличается от сообщения, которое валит листенер из-за недоступной БД? Почему их нельзя обрабатывать одинаково?
8. **Shared DTO.** Почему нет общего модуля с DTO сообщений? Назови конкретный вред (связанный деплой), а не «так принято».

## 7. Чек-лист готовности к Day 2

- [ ] `acceptance-w3d1.sh` проходит целиком (up happy message durability duplicate replay). — Не подтверждено: в `TESTING.md` все строки ⬜. Перед прогоном учесть K8 (чистый топик).
- [ ] `./mvnw verify -Pintegration` зелёный. — 2026-11-10 не подтверждено: IT упали на `Could not find a valid Docker environment` (Docker выключен). `./mvnw verify` без IT зелёный; 2026-11-08 полный прогон на `221589a` был зелёный. Перепрогнать с запущенным Docker.
- [ ] Можешь объяснить устно, без README: путь `POST /transfers` → Kafka → account-service → RabbitMQ → COMPLETED, и где в нём сейчас коммитится оффсет. — Проверяется на тебе; опора — раздел 2.2.
- [ ] Известный долг в README точный: dual write, потеря result-события, replay бизнес-отказов, дефолтный error handler. — Частично: см. 2.1 (K1 в dual write, мгновенные ретраи в потере результата, потеря битых записей, poison на result-пути).
- [x] Нет 🔴-находок без плана. — 🔴 нет; у 🟡 K1–K3 есть направление, K2 нужно занести в известный долг до Day 2.
