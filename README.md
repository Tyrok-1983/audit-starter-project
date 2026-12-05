# Audit Starter — Spring Boot стартер аудита

Библиотека, которая подключается одной зависимостью и «из коробки»:

1. собирает контекст аудита (traceId, user, tenant) из HTTP-запроса;
2. публикует нормализованные события аудита в Kafka **асинхронно**;
3. при недоступности Kafka или переполнении буфера сохраняет события в локальный fallback — аудит никогда не ломает основной поток.

Ключевой принцип библиотеки: **аудит — сквозная инфраструктура, а не бизнес-код**. Бизнес-код либо вызывает одну строку `auditRecorder.record(...)`, либо вешает аннотацию `@Audited` на метод, остальное делает стартер.

## Архитектура

```mermaid
flowchart LR
    C[Клиент] -->|X-User / X-Tenant / X-Trace-Id| App[Бизнес-приложение]
    App -->|AuditRecorder.record| F[AuditContextFilter -> AuditContext]
    F --> R[AuditRecorder: нормализация события]
    R -->|async, виртуальные потоки| P[KafkaAuditEventPublisher]
    P -->|key = traceId| K[(Kafka: audit-events)]
    P -.->|буфер полон / брокер недоступен| FB[FileFallbackAuditStore]
    FB -.->|jsonl + счётчик потерь| D[(локальный файл)]
```

- **AuditContextFilter** — перехватывает запрос, заполняет `AuditContext`, очищает его в `finally` (без утечек между запросами).
- **AuditRecorder** — единая точка записи: контекст подтягивается автоматически, бизнес-код его не передаёт.
- **KafkaAuditEventPublisher** — асинхронная публикация на виртуальных потоках, ограниченный буфер (семафор), ключ партиции = traceId (порядок событий внутри трассировки сохранён), идемпотентный продюсер.
- **FileFallbackAuditStore** — fallback при недоступности Kafka: события пишутся в JSON Lines, счётчик потерь показывает деградацию честно, а не «тихо пропавшими» событиями.
- **AuditAutoConfiguration** — автоконфигурация через `AutoConfiguration.imports`; всё поведение настраивается через `audit.*` в properties.

## Требуется только Docker

Проект собирается и запускается на любой машине, где установлен Docker — локальные JDK и Maven не нужны.

```bash
docker compose up --build
```

Поднимается Kafka (KRaft, один узел) и демо-приложение. Единственная команда от клонирования репозитория до работающего проекта.

## Быстрая проверка

```bash
# создать заказ — событие аудита уйдёт в Kafka (консьюмер демо залогирует его в stdout)
curl.exe -X POST localhost:8080/api/orders -H "Content-Type: application/json" -H "X-User: alice" -H "X-Tenant: acme" -d '{\"amount\": 100}'

# -> {"orderId":"O-..."} и в логах: AUDIT [ORDER_CREATED] user=alice tenant=acme trace=...

# падающий запрос: клиент получает 400, а событие FAILURE всё равно уходит в Kafka —
# в details имя метода и текст ошибки; смотрите лог консьюмера демо
curl.exe -X POST localhost:8080/api/orders -H "Content-Type: application/json" -H "X-User: alice" -H "X-Tenant: acme" -d '{\"amount\": -5}'
# -> {"error":"amount must be positive"}
# и в логах: AUDIT [ORDER_CREATED] ... status=FAILURE details={method=create(..), error=IllegalArgumentException: amount must be positive}
```

## Промышленный контур: ротация fallback, restore и метрики

Пункт 1–4 пром-чеклиста закрыты в v13.

### Ротация fallback-файла

Активный файл `audit-fallback.jsonl` ограничен по размеру: при превышении
`audit.fallback.max-file-size-bytes` (по умолчанию 10 МБ) он переименовывается
в `audit-fallback-<метка-времени>.jsonl`, старейшие ротированные файлы удаляются
сверх `audit.fallback.max-rotated-files` (по умолчанию 5). Диск не переполняется,
хранение ограничено объёмом ~ (N+1) × размер лимита.

### Retry-запись и потеря только по факту неудачи

Неудачная запись в файл повторяется `audit.fallback.write-retries` раз (по умолчанию 2)
с паузой 50 мс. Если не удалось и после повторов — событие считается потерянным:
счётчик `lostCount()` и метрика `audit.lost` это покажут.

### Restore: возврат событий в Kafka после восстановления брокера

Пока Kafka недоступна, события копятся в fallback. Как только транспорт ожил,
фоновый поток `FallbackRestorer` раз в `audit.restore.interval-ms` (по умолчанию 30 с)
забирает до `audit.restore.batch-limit` событий из файла, отправляет их в брокер
и удаляет из fallback **только после подтверждения доставки** — недоставленные
остаются на следующий цикл. Повторов в брокере не будет, потерь тоже.
Выключается через `audit.restore.enabled=false`.

#### Классп guarding метрик

Метрики работают, только если в приложении есть Micrometer (`spring-boot-starter-actuator` или `micrometer-core`). Если Micrometer нет — стартер заведёт `NoopAuditMetrics` и будет вести себя так же, просто без счётчиков. Типы Micrometer не просачиваются в общую конфигурацию: реализация с `MeterRegistry` загружается только в вложенной конфигурации с проверкой по имени класса — приложение без actuator стартует без ошибок.

## Метрики (Micrometer)

Если в приложении есть `MeterRegistry` (например, подключен actuator), стартер пишет:
- `audit.published{status=SUCCESS|FAILURE}` — события, дошедшие до брокера;
- `audit.fallback.written{reason=...}` — события в fallback-файле;
- `audit.restored` — события, возвращённые из fallback в Kafka;
- `audit.lost{reason=...}` — потерянные события (даже fallback не принял).

Тег `reason` нормализован в ограниченный набор (`buffer-full`, `executor-rejected`,
`kafka-unavailable`, `shutdown`, `io-error`, `transport-error`, `unknown`) —
произвольный текст ошибки не попадает в теги, кардинальность метрик ограничена.
Без Micrometer на classpath всё работает так же, просто без метрик.

### Graceful shutdown

При остановке приложения паблишер ждёт завершения отправок в полёте
до `audit.kafka.drain-timeout-ms` (по умолчанию 5 с), после чего события,
не отправленные брокеру, уходят в fallback. Пост-шатдаун-публикации также
безопасны: они уходят в fallback с причиной `shutdown`, а не в исключение.

## Подключение стартера в своё приложение

```xml
<dependency>
    <groupId>com.example.audit</groupId>
    <artifactId>audit-starter</artifactId>
    <version>0.1.0-SNAPSHOT</version>
</dependency>
```

```yaml
audit:
  application-name: my-service
  kafka:
    topic: audit-events
    max-queue-size: 10000
  fallback:
    dir: /var/audit-fallback
```

И одна строка в бизнес-коде:

```java
auditRecorder.record("ORDER_CREATED", "/api/orders/" + id, "CREATE", "SUCCESS", Map.of("amount", "100"));
```

## Динамические параметры: AuditFields

Значение для события может появиться **в любой точке выполнения метода**, а не в начале.
Для этого есть статический контекст `AuditFields` — инжектить бин не нужно:

```java
@Audited(eventType = "ORDER_CREATED", action = "CREATE")
ResponseEntity<Map<String, Object>> create(@RequestBody Order order) {
    String orderId = orderService.create(order);
    AuditFields.addAdditionalParameter("orderId", orderId); // где угодно в методе
    return ResponseEntity.accepted().body(Map.of("orderId", orderId));
}
```

Параметры попадают в `details` события. Есть перегрузка `addAdditionalParameter(String, Object)`
— значение приводится через `String.valueOf`.

Правила:
- работает для всех путей записи: `@Audited`, `auditRecorder.audited(...)`, прямой `record(...)`;
- накопленные параметры **расходуются один раз**: их забирает ближайшая публикация события в этом потоке;
- явные `details` приоритетнее при совпадении ключей;
- `null`-значения и пустые ключи молча пропускаются;
- хранилище привязано к потоку (ThreadLocal) — как и `AuditContext`, не переносится в `@Async`/`CompletableFuture`;
- аспект чистит накопитель до и после аудируемого вызова — параметры не «перетекают» между вызовами одного потока,
  в том числе при `recordSuccess = false` и при сбое транспорта;
- `AuditContextFilter` очищает накопитель в `finally` **в конце любого HTTP-запроса** — даже если событие
  так и не было опубликовано. Параметры, добавленные вне `@Audited`, не «залежатся» в потоке пула Tomcat
  и не попадут в чужое событие;
- граница гарантии: в не-HTTP потоках без аспекта (например, `@Scheduled`) очистка — на совести вызывающего
  кода (публикуйте событие или вызывайте clear в том же потоке). Подробности — в javadoc `AuditFields`.

Не называйте параметры именами служебных полей details (`method`, `error`) — они перекроют их.

## Декларативный аудит: аннотация @Audited

Повесьте аннотацию на метод — аудит подключается сам, ни одной строки в теле метода:

```java
@Audited(eventType = "ORDER_CREATED", action = "CREATE")
@PostMapping
ResponseEntity<...> create(@RequestBody Order order) { ... }
```

Параметры: `eventType`, `action` (CREATE/READ/UPDATE/DELETE/CALL), `resourceType` (пусто — в ресурс попадает имя метода), `recordSuccess` (публиковать ли событие при успехе; событие об ошибке публикуется всегда).

**Гарантия при падении метода:** исключение НЕ глотается и НЕ заменяется. Сначала публикуется событие `FAILURE` — в `details.method` имя упавшего метода, в `details.error` класс и текст ошибки (`IllegalStateException: order not found: missing`) — затем исключение пробрасывается вызывающему коду неизменным. Клиент получает свой честный 400/404, а событие об ошибке уже в Kafka.

Запись идёт через fail-safe механизм: если сломался сам транспорт аудита, бизнес-исключение он не замаскирует. Для кода без удобных точек аспекта (джобы, листенеры) есть программная обёртка того же контракта:

```java
String result = auditRecorder.audited("ORDER_IMPORT", "batch", "CALL", () -> importOrders());
```

## Конфигурация

| Свойство | Дефолт | Назначение |
|---|---|---|
| `audit.enabled` | `true` | полный выключатель аудита |
| `audit.application-name` | `app` | имя источника в каждом событии |
| `audit.kafka.topic` | `audit-events` | топик публикации |
| `audit.kafka.max-queue-size` | `10000` | ёмкость буфера; переполнение -> fallback |
| `audit.fallback.dir` | `./audit-fallback` | каталог fallback-хранилища |

Отказоустойчивость настраивается без кода: ретраи и таймауты продюсера — стандартными свойствами `spring.kafka.producer.*`, параметры resilience4j (если подключите сами) — только через properties, без программной настройки.

## ThreadLocal vs ScopedValue

Контекст реализован на ThreadLocal — корректно и для виртуальных потоков в Boot 3.2+: запрос обрабатывается в одном потоке, носитель виртуального потока не переиспользуется между запросами. Осознанное ограничение: контекст не «перепрыгивает» через `@Async`/`CompletableFuture` — для асинхронных участков используйте `AuditContext.capture()` и восстановление в целевом потоке. Переход на ScopedValue запланирован после стабилизации API — это красиво и документировано, а не «как-нибудь потом».

## Тестирование

> **Без Docker:** интеграционный тест `AuditKafkaIntegrationTest` помечен
> `@Testcontainers(disabledWithoutDocker = true)` — без запущенного Docker он
> честно пропускается (`Skipped`), сборка не падает. С запущенным Docker Desktop
> тест поднимает Kafka-контейнер и проверяет полный круговорот события.

- **Юнит-тесты (JUnit 5 + Mockito)**: сборка контекста, нормализация событий, поведение фильтра (заголовки, очистка, генерация traceId), publisher без брокера -> fallback.
- **Интеграционные (Testcontainers)**: реальный Kafka в контейнере, сквозной сценарий «record -> брокер -> консьюмер», проверка ключа партиции и пустого fallback.
- **Деградация как тест**: демо-тест гарантирует, что при недоступном Kafka эндпоинт отвечает 202, а событие оседает в fallback — контракт «аудит не ломает основной поток» подтверждён кодом, а не словами.

Запуск тестов — тот же Dockerfile, что и локально:

```bash
docker build --target test -t audit-starter-tests .
```

## CI

GitLab CI (`.gitlab-ci.yml`): этап тестов (`docker build --target test`) и сборка образа (`docker build --target run`) — сборка в CI и локально идёт одним путём через один Dockerfile. На бесплатном тарифе gitlab.com 400 CI-минут/месяц хватает для дымовых тестов; интеграционные тесты с Testcontainers при ограничениях dind на шаред-раннерах запускаются локально (схема описана выше) — это нормальная инженерная практика.

## Выбор версий

- **Java 21** — LTS, виртуальные потоки (основа асинхронной публикации).
- **Spring Boot 3.5** — актуальная линия на момент проекта; autoconfiguration в новом формате (`AutoConfiguration.imports`).
- **Spring Kafka** — стандартный путь к Kafka в Spring-экосистеме; JsonSerializer с типизацией в заголовках.
- **Testcontainers** — реальные зависимости в тестах вместо заглушек.

## Роадмап (естественные следующие шаги)

- Публикация в JitPack/Maven Central, чтобы проект выглядел как библиотека, а не сайд-проект.
- Связка с gRPC-сервисом (проект 9 из плана): interceptor кладёт traceId/user/tenant в metadata — события аудита gRPC-вызовов идут через этот же стартер.
- Micrometer-метрики: счётчик потерь fallback как gauge.

## Kafka UI

После `docker compose up --build` веб-интерфейс Kafka доступен на http://localhost:8085
(порт 8080 занят демо). В UI видно кластер, топик `audit-events`, группы консьюмеров
и содержимое сообщений:

- запрос `{"amount": 100}` на `POST /api/orders` — событие `SUCCESS`;
- запрос `{"amount": -5}` — событие `FAILURE` с именем метода и текстом ошибки в `details.error`.

## Тестовое окружение демо

Тест демо (`AuditDemoApplicationTests`) поднимает полный контекст, но намеренно не имеет живого брокера. Критичные настройки:

- `spring.kafka.producer/consumer.bootstrap-servers=localhost:19092` — резолвимый адрес вместо docker-compose-имени `kafka:9092` (без этого консьюмер падает на конструировании: `No resolvable bootstrap urls`).
- `spring.kafka.listener.auto-startup=false` — `@KafkaListener` не стартует в тесте.
- **Fast-fail продюсера** через вложенную карту `spring.kafka.producer.properties.*`: `max.block.ms=2000`, `delivery.timeout.ms=3000`, `request.timeout.ms=1000`, `retries=0`. Важно: отдельного свойства `spring.kafka.producer.max-block-ms` в Spring Boot нет — оно молча игнорируется, а с дефолтным `delivery.timeout.ms=120000` callback о неудаче срабатывает через 2 минуты, позже таймаута теста. Fast-fail делает сценарий «Kafka недоступна» воспроизводимым за секунды.
- `audit.fallback.dir=target/audit-fallback` — путь, доступный на любой ОС, включая Windows.
- Каталог fallback очищается в `@BeforeAll` — события прошлых прогонов не дают ложного «зелёного».

Тест дожидается (Awaitility) появления события в `audit-fallback.jsonl` и проверяет его поля: тип, статус, user/tenant, traceId и details.method — graceful degradation подтверждается фактом, а не отсутствием исключения.
## Интеграционный тест и Docker

`AuditKafkaIntegrationTest` помечен `@Testcontainers(disabledWithoutDocker = true)`: без запущенного Docker он честно пропускается (`Skipped: 1`), сборка не роняется. С запущенным Docker Desktop тест поднимает Kafka-контейнер и проверяет полный круговорот события. `mvn clean install` работает на любой машине — с Docker или без.
