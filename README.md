# Data Enrichment Service

An asynchronous Spring Boot service that listens to a RabbitMQ queue, enriches
messages via an external REST API, persists the result to PostgreSQL, and
publishes a success notification to a separate exchange.

## Tech stack

- Java 21
- Spring Boot 4.1 (Spring Web, Spring Data JPA, Spring AMQP)
- PostgreSQL 16 + Flyway
- RabbitMQ 3.13
- JUnit 5, Mockito, WireMock, Testcontainers

## Architectural decisions

### 1. Message processing flow

```
RabbitMQ (input queue)
        │
        ▼
EnrichmentMessageListener  ── @RabbitListener, deserializes IncomingMessage
        │
        ▼
EnrichmentService.processMessage()
        │
        ├─ 1. Idempotency check (findByMessageId)
        │
        ├─ 2. ExternalApiClient.enrich()  ── HTTP POST to the external API
        │
        ├─ 3. ResultPersistenceService.save()  ── @Transactional, writes to result
        │
        └─ 4. ResultPublisher.publish()  ── only after a successful commit
                        │
                        ▼
                RabbitMQ (output exchange)
```

Each step is deliberately isolated in its own Spring bean (`ExternalApiClient`,
`ResultPersistenceService`, `ResultPublisher`), while `EnrichmentService` only
orchestrates the calls. This allows:
- unit-testing the business logic with Mockito, mocking all I/O entirely;
- applying `@Transactional` through the Spring proxy (the proxy wouldn't
  kick in if the method were called as `this.save(...)` from within the
  same bean).

### 2. Error handling

Two types of errors are distinguished when calling the external API:

| Error type                              | Example                              | Behavior                                                  |
|-------------------------------------------|----------------------------------------|--------------------------------------------------------------|
| **Unrecoverable** (`EnrichmentException`) | HTTP 4xx (invalid request)             | Fails fast, no retries                                       |
| **Transient** (`TransientEnrichmentException`) | HTTP 5xx, timeout, connection refused | Up to 3 retries with increasing backoff (200ms, 400ms, 600ms) |

If the error persists after all retries (or an unrecoverable error occurs),
the exception propagates up to `EnrichmentMessageListener`, which throws an
`AmqpRejectAndDontRequeueException`. This tells the broker **not** to requeue
the message (which would cause an infinite loop), and instead route it to
the **Dead Letter Queue** (`enrichment.input.queue.dlq`) — via the
`x-dead-letter-exchange` / `x-dead-letter-routing-key` arguments set when the
queue is declared in `RabbitMqConfig`.

The DLQ allows for:
- not losing messages that failed to process;
- inspecting them manually (via the RabbitMQ management UI) and, if needed,
  republishing them to the main queue once the root cause is fixed (e.g. the
  external API being temporarily unavailable).

### 3. Transactionality and consistency between the DB and the queue

The classic "dual write" problem (writing to the DB **and** sending a
message atomically) is addressed as follows:

1. `ResultPersistenceService.save()` runs inside a `@Transactional` method.
   Because it's invoked through a Spring proxy from a different bean
   (`EnrichmentService`), control only returns to the caller **after** the
   transaction has actually committed (or after a rollback, if an exception
   occurred).
2. `ResultPublisher.publish()` is called **only after** `save()` returns
   successfully — i.e. guaranteed to be after the commit.

This means: if the DB write fails (an exception is thrown), no message is
published at all. If the write succeeds, the message will be published. The
one remaining risk is a failure **after** the commit but **before** the
RabbitMQ send completes (e.g. a network failure in `RabbitTemplate`). In that
case, the DB row would exist but the outgoing message wouldn't.

For a test assignment this risk is acceptable and documented; in a
production setting it would be eliminated with the **Transactional Outbox**
pattern — the outgoing message would be written to a separate table in the
same transaction as `result`, and a separate process (a poller, or
Debezium/CDC) would publish it to RabbitMQ outside the transaction, with
"at-least-once" delivery guarantees.

### 4. Idempotency (duplicate protection)

- `message_id` has a `UNIQUE` constraint in the database.
- Before processing, `EnrichmentService` checks `existsByMessageId` — if the
  message was already processed, it's silently skipped (not an error).
- Additionally, `ResultPersistenceService.save()` catches
  `DataIntegrityViolationException` in case of a race condition between the
  check and the insert when multiple service instances process messages
  concurrently — in that case, the existing row is simply returned instead
  of failing.

This matters because RabbitMQ (like most brokers) guarantees
**at-least-once delivery** — the same message can, in theory, arrive twice
(e.g. after redelivery following a connection failure before the ack).

### 5. The external API as a separate dependency (WireMock)

The external service isn't mocked with an in-code stub — it's run as a
**dedicated WireMock container** (`docker-compose.yml`,
`wiremock/mappings/enrich.json`). This is closer to real conditions: the call
is a genuine HTTP request, with real timeouts and the ability to simulate
failures (5xx, delays) via WireMock stubs — which is exactly how
`ExternalApiClientTest` is built.

## Project structure

```
src/main/java/com/enrichment/service/
├── config/          RabbitMQ topology, RestClient
├── dto/              IncomingMessage, EnrichmentApiRequest/Response, OutgoingMessage
├── entity/           ResultEntity (JPA)
├── exception/        EnrichmentException, TransientEnrichmentException
├── messaging/         EnrichmentMessageListener (@RabbitListener)
├── repository/        ResultRepository
└── service/           EnrichmentService, ExternalApiClient,
                        ResultPersistenceService, ResultPublisher
```

## Message formats

**Incoming** (`enrichment.input.exchange`, routing key `enrichment.input`):
```json
{
  "messageId": "123e4567-e89b-12d3-a456-426614174000",
  "userId": 12345678,
  "action": "request",
  "timestamp": "2026-07-01 10:00:00.0"
}
```

**Outgoing** (`enrichment.output.exchange`, routing key `enrichment.output`):
```json
{
  "logId": 654321,
  "messageId": "123e4567-e89b-12d3-a456-426614174000",
  "result": true
}
```

## Running locally

```bash
docker compose up --build
```

This starts: PostgreSQL (5432), RabbitMQ (5672, management UI on 15672,
guest/guest), a WireMock stub of the external API (9090), and the service
itself (8080).

You can publish a test message via the RabbitMQ management UI
(`http://localhost:15672` → Exchanges → `enrichment.input.exchange` →
Publish message, routing key `enrichment.input`) with the payload above.

Check the result:
```bash
docker compose exec postgres psql -U enrichment -d enrichment -c "SELECT * FROM result;"
```

## Testing

```bash
mvn test
```

- `EnrichmentServiceTest` — unit tests for the business logic (Mockito).
- `ExternalApiClientTest` — tests the retry logic via an embedded WireMock server.
- `EnrichmentFlowIntegrationTest` — full E2E flow via Testcontainers (real
  Postgres + RabbitMQ) + WireMock: publishes an incoming message and verifies
  both the DB row and the outgoing queue message.

**Requirement:** the integration test needs a running Docker daemon.

## Possible future improvements (beyond the scope of this assignment)

- Transactional Outbox instead of publishing directly after commit (see point 3 above).
- Spring Retry / `@Retryable` instead of the manual retry loop in `ExternalApiClient`.
- Metrics (Micrometer) for the number of processed/dead-lettered messages.
- `.env.example` + profiles for multiple environments, if staging/prod environments are added.
