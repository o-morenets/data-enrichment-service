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
        └─ 3. ResultPersistenceService.save()  ── @Transactional,
                one transaction: INSERT result + INSERT outbox
                        │
                        ▼ (separately, outside this transaction)
                OutboxPublisher (@Scheduled, once a second)
                        │
                        ▼
                RabbitMQ (output exchange)
```

Each step is deliberately isolated in its own Spring bean (`ExternalApiClient`,
`ResultPersistenceService`, `OutboxPublisher`), while `EnrichmentService` only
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

### 3. Transactionality and consistency between the DB and the queue (Transactional Outbox)

The classic "dual write" problem (writing to the DB **and** sending a
message atomically) is solved with the **Transactional Outbox** pattern:

1. `ResultPersistenceService.save()` writes both the `result` row and a
   matching `outbox` row (holding the outgoing message payload) in **one**
   `@Transactional` transaction. Since both inserts happen in a single
   transaction against a single database, atomicity is guaranteed by
   Postgres's regular ACID guarantees — no distributed transaction or 2PC
   needed.
2. `OutboxPublisher` is a separate, independent `@Scheduled` poller (runs
   every second) that locks a batch of unpublished `outbox` rows
   (`SELECT ... FOR UPDATE SKIP LOCKED`, so multiple instances of this
   service could poll concurrently without double-publishing or blocking
   each other), sends each one to RabbitMQ, and only then marks it
   `published_at`.

This eliminates the entire class of "DB write succeeded but the message was
lost" failures: if the DB write fails, no `outbox` row is created at all. If
it succeeds, the row is guaranteed to exist and will be picked up by the
poller **even if the application crashes right after the commit** (it just
gets picked up later, on the next poll or after restart).

The remaining trade-off is **at-least-once**, not exactly-once, delivery: if
the process crashes between a successful RabbitMQ send and the commit of the
`published_at` update, the row will be resent on the next poll. That's
acceptable here — downstream consumers can dedupe by `messageId`/`logId`,
the same way our own consumer dedupes incoming messages via
`UNIQUE(message_id)`.

**A poll-free alternative**: instead of a `@Scheduled` DB poll, one could use
**Debezium/CDC**, which reads the Postgres WAL and streams changes to the
`outbox` table straight into Kafka/RabbitMQ — no 1s polling delay and no
periodic `SELECT` load on the DB. For the scope of this assignment, polling
is simpler and sufficient; CDC would be justified under higher throughput or
stricter latency requirements.

### 4. Idempotency (duplicate protection)

- `message_id` has a `UNIQUE` constraint in the database.
- Before processing, `EnrichmentService` checks for an existing row via
  `findByMessageId` — if the message was already processed, it's silently
  skipped (not an error).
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

### 6. Asynchrony

Asynchrony here is architectural, not about any single call: the producer
publishes a message to the queue and moves on immediately, without waiting
for processing. The listener (`EnrichmentMessageListener`) runs on
background threads managed by Spring AMQP's `SimpleMessageListenerContainer`
— not on an HTTP request thread (the application has no inbound REST
endpoint for this flow at all).

The number of consumer threads is set explicitly
(`spring.rabbitmq.listener.simple.concurrency` = 3, `max-concurrency` = 10),
so several messages can be processed in parallel. A required companion
setting is `prefetch: 5`: without it, the default prefetch (250) would let
one or two consumers grab almost the entire queue at once, and
`max-concurrency` would effectively never kick in — the container only
scales up new threads when the existing ones are actually busy with
unacknowledged messages. `prefetch: 5` trades off some ack round-trip
overhead for fair distribution across threads, which is the right call here
since each message ties up a consumer for a while due to the synchronous,
blocking call to the external API.

This is exactly why idempotency (point 4) is critical: under parallel
processing, different threads could in theory try to process redelivered
duplicates at the same time, and the protection via `UNIQUE(message_id)` +
the check in `ResultPersistenceService` is what saves this scenario.

## Project structure

```
src/main/java/com/enrichment/service/
├── config/          RabbitMQ topology, RestClient
├── dto/              IncomingMessage, EnrichmentApiRequest/Response, OutgoingMessage
├── entity/           ResultEntity, OutboxEntity (JPA)
├── exception/        EnrichmentException, TransientEnrichmentException
├── messaging/         EnrichmentMessageListener (@RabbitListener)
├── repository/        ResultRepository, OutboxRepository
└── service/           EnrichmentService, ExternalApiClient,
                        ResultPersistenceService, OutboxPublisher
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
- `ResultPersistenceServiceTest` — verifies that `save()` writes both the
  `result` row and the matching `outbox` row (payload, routing key) in one
  go — the core of the Transactional Outbox implementation (see point 3).
- `ExternalApiClientTest` — tests the retry logic via an embedded WireMock server.
- `EnrichmentFlowIntegrationTest` — full E2E flow via Testcontainers (real
  Postgres + RabbitMQ) + WireMock: publishes an incoming message and verifies
  both the DB row and the outgoing queue message (round-tripped through the
  outbox and `OutboxPublisher`).

**Requirement:** the integration test needs a running Docker daemon.

## Possible future improvements (beyond the scope of this assignment)

- Debezium/CDC instead of polling for `OutboxPublisher` (see point 3 above) — removes the 1s delay and periodic SELECT load.
- Spring Retry / `@Retryable` instead of the manual retry loop in `ExternalApiClient`.
- Metrics (Micrometer) for the number of processed/dead-lettered messages.
- `.env.example` + profiles for multiple environments, if staging/prod environments are added.