# CDC Pipeline — Transactional Outbox Pattern with Debezium

A production-shaped reference implementation of the **transactional outbox pattern**:
reliable event publishing from a Postgres database to Kafka without any dual-write risk,
using Change Data Capture (CDC) via Debezium.

---

## What problem does this solve?

In a microservices system you often need to:
1. Save something to your database (e.g. create an order).
2. Publish an event to a message broker (e.g. notify other services).

The naive approach — save to DB, then publish to Kafka — has a fatal flaw: **what if the
app crashes between step 1 and step 2?** The DB write committed but the event was never
sent. Your consumers are now out of sync, forever.

The **transactional outbox pattern** solves this by treating the event as part of the same
database transaction as the business write:

- The order-service writes to `orders` **and** `outbox_events` in one atomic transaction.
- Debezium watches the Postgres Write-Ahead Log (WAL) and picks up every new row in
  `outbox_events` — even if the application crashed right after the commit.
- Debezium publishes the event to Kafka. The consumer processes it and updates its own
  read model.

The result: **no event is ever lost, and no message is sent for a rolled-back transaction.**

---

## Architecture

```
   HTTP client
       |
       v
 ┌─────────────────────┐      Single @Transactional
 │   order-service     │ ─────────────────────────────► ┌──────────────────────────┐
 │   Spring Boot :8080 │      writes orders row          │   postgres-producer      │
 │                     │      + outbox_events row         │   :5434 (WAL logical)    │
 │   POST /orders      │      in the same commit         │                          │
 │   POST /orders/:id  │                                  │   tables:                │
 │        /cancel      │                                  │    - orders              │
 └─────────────────────┘                                  │    - outbox_events       │
                                                          └────────────┬─────────────┘
                                                                       │
                                                          WAL (logical replication)
                                                          Debezium reads INSERT rows
                                                                       │
                                                                       v
                                                          ┌──────────────────────────┐
                                                          │   debezium (Kafka Connect│
                                                          │   :8083)                 │
                                                          │                          │
                                                          │   EventRouter SMT:       │
                                                          │   - strips CDC envelope  │
                                                          │   - routes by            │
                                                          │     aggregate_type       │
                                                          │   - keys by aggregate_id │
                                                          └────────────┬─────────────┘
                                                                       │
                                                          topic: outbox.event.Order
                                                                       │
                                                                       v
                                                          ┌──────────────────────────┐
                                                          │   kafka (KRaft) :9092    │
                                                          └────────────┬─────────────┘
                                                                       │
                                                                       v
 ┌─────────────────────┐      idempotency check          ┌──────────────────────────┐
 │  postgres-consumer  │ ◄──── + read model update ────── │  notification-consumer   │
 │  :5435              │                                  │  Spring Boot :8081       │
 │                     │                                  │                          │
 │  tables:            │                                  │  GET /api/v1/read/orders │
 │   - processed_events│                                  └──────────────────────────┘
 │   - order_read_model│
 └─────────────────────┘
```

---

## Services at a glance

| Service | Image / Language | Port | Role |
|---|---|---|---|
| `order-service` | Spring Boot (Java) | 8080 | REST API — creates and cancels orders; writes the outbox |
| `notification-consumer` | Spring Boot (Java) | 8081 | Kafka consumer — maintains a read model of orders |
| `postgres-producer` | Postgres 16 | 5434 | Producer DB — `orders` + `outbox_events` tables, WAL logical replication enabled |
| `postgres-consumer` | Postgres 16 | 5435 | Consumer DB — `processed_events` + `order_read_model` tables |
| `kafka` | Confluent CP Kafka 7.7 (KRaft) | 9092 | Message broker — no Zookeeper needed |
| `debezium` | Debezium Connect 2.7 | 8083 | CDC connector — reads WAL, publishes to Kafka |
| `kafka-ui` | Provectus Kafka UI | 8090 | Web UI — browse topics, messages, consumer groups, connector status |

---

## How each part works

### order-service

Exposes two REST endpoints:

- `POST /api/v1/orders` — creates an order.
- `POST /api/v1/orders/{id}/cancel` — cancels an order.

On every write, `OrderService` calls `OutboxEventPublisher` inside the same
`@Transactional` boundary. The publisher is annotated with `Propagation.MANDATORY`,
meaning it **refuses to run without an active transaction** — this makes accidental
dual-writes structurally impossible.

The outbox row contains:
- `aggregate_type` — always `"Order"` (used by Debezium to route to the right Kafka topic).
- `aggregate_id` — the order UUID (used as the Kafka message key to preserve per-order ordering).
- `type` — `"OrderCreated"` or `"OrderCancelled"`.
- `payload` — the full event body as JSONB.

A `@Scheduled` cleanup job runs daily to delete old outbox rows (retention window must
be longer than the maximum expected Debezium downtime — see Known Production Gaps below).

### postgres-producer

Standard Postgres 16, but started with `wal_level=logical`. This mode writes enough
detail to the WAL for Debezium to reconstruct the full row for every INSERT/UPDATE/DELETE.

The init SQL (`postgres-producer-init.sql`) creates a `debezium` Postgres user with the
minimum privileges needed for replication. The `outbox_events` table is owned by this
user so Debezium can manage the Postgres publication automatically.

`REPLICA IDENTITY FULL` is set on `outbox_events` so the full row appears in WAL records.

### debezium (Kafka Connect)

Debezium is a Kafka Connect plugin. After the stack is running you register a **connector
configuration** via the REST API (the `register-connector.sh` script does this for you).

The connector config (`debezium/register-connector.json`) tells Debezium:
- Which Postgres host and database to watch.
- Which table to watch (`public.outbox_events` only — the `orders` table is never exported).
- To use the **Outbox Event Router SMT** (Single Message Transform) which:
  - Unwraps Debezium's internal CDC envelope from the Kafka message.
  - Routes the event to a topic named `outbox.event.<aggregate_type>` (e.g. `outbox.event.Order`).
  - Sets the Kafka message key to `aggregate_id` so all events for the same order go to
    the same partition — guaranteeing ordering.
  - Copies the `type` field into a Kafka message header (`eventType`) for easy routing
    on the consumer side.

### kafka (KRaft mode)

Single-broker Kafka running in KRaft mode — the newer consensus protocol that removes
the Zookeeper dependency. Auto-topic creation is enabled.

Two listener ports:
- `9092` — for connections from your host machine (e.g. `kafka-console-consumer`).
- `29092` — for inter-container communication (used by Debezium and notification-consumer).

### notification-consumer

Listens to the `outbox.event.Order` Kafka topic.

For every message it:
1. **Checks idempotency** — looks up the event UUID in `processed_events`. If it already
   exists, it logs `Duplicate event ... skipping` and returns. This handles at-least-once
   redelivery from Kafka.
2. **Saves the event ID** to `processed_events`.
3. **Updates the read model** in `order_read_model` based on event type:
   - `OrderCreated` → inserts a new row.
   - `OrderCancelled` → updates the status and sets the cancellation reason.

All three steps happen in a single DB transaction. If the read model update fails, the
`processed_events` insert also rolls back, so the event is redelivered and retried.

### postgres-consumer

A completely separate Postgres instance. The consumer owns its own database and is never
connected to the producer's DB — this is the entire point of the pattern.

Schema is managed by Flyway and contains two tables:
- `processed_events` — idempotency log.
- `order_read_model` — denormalized projection of orders.

---

## Prerequisites

- Docker Engine 24+ with the Compose plugin (`docker compose`).
- `jq` (used by `register-connector.sh` to pretty-print the connector response).
- `curl` (standard on most systems).

---

## How to run

### Step 1 — Start all containers

From the `docker/` directory:

```bash
cd docker
docker compose up -d --build
```

This will:
- Pull all images on first run (a few hundred MB).
- Build the two Spring Boot services from source.
- Start all 7 containers.

The first startup takes 2-3 minutes. Spring Boot services need time to compile and start,
and the healthchecks ensure Kafka and Postgres are ready before dependent services start.

### Step 2 — Wait for the stack to be healthy

Check that everything is up:

```bash
docker compose ps
```

All services should show `healthy` or `running`. If a service is still starting, wait
a few seconds and check again.

### Step 3 — Register the Debezium connector

Debezium is running, but it does not know which database or table to watch until you
register a connector configuration. Run the registration script once:

```bash
./register-connector.sh
```

This script:
1. Waits for the Kafka Connect REST API to become available at `http://localhost:8083`.
2. Deletes any previously registered connector with the same name (safe to re-run).
3. POSTs the connector config from `debezium/register-connector.json`.
4. Prints the connector status — you should see `"state": "RUNNING"`.

From this point on, any INSERT into `outbox_events` on `postgres-producer` will be
captured and published to Kafka automatically.

### Step 4 — Open Kafka UI (optional)

Browse topics, messages, consumer groups, and connector status at:
**http://localhost:8090**

---

## Verify the pipeline end-to-end

```bash
# 1. Create an order via the order-service REST API
curl -s -X POST http://localhost:8080/api/v1/orders \
  -H "Content-Type: application/json" \
  -d '{"customerId":"alice","amount":99.50,"currency":"USD"}' | jq .

# 2. Check the read model on the consumer side (eventually consistent — give it ~1 second)
curl -s http://localhost:8081/api/v1/read/orders | jq .

# 3. Inspect the outbox table on the producer side
#    The row should still be there until the daily cleanup job runs.
docker exec -it postgres-producer psql -U orders_user -d orders_db \
  -c "SELECT id, aggregate_type, type, created_at FROM outbox_events ORDER BY created_at DESC LIMIT 5;"

# 4. Check the Debezium connector status
curl -s localhost:8083/connectors/order-outbox-connector/status | jq .

# 5. Cancel the order (grab the ID from the read model)
ORDER_ID=$(curl -s http://localhost:8081/api/v1/read/orders | jq -r '.[0].orderId')
curl -s -X POST http://localhost:8080/api/v1/orders/$ORDER_ID/cancel \
  -H "Content-Type: application/json" \
  -d '{"reason":"customer requested"}' | jq .

# 6. Confirm the status updated on the consumer side
curl -s http://localhost:8081/api/v1/read/orders | jq .
```

---

## Test idempotency

Kafka delivers messages **at least once** — duplicates are possible during consumer
restarts or rebalances. The consumer guards against this using the `processed_events` table.

To test it manually:
1. Open Kafka UI at http://localhost:8090.
2. Navigate to the `outbox.event.Order` topic.
3. Copy an existing message and re-produce it to the same topic.
4. Watch the `notification-consumer` logs:
   ```bash
   docker logs -f notification-consumer
   ```
   You will see `Duplicate event ... skipping` — the read model is untouched.

---

## Monitor the replication slot

The single biggest operational risk with CDC is **replication slot lag**. If Debezium
goes down and the slot is not active, Postgres holds all WAL files since the last
confirmed offset. If this grows unchecked, **the disk fills up and Postgres stops**.

Check the current lag:

```bash
docker exec -it postgres-producer psql -U orders_user -d orders_db -c "
  SELECT
    slot_name,
    active,
    confirmed_flush_lsn,
    pg_size_pretty(pg_wal_lsn_diff(pg_current_wal_lsn(), confirmed_flush_lsn)) AS lag
  FROM pg_replication_slots;
"
```

In production, export this metric to Prometheus and alert when `lag` exceeds a threshold
(e.g. 100 MB or 30 minutes of traffic).

---

## Stopping and resetting

```bash
# Stop all containers, keep volumes (data survives)
docker compose down

# Stop and wipe all data (fresh start)
docker compose down -v

# Rebuild just the app services after a code change
docker compose up -d --build order-service notification-consumer
```

After a full `down -v` + `up`, re-run `./register-connector.sh` because the replication
slot and publication are stored inside the Postgres volume.

---

## Project layout

```
cdc-pipeline/
├── common/                              # Shared event payload DTOs
│   └── events/
│       ├── EventTypes.java              # String constants for event/aggregate type names
│       ├── OrderCreatedPayload.java
│       └── OrderCancelledPayload.java
│
├── order-service/                       # Producer microservice
│   ├── api/OrderController.java         # REST endpoints (POST /orders, POST /orders/:id/cancel)
│   ├── domain/Order.java                # JPA entity
│   ├── service/OrderService.java        # Business logic + outbox publishing in one @Transactional
│   ├── outbox/
│   │   ├── OutboxEvent.java             # JPA entity for outbox_events table
│   │   ├── OutboxEventPublisher.java    # Propagation.MANDATORY — must run inside a transaction
│   │   └── OutboxCleanupJob.java        # Daily @Scheduled job to delete old outbox rows
│   └── resources/db/migration/V1__init.sql   # Flyway: creates orders + outbox_events tables
│
├── notification-consumer/               # Consumer microservice
│   ├── consumer/OrderEventConsumer.java # @KafkaListener — idempotency check + read model update
│   ├── idempotency/ProcessedEvent.java  # JPA entity for processed_events table
│   ├── readmodel/OrderReadModel.java    # JPA entity for order_read_model table
│   ├── api/ReadModelController.java     # GET /api/v1/read/orders
│   └── resources/db/migration/V1__init.sql   # Flyway: creates processed_events + order_read_model
│
└── docker/
    ├── docker-compose.yml               # All 7 services
    ├── postgres-producer-init.sql       # Creates the debezium replication user
    ├── register-connector.sh            # One-time Debezium connector registration
    └── debezium/register-connector.json # Connector config (Outbox Event Router SMT)
```

---

## Key design choices

| Choice | Why |
|---|---|
| **Outbox table + CDC** | Eliminates the dual-write problem. The business write and event write are in the same DB transaction. Debezium publishes only after a successful commit — rolled-back transactions produce no events. |
| **Debezium EventRouter SMT** | Strips Debezium's CDC envelope from the Kafka message, routes events by `aggregate_type` to predictable topic names, and keys by `aggregate_id` so all events for the same aggregate go to the same partition — guaranteeing ordering. |
| **`Propagation.MANDATORY`** | Forces the caller to have an active transaction. If someone calls `OutboxEventPublisher.publish()` outside a `@Transactional` method, it throws immediately instead of writing an event that isn't tied to a business commit. |
| **Idempotency by event UUID** | Kafka guarantees at-least-once delivery. The `processed_events` table records every event UUID so duplicates are safely skipped. |
| **Consumer owns its own DB** | Producer and consumer must not share storage. Sharing a DB couples their schemas, deployments, and failure domains — defeating the purpose of the pattern. |
| **Only `outbox_events` is published** | `publication.autocreate.mode=filtered` + `table.include.list` means business tables (`orders`) are never replicated out of the producer DB. |
| **Periodic cleanup (not delete-after-insert)** | Keeping rows in the outbox for a retention window makes debugging easier and ensures Debezium can re-read events if it restarts. The window must exceed the maximum expected Debezium downtime. |
| **`REPLICA IDENTITY FULL`** | Required for Debezium to capture complete row data in WAL records. The outbox is insert-only in practice, but this is the safe default. |
| **KRaft (no Zookeeper)** | Simpler stack — one fewer service to manage. KRaft is production-ready since Kafka 3.3. |

---

## Known production gaps (intentionally left for future work)

These are real patterns you would need in a production system. They were left out of
this reference to keep the focus on the core outbox/CDC mechanism.

| Gap | What's missing | What to add |
|---|---|---|
| **Dead Letter Queue (DLQ)** | Failed consumer messages retry forever (Spring Kafka default). | Configure a `DeadLetterPublishingRecoverer` to publish failed messages to a `outbox.event.Order.DLT` topic after N retries. Add a separate service or monitoring job to inspect and replay DLT messages. |
| **Schema Registry** | Event payloads are plain JSON with no schema enforcement. A producer can change a field name and silently break all consumers. | Introduce Confluent Schema Registry and serialize with **Avro** or **Protobuf**. Schemas are versioned and compatibility rules prevent breaking changes. |
| **Distributed tracing** | The `traceId` from an incoming HTTP request is not propagated through the outbox into the Kafka message. You can't correlate an HTTP log line with the corresponding Kafka consumer log. | Encode the OpenTelemetry `traceId` + `spanId` in the outbox payload or as Kafka headers. Use `spring-kafka` instrumentation or Micrometer Tracing to re-attach the context on the consumer side. |
| **Replication slot monitoring** | Slot lag is invisible unless you query `pg_replication_slots` manually. | Export `confirmed_flush_lsn` lag as a Prometheus gauge (via `pg_exporter` or a custom Spring Actuator metric). Alert when it exceeds a size or time threshold. |
| **Consumer DLQ processing UI** | There is no way for an operator to inspect and replay failed events without writing raw Kafka commands. | Add a small admin service (or use Kafka UI's produce feature) to re-publish messages from the DLT topic. |
| **Multi-aggregate routing** | The pipeline handles only `Order` events. Adding a second aggregate type (e.g. `Payment`) requires a new Kafka topic and a second `@KafkaListener`. | The connector config already supports this via `outbox.event.${routedByValue}` — just add the new aggregate type and a new listener. |
| **Exactly-once semantics** | The consumer uses idempotency checks (at-least-once + deduplication) rather than Kafka transactions. | For true exactly-once, use Kafka transactions on both producer and consumer sides. This adds latency and complexity; at-least-once + idempotency is sufficient for most use cases. |
| **Secrets management** | Passwords are hardcoded in `docker-compose.yml` and `register-connector.json`. | Use Docker secrets, a `.env` file (gitignored), or a secrets manager (HashiCorp Vault, AWS Secrets Manager) in production. |
| **Horizontal scaling** | All services run as a single instance. | The consumer can scale horizontally — just increase the Kafka topic partition count and run multiple `notification-consumer` instances. The `group-id` ensures each message is processed by only one instance. |
