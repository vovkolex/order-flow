# OrderFlow

The Java 21 order service exposes a REST API backed by PostgreSQL 17. Creating an
order commits both the order and an `OrderCreated` outbox row in one transaction.
A scheduled publisher later sends the stored JSON to Kafka, keyed by order ID.
The independent Java 21 Notification Service consumes those events and persists
a notification for each distinct event. The notification row demonstrates a
business side effect without sending email or other external messages.

## Run locally

From the repository root, start both PostgreSQL instances, Kafka, and topic
initialization.

```sh
docker compose up -d --wait postgres notification-postgres kafka
docker compose up -d kafka-init
docker compose wait kafka-init
docker compose ps -a
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:29092 --describe
```

With Temurin 21 selected, start each application from the repository root in a
separate terminal.

```sh
(cd order-service && ./mvnw spring-boot:run)
(cd notification-service && ./mvnw spring-boot:run)
```

Order Service listens on port 8080 and owns the `orderflow` database on host
port 5433. Notification Service listens on port 8081 and owns the `notifications`
database on host port 5434. Each database has its own persistent volume and
Flyway migrations. The services exchange events through Kafka.

Kafka advertises `localhost:9092` to host clients and `kafka:29092` to Compose
services. The single-node KRaft broker stores data in the `kafka_data` volume.
The initializer creates `orders.created.v1` and `orders.created.v1.DLT`, each
with one partition and replication factor 1.

Create an order and inspect events from another shell at the repository root.

```sh
curl -i http://localhost:8080/api/v1/orders \
  -H 'Content-Type: application/json' \
  -d '{"customerId":"c55c620f-eb39-443a-b59e-37ba34e81166","totalAmount":125.40}'

docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server kafka:29092 --topic orders.created.v1 \
  --from-beginning --property print.key=true
```

Check the persisted notification from the repository root.

```sh
docker compose exec notification-postgres psql -U notification -d notifications \
  -c 'SELECT event_id, order_id, message, created_at FROM notifications ORDER BY created_at DESC LIMIT 10'
```

The event value is plain JSON. Notification Service uses `eventId` for
deduplication.

```json
{
  "eventId": "109472cb-d314-4d51-9f35-1df16c01bab8",
  "orderId": "76ddf78c-544c-4c54-ba31-b3188c5a67d3",
  "customerId": "c55c620f-eb39-443a-b59e-37ba34e81166",
  "totalAmount": 125.40,
  "occurredAt": "2026-12-07T10:00:00Z",
  "eventType": "OrderCreated",
  "eventVersion": 1
}
```

## Outbox delivery

The publisher reads up to 20 unpublished rows in a short read-only transaction,
waits for Kafka acknowledgement outside a database transaction, then sets
`published_at` in a separate write transaction. Failed sends remain pending
for a later poll. Each attempt reuses the saved event ID and payload.

Run one publisher instance. Delivery is at least once under recovery and retry.
A crash after Kafka acknowledges the message and before PostgreSQL records
`published_at` can cause duplicate delivery. Notification Service deduplicates
persistently by `eventId`. Published outbox rows are retained.
Persistently failing events can starve newer events if they occupy the entire
polling batch.

The local defaults can be overridden with `KAFKA_BOOTSTRAP_SERVERS`,
`OUTBOX_ENABLED` (default `true`), `OUTBOX_BATCH_SIZE` (default `20`),
`OUTBOX_POLL_INTERVAL` (default `PT2S`, fixed delay between batches), and
`OUTBOX_ACK_TIMEOUT` (default `PT5S`).

## Notification delivery

The `notification-service` consumer group reads `orders.created.v1`. The
listener explicitly decodes and validates the JSON contract. PostgreSQL's unique
`event_id` constraint and `INSERT ... ON CONFLICT DO NOTHING` make duplicate
deliveries harmless, even under concurrent inserts. The notification row
records both the business side effect and the deduplication key.

The listener commits the Kafka offset after the database transaction commits.
Delivery is at least once. A crash between those commits can replay the
event, and the same `event_id` prevents another notification row.

Retryable failures get two retries, one second apart. Invalid payloads go
directly to `orders.created.v1.DLT`. Exhausted retries go to the same topic.
The DLT record retains the original key and value. The source offset is only
committed after Kafka acknowledges DLT publication. A DLT outage keeps the
source record pending and can delay subsequent records on its partition.

Notification Service accepts `NOTIFICATION_DB_URL`, `NOTIFICATION_DB_USER`,
`NOTIFICATION_DB_PASSWORD`, `KAFKA_BOOTSTRAP_SERVERS`, and
`NOTIFICATION_KAFKA_GROUP` for environment-specific settings.

## Tests

With PostgreSQL running, execute from `order-service`.

```sh
./mvnw clean test
VERIFY_KAFKA_DELIVERY=true ./mvnw clean test
```

The second command also requires the Compose broker and initialized topics.
Automatic outbox polling is disabled for both runs. The opt-in broker test
publishes an actual event and verifies the key and JSON from a Kafka consumer.
The integration tests do not cover scheduled batch selection or batch limits.

With the notification database and Kafka healthy, run this from
`notification-service`.

```sh
./mvnw clean test
```

Notification tests create an isolated Kafka topic pair and consumer group for
each suite run, use PostgreSQL to verify persisted state, and check committed
offsets for successful processing and DLT recovery.
The database unique constraint protects against concurrent duplicate delivery.
The integration suite verifies repeated delivery sequentially.
