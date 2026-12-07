# OrderFlow

The Java 21 order service exposes a REST API backed by PostgreSQL 17. Creating an
order commits both the order and an `OrderCreated` outbox row in one transaction.
A scheduled publisher later sends the stored JSON to Kafka, keyed by order ID.

## Run locally

From the repository root, start PostgreSQL, Kafka, and topic initialization.

```sh
docker compose up -d
docker compose ps -a
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:29092 --describe
cd order-service
./mvnw spring-boot:run
```

Kafka advertises `localhost:9092` to host clients and `kafka:29092` to Compose
services. The single-node KRaft broker stores data in the `kafka_data` volume.
The initializer creates `orders.created.v1` and `orders.created.v1.DLT`, each
with one partition and replication factor 1. The DLT is reserved for a future
consumer.

Create an order and inspect events from another shell at the repository root.

```sh
curl -i http://localhost:8080/api/v1/orders \
  -H 'Content-Type: application/json' \
  -d '{"customerId":"c55c620f-eb39-443a-b59e-37ba34e81166","totalAmount":125.40}'

docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server kafka:29092 --topic orders.created.v1 \
  --from-beginning --property print.key=true
```

The event value is plain JSON. Consumers can use `eventId` for deduplication.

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
`published_at` can cause duplicate delivery. The future Notification Service
will deduplicate persistently by `eventId`. Published rows are retained.
Persistently failing events can starve newer events if they occupy the entire
polling batch.

The local defaults can be overridden with `KAFKA_BOOTSTRAP_SERVERS`,
`OUTBOX_ENABLED` (default `true`), `OUTBOX_BATCH_SIZE` (default `20`),
`OUTBOX_POLL_INTERVAL` (default `PT2S`, fixed delay between batches), and
`OUTBOX_ACK_TIMEOUT` (default `PT5S`).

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
