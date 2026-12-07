# OrderFlow architecture

OrderFlow is a Java 21 and Spring Boot 4.1.3 system with two independently built services. Order Service commits orders through an HTTP API. Notification Service consumes order creation events from Kafka and records a notification in its own database. A successful order response confirms the order and its outbox entry have committed. Publication and notification happen asynchronously.

## Services and data ownership

| Service | Responsibility | Owned PostgreSQL database |
|---|---|---|
| Order Service | Create, retrieve, and complete orders through REST. Publish committed order creation events through a scheduled outbox publisher. | `orderflow` with `orders` and `outbox_events` |
| Notification Service | Decode and validate order creation events. Persist one notification per event ID and route failed records to Kafka's dead letter topic when recovery is required. | `notifications` with `notifications` |

Each service uses Spring Data JPA and manages its own schema with Flyway. Hibernate validates the schema at startup. The services access their own databases and exchange events through Kafka. Notification Service stores the order and customer IDs from the event without querying Order Service. Its notification is a persisted business side effect. There is no email or external notification integration.

| Order endpoint | Behavior |
|---|---|
| `POST /api/v1/orders` | Validates the request and returns `201 Created` with an order DTO and a `Location` header. Creation emits an outbox event. |
| `GET /api/v1/orders/{id}` | Reads the order in a read-only transaction and returns `200 OK`. |
| `POST /api/v1/orders/{id}/complete` | Changes the order to `COMPLETED` in a write transaction and returns `200 OK`. Sequential repeats keep the existing completion timestamp. Completion creates no event. |

Malformed input and validation failures return `400`. A valid UUID for a missing order returns `404` with a Spring Problem Detail response.

## System architecture

```mermaid
flowchart LR
    Client["HTTP client"] -->|REST| Order["Order Service"]
    Order -->|Orders and outbox| OrderDB[("Order PostgreSQL")]
    Publisher["Scheduled publisher in Order Service"] -->|Read pending rows and mark published| OrderDB
    Publisher -->|Order ID key and JSON value| Source["Kafka topic orders.created.v1"]
    Source -->|Consumer group notification-service| Notification["Notification Service"]
    Notification -->|Insert if event ID absent| NotificationDB[("Notification PostgreSQL")]
    Notification -->|Recover failed records| DLT["Kafka topic orders.created.v1.DLT"]
```

## Transactional outbox and transaction boundaries

1. **Order creation.** `OrderService.createOrder` saves the order, serializes an `OrderCreated` event, and saves an outbox row in the same PostgreSQL transaction. The outbox records the event ID, aggregate ID, event type, topic, JSON payload, creation time, and nullable publication timestamp. A serialization or database failure rolls back both writes. The HTTP handler does not send to Kafka.
2. **Pending read.** A scheduled method reads up to 20 unpublished rows by default, ordered by creation time and then ID. A partial index on `(created_at, id)` covers rows with a null `published_at`. Each batch read runs in a short read-only transaction. Polling is enabled by default, with a two-second fixed delay after each completed polling invocation.
3. **Publish and mark.** The publisher sends each stored JSON value using the order ID as the Kafka key. It waits for acknowledgement outside a database transaction, with a five-second default wait after the send call. An acknowledged send triggers a separate write transaction that sets `published_at` if it is still null. A failed send leaves the row pending. If interrupted, the publisher preserves the interrupt flag and stops the current batch.
4. **Consume and persist.** Notification Service decodes and validates the event, then calls a separate transactional service. That service inserts the notification with PostgreSQL `ON CONFLICT (event_id) DO NOTHING`. The listener acknowledges the Kafka record only after the database transaction has committed. A duplicate commits successfully without creating another row.

The order write and the outbox write share one atomic commit. Kafka publication, outbox marking, and the notification write each cross a different boundary. The system can replay a record when a process fails between those steps.

## Successful order creation and notification

```mermaid
sequenceDiagram
    participant C as Client
    participant O as Order Service
    participant OD as Order PostgreSQL
    participant P as Outbox publisher
    participant K as Kafka
    participant N as Notification Service
    participant ND as Notification PostgreSQL

    C->>O: POST /api/v1/orders
    O->>OD: Begin transaction and write order plus outbox event
    O->>OD: Commit transaction
    O-->>C: 201 Created with order DTO and Location
    Note over P,K: Publication runs independently of the HTTP response
    P->>OD: Read a bounded batch of pending rows
    OD-->>P: Return rows and end read transaction
    P->>K: Send stored JSON with order ID as key
    K-->>P: Acknowledge Kafka append
    par Publisher marks the outbox row
        P->>OD: Set published_at in a separate transaction
    and Consumer processes the Kafka record
        K-->>N: Deliver OrderCreated record
        N->>ND: Insert notification if event ID is absent
        ND-->>N: Commit notification transaction
        N->>K: Commit source offset
    end
```

## Kafka configuration and event contract

| Component | Implemented configuration |
|---|---|
| Order producer | `KafkaTemplate<String, String>` with string key and value serialization and `acks=all`. Kafka settings bound producer blocking to 3 seconds, request timeout to 3 seconds, and delivery timeout to 5 seconds. The publisher separately bounds its acknowledgement wait. |
| Notification consumer | Group `notification-service` by default, with auto-commit disabled, `earliest` offset reset when no usable committed offset exists, and manual immediate acknowledgements. Keys and values arrive as byte arrays. |
| Notification DLT producer | Byte-array key and value serialization with `acks=all` and the same configured producer timing limits. The recoverer waits for the send result and treats a failed or timed-out result as failed recovery. |

The source is `orders.created.v1`, and the local recovery destination is `orders.created.v1.DLT`. The source message key is the order UUID. The value is plain JSON with the following fields.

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

`eventId` identifies the same logical event across publish attempts and is the consumer's persistent deduplication key. `occurredAt` comes from the order creation timestamp. The topic suffix and the payload version identify v1. The consumer uses its own record type and explicitly validates the event type, version, required fields, and positive amount. The services share a wire contract without a shared Java model or Kafka type headers. Version 1 is the only supported contract. A future breaking change would need a coordinated rollout, such as a new versioned topic and parallel consumers during migration.

## Retry and dead letter recovery

Spring Kafka's `DefaultErrorHandler` gives retryable processing failures two retries at one-second intervals. Changing exception types does not restart the retry budget. Invalid payloads use a non-retryable exception and go directly to recovery. After exhaustion or an invalid payload, `DeadLetterPublishingRecoverer` targets the source partition number on the DLT and preserves the original key and value bytes. The recovered source offset is committed after Kafka acknowledges the DLT send. A failed DLT send leaves the source offset uncommitted and the record eligible for another recovery cycle.

```mermaid
sequenceDiagram
    participant K as Kafka source topic
    participant N as Notification Service
    participant DB as Notification PostgreSQL
    participant D as Kafka dead letter topic

    K-->>N: Deliver source record
    alt Invalid payload
        Note over N: Classify as non-retryable and enter recovery
    else Retryable processing failure that persists
        N->>DB: Attempt notification transaction
        DB-->>N: Processing fails
        loop Two retries, one second apart
            N->>DB: Reattempt notification transaction
            DB-->>N: Processing fails again
        end
    end
    N->>D: Send original key and value
    alt Kafka acknowledges DLT publication
        D-->>N: Acknowledge append
        N->>K: Commit recovered source offset
    else DLT publication fails or times out
        Note over K,N: Source offset remains uncommitted
        K-->>N: Redeliver source record for retry or recovery
    end
```

If a processing retry instead succeeds, the listener follows the normal database-then-offset commit path and skips the DLT.

## Failure scenarios and delivery guarantee

| Failure | System behavior |
|---|---|
| Order creation transaction rolls back | Neither the order nor its outbox entry commits. The publisher can only read committed rows, so there is no event for that failed write. |
| Kafka is unavailable after the services have started | Order creation can still commit while its PostgreSQL database is available. The publisher leaves failed sends pending for subsequent polls. Notifications wait for Kafka and the consumer to recover. Compose also requires broker health and initialized topics before starting either application. |
| Publisher crashes after Kafka acknowledgement and before marking the outbox row | The pending row is published again after restart with the same event ID and payload. The broker may contain more than one record for that event. A send timeout can also leave the broker outcome uncertain. |
| Consumer crashes after the notification commit and before the offset commit | Kafka can redeliver the record. The unique event ID makes the next insert a no-op, after which the listener can acknowledge the record. |
| Duplicate events are delivered | PostgreSQL enforces a unique constraint on `notifications.event_id`. The atomic insert handles concurrent attempts without a read-before-write race. The guarantee applies to equal event IDs. Separate successful HTTP creation requests generate distinct order and event IDs. |
| Invalid event arrives | The listener rejects malformed JSON, missing required data, or unsupported event type or version. Processing is skipped and recovery publishes the original record to the DLT. |
| DLT publication fails | The recoverer throws and the source offset remains uncommitted. Later records on that partition can be delayed. If a DLT write succeeds but its acknowledgement or subsequent source offset commit is lost, the DLT can receive a duplicate. |

Delivery is **at least once under recovery and retry**. The design accepts broker duplicates and uses PostgreSQL to make the notification side effect idempotent while its deduplication row is retained. A source record can end at the DLT after processing fails. Recovery depends on Kafka retaining the record and on the relevant services becoming available again.

## Docker Compose topology

| Component | Compose address or startup condition | Host access or storage |
|---|---|---|
| Order Service | Waits for `postgres`, Kafka health, and successful topic initialization | HTTP `127.0.0.1:8080` |
| Notification Service | Waits for `notification-postgres`, Kafka health, and successful topic initialization | HTTP `127.0.0.1:8081` |
| Order PostgreSQL 17 | `postgres:5432` | Host port `5433`, volume `postgres_data` |
| Notification PostgreSQL 17 | `notification-postgres:5432` | Host port `5434`, volume `notification_postgres_data` |
| Apache Kafka 4.2.2 | `kafka:29092`, single-node KRaft broker and controller | `localhost:9092`, volume `kafka_data` |
| Topic initializer | Runs once Kafka is healthy and creates the source and DLT if absent | Each topic has one partition and replication factor 1 |

Compose passes JDBC and Kafka connection settings through environment variables. Both application images use multi-stage Temurin 21 builds and run as non-root users. The application health checks call Actuator. The smoke test exercises the complete path from the HTTP request to the notification database. [Compose configuration](../docker-compose.yml) · [Local run and test commands](../README.md#run-locally)

## Trade-offs and scaling

**Transactional Outbox.** A direct Kafka send alongside a database write would introduce a dual-write failure window. Writing the business state and the publish intent in one PostgreSQL transaction allows the request to succeed while Kafka is down and preserves the intent for later publication. The remaining cross-system gap between Kafka acknowledgement and outbox marking is handled by replay and deduplication.

**At-least-once delivery.** Kafka offsets and PostgreSQL transactions have independent commit points. The unique event ID makes ordinary replay safe for the stored notification. An external side effect, such as email, would need its own idempotency strategy.

**Polling.** The current implementation uses an indexed query, bounded batches, and a fixed delay. It adds database polling load and some publication latency, and published rows accumulate. Persistently failing rows can fill the oldest batch and delay newer events. CDC with Debezium would replace the polling path with change capture from PostgreSQL, with added connector operations, replication-slot management, and deployment complexity. CDC is a future option.

**Horizontal scaling.** The conditional `published_at` update does not claim an outbox row before sending. Two publishers can therefore select and send the same pending row. Run a single active publisher and disable scheduling with `OUTBOX_ENABLED=false` on any additional Order Service instances. Notification Service can use additional instances in the same consumer group, but the current one-partition topic allows only one active consumer for that partition. More partitions would increase parallelism while keeping the order ID as the partition key. The database unique constraint continues to protect concurrent inserts.

## MVP limits and production follow-up

| Current implementation | Proposed production improvement |
|---|---|
| Single publisher, oldest-first polls, and retained outbox rows | Introduce publisher coordination or CDC, a retry schedule to reduce starvation, and a retention policy for published rows. |
| Single-node Kafka, single-replica topics, and one PostgreSQL instance per service | Use replicated infrastructure, backups with tested restore procedures, and capacity-based topic partitioning. |
| Local development credentials and plaintext Kafka listeners | Use managed secrets, authenticated and encrypted connections, and network access controls. |
| Actuator health checks and application logs | Add dashboards and alerts for outbox age and backlog, consumer lag, retries, and DLT growth. Define a DLT inspection and controlled replay procedure that preserves event IDs. |
| Notification rows serve as deduplication records | Define a replay window and retain deduplication records for at least that window before introducing deletion or archival. |
| Integration tests and a successful-path smoke test | Add concurrent duplicate delivery, scheduled batch selection, and process-crash recovery tests. |

## Implementation references

- Order transaction and publisher. [OrderService.java](../order-service/src/main/java/com/orderflow/orderservice/order/service/OrderService.java) · [OutboxPublisher.java](../order-service/src/main/java/com/orderflow/orderservice/outbox/OutboxPublisher.java) · [OutboxEventRepository.java](../order-service/src/main/java/com/orderflow/orderservice/outbox/OutboxEventRepository.java)
- Consumer, retry, and persistent deduplication. [OrderCreatedListener.java](../notification-service/src/main/java/com/orderflow/notificationservice/kafka/OrderCreatedListener.java) · [KafkaErrorHandlingConfiguration.java](../notification-service/src/main/java/com/orderflow/notificationservice/kafka/KafkaErrorHandlingConfiguration.java) · [NotificationRepository.java](../notification-service/src/main/java/com/orderflow/notificationservice/notification/NotificationRepository.java)
- Local runtime settings. [Order Service configuration](../order-service/src/main/resources/application.yaml) · [Notification Service configuration](../notification-service/src/main/resources/application.yaml)
