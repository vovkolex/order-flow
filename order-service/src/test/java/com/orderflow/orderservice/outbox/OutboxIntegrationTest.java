package com.orderflow.orderservice.outbox;

import com.orderflow.orderservice.order.domain.Order;
import com.orderflow.orderservice.order.event.OrderCreatedEvent;
import com.orderflow.orderservice.order.service.OrderService;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.transaction.support.TransactionTemplate;
import tools.jackson.databind.ObjectMapper;

import java.math.BigDecimal;
import java.time.Duration;
import java.time.OffsetDateTime;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@SpringBootTest
class OutboxIntegrationTest {

    private static final BigDecimal AMOUNT = new BigDecimal("125.40");

    private final UUID customerId = UUID.randomUUID();

    @Autowired
    private OrderService orderService;
    @Autowired
    private OutboxEventRepository outboxRepository;
    @Autowired
    private JdbcTemplate jdbc;
    @Autowired
    private TransactionTemplate transactions;
    @Autowired
    private ObjectMapper objectMapper;
    @Autowired
    private OutboxPublisher publisher;
    @Value("${spring.kafka.bootstrap-servers}")
    private String bootstrapServers;

    @AfterEach
    void cleanUp() {
        jdbc.update("""
                DELETE FROM outbox_events WHERE aggregate_id IN (SELECT id FROM orders WHERE customer_id = ?)
                """, customerId);
        jdbc.update("DELETE FROM orders WHERE customer_id = ?", customerId);
    }

    @Test
    void savesOrderAndVersionedOutboxPayload() {
        Order order = orderService.createOrder(customerId, AMOUNT);
        OutboxEvent row = outboxFor(order.getId());

        assertThat(row.getAggregateId()).isEqualTo(order.getId());
        assertThat(row.getTopic()).isEqualTo(OrderCreatedEvent.TOPIC);
        assertThat(jdbc.queryForObject("SELECT event_type FROM outbox_events WHERE id = ?", String.class, row.getId()))
                .isEqualTo("OrderCreated");
        var json = objectMapper.readTree(row.getPayload());
        assertThat(json.size()).isEqualTo(7);
        assertThat(json.path("eventId").asString()).isEqualTo(row.getId().toString());
        assertThat(json.path("orderId").asString()).isEqualTo(order.getId().toString());
        assertThat(json.path("customerId").asString()).isEqualTo(customerId.toString());
        assertThat(json.path("totalAmount").decimalValue()).isEqualByComparingTo(AMOUNT);
        assertThat(json.path("occurredAt").asString()).isEqualTo(order.getCreatedAt().toString());
        assertThat(json.path("eventType").asString()).isEqualTo("OrderCreated");
        assertThat(json.path("eventVersion").asInt()).isEqualTo(1);
        assertThat(publishedAt(row.getId())).isNull();
    }

    @Test
    void rollsBackBothInsertsWhenTheTransactionFails() {
        UUID[] insertedIds = new UUID[2];
        assertThatThrownBy(() -> transactions.executeWithoutResult(status -> {
            Order order = orderService.createOrder(customerId, AMOUNT);
            outboxRepository.flush();
            insertedIds[0] = order.getId();
            insertedIds[1] = outboxFor(order.getId()).getId();
            throw new IllegalStateException("Simulated failure after both inserts");
        })).isInstanceOf(IllegalStateException.class).hasMessage("Simulated failure after both inserts");

        assertThat(jdbc.queryForObject("SELECT count(*) FROM orders WHERE id = ?", Long.class, insertedIds[0]))
                .isZero();
        assertThat(outboxRepository.findById(insertedIds[1])).isEmpty();
    }

    @Test
    void marksEventPublishedAfterAcknowledgement() throws InterruptedException {
        OutboxEvent row = outboxFor(orderService.createOrder(customerId, AMOUNT).getId());
        KafkaTemplate<String, String> kafka = mock();
        var record = new ProducerRecord<>(row.getTopic(), row.getAggregateId().toString(), row.getPayload());
        when(kafka.send(record.topic(), record.key(), record.value())).thenAnswer(invocation -> {
            assertThat(publishedAt(row.getId())).isNull();
            return CompletableFuture.completedFuture(new SendResult<>(record, null));
        });

        new OutboxPublisher(outboxRepository, kafka, 10, Duration.ofSeconds(1)).publish(row);

        verify(kafka).send(record.topic(), record.key(), record.value());
        assertThat(publishedAt(row.getId())).isNotNull();
    }

    @Test
    void leavesEventPendingOnFailureAndRetriesTheSamePayload() throws InterruptedException {
        OutboxEvent row = outboxFor(orderService.createOrder(customerId, AMOUNT).getId());
        KafkaTemplate<String, String> kafka = mock();
        var record = new ProducerRecord<>(row.getTopic(), row.getAggregateId().toString(), row.getPayload());
        when(kafka.send(record.topic(), record.key(), record.value()))
                .thenReturn(CompletableFuture.failedFuture(new IllegalStateException("Simulated Kafka failure")))
                .thenReturn(CompletableFuture.completedFuture(new SendResult<>(record, null)));
        var controlledPublisher = new OutboxPublisher(outboxRepository, kafka, 10, Duration.ofSeconds(1));

        controlledPublisher.publish(row);

        assertThat(publishedAt(row.getId())).isNull();
        OutboxEvent retry = outboxRepository.findById(row.getId()).orElseThrow();
        controlledPublisher.publish(retry);

        assertThat(publishedAt(row.getId())).isNotNull();
    }

    @Test
    @EnabledIfEnvironmentVariable(named = "VERIFY_KAFKA_DELIVERY", matches = "true")
    void deliversToComposeBrokerWithOrderIdKeyAndPlainJson() throws Exception {
        var partition = new TopicPartition(OrderCreatedEvent.TOPIC, 0);
        try (var consumer = new KafkaConsumer<>(Map.of(
                ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers,
                ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false
        ), new StringDeserializer(), new StringDeserializer())) {
            consumer.assign(List.of(partition));
            consumer.seek(partition, consumer.endOffsets(List.of(partition), Duration.ofSeconds(5)).get(partition));
            OutboxEvent row = outboxFor(orderService.createOrder(customerId, AMOUNT).getId());

            publisher.publish(row);

            assertThat(publishedAt(row.getId())).isNotNull();
            long deadline = System.nanoTime() + Duration.ofSeconds(10).toNanos();
            while (System.nanoTime() < deadline) {
                for (var record : consumer.poll(Duration.ofMillis(500))) {
                    if (record.key().equals(row.getAggregateId().toString())) {
                        assertThat(record.value()).isEqualTo(row.getPayload());
                        assertThat(record.headers()).isEmpty();
                        return;
                    }
                }
            }
            throw new AssertionError("Kafka did not deliver outbox event " + row.getId());
        }
    }

    private OutboxEvent outboxFor(UUID orderId) {
        UUID id = jdbc.queryForObject("SELECT id FROM outbox_events WHERE aggregate_id = ?", UUID.class, orderId);
        return outboxRepository.findById(id).orElseThrow();
    }

    private OffsetDateTime publishedAt(UUID eventId) {
        return jdbc.queryForObject("SELECT published_at FROM outbox_events WHERE id = ?", OffsetDateTime.class, eventId);
    }
}
