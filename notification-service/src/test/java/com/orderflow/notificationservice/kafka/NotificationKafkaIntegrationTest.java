package com.orderflow.notificationservice.kafka;

import com.orderflow.notificationservice.notification.NotificationService;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.KafkaStorageException;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.dao.QueryTimeoutException;
import org.springframework.dao.TransientDataAccessResourceException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.context.bean.override.mockito.MockitoSpyBean;
import tools.jackson.databind.ObjectMapper;

import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.Mockito.doAnswer;

@SpringBootTest
class NotificationKafkaIntegrationTest {

    private static final String RUN_ID = UUID.randomUUID().toString();
    private static final String TOPIC = "orders.created.v1.test." + RUN_ID;
    private static final String DLT = TOPIC + ".DLT";
    private static final String GROUP = "notification-service-test-" + RUN_ID;
    private static final TopicPartition SOURCE_PARTITION = new TopicPartition(TOPIC, 0);
    private static final TopicPartition DLT_PARTITION = new TopicPartition(DLT, 0);
    private static final String BOOTSTRAP_SERVERS =
            System.getenv().getOrDefault("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092");

    private final Set<UUID> eventIds = new HashSet<>();

    @MockitoSpyBean(name = "kafkaTemplate")
    private KafkaTemplate<?, ?> producerSpy;
    @Autowired
    private KafkaTemplate<byte[], byte[]> kafkaTemplate;
    @Autowired
    private JdbcTemplate jdbc;
    @Autowired
    private ObjectMapper objectMapper;
    @MockitoSpyBean
    private NotificationService notificationService;

    @DynamicPropertySource
    static void configureKafka(DynamicPropertyRegistry registry) throws Exception {
        try (Admin admin = createAdmin()) {
            admin.createTopics(List.of(new NewTopic(TOPIC, 1, (short) 1), new NewTopic(DLT, 1, (short) 1)))
                    .all().get(10, TimeUnit.SECONDS);
        }
        registry.add("orderflow.notification.topic", () -> TOPIC);
        registry.add("spring.kafka.consumer.group-id", () -> GROUP);
    }

    @AfterEach
    void deleteTestNotifications() {
        eventIds.forEach(id -> jdbc.update("DELETE FROM notifications WHERE event_id = ?", id));
    }

    @AfterAll
    static void removeTestTopics(@Autowired KafkaListenerEndpointRegistry listeners) throws Exception {
        listeners.stop();
        try (Admin admin = createAdmin()) {
            admin.deleteTopics(List.of(TOPIC, DLT)).all().get(10, TimeUnit.SECONDS);
        }
    }

    @Test
    void createsNotificationAndCommitsSourceOffset() throws Exception {
        OrderCreatedEvent event = newEvent();
        long offset = send(key(event), objectMapper.writeValueAsBytes(event));

        awaitCommittedOffset(offset);

        assertThat(jdbc.queryForObject("""
                SELECT count(*) FROM notifications
                WHERE event_id = ? AND order_id = ? AND customer_id = ? AND message = ?
                """, Long.class, event.eventId(), event.orderId(), event.customerId(),
                "Order " + event.orderId() + " was created.")).isEqualTo(1);
    }

    @Test
    void duplicateDeliveryCreatesOnlyOneNotification() throws Exception {
        OrderCreatedEvent event = newEvent();
        byte[] payload = objectMapper.writeValueAsBytes(event);
        send(key(event), payload);
        long secondOffset = send(key(event), payload);

        awaitCommittedOffset(secondOffset);

        assertThat(notificationCount(event.eventId())).isEqualTo(1);
    }

    @Test
    void retriesTransientFailureAndThenPersistsNotification() throws Exception {
        OrderCreatedEvent event = newEvent();
        AtomicInteger attempts = failFirstAttempts(event, 1);
        long offset = send(key(event), objectMapper.writeValueAsBytes(event));

        awaitCommittedOffset(offset);

        assertThat(attempts.get()).isEqualTo(2);
        assertThat(notificationCount(event.eventId())).isEqualTo(1);
    }

    @Test
    void sendsMalformedPayloadToDeadLetterTopicAndCommitsOffset() throws Exception {
        byte[] key = UUID.randomUUID().toString().getBytes(StandardCharsets.UTF_8);
        byte[] malformed = {(byte) 0xff, '{'};

        try (var consumer = deadLetterConsumer()) {
            long offset = send(key, malformed);
            assertThat(awaitDeadLetter(consumer, key).value()).isEqualTo(malformed);
            awaitCommittedOffset(offset);
        }
    }

    @Test
    void exhaustsTwoRetriesBeforeDeadLetteringAndCommittingOffset() throws Exception {
        OrderCreatedEvent event = newEvent();
        AtomicInteger attempts = failFirstAttempts(event, 3);
        byte[] payload = objectMapper.writeValueAsBytes(event);

        try (var consumer = deadLetterConsumer()) {
            long offset = send(key(event), payload);
            assertThat(awaitDeadLetter(consumer, key(event)).value()).isEqualTo(payload);
            awaitCommittedOffset(offset);
        }

        assertThat(attempts.get()).isEqualTo(3);
        assertThat(notificationCount(event.eventId())).isZero();
    }

    @Test
    void changingRetryableExceptionTypesDoesNotResetAttemptLimit() throws Exception {
        OrderCreatedEvent event = newEvent();
        var attempts = new AtomicInteger();
        doAnswer(invocation -> {
            if (attempts.incrementAndGet() == 2) {
                throw new QueryTimeoutException("Controlled query timeout");
            }
            throw new TransientDataAccessResourceException("Controlled resource failure");
        }).when(notificationService).recordOrderCreated(event);
        byte[] payload = objectMapper.writeValueAsBytes(event);

        try (var consumer = deadLetterConsumer()) {
            long offset = send(key(event), payload);
            assertThat(awaitDeadLetter(consumer, key(event)).value()).isEqualTo(payload);
            awaitCommittedOffset(offset);
        }

        assertThat(attempts.get()).isEqualTo(3);
        assertThat(notificationCount(event.eventId())).isZero();
    }

    @Test
    void leavesSourceOffsetUncommittedUntilDeadLetterPublicationSucceeds() throws Exception {
        byte[] key = UUID.randomUUID().toString().getBytes(StandardCharsets.UTF_8);
        byte[] malformed = {(byte) 0xff};
        var sends = new AtomicInteger();
        var retryReached = new CountDownLatch(1);
        var allowRecovery = new CountDownLatch(1);
        doAnswer(invocation -> {
            if (sends.incrementAndGet() == 1) {
                return CompletableFuture.failedFuture(new KafkaStorageException("Controlled DLT failure"));
            }
            retryReached.countDown();
            if (!allowRecovery.await(10, TimeUnit.SECONDS)) {
                return CompletableFuture.failedFuture(new KafkaStorageException("Recovery was not released"));
            }
            return invocation.callRealMethod();
        }).when(kafkaTemplate).send(argThat((ProducerRecord<byte[], byte[]> record) ->
                record != null && DLT.equals(record.topic()) && Arrays.equals(key, record.key())));

        try (var consumer = deadLetterConsumer(); Admin admin = createAdmin()) {
            long offset = send(key, malformed);
            try {
                assertThat(retryReached.await(10, TimeUnit.SECONDS)).isTrue();
                var offsets = admin.listConsumerGroupOffsets(GROUP).partitionsToOffsetAndMetadata()
                        .get(3, TimeUnit.SECONDS);
                assertThat(offsets.getOrDefault(SOURCE_PARTITION, new OffsetAndMetadata(0)).offset())
                        .isLessThanOrEqualTo(offset);
            } finally {
                allowRecovery.countDown();
            }
            assertThat(awaitDeadLetter(consumer, key).value()).isEqualTo(malformed);
            awaitCommittedOffset(offset);
        }
    }

    private AtomicInteger failFirstAttempts(OrderCreatedEvent event, int failures) {
        var attempts = new AtomicInteger();
        doAnswer(invocation -> {
            if (attempts.incrementAndGet() <= failures) {
                throw new TransientDataAccessResourceException("Controlled notification test failure");
            }
            return invocation.callRealMethod();
        }).when(notificationService).recordOrderCreated(event);
        return attempts;
    }

    private OrderCreatedEvent newEvent() {
        var event = new OrderCreatedEvent(UUID.randomUUID(), UUID.randomUUID(), UUID.randomUUID(),
                new BigDecimal("19.95"), Instant.now(), "OrderCreated", 1);
        eventIds.add(event.eventId());
        return event;
    }

    private static byte[] key(OrderCreatedEvent event) {
        return event.orderId().toString().getBytes(StandardCharsets.UTF_8);
    }

    private long send(byte[] key, byte[] payload) throws Exception {
        return kafkaTemplate.send(TOPIC, key, payload).get(5, TimeUnit.SECONDS).getRecordMetadata().offset();
    }

    private long notificationCount(UUID eventId) {
        return jdbc.queryForObject("SELECT count(*) FROM notifications WHERE event_id = ?", Long.class, eventId);
    }

    private static Admin createAdmin() {
        return Admin.create(Map.of(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, BOOTSTRAP_SERVERS));
    }

    private static void awaitCommittedOffset(long sourceOffset) {
        try (Admin admin = createAdmin()) {
            await().atMost(Duration.ofSeconds(15)).untilAsserted(() -> {
                var offsets = admin.listConsumerGroupOffsets(GROUP).partitionsToOffsetAndMetadata()
                        .get(3, TimeUnit.SECONDS);
                assertThat(offsets).containsKey(SOURCE_PARTITION);
                assertThat(offsets.get(SOURCE_PARTITION).offset()).isGreaterThan(sourceOffset);
            });
        }
    }

    private static KafkaConsumer<byte[], byte[]> deadLetterConsumer() {
        var consumer = new KafkaConsumer<>(Map.of(
                ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, BOOTSTRAP_SERVERS,
                ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false
        ), new ByteArrayDeserializer(), new ByteArrayDeserializer());
        try {
            consumer.assign(List.of(DLT_PARTITION));
            consumer.seek(DLT_PARTITION, consumer.endOffsets(List.of(DLT_PARTITION), Duration.ofSeconds(5))
                    .get(DLT_PARTITION));
            return consumer;
        } catch (RuntimeException exception) {
            consumer.close();
            throw exception;
        }
    }

    private static ConsumerRecord<byte[], byte[]> awaitDeadLetter(KafkaConsumer<byte[], byte[]> consumer, byte[] key) {
        long deadline = System.nanoTime() + Duration.ofSeconds(15).toNanos();
        while (System.nanoTime() < deadline) {
            for (var record : consumer.poll(Duration.ofMillis(250))) {
                if (Arrays.equals(key, record.key())) {
                    return record;
                }
            }
        }
        throw new AssertionError("Expected record was not delivered to " + DLT);
    }
}
