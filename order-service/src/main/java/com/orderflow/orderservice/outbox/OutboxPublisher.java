package com.orderflow.orderservice.outbox;

import org.apache.kafka.common.errors.InterruptException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.data.domain.Limit;
import org.springframework.kafka.KafkaException;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.time.Instant;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

@Component
public class OutboxPublisher {

    private static final Logger log = LoggerFactory.getLogger(OutboxPublisher.class);

    private final OutboxEventRepository repository;
    private final KafkaTemplate<String, String> kafkaTemplate;
    private final Limit batchLimit;
    private final Duration ackTimeout;

    public OutboxPublisher(
            OutboxEventRepository repository,
            KafkaTemplate<String, String> kafkaTemplate,
            @Value("${orderflow.outbox.batch-size}") int batchSize,
            @Value("${orderflow.outbox.ack-timeout}") Duration ackTimeout
    ) {
        if (batchSize <= 0 || ackTimeout.toMillis() <= 0) {
            throw new IllegalArgumentException("Outbox batch size and acknowledgement timeout must be positive");
        }
        this.repository = repository;
        this.kafkaTemplate = kafkaTemplate;
        this.batchLimit = Limit.of(batchSize);
        this.ackTimeout = ackTimeout;
    }

    @Scheduled(fixedDelayString = "${orderflow.outbox.poll-interval}")
    public void publishPending() {
        try {
            for (OutboxEvent event : repository.findByPublishedAtIsNullOrderByCreatedAtAscIdAsc(batchLimit)) {
                publish(event);
            }
        } catch (InterruptedException | InterruptException exception) {
            Thread.currentThread().interrupt();
        }
    }

    void publish(OutboxEvent event) throws InterruptedException {
        try {
            kafkaTemplate.send(event.getTopic(), event.getAggregateId().toString(), event.getPayload())
                    .get(ackTimeout.toMillis(), TimeUnit.MILLISECONDS);
        } catch (InterruptException exception) {
            throw exception;
        } catch (KafkaException | org.apache.kafka.common.KafkaException
                 | ExecutionException | TimeoutException exception) {
            log.warn("Kafka publication failed for outbox event {} on {}", event.getId(), event.getTopic(), exception);
            return;
        }

        repository.markPublished(event.getId(), Instant.now());
    }
}
