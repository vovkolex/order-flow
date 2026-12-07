package com.orderflow.notificationservice.kafka;

import com.orderflow.notificationservice.notification.NotificationService;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Component;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.DeserializationFeature;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.ObjectReader;

@Component
class OrderCreatedListener {

    private final ObjectReader eventReader;
    private final NotificationService notificationService;

    OrderCreatedListener(ObjectMapper objectMapper, NotificationService notificationService) {
        this.eventReader = objectMapper.readerFor(OrderCreatedEvent.class)
                .with(DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
                .without(DeserializationFeature.ACCEPT_FLOAT_AS_INT);
        this.notificationService = notificationService;
    }

    @KafkaListener(topics = "${orderflow.notification.topic}")
    public void onOrderCreated(ConsumerRecord<byte[], byte[]> record, Acknowledgment acknowledgment) {
        OrderCreatedEvent event = decode(record.value());
        notificationService.recordOrderCreated(event);
        acknowledgment.acknowledge();
    }

    private OrderCreatedEvent decode(byte[] payload) {
        if (payload == null) {
            throw new InvalidOrderCreatedEventException("Missing OrderCreated payload");
        }
        OrderCreatedEvent event;
        try {
            event = eventReader.readValue(payload);
        } catch (JacksonException exception) {
            throw new InvalidOrderCreatedEventException("Cannot decode OrderCreated payload", exception);
        }
        if (event == null) {
            throw new InvalidOrderCreatedEventException("Missing OrderCreated payload");
        }
        event.validate();
        return event;
    }
}
