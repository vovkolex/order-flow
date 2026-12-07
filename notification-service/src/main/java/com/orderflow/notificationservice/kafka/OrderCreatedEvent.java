package com.orderflow.notificationservice.kafka;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

public record OrderCreatedEvent(
        UUID eventId,
        UUID orderId,
        UUID customerId,
        BigDecimal totalAmount,
        Instant occurredAt,
        String eventType,
        int eventVersion
) {
    void validate() {
        if (eventId == null || orderId == null || customerId == null || occurredAt == null
                || totalAmount == null || totalAmount.signum() <= 0
                || !"OrderCreated".equals(eventType) || eventVersion != 1) {
            throw new InvalidOrderCreatedEventException("Invalid OrderCreated v1 fields");
        }
    }
}
