package com.orderflow.orderservice.order.event;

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
    public static final String TOPIC = "orders.created.v1";
    public static final String TYPE = "OrderCreated";
    public static final int VERSION = 1;
}
