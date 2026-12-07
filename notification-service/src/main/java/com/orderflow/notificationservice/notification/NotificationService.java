package com.orderflow.notificationservice.notification;

import com.orderflow.notificationservice.kafka.OrderCreatedEvent;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.util.UUID;

@Service
public class NotificationService {

    private final NotificationRepository repository;

    public NotificationService(NotificationRepository repository) {
        this.repository = repository;
    }

    @Transactional
    public void recordOrderCreated(OrderCreatedEvent event) {
        repository.insertIfAbsent(UUID.randomUUID(), event.eventId(), event.orderId(), event.customerId(),
                "Order " + event.orderId() + " was created.");
    }
}
