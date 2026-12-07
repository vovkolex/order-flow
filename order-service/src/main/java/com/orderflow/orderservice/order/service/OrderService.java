package com.orderflow.orderservice.order.service;

import com.orderflow.orderservice.order.domain.Order;
import com.orderflow.orderservice.order.event.OrderCreatedEvent;
import com.orderflow.orderservice.order.repository.OrderRepository;
import com.orderflow.orderservice.outbox.OutboxEvent;
import com.orderflow.orderservice.outbox.OutboxEventRepository;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import tools.jackson.databind.ObjectMapper;

import java.math.BigDecimal;
import java.util.UUID;

@Service
public class OrderService {

    private final OrderRepository orderRepository;
    private final OutboxEventRepository outboxRepository;
    private final ObjectMapper objectMapper;

    public OrderService(OrderRepository orderRepository, OutboxEventRepository outboxRepository, ObjectMapper objectMapper) {
        this.orderRepository = orderRepository;
        this.outboxRepository = outboxRepository;
        this.objectMapper = objectMapper;
    }

    @Transactional
    public Order createOrder(UUID customerId, BigDecimal totalAmount) {
        Order order = orderRepository.save(new Order(customerId, totalAmount));
        OrderCreatedEvent event = new OrderCreatedEvent(
                UUID.randomUUID(),
                order.getId(),
                order.getCustomerId(),
                order.getTotalAmount(),
                order.getCreatedAt(),
                OrderCreatedEvent.TYPE,
                OrderCreatedEvent.VERSION
        );
        outboxRepository.save(new OutboxEvent(
                event.eventId(), event.orderId(), event.eventType(), OrderCreatedEvent.TOPIC,
                objectMapper.writeValueAsString(event), event.occurredAt()
        ));
        return order;
    }

    @Transactional(readOnly = true)
    public Order getOrder(UUID orderId) {
        return orderRepository.findById(orderId)
                .orElseThrow(() -> new OrderNotFoundException(orderId));
    }

    @Transactional
    public Order completeOrder(UUID orderId) {
        Order order = getOrder(orderId);
        order.complete();
        return order;
    }
}
