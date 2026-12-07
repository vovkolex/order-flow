package com.orderflow.orderservice.order.service;

import com.orderflow.orderservice.order.domain.Order;
import com.orderflow.orderservice.order.repository.OrderRepository;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.math.BigDecimal;
import java.util.UUID;

@Service
public class OrderService {

    private final OrderRepository orderRepository;

    public OrderService(OrderRepository orderRepository) {
        this.orderRepository = orderRepository;
    }

    @Transactional
    public Order createOrder(UUID customerId, BigDecimal totalAmount) {
        Order order = new Order(customerId, totalAmount);
        return orderRepository.save(order);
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
