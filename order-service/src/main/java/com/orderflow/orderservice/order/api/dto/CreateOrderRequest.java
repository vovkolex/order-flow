package com.orderflow.orderservice.order.api.dto;

import jakarta.validation.constraints.Digits;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Positive;

import java.math.BigDecimal;
import java.util.UUID;

public record CreateOrderRequest(
        @NotNull UUID customerId,
        @NotNull @Positive @Digits(integer = 17, fraction = 2) BigDecimal totalAmount
) {
}
