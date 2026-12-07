package com.orderflow.orderservice.outbox;

import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Configuration;
import org.springframework.scheduling.annotation.EnableScheduling;

@Configuration(proxyBeanMethods = false)
@ConditionalOnProperty(name = "orderflow.outbox.enabled", havingValue = "true")
@EnableScheduling
class OutboxSchedulingConfiguration {
}
