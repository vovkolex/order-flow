package com.orderflow.notificationservice.kafka;

class InvalidOrderCreatedEventException extends RuntimeException {

    InvalidOrderCreatedEventException(String message) {
        super(message);
    }

    InvalidOrderCreatedEventException(String message, Throwable cause) {
        super(message, cause);
    }
}
