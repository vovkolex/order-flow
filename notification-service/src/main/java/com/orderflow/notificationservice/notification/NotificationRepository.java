package com.orderflow.notificationservice.notification;

import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

import java.util.UUID;

interface NotificationRepository extends JpaRepository<Notification, UUID> {

    @Modifying
    @Query(value = """
            INSERT INTO notifications (id, event_id, order_id, customer_id, message, created_at)
            VALUES (:id, :eventId, :orderId, :customerId, :message, CURRENT_TIMESTAMP)
            ON CONFLICT (event_id) DO NOTHING
            """, nativeQuery = true)
    void insertIfAbsent(
            @Param("id") UUID id,
            @Param("eventId") UUID eventId,
            @Param("orderId") UUID orderId,
            @Param("customerId") UUID customerId,
            @Param("message") String message
    );
}
