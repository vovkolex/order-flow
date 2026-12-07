package com.orderflow.orderservice.outbox;

import org.springframework.data.domain.Limit;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;
import org.springframework.transaction.annotation.Transactional;

import java.time.Instant;
import java.util.List;
import java.util.UUID;

public interface OutboxEventRepository extends JpaRepository<OutboxEvent, UUID> {

    @Transactional(readOnly = true)
    List<OutboxEvent> findByPublishedAtIsNullOrderByCreatedAtAscIdAsc(Limit limit);

    @Transactional
    @Modifying
    @Query("""
            update OutboxEvent event set event.publishedAt = :publishedAt
            where event.id = :id and event.publishedAt is null
            """)
    void markPublished(@Param("id") UUID id, @Param("publishedAt") Instant publishedAt);
}
