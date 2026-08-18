package com.dogoo.common.event;

import java.math.BigDecimal;
import java.time.Instant;

/**
 * Event phát ra khi product mới được tạo.
 * Dùng để sync read model (Elasticsearch products index).
 */
public record ProductCreatedEvent(
        String eventId,
        Long productId,
        String sku,
        String name,
        String category,
        BigDecimal price,
        Instant occurredAt
) {
}
