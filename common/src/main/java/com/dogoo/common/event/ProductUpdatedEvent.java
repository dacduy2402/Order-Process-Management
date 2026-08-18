package com.dogoo.common.event;

import java.math.BigDecimal;
import java.time.Instant;

/**
 * Event phát ra khi product được cập nhật.
 * Dùng để sync read model (Elasticsearch products index).
 */
public record ProductUpdatedEvent(
        String eventId,
        Long productId,
        String sku,
        String name,
        String category,
        BigDecimal price,
        Boolean active,
        Instant occurredAt
) {
}
