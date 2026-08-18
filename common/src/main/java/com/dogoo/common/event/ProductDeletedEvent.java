package com.dogoo.common.event;

import java.time.Instant;

/**
 * Event phát ra khi product bị xóa.
 * Dùng để xóa khỏi read model (Elasticsearch products index).
 */
public record ProductDeletedEvent(
        String eventId,
        Long productId,
        String sku,
        Instant occurredAt
) {
}
