package com.dogoo.common.event;

import java.time.Instant;

/**
 * Event phát ra khi trạng thái order thay đổi (PENDING → PROCESSING → COMPLETED/FAILED).
 * Dùng để sync read model của Order.
 */
public record OrderStatusChangedEvent(
        String eventId,
        Long orderId,
        String status,
        String reason,
        Instant occurredAt
) {
}
