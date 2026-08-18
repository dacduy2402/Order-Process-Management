package com.dogoo.common.event;

import java.time.Instant;

public record InventoryDeductionFailedEvent(
        String eventId,
        Long orderId,
        String reason,
        Instant occurredAt
) {
}
