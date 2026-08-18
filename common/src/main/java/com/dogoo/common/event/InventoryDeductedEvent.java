package com.dogoo.common.event;

import java.time.Instant;

public record InventoryDeductedEvent(
        String eventId,
        Long orderId,
        Instant occurredAt
) {
}
