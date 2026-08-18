package com.dogoo.common.event;

import java.time.Instant;

/**
 * Event phát ra khi stock quantity thay đổi (trừ/thêm).
 * Dùng để sync read model của Inventory (Redis + ES).
 */
public record StockLevelChangedEvent(
        String eventId,
        String sku,
        Integer newQuantity,
        Integer changedAmount,
        Long orderId,
        Instant occurredAt
) {
}
