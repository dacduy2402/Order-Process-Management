package com.dogoo.inventory.readmodel;

import java.time.Instant;

/**
 * Read model cho stock availability trong Redis.
 * Key: stock:availability:{sku}
 */
public record StockAvailabilityCache(
        String sku,
        Integer quantity,
        Instant lastUpdated,
        String lastEventId
) {
}
