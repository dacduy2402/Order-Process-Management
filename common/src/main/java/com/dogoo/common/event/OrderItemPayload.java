package com.dogoo.common.event;

import java.math.BigDecimal;

public record OrderItemPayload(
        Long productId,
        String sku,
        String productName,
        Integer quantity,
        BigDecimal unitPrice
) {
}
