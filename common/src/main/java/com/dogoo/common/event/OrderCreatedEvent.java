package com.dogoo.common.event;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.List;

/**
 * Event phát ra khi Order Service tạo đơn hàng.
 *
 * Kafka key nên là orderId để toàn bộ event của cùng 1 order vào cùng partition,
 * giúp giữ thứ tự xử lý theo từng đơn hàng.
 */
public record OrderCreatedEvent(
        String eventId,
        Long orderId,
        Long customerId,
        List<OrderItemPayload> items,
        BigDecimal totalAmount,
        Instant occurredAt
) {
}
