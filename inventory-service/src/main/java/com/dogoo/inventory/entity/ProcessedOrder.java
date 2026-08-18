package com.dogoo.inventory.entity;

import jakarta.persistence.*;
import lombok.Data;

import java.time.Instant;

/**
 * Lưu orderId đã xử lý để đảm bảo idempotency.
 * Nếu Kafka gửi lại event trùng → check bảng này → skip.
 */
@Entity
@Table(name = "processed_orders")
@Data
public class ProcessedOrder {
    @Id
    private Long orderId;

    private Instant processedAt = Instant.now();
}
