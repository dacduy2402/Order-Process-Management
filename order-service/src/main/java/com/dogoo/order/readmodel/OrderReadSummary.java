package com.dogoo.order.readmodel;

import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Table;
import lombok.Data;

import java.math.BigDecimal;
import java.time.Instant;

@Entity
@Table(name = "order_read_summary")
@Data
public class OrderReadSummary {
    @Id
    private Long orderId;

    private Long customerId;
    private String status;
    private BigDecimal totalAmount;
    private Integer itemCount;
    private Boolean inventoryDeducted;
    private Boolean invoiceGenerated;
    private Instant createdAt;
    private Instant updatedAt;
    private String lastEventId;
    private Instant lastProjectedAt;
}
