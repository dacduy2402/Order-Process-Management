package com.dogoo.order.readmodel;

import lombok.Data;
import org.springframework.data.annotation.Id;
import org.springframework.data.elasticsearch.annotations.Document;

import java.math.BigDecimal;
import java.time.Instant;

@Document(indexName = "orders")
@Data
public class OrderReadDocument {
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
