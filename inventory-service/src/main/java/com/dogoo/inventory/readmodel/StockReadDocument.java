package com.dogoo.inventory.readmodel;

import lombok.Data;
import org.springframework.data.annotation.Id;
import org.springframework.data.elasticsearch.annotations.Document;

import java.time.Instant;

@Document(indexName = "inventory_stock")
@Data
public class StockReadDocument {
    @Id
    private String sku;

    private Integer quantity;
    private Instant lastUpdated;
    private String lastEventId;
    private Instant lastProjectedAt;
}
