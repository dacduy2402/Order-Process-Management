package com.dogoo.product.readmodel;

import lombok.Data;
import org.springframework.data.annotation.Id;
import org.springframework.data.elasticsearch.annotations.Document;

import java.math.BigDecimal;
import java.time.Instant;

@Document(indexName = "products")
@Data
public class ProductReadDocument {
    @Id
    private Long productId;

    private String sku;
    private String name;
    private String category;
    private BigDecimal price;
    private Boolean active;
    private Instant createdAt;
    private String lastEventId;
    private Instant lastProjectedAt;
}
