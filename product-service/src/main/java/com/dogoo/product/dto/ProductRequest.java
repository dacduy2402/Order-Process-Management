package com.dogoo.product.dto;

import java.math.BigDecimal;

public record ProductRequest(String sku, String name, String category, BigDecimal price) {
}
