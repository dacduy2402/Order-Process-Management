package com.dogoo.order.dto;

public record OrderItemRequest(Long productId, String sku, Integer quantity) {
}
