package com.dogoo.order.dto;

import java.util.List;

public record CreateOrderRequest(Long customerId, List<OrderItemRequest> items) {
}
