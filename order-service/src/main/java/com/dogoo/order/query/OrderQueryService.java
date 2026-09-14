package com.dogoo.order.query;

import com.dogoo.order.entity.Order;
import com.dogoo.order.readmodel.OrderReadSummary;
import com.dogoo.order.readmodel.OrderReadSummaryRepository;
import com.dogoo.order.repository.OrderRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;

import java.util.List;

/**
 * Query side của Order CQRS.
 * Đọc từ read model (OrderReadSummary), fallback write model nếu chưa có.
 */
@Service
@RequiredArgsConstructor
@Slf4j
public class OrderQueryService {

    private final OrderReadSummaryRepository readSummaryRepository;
    private final OrderRepository orderRepository;

    public Order getOrderById(Long id) {
        // Ưu tiên read model
        var summary = readSummaryRepository.findById(id);
        if (summary.isPresent()) {
            log.debug("[OrderQueryService] Read from OrderReadSummary id={}", id);
            return mapToOrder(summary.get());
        }

        // Fallback write model
        log.warn("[OrderQueryService] Fallback to write repository for order id={}", id);
        return orderRepository.findById(id)
                .orElseThrow(() -> new RuntimeException("Order not found: " + id));
    }

    private Order mapToOrder(OrderReadSummary summary) {
        Order order = new Order();
        order.setId(summary.getOrderId());
        order.setCustomerId(summary.getCustomerId());
        order.setStatus(Enum.valueOf(com.dogoo.order.entity.OrderStatus.class, summary.getStatus()));
        order.setTotalAmount(summary.getTotalAmount());
        order.setInventoryDeducted(summary.getInventoryDeducted());
        order.setInvoiceGenerated(summary.getInvoiceGenerated());
        order.setCreatedAt(summary.getCreatedAt());
        order.setUpdatedAt(summary.getUpdatedAt());
        return order;
    }

    public List<Order> getOrdersByCustomerId(Long customerId) {
        var summaries = readSummaryRepository.findByCustomerIdOrderByCreatedAtDesc(customerId);
        if (!summaries.isEmpty()) {
            log.debug("[OrderQueryService] Read history from OrderReadSummary customerId={}", customerId);
            return summaries.stream().map(this::mapToOrder).toList();
        }

        log.warn("[OrderQueryService] Fallback to write repository for customer history customerId={}", customerId);
        return orderRepository.findByCustomerIdOrderByCreatedAtDesc(customerId);
    }

}
