package com.dogoo.order.service;

import com.dogoo.common.event.OrderStatusChangedEvent;
import com.dogoo.order.entity.Order;
import com.dogoo.order.entity.OrderStatus;
import com.dogoo.order.projection.OrderProjectionEventProducer;
import com.dogoo.order.repository.OrderRepository;
import com.dogoo.order.websocket.OrderStatusWebSocketHandler;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.time.Instant;
import java.util.UUID;

/**
 * Choreography Saga coordinator cho Order Service.
 *
 * Saga là pattern xử lý distributed transaction khi KHÔNG thể dùng ACID transaction
 * thông thường (vì data nằm ở nhiều database/service khác nhau).
 *
 * Luồng:
 *   1. Order created → publish OrderCreatedEvent
 *   2. Inventory deducted → inventoryDeducted = true
 *   3. Invoice generated → invoiceGenerated = true
 *   4. Cả hai done → status = COMPLETED
 *   5. Inventory failed → status = FAILED (rollback logic)
 */
@Service
@RequiredArgsConstructor
@Slf4j
public class OrderSagaService {

    private final OrderRepository orderRepository;
    private final OrderStatusWebSocketHandler wsHandler;
    private final OrderProjectionEventProducer projectionEventProducer;

    @Transactional
    public void onInventoryDeducted(Long orderId) {
        Order order = getOrder(orderId);
        order.setInventoryDeducted(true);
        checkCompletion(order);
        orderRepository.save(order);
        publishStatusChanged(order, null);
        wsHandler.sendStatusUpdate(orderId, order.getStatus().name());
    }

    @Transactional
    public void onInventoryFailed(Long orderId, String reason) {
        Order order = getOrder(orderId);
        order.setStatus(OrderStatus.FAILED);
        orderRepository.save(order);
        publishStatusChanged(order, reason);
        log.error("[Saga] Order {} FAILED: {}", orderId, reason);
        wsHandler.sendStatusUpdate(orderId, "FAILED: " + reason);
    }

    @Transactional
    public void onInvoiceGenerated(Long orderId, Long invoiceId) {
        Order order = getOrder(orderId);
        order.setInvoiceGenerated(true);
        checkCompletion(order);
        orderRepository.save(order);
        publishStatusChanged(order, null);
        wsHandler.sendStatusUpdate(orderId, order.getStatus().name());
    }

    /**
     * Eventual consistency: Order chỉ COMPLETED khi CẢ HAI
     * inventory và invoice đều hoàn thành.
     */
    private void checkCompletion(Order order) {
        if (Boolean.TRUE.equals(order.getInventoryDeducted())
                && Boolean.TRUE.equals(order.getInvoiceGenerated())) {
            order.setStatus(OrderStatus.COMPLETED);
            log.info("[Saga] Order {} → COMPLETED", order.getId());
        } else {
            order.setStatus(OrderStatus.PROCESSING);
        }
    }

    private void publishStatusChanged(Order order, String reason) {
        OrderStatusChangedEvent event = new OrderStatusChangedEvent(
                UUID.randomUUID().toString(),
                order.getId(),
                order.getStatus().name(),
                reason,
                Instant.now()
        );
        projectionEventProducer.publishOrderStatusChanged(event);
    }

    private Order getOrder(Long orderId) {
        return orderRepository.findById(orderId)
                .orElseThrow(() -> new RuntimeException("Order not found: " + orderId));
    }
}
