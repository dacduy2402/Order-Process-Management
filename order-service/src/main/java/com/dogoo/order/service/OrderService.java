package com.dogoo.order.service;

import com.dogoo.common.event.OrderCreatedEvent;
import com.dogoo.common.event.OrderItemPayload;
import com.dogoo.order.dto.CreateOrderRequest;
import com.dogoo.order.entity.Order;
import com.dogoo.order.entity.OrderItem;
import com.dogoo.order.entity.OrderStatus;
import com.dogoo.order.kafka.OrderEventProducer;
import com.dogoo.order.repository.OrderRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.List;
import java.util.UUID;

@Service
@RequiredArgsConstructor
@Slf4j
public class OrderService {

    private final OrderRepository orderRepository;
    private final OrderEventProducer orderEventProducer;

    /**
     * Tạo order và bắt đầu Saga.
     *
     * @Transactional đảm bảo: nếu save DB thành công nhưng publish Kafka thất bại
     * → transaction rollback. Trong production nên dùng Outbox Pattern để tránh vấn đề này.
     */
    @Transactional
    public Order createOrder(CreateOrderRequest request) {
        // 1. Build order entity
        Order order = new Order();
        order.setCustomerId(request.customerId());
        order.setStatus(OrderStatus.PENDING);

        // Tạm tính totalAmount đơn giản (production: gọi product-service lấy price)
        BigDecimal total = BigDecimal.ZERO;
        for (var itemReq : request.items()) {
            OrderItem item = new OrderItem();
            item.setProductId(itemReq.productId());
            item.setSku(itemReq.sku());
            item.setQuantity(itemReq.quantity());
            item.setUnitPrice(BigDecimal.valueOf(100));  // placeholder price
            total = total.add(item.getUnitPrice().multiply(BigDecimal.valueOf(item.getQuantity())));
            order.addItem(item);
        }
        order.setTotalAmount(total);

        // 2. Persist order (status = PENDING)
        Order saved = orderRepository.save(order);
        log.info("[OrderService] Created order id={} status=PENDING", saved.getId());

        // 3. Publish event → Saga bắt đầu
        // Inventory + Invoice + Notification sẽ consume event này
        List<OrderItemPayload> payloads = request.items().stream()
                .map(i -> new OrderItemPayload(
                        i.productId(), i.sku(), "Product " + i.sku(),
                        i.quantity(), BigDecimal.valueOf(100)))
                .toList();

        OrderCreatedEvent event = new OrderCreatedEvent(
                UUID.randomUUID().toString(),
                saved.getId(),
                request.customerId(),
                payloads,
                total,
                Instant.now()
        );

        orderEventProducer.publishOrderCreated(event);
        return saved;
    }

    public Order getOrder(Long id) {
        return orderRepository.findById(id)
                .orElseThrow(() -> new RuntimeException("Order not found: " + id));
    }
}
