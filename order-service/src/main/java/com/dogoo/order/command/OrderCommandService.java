package com.dogoo.order.command;

import com.dogoo.common.event.OrderCreatedEvent;
import com.dogoo.common.event.OrderItemPayload;
import com.dogoo.order.dto.CreateOrderRequest;
import com.dogoo.order.entity.Order;
import com.dogoo.order.entity.OrderItem;
import com.dogoo.order.entity.OrderStatus;
import com.dogoo.order.kafka.OrderEventProducer;
import com.dogoo.order.projection.OrderProjectionEventProducer;
import com.dogoo.order.repository.OrderRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.List;
import java.util.UUID;

/**
 * Command side của Order CQRS.
 * Xử lý write operations: tạo order, update status.
 */
@Service
@RequiredArgsConstructor
@Slf4j
public class OrderCommandService {

    private final OrderRepository orderRepository;
    private final OrderEventProducer orderEventProducer;
    private final OrderProjectionEventProducer projectionEventProducer;

    @Transactional
    public Order createOrder(CreateOrderRequest request) {
        Order order = new Order();
        order.setCustomerId(request.customerId());
        order.setStatus(OrderStatus.PENDING);

        BigDecimal total = BigDecimal.ZERO;
        for (var itemReq : request.items()) {
            OrderItem item = new OrderItem();
            item.setProductId(itemReq.productId());
            item.setSku(itemReq.sku());
            item.setQuantity(itemReq.quantity());
            item.setUnitPrice(BigDecimal.valueOf(100));
            total = total.add(item.getUnitPrice().multiply(BigDecimal.valueOf(item.getQuantity())));
            order.addItem(item);
        }
        order.setTotalAmount(total);

        Order saved = orderRepository.save(order);
        log.info("[OrderCommandService] Created order id={} status=PENDING", saved.getId());

        // Publish Saga event (giữ nguyên)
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

        // Publish projection event
        projectionEventProducer.publishOrderCreated(event);

        return saved;
    }
}
