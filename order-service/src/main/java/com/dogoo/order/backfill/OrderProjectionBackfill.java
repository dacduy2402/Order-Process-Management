package com.dogoo.order.backfill;

import com.dogoo.common.event.OrderCreatedEvent;
import com.dogoo.common.event.OrderItemPayload;
import com.dogoo.common.event.OrderStatusChangedEvent;
import com.dogoo.order.entity.Order;
import com.dogoo.order.projection.OrderProjectionHandler;
import com.dogoo.order.repository.OrderRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.boot.ApplicationArguments;
import org.springframework.boot.ApplicationRunner;
import org.springframework.context.annotation.Profile;
import org.springframework.stereotype.Component;

import java.time.Instant;
import java.util.UUID;

/**
 * Backfill Order read model từ write DB.
 * Chỉ chạy khi bật profile `backfill` để tránh overwrite ngoài ý muốn ở startup thường.
 */
@Component
@Profile("backfill")
@RequiredArgsConstructor
@Slf4j
public class OrderProjectionBackfill implements ApplicationRunner {

    private final OrderRepository orderRepository;
    private final OrderProjectionHandler projectionHandler;

    @Override
    public void run(ApplicationArguments args) {
        log.info("[OrderBackfill] Start backfilling order read model");

        int count = 0;
        for (Order order : orderRepository.findAll()) {
            Instant occurredAt = order.getCreatedAt() != null ? order.getCreatedAt() : Instant.now();
            var items = order.getItems().stream()
                    .map(item -> new OrderItemPayload(
                            item.getProductId(),
                            item.getSku(),
                            "Product " + item.getSku(),
                            item.getQuantity(),
                            item.getUnitPrice()))
                    .toList();

            OrderCreatedEvent createdEvent = new OrderCreatedEvent(
                    "backfill-order-created-" + order.getId() + "-" + UUID.randomUUID(),
                    order.getId(),
                    order.getCustomerId(),
                    items,
                    order.getTotalAmount(),
                    occurredAt
            );
            projectionHandler.handleOrderCreated(createdEvent);

            OrderStatusChangedEvent statusEvent = new OrderStatusChangedEvent(
                    "backfill-order-status-" + order.getId() + "-" + UUID.randomUUID(),
                    order.getId(),
                    order.getStatus().name(),
                    "Backfill current order status",
                    Instant.now()
            );
            projectionHandler.handleOrderStatusChanged(statusEvent);
            count++;
        }

        log.info("[OrderBackfill] Completed. orders={}", count);
    }
}
