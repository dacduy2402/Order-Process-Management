package com.dogoo.inventory.kafka;

import com.dogoo.common.event.InventoryDeductedEvent;
import com.dogoo.common.event.InventoryDeductionFailedEvent;
import com.dogoo.common.event.OrderCreatedEvent;
import com.dogoo.inventory.command.InventoryCommandService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.messaging.handler.annotation.Payload;
import org.springframework.stereotype.Component;

import java.time.Instant;
import java.util.List;
import java.util.UUID;

/**
 * Inventory consumer — consume OrderCreatedEvent từ order.created topic.
 *
 * Xử lý thành công → publish InventoryDeductedEvent
 * Xử lý thất bại   → publish InventoryDeductionFailedEvent
 *
 * Đây chính là Saga choreography: không có coordinator trung tâm,
 * mỗi service tự phản ứng và phát event tiếp theo.
 */
@Component
@RequiredArgsConstructor
@Slf4j
public class InventoryConsumer {

    private final InventoryCommandService inventoryCommandService;
    private final KafkaTemplate<String, Object> kafkaTemplate;

    @Value("${kafka.topics.inventory-deducted}")
    private String deductedTopic;

    @Value("${kafka.topics.inventory-failed}")
    private String failedTopic;

    @KafkaListener(
            topics = "${kafka.topics.order-created}",
            groupId = "inventory-group",
            containerFactory = "kafkaListenerContainerFactory"
    )
    public void onOrderCreated(@Payload OrderCreatedEvent event) {
        log.info("[InventoryConsumer] Received OrderCreatedEvent orderId={}", event.orderId());

        try {
            List<String> skus = event.items().stream()
                    .map(i -> i.sku())
                    .toList();
            int qty = event.items().get(0).quantity(); // demo: cùng số lượng

            boolean success = inventoryCommandService.deductStock(event.orderId(), skus, qty);

            if (success) {
                InventoryDeductedEvent deducted = new InventoryDeductedEvent(
                        UUID.randomUUID().toString(), event.orderId(), Instant.now());
                kafkaTemplate.send(deductedTopic, String.valueOf(event.orderId()), deducted);
                log.info("[InventoryConsumer] Published InventoryDeductedEvent orderId={}", event.orderId());
            }
        } catch (Exception e) {
            log.error("[InventoryConsumer] Failed to deduct stock for orderId={}: {}", event.orderId(), e.getMessage());

            InventoryDeductionFailedEvent failed = new InventoryDeductionFailedEvent(
                    UUID.randomUUID().toString(), event.orderId(), e.getMessage(), Instant.now());
            kafkaTemplate.send(failedTopic, String.valueOf(event.orderId()), failed);
        }
    }
}
