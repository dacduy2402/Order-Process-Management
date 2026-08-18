package com.dogoo.order.kafka;

import com.dogoo.common.event.InventoryDeductedEvent;
import com.dogoo.common.event.InventoryDeductionFailedEvent;
import com.dogoo.order.service.OrderSagaService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.messaging.handler.annotation.Payload;
import org.springframework.stereotype.Component;

/**
 * Order Service consume events từ Inventory Service.
 * Đây là bước 2 của Choreography Saga:
 *
 *   inventory.events → Order Service
 *     DEDUCTED   → đánh dấu inventoryDeducted=true, check complete
 *     FAILED     → mark order FAILED
 */
@Component
@RequiredArgsConstructor
@Slf4j
public class InventoryEventConsumer {

    private final OrderSagaService sagaService;

    @KafkaListener(
            topics = "${kafka.topics.inventory-deducted}",
            groupId = "order-group",
            containerFactory = "kafkaListenerContainerFactory"
    )
    public void onInventoryDeducted(@Payload InventoryDeductedEvent event) {
        log.info("[OrderConsumer] Received InventoryDeductedEvent orderId={}", event.orderId());
        sagaService.onInventoryDeducted(event.orderId());
    }

    @KafkaListener(
            topics = "${kafka.topics.inventory-failed}",
            groupId = "order-group-failed",
            containerFactory = "kafkaListenerContainerFactory"
    )
    public void onInventoryFailed(@Payload InventoryDeductionFailedEvent event) {
        log.warn("[OrderConsumer] Received InventoryDeductionFailedEvent orderId={} reason={}",
                event.orderId(), event.reason());
        sagaService.onInventoryFailed(event.orderId(), event.reason());
    }
}
