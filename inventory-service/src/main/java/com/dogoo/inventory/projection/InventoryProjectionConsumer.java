package com.dogoo.inventory.projection;

import com.dogoo.common.event.ProjectionEventEnvelope;
import com.dogoo.common.event.StockLevelChangedEvent;
import com.fasterxml.jackson.databind.ObjectMapper;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.messaging.handler.annotation.Payload;
import org.springframework.stereotype.Component;

import static com.dogoo.inventory.projection.InventoryProjectionEventProducer.STOCK_LEVEL_CHANGED;

@Component
@RequiredArgsConstructor
@Slf4j
public class InventoryProjectionConsumer {

    private final InventoryProjectionHandler handler;
    private final ObjectMapper objectMapper;

    @KafkaListener(
            topics = "${kafka.topics.inventory-events}",
            groupId = "inventory-read-projection",
            containerFactory = "projectionKafkaListenerContainerFactory"
    )
    public void consumeProjectionEvent(@Payload ProjectionEventEnvelope envelope) {
        log.info("[InventoryProjectionConsumer] Received {} aggregateId={}", envelope.eventType(), envelope.aggregateId());

        try {
            switch (envelope.eventType()) {
                case STOCK_LEVEL_CHANGED -> {
                    StockLevelChangedEvent event = objectMapper.treeToValue(envelope.payload(), StockLevelChangedEvent.class);
                    handler.handleStockLevelChanged(event);
                }
                default -> log.warn("[InventoryProjectionConsumer] Unknown eventType={}", envelope.eventType());
            }
        } catch (Exception e) {
            log.error("[InventoryProjectionConsumer] Error processing eventType={} aggregateId={}: {}",
                    envelope.eventType(), envelope.aggregateId(), e.getMessage(), e);
        }
    }
}
