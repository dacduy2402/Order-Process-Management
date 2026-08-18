package com.dogoo.inventory.projection;

import com.dogoo.common.event.ProjectionEventEnvelope;
import com.dogoo.common.event.StockLevelChangedEvent;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Component;

import java.util.concurrent.CompletableFuture;

@Component
@RequiredArgsConstructor
@Slf4j
public class InventoryProjectionEventProducer {

    public static final String STOCK_LEVEL_CHANGED = "StockLevelChangedEvent";

    private final KafkaTemplate<String, Object> kafkaTemplate;
    private final ObjectMapper objectMapper;

    @Value("${kafka.topics.inventory-events}")
    private String inventoryEventsTopic;

    public void publishStockLevelChanged(StockLevelChangedEvent event) {
        JsonNode payloadNode = objectMapper.valueToTree(event);
        ProjectionEventEnvelope envelope = new ProjectionEventEnvelope(
                event.eventId(),
                STOCK_LEVEL_CHANGED,
                event.sku(),
                event.occurredAt(),
                payloadNode
        );

        CompletableFuture<SendResult<String, Object>> future =
                kafkaTemplate.send(inventoryEventsTopic, event.sku(), envelope);

        future.whenComplete((result, ex) -> {
            if (ex != null) {
                log.error("[InventoryProjectionProducer] Failed to publish {} sku={}: {}",
                        STOCK_LEVEL_CHANGED, event.sku(), ex.getMessage());
            } else {
                log.info("[InventoryProjectionProducer] Published {} sku={} → topic={} partition={} offset={}",
                        STOCK_LEVEL_CHANGED,
                        event.sku(),
                        result.getRecordMetadata().topic(),
                        result.getRecordMetadata().partition(),
                        result.getRecordMetadata().offset());
            }
        });
    }
}
