package com.dogoo.product.projection;

import com.dogoo.common.event.ProductCreatedEvent;
import com.dogoo.common.event.ProductDeletedEvent;
import com.dogoo.common.event.ProductUpdatedEvent;
import com.dogoo.common.event.ProjectionEventEnvelope;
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
public class ProductProjectionEventProducer {

    public static final String PRODUCT_CREATED = "ProductCreatedEvent";
    public static final String PRODUCT_UPDATED = "ProductUpdatedEvent";
    public static final String PRODUCT_DELETED = "ProductDeletedEvent";

    private final KafkaTemplate<String, Object> kafkaTemplate;
    private final ObjectMapper objectMapper;

    @Value("${kafka.topics.product-events}")
    private String productEventsTopic;

    public void publishProductCreated(ProductCreatedEvent event) {
        publish(event.eventId(), PRODUCT_CREATED, String.valueOf(event.productId()), event);
    }

    public void publishProductUpdated(ProductUpdatedEvent event) {
        publish(event.eventId(), PRODUCT_UPDATED, String.valueOf(event.productId()), event);
    }

    public void publishProductDeleted(ProductDeletedEvent event) {
        publish(event.eventId(), PRODUCT_DELETED, String.valueOf(event.productId()), event);
    }

    private void publish(String eventId, String eventType, String aggregateId, Object payload) {
        JsonNode payloadNode = objectMapper.valueToTree(payload);
        ProjectionEventEnvelope envelope = new ProjectionEventEnvelope(
                eventId,
                eventType,
                aggregateId,
                java.time.Instant.now(),
                payloadNode
        );

        CompletableFuture<SendResult<String, Object>> future =
                kafkaTemplate.send(productEventsTopic, aggregateId, envelope);

        future.whenComplete((result, ex) -> {
            if (ex != null) {
                log.error("[ProductProjectionProducer] Failed to publish {} aggregateId={}: {}",
                        eventType, aggregateId, ex.getMessage());
            } else {
                log.info("[ProductProjectionProducer] Published {} aggregateId={} → topic={} partition={} offset={}",
                        eventType,
                        aggregateId,
                        result.getRecordMetadata().topic(),
                        result.getRecordMetadata().partition(),
                        result.getRecordMetadata().offset());
            }
        });
    }
}
