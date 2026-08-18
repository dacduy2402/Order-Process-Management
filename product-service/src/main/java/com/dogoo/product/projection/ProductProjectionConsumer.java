package com.dogoo.product.projection;

import com.dogoo.common.event.ProductCreatedEvent;
import com.dogoo.common.event.ProductDeletedEvent;
import com.dogoo.common.event.ProductUpdatedEvent;
import com.dogoo.common.event.ProjectionEventEnvelope;
import com.fasterxml.jackson.databind.ObjectMapper;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.messaging.handler.annotation.Payload;
import org.springframework.stereotype.Component;

import static com.dogoo.product.projection.ProductProjectionEventProducer.PRODUCT_CREATED;
import static com.dogoo.product.projection.ProductProjectionEventProducer.PRODUCT_DELETED;
import static com.dogoo.product.projection.ProductProjectionEventProducer.PRODUCT_UPDATED;

@Component
@RequiredArgsConstructor
@Slf4j
public class ProductProjectionConsumer {

    private final ProductProjectionHandler handler;
    private final ObjectMapper objectMapper;

    @KafkaListener(
            topics = "${kafka.topics.product-events}",
            groupId = "product-read-projection",
            containerFactory = "projectionKafkaListenerContainerFactory"
    )
    public void consumeProjectionEvent(@Payload ProjectionEventEnvelope envelope) {
        log.info("[ProductProjectionConsumer] Received {} aggregateId={}", envelope.eventType(), envelope.aggregateId());

        try {
            switch (envelope.eventType()) {
                case PRODUCT_CREATED -> {
                    ProductCreatedEvent event = objectMapper.treeToValue(envelope.payload(), ProductCreatedEvent.class);
                    handler.handleProductCreated(event);
                }
                case PRODUCT_UPDATED -> {
                    ProductUpdatedEvent event = objectMapper.treeToValue(envelope.payload(), ProductUpdatedEvent.class);
                    handler.handleProductUpdated(event);
                }
                case PRODUCT_DELETED -> {
                    ProductDeletedEvent event = objectMapper.treeToValue(envelope.payload(), ProductDeletedEvent.class);
                    handler.handleProductDeleted(event);
                }
                default -> log.warn("[ProductProjectionConsumer] Unknown eventType={}", envelope.eventType());
            }
        } catch (Exception e) {
            log.error("[ProductProjectionConsumer] Error processing eventType={} aggregateId={}: {}",
                    envelope.eventType(), envelope.aggregateId(), e.getMessage(), e);
        }
    }
}
