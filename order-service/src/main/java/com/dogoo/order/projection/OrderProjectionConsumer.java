package com.dogoo.order.projection;

import com.dogoo.common.event.OrderCreatedEvent;
import com.dogoo.common.event.OrderStatusChangedEvent;
import com.dogoo.common.event.ProjectionEventEnvelope;
import com.fasterxml.jackson.databind.ObjectMapper;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.messaging.handler.annotation.Payload;
import org.springframework.stereotype.Component;

import static com.dogoo.order.projection.OrderProjectionEventProducer.ORDER_CREATED;
import static com.dogoo.order.projection.OrderProjectionEventProducer.ORDER_STATUS_CHANGED;

/**
 * Consumer cho projection topic order.events.
 * Deserialize envelope, route theo eventType, gọi handler.
 */
@Component
@RequiredArgsConstructor
@Slf4j
public class OrderProjectionConsumer {

    private final OrderProjectionHandler handler;
    private final ObjectMapper objectMapper;

    @KafkaListener(
            topics = "${kafka.topics.order-events}",
            groupId = "order-read-projection",
            containerFactory = "projectionKafkaListenerContainerFactory"
    )
    public void consumeProjectionEvent(@Payload ProjectionEventEnvelope envelope) {
        log.info("[OrderProjectionConsumer] Received {} aggregateId={}", envelope.eventType(), envelope.aggregateId());

        try {
            switch (envelope.eventType()) {
                case ORDER_CREATED -> {
                    OrderCreatedEvent event = objectMapper.treeToValue(envelope.payload(), OrderCreatedEvent.class);
                    handler.handleOrderCreated(event);
                }
                case ORDER_STATUS_CHANGED -> {
                    OrderStatusChangedEvent event = objectMapper.treeToValue(envelope.payload(), OrderStatusChangedEvent.class);
                    handler.handleOrderStatusChanged(event);
                }
                default -> log.warn("[OrderProjectionConsumer] Unknown eventType={}", envelope.eventType());
            }
        } catch (Exception e) {
            log.error("[OrderProjectionConsumer] Error processing eventType={} aggregateId={}: {}",
                    envelope.eventType(), envelope.aggregateId(), e.getMessage(), e);
            // Production: DLQ hoặc retry
        }
    }
}
