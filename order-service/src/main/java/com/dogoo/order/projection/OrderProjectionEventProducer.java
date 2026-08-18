package com.dogoo.order.projection;

import com.dogoo.common.event.OrderCreatedEvent;
import com.dogoo.common.event.OrderStatusChangedEvent;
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
public class OrderProjectionEventProducer {

    public static final String ORDER_CREATED = "OrderCreatedEvent";
    public static final String ORDER_STATUS_CHANGED = "OrderStatusChangedEvent";

    private final KafkaTemplate<String, Object> kafkaTemplate;
    private final ObjectMapper objectMapper;

    @Value("${kafka.topics.order-events}")
    private String orderEventsTopic;

    public void publishOrderCreated(OrderCreatedEvent event) {
        publish(event.eventId(), ORDER_CREATED, String.valueOf(event.orderId()), event.occurredAt(), event);
    }

    public void publishOrderStatusChanged(OrderStatusChangedEvent event) {
        publish(event.eventId(), ORDER_STATUS_CHANGED, String.valueOf(event.orderId()), event.occurredAt(), event);
    }

    private void publish(String eventId, String eventType, String aggregateId, java.time.Instant occurredAt, Object payload) {
        JsonNode payloadNode = objectMapper.valueToTree(payload);
        ProjectionEventEnvelope envelope = new ProjectionEventEnvelope(
                eventId,
                eventType,
                aggregateId,
                occurredAt,
                payloadNode
        );

        CompletableFuture<SendResult<String, Object>> future =
                kafkaTemplate.send(orderEventsTopic, aggregateId, envelope);

        future.whenComplete((result, ex) -> {
            if (ex != null) {
                log.error("[OrderProjectionProducer] Failed to publish {} aggregateId={}: {}",
                        eventType, aggregateId, ex.getMessage());
            } else {
                log.info("[OrderProjectionProducer] Published {} aggregateId={} → topic={} partition={} offset={}",
                        eventType,
                        aggregateId,
                        result.getRecordMetadata().topic(),
                        result.getRecordMetadata().partition(),
                        result.getRecordMetadata().offset());
            }
        });
    }
}
