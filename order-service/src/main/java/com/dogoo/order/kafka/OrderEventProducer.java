package com.dogoo.order.kafka;

import com.dogoo.common.event.OrderCreatedEvent;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Component;

import java.util.concurrent.CompletableFuture;

/**
 * Kafka Producer cho Order Service.
 *
 * KEY DESIGN: Dùng orderId làm Kafka key để đảm bảo
 * tất cả event của cùng 1 đơn hàng vào cùng partition
 * → xử lý đúng thứ tự theo từng order.
 */
@Component
@RequiredArgsConstructor
@Slf4j
public class OrderEventProducer {

    private final KafkaTemplate<String, Object> kafkaTemplate;

    @Value("${kafka.topics.order-created}")
    private String orderCreatedTopic;

    public void publishOrderCreated(OrderCreatedEvent event) {
        String key = String.valueOf(event.orderId());  // Key = orderId

        CompletableFuture<SendResult<String, Object>> future =
                kafkaTemplate.send(orderCreatedTopic, key, event);

        future.whenComplete((result, ex) -> {
            if (ex != null) {
                log.error("[OrderProducer] Failed to publish OrderCreatedEvent for orderId={}: {}",
                        event.orderId(), ex.getMessage());
            } else {
                log.info("[OrderProducer] Published OrderCreatedEvent orderId={} → topic={} partition={} offset={}",
                        event.orderId(),
                        result.getRecordMetadata().topic(),
                        result.getRecordMetadata().partition(),
                        result.getRecordMetadata().offset());
            }
        });
    }
}
