package com.dogoo.notification.kafka;

import com.dogoo.common.event.OrderCreatedEvent;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.messaging.handler.annotation.Payload;
import org.springframework.stereotype.Component;

/**
 * Notification consumer — chỉ consume, không cần reply.
 *
 * Đây là side-effect trong event-driven: notification không ảnh hưởng saga,
 * nếu nó fail thì order vẫn hoàn tất bình thường.
 *
 * Ở demo này chỉ log ra console thay vì gửi email thật (mock).
 */
@Component
@Slf4j
public class NotificationConsumer {

    @KafkaListener(
            topics = "${kafka.topics.order-created}",
            groupId = "notification-group"
    )
    public void onOrderCreated(@Payload OrderCreatedEvent event) {
        log.info("[NotificationConsumer] 📧 (mock email) Sending order confirmation for orderId={} to customerId={}",
                event.orderId(), event.customerId());
        // Production: gọi JavaMailSender / SendGrid / Twilio
        log.info("[NotificationConsumer] Email sent (mocked) for orderId={}", event.orderId());
    }
}
