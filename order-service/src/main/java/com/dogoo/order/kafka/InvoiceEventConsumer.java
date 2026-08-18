package com.dogoo.order.kafka;

import com.dogoo.common.event.InvoiceGeneratedEvent;
import com.dogoo.order.service.OrderSagaService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.messaging.handler.annotation.Payload;
import org.springframework.stereotype.Component;

/**
 * Order Service consume events từ Invoice Service.
 * Khi invoice được tạo → check nếu inventory cũng done → COMPLETED
 */
@Component
@RequiredArgsConstructor
@Slf4j
public class InvoiceEventConsumer {

    private final OrderSagaService sagaService;

    @KafkaListener(
            topics = "${kafka.topics.invoice-generated}",
            groupId = "order-group"
    )
    public void onInvoiceGenerated(@Payload InvoiceGeneratedEvent event) {
        log.info("[OrderConsumer] Received InvoiceGeneratedEvent orderId={} invoiceId={}",
                event.orderId(), event.invoiceId());
        sagaService.onInvoiceGenerated(event.orderId(), event.invoiceId());
    }
}
