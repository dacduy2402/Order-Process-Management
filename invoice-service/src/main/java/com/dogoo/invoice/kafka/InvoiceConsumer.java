package com.dogoo.invoice.kafka;

import com.dogoo.common.event.InvoiceGeneratedEvent;
import com.dogoo.common.event.OrderCreatedEvent;
import com.dogoo.invoice.entity.Invoice;
import com.dogoo.invoice.repository.InvoiceRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.messaging.handler.annotation.Payload;
import org.springframework.stereotype.Component;

import java.time.Instant;
import java.util.UUID;

/**
 * Invoice consumer — lắng nghe order.created, tạo hóa đơn, publish invoice.generated.
 */
@Component
@RequiredArgsConstructor
@Slf4j
public class InvoiceConsumer {

    private final InvoiceRepository invoiceRepository;
    private final KafkaTemplate<String, Object> kafkaTemplate;

    @Value("${kafka.topics.invoice-generated}")
    private String invoiceGeneratedTopic;

    @KafkaListener(
            topics = "${kafka.topics.order-created}",
            groupId = "invoice-group"
    )
    public void onOrderCreated(@Payload OrderCreatedEvent event) {
        log.info("[InvoiceConsumer] Received OrderCreatedEvent orderId={}", event.orderId());

        try {
            Invoice invoice = new Invoice();
            invoice.setInvoiceCode("INV-" + event.orderId() + "-" + System.currentTimeMillis());
            invoice.setOrderId(event.orderId());
            invoice.setAmount(event.totalAmount());
            invoice = invoiceRepository.save(invoice);

            InvoiceGeneratedEvent generated = new InvoiceGeneratedEvent(
                    UUID.randomUUID().toString(),
                    event.orderId(),
                    invoice.getId(),
                    invoice.getInvoiceCode(),
                    Instant.now()
            );

            kafkaTemplate.send(invoiceGeneratedTopic, String.valueOf(event.orderId()), generated);
            log.info("[InvoiceConsumer] Published InvoiceGeneratedEvent orderId={} invoiceId={}",
                    event.orderId(), invoice.getId());

        } catch (Exception e) {
            log.error("[InvoiceConsumer] Failed to create invoice for orderId={}: {}", event.orderId(), e.getMessage());
        }
    }
}
