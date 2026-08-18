package com.dogoo.order.projection;

import com.dogoo.common.event.OrderCreatedEvent;
import com.dogoo.common.event.OrderStatusChangedEvent;
import com.dogoo.order.readmodel.OrderReadDocument;
import com.dogoo.order.readmodel.OrderReadSummary;
import com.dogoo.order.readmodel.OrderReadSummaryRepository;
import com.dogoo.order.readmodel.OrderSearchRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.time.Instant;

/**
 * Projection handler cho Order read model.
 * Upsert OrderReadSummary (PostgreSQL) + OrderReadDocument (ES).
 * Idempotency: check lastEventId trước khi update.
 */
@Service
@RequiredArgsConstructor
@Slf4j
public class OrderProjectionHandler {

    private final OrderReadSummaryRepository summaryRepository;
    private final OrderSearchRepository searchRepository;

    @Transactional
    public void handleOrderCreated(OrderCreatedEvent event) {
        var summary = summaryRepository.findById(event.orderId()).orElse(new OrderReadSummary());

        // Idempotency check
        if (summary.getLastEventId() != null && summary.getLastEventId().equals(event.eventId())) {
            log.debug("[OrderProjection] Skip duplicate OrderCreatedEvent id={}", event.eventId());
            return;
        }

        summary.setOrderId(event.orderId());
        summary.setCustomerId(event.customerId());
        summary.setStatus("PENDING");
        summary.setTotalAmount(event.totalAmount());
        summary.setItemCount(event.items().size());
        summary.setInventoryDeducted(false);
        summary.setInvoiceGenerated(false);
        summary.setCreatedAt(event.occurredAt());
        summary.setUpdatedAt(event.occurredAt());
        summary.setLastEventId(event.eventId());
        summary.setLastProjectedAt(Instant.now());

        summaryRepository.save(summary);
        log.info("[OrderProjection] Projected OrderCreatedEvent orderId={}", event.orderId());

        // Sync ES
        var doc = mapToDocument(summary);
        searchRepository.save(doc);
    }

    @Transactional
    public void handleOrderStatusChanged(OrderStatusChangedEvent event) {
        var summary = summaryRepository.findById(event.orderId()).orElse(null);
        if (summary == null) {
            log.warn("[OrderProjection] OrderReadSummary not found for orderId={}, skip status change", event.orderId());
            return;
        }

        // Idempotency check
        if (summary.getLastEventId() != null && summary.getLastEventId().equals(event.eventId())) {
            log.debug("[OrderProjection] Skip duplicate OrderStatusChangedEvent id={}", event.eventId());
            return;
        }

        summary.setStatus(event.status());
        summary.setUpdatedAt(event.occurredAt());
        summary.setLastEventId(event.eventId());
        summary.setLastProjectedAt(Instant.now());

        // Update flags based on status
        if ("COMPLETED".equals(event.status())) {
            summary.setInventoryDeducted(true);
            summary.setInvoiceGenerated(true);
        } else if ("FAILED".equals(event.status())) {
            summary.setInventoryDeducted(false);
        }

        summaryRepository.save(summary);
        log.info("[OrderProjection] Projected OrderStatusChangedEvent orderId={} status={}", event.orderId(), event.status());

        // Sync ES
        var doc = mapToDocument(summary);
        searchRepository.save(doc);
    }

    private OrderReadDocument mapToDocument(OrderReadSummary summary) {
        OrderReadDocument doc = new OrderReadDocument();
        doc.setOrderId(summary.getOrderId());
        doc.setCustomerId(summary.getCustomerId());
        doc.setStatus(summary.getStatus());
        doc.setTotalAmount(summary.getTotalAmount());
        doc.setItemCount(summary.getItemCount());
        doc.setInventoryDeducted(summary.getInventoryDeducted());
        doc.setInvoiceGenerated(summary.getInvoiceGenerated());
        doc.setCreatedAt(summary.getCreatedAt());
        doc.setUpdatedAt(summary.getUpdatedAt());
        doc.setLastEventId(summary.getLastEventId());
        doc.setLastProjectedAt(summary.getLastProjectedAt());
        return doc;
    }
}
