package com.dogoo.common.event;

import java.time.Instant;

public record InvoiceGeneratedEvent(
        String eventId,
        Long orderId,
        Long invoiceId,
        String invoiceCode,
        Instant occurredAt
) {
}
