package com.dogoo.common.event;

import com.fasterxml.jackson.databind.JsonNode;

import java.time.Instant;

/**
 * Envelope cho projection events để hỗ trợ multi-type trên cùng 1 topic.
 * Vì Kafka config tắt type headers → deserialize thành envelope này trước,
 * sau đó dùng eventType để route tới handler phù hợp.
 */
public record ProjectionEventEnvelope(
        String eventId,
        String eventType,
        String aggregateId,
        Instant occurredAt,
        JsonNode payload
) {
}
