package com.enrichment.service.dto;

import java.util.UUID;

/**
 * Payload published to the output RabbitMQ exchange after a successful
 * DB commit.
 */
public record OutgoingMessage(
        Long logId,
        UUID messageId,
        boolean result
) {
}
