package com.enrichment.service.exception;

/**
 * Thrown when message processing fails in a way that will not succeed on
 * retry (e.g. malformed payload, 4xx from the external API). The listener
 * rejects the message without requeue, so it lands on the dead-letter queue.
 */
public class EnrichmentException extends RuntimeException {

    public EnrichmentException(String message) {
        super(message);
    }

    public EnrichmentException(String message, Throwable cause) {
        super(message, cause);
    }
}
