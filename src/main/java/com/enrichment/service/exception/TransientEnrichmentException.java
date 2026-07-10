package com.enrichment.service.exception;

/**
 * Thrown for transient failures while calling the external enrichment API
 * (timeouts, connection errors, 5xx responses). {@link com.enrichment.service.service.ExternalApiClient}
 * retries a bounded number of times before giving up; if all attempts fail
 * this bubbles up and the message is dead-lettered for later inspection/replay.
 */
public class TransientEnrichmentException extends RuntimeException {

    public TransientEnrichmentException(String message, Throwable cause) {
        super(message, cause);
    }
}
