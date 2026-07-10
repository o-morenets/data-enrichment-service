package com.enrichment.service.dto;

/**
 * Request body sent to the external enrichment service.
 */
public record EnrichmentApiRequest(
        Long userId,
        String action
) {
}
