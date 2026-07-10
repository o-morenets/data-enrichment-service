package com.enrichment.service.dto;

/**
 * Response body returned by the external enrichment service.
 */
public record EnrichmentApiResponse(
        Long userId,
        boolean result
) {
}
