package com.enrichment.service.service;

import com.enrichment.service.config.ExternalApiConfig.ExternalApiProperties;
import com.enrichment.service.dto.EnrichmentApiRequest;
import com.enrichment.service.dto.EnrichmentApiResponse;
import com.enrichment.service.exception.EnrichmentException;
import com.enrichment.service.exception.TransientEnrichmentException;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;
import org.springframework.web.client.HttpClientErrorException;
import org.springframework.web.client.HttpServerErrorException;
import org.springframework.web.client.ResourceAccessException;
import org.springframework.web.client.RestClient;

/**
 * Calls the external enrichment service. Retries a bounded number of times
 * on transient errors (timeouts, connection issues, 5xx) with a small fixed
 * backoff; 4xx responses are treated as unrecoverable and fail fast.
 */
@Slf4j
@Service
@RequiredArgsConstructor
public class ExternalApiClient {

    private final RestClient restClient;
    private final ExternalApiProperties properties;

    public EnrichmentApiResponse enrich(Long userId, String action) {
        EnrichmentApiRequest request = new EnrichmentApiRequest(userId, action);
        int attempt = 0;
        while (true) {
            attempt++;
            try {
                return restClient.post()
                        .uri(properties.getEnrichPath())
                        .body(request)
                        .retrieve()
                        .body(EnrichmentApiResponse.class);
            } catch (HttpClientErrorException e) {
                // 4xx: the request itself is wrong, retrying won't help.
                throw new EnrichmentException(
                        "External API rejected request for userId=" + userId + ": " + e.getStatusCode(), e);
            } catch (HttpServerErrorException | ResourceAccessException e) {
                if (attempt >= properties.getMaxRetries()) {
                    throw new TransientEnrichmentException(
                            "External API call failed after " + attempt + " attempts for userId=" + userId, e);
                }
                log.warn("External API call attempt {} failed for userId={}, retrying: {}",
                        attempt, userId, e.getMessage());
                sleep(properties.getRetryBackoff().toMillis() * attempt);
            }
        }
    }

    private void sleep(long millis) {
        try {
            Thread.sleep(millis);
        } catch (InterruptedException ie) {
            Thread.currentThread().interrupt();
            throw new TransientEnrichmentException("Interrupted while retrying external API call", ie);
        }
    }
}
