package com.enrichment.service.service;

import com.enrichment.service.dto.EnrichmentApiResponse;
import com.enrichment.service.dto.IncomingMessage;
import com.enrichment.service.entity.ResultEntity;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;

/**
 * Orchestrates the full enrichment flow for a single incoming message:
 * <ol>
 *     <li>Idempotency check (skip if the message was already processed)</li>
 *     <li>Enrichment via the external API</li>
 *     <li>Persistence to PostgreSQL (transactional)</li>
 *     <li>Publishing the outgoing result message, only after a successful commit</li>
 * </ol>
 */
@Slf4j
@Service
@RequiredArgsConstructor
public class EnrichmentService {

    private final ExternalApiClient externalApiClient;
    private final ResultPersistenceService persistenceService;
    private final ResultPublisher resultPublisher;

    public void processMessage(IncomingMessage message) {
        if (persistenceService.findByMessageId(message.messageId()).isPresent()) {
            log.info("Message {} already processed, skipping (idempotent consumer)", message.messageId());
            return;
        }

        EnrichmentApiResponse enrichmentResponse = externalApiClient.enrich(message.userId(), message.action());

        ResultEntity savedEntity = persistenceService.save(message, enrichmentResponse.result());
        // At this point the transaction has committed - safe to notify others.

        resultPublisher.publish(savedEntity);
    }
}
