package com.enrichment.service.service;

import com.enrichment.service.dto.EnrichmentApiResponse;
import com.enrichment.service.dto.IncomingMessage;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;

/**
 * Orchestrates the full enrichment flow for a single incoming message:
 * <ol>
 *     <li>Idempotency check (skip if the message was already processed)</li>
 *     <li>Enrichment via the external API</li>
 *     <li>Persistence to PostgreSQL, including an outbox row, in one transaction</li>
 * </ol>
 * Publishing the outgoing message is no longer done here directly — see
 * {@link OutboxPublisher}, which relays committed outbox rows to RabbitMQ
 * on a schedule (Transactional Outbox pattern).
 */
@Slf4j
@Service
@RequiredArgsConstructor
public class EnrichmentService {

    private final ExternalApiClient externalApiClient;
    private final ResultPersistenceService persistenceService;

    public void processMessage(IncomingMessage message) {
        if (persistenceService.findByMessageId(message.messageId()).isPresent()) {
            log.info("Message {} already processed, skipping (idempotent consumer)", message.messageId());
            return;
        }

        EnrichmentApiResponse enrichmentResponse = externalApiClient.enrich(message.userId(), message.action());

        persistenceService.save(message, enrichmentResponse.result());
        // result + outbox row committed together; OutboxPublisher relays it from here.
    }
}
