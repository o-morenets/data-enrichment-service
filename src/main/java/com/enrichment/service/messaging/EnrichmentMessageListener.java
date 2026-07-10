package com.enrichment.service.messaging;

import com.enrichment.service.dto.IncomingMessage;
import com.enrichment.service.exception.EnrichmentException;
import com.enrichment.service.exception.TransientEnrichmentException;
import com.enrichment.service.service.EnrichmentService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.amqp.AmqpRejectAndDontRequeueException;
import org.springframework.amqp.rabbit.annotation.RabbitListener;
import org.springframework.stereotype.Component;

@Slf4j
@Component
@RequiredArgsConstructor
public class EnrichmentMessageListener {

    private final EnrichmentService enrichmentService;

    @RabbitListener(queues = "${app.rabbitmq.input-queue}")
    public void onMessage(IncomingMessage message) {
        log.info("Received message {}", message.messageId());
        try {
            enrichmentService.processMessage(message);
        } catch (EnrichmentException | TransientEnrichmentException e) {
            // Unrecoverable, or retries already exhausted upstream: reject
            // without requeue so the broker routes it to the dead-letter queue
            // (configured via x-dead-letter-exchange on the input queue).
            log.error("Failed to process message {}: {}", message.messageId(), e.getMessage(), e);
            throw new AmqpRejectAndDontRequeueException("Enrichment failed for " + message.messageId(), e);
        }
    }
}
