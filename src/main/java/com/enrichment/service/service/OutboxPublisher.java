package com.enrichment.service.service;

import com.enrichment.service.config.RabbitMqConfig.RabbitProperties;
import com.enrichment.service.entity.OutboxEntity;
import com.enrichment.service.repository.OutboxRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.core.MessageBuilder;
import org.springframework.amqp.core.MessageProperties;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.List;

/**
 * Relays rows written to the {@code outbox} table (by {@link ResultPersistenceService},
 * in the same transaction as the {@code result} row) to RabbitMQ. Runs on a
 * fixed delay rather than reacting to individual writes, decoupling message
 * delivery from the request/consumer thread entirely.
 *
 * <p>Uses {@code SELECT ... FOR UPDATE SKIP LOCKED} so that, if this service
 * is ever scaled to multiple instances, they can poll concurrently without
 * double-publishing or blocking each other on the same rows.
 *
 * <p>Delivery is at-least-once: if the process crashes after the RabbitMQ
 * send but before the {@code published_at} update commits, the row will be
 * resent on the next poll. Downstream consumers should treat {@code logId} /
 * {@code messageId} as a dedup key if exactly-once processing matters to them.
 */
@Slf4j
@Service
@RequiredArgsConstructor
public class OutboxPublisher {

    private static final int BATCH_SIZE = 50;

    private final OutboxRepository outboxRepository;
    private final RabbitTemplate rabbitTemplate;
    private final RabbitProperties rabbitProperties;

    @Scheduled(fixedDelayString = "PT1S")
    @Transactional
    public void publishPendingOutboxRows() {
        List<OutboxEntity> batch = outboxRepository.lockNextBatch(BATCH_SIZE);
        if (batch.isEmpty()) {
            return;
        }

        for (OutboxEntity row : batch) {
            Message amqpMessage = MessageBuilder.withBody(row.getPayload().getBytes(StandardCharsets.UTF_8))
                    .andProperties(jsonContentTypeProperties())
                    .build();
            rabbitTemplate.send(rabbitProperties.getOutputExchange(), row.getRoutingKey(), amqpMessage);
            row.setPublishedAt(Instant.now());
        }

        outboxRepository.saveAll(batch);
        log.info("Published {} outbox row(s)", batch.size());
    }

    private MessageProperties jsonContentTypeProperties() {
        MessageProperties properties = new MessageProperties();
        properties.setContentType("application/json");
        // Matches what Jackson2JsonMessageConverter sets automatically via
        // convertAndSend(Object), so consumers relying on it (including our
        // own EnrichmentFlowIntegrationTest) can still auto-deserialize
        // straight to OutgoingMessage.
        properties.setHeader("__TypeId__", "com.enrichment.service.dto.OutgoingMessage");
        return properties;
    }
}
