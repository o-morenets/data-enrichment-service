package com.enrichment.service.service;

import com.enrichment.service.dto.IncomingMessage;
import com.enrichment.service.dto.OutgoingMessage;
import com.enrichment.service.entity.OutboxEntity;
import com.enrichment.service.entity.ResultEntity;
import com.enrichment.service.repository.OutboxRepository;
import com.enrichment.service.repository.ResultRepository;
import lombok.RequiredArgsConstructor;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import tools.jackson.databind.ObjectMapper;

import java.util.Optional;
import java.util.UUID;

/**
 * Isolated in its own Spring bean so that {@code @Transactional} is applied
 * through a proxy: by the time {@link #save} returns to its caller, the
 * transaction has already committed (or the method has thrown, and nothing
 * was persisted).
 *
 * <p>Writes the {@code result} row and its corresponding {@code outbox} row
 * in the SAME transaction (Transactional Outbox pattern), so a separate
 * poller ({@link OutboxPublisher}) can relay it to RabbitMQ afterwards
 * without risking "DB committed, but the message was never sent".
 */
@Service
@RequiredArgsConstructor
public class ResultPersistenceService {

    private final ResultRepository resultRepository;
    private final OutboxRepository outboxRepository;
    private final ObjectMapper objectMapper;

    @Transactional
    public ResultEntity save(IncomingMessage message, boolean enrichedResult) {
        ResultEntity entity = ResultEntity.builder()
                .messageId(message.messageId())
                .userId(message.userId())
                .action(message.action())
                .result(enrichedResult)
                .build();
        ResultEntity saved;

        try {
            saved = resultRepository.save(entity);
        } catch (DataIntegrityViolationException e) {
            // Race condition: another instance/thread inserted the same
            // message_id concurrently between the idempotency check and
            // this insert. Treat it as already-processed rather than failing.
            return resultRepository.findByMessageId(message.messageId())
                    .orElseThrow(() -> e);
        }

        outboxRepository.save(OutboxEntity.builder()
                .resultId(saved.getId())
                .payload(toJson(new OutgoingMessage(saved.getId(), saved.getMessageId(), saved.isResult())))
                .routingKey("enrichment.output")
                .build());

        return saved;
    }

    public Optional<ResultEntity> findByMessageId(UUID messageId) {
        return resultRepository.findByMessageId(messageId);
    }

    private String toJson(OutgoingMessage message) {
        try {
            return objectMapper.writeValueAsString(message);
        } catch (Exception e) {
            // Serialization of our own DTO should never fail; treat it as a
            // programming error rather than a retryable condition.
            throw new IllegalStateException("Failed to serialize OutgoingMessage", e);
        }
    }
}
