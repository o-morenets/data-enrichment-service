package com.enrichment.service.service;

import com.enrichment.service.dto.IncomingMessage;
import com.enrichment.service.entity.ResultEntity;
import com.enrichment.service.repository.ResultRepository;
import lombok.RequiredArgsConstructor;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.util.Optional;

/**
 * Isolated in its own Spring bean so that {@code @Transactional} is applied
 * through a proxy: by the time {@link #save} returns to its caller, the
 * transaction has already committed (or the method has thrown, and nothing
 * was persisted).
 */
@Service
@RequiredArgsConstructor
public class ResultPersistenceService {

    private final ResultRepository resultRepository;

    @Transactional
    public ResultEntity save(IncomingMessage message, boolean enrichedResult) {
        ResultEntity entity = ResultEntity.builder()
                .messageId(message.messageId())
                .userId(message.userId())
                .action(message.action())
                .result(enrichedResult)
                .build();
        try {
            return resultRepository.save(entity);
        } catch (DataIntegrityViolationException e) {
            // Race condition: another instance/thread inserted the same
            // message_id concurrently between the idempotency check and
            // this insert. Treat it as already-processed rather than failing.
            return resultRepository.findByMessageId(message.messageId())
                    .orElseThrow(() -> e);
        }
    }

    public Optional<ResultEntity> findByMessageId(java.util.UUID messageId) {
        return resultRepository.findByMessageId(messageId);
    }
}
