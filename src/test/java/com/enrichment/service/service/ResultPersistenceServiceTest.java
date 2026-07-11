package com.enrichment.service.service;

import com.enrichment.service.dto.IncomingMessage;
import com.enrichment.service.entity.OutboxEntity;
import com.enrichment.service.entity.ResultEntity;
import com.enrichment.service.repository.OutboxRepository;
import com.enrichment.service.repository.ResultRepository;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import tools.jackson.databind.ObjectMapper;

import java.time.LocalDateTime;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class ResultPersistenceServiceTest {

    @Mock
    private ResultRepository resultRepository;

    @Mock
    private OutboxRepository outboxRepository;

    private ResultPersistenceService service;

    private IncomingMessage message;

    @BeforeEach
    void setUp() {
        service = new ResultPersistenceService(resultRepository, outboxRepository, new ObjectMapper());
        message = new IncomingMessage(
                UUID.fromString("123e4567-e89b-12d3-a456-426614174000"),
                12345678L,
                "request",
                LocalDateTime.of(2026, 7, 1, 10, 0, 0)
        );
    }

    @Test
    void save_writesResultAndMatchingOutboxRow() {
        when(resultRepository.save(any())).thenAnswer(invocation -> {
            ResultEntity entity = invocation.getArgument(0);
            entity.setId(654321L);
            return entity;
        });

        service.save(message, true);

        ArgumentCaptor<OutboxEntity> outboxCaptor = ArgumentCaptor.forClass(OutboxEntity.class);
        verify(outboxRepository).save(outboxCaptor.capture());

        OutboxEntity outboxRow = outboxCaptor.getValue();
        assertThat(outboxRow.getResultId()).isEqualTo(654321L);
        assertThat(outboxRow.getRoutingKey()).isEqualTo("enrichment.output");
        assertThat(outboxRow.getPublishedAt()).isNull();
        assertThat(outboxRow.getPayload())
                .contains("\"logId\":654321")
                .contains("\"messageId\":\"123e4567-e89b-12d3-a456-426614174000\"")
                .contains("\"result\":true");
    }
}
