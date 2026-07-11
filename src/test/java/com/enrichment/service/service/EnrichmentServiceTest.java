package com.enrichment.service.service;

import com.enrichment.service.dto.EnrichmentApiResponse;
import com.enrichment.service.dto.IncomingMessage;
import com.enrichment.service.entity.ResultEntity;
import com.enrichment.service.exception.TransientEnrichmentException;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;

import java.time.Instant;
import java.time.LocalDateTime;
import java.util.Optional;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.*;

@ExtendWith(MockitoExtension.class)
class EnrichmentServiceTest {

    @Mock
    private ExternalApiClient externalApiClient;

    @Mock
    private ResultPersistenceService persistenceService;

    @Mock
    private ResultPublisher resultPublisher;

    @InjectMocks
    private EnrichmentService enrichmentService;

    private IncomingMessage message;

    @BeforeEach
    void setUp() {
        message = new IncomingMessage(
                UUID.fromString("123e4567-e89b-12d3-a456-426614174000"),
                12345678L,
                "request",
                LocalDateTime.of(2026, 7, 1, 10, 0, 0)
        );
    }

    @Test
    void processMessage_happyPath_enrichesPersistsAndPublishes() {
        when(persistenceService.findByMessageId(message.messageId()))
                .thenReturn(Optional.empty());
        when(externalApiClient.enrich(message.userId(), message.action()))
                .thenReturn(new EnrichmentApiResponse(message.userId(), true));

        ResultEntity saved = ResultEntity.builder()
                .id(654321L)
                .messageId(message.messageId())
                .userId(message.userId())
                .action(message.action())
                .result(true)
                .createdAt(Instant.now())
                .build();
        when(persistenceService.save(message, true))
                .thenReturn(saved);

        enrichmentService.processMessage(message);

        verify(externalApiClient).enrich(message.userId(), message.action());
        verify(persistenceService).save(message, true);
        verify(resultPublisher).publish(saved);
    }

    @Test
    void processMessage_duplicateMessage_isSkippedAndNotReprocessed() {
        when(persistenceService.findByMessageId(message.messageId()))
                .thenReturn(
                        Optional.of(
                                ResultEntity.builder()
                                        .id(1L)
                                        .messageId(message.messageId())
                                        .build()
                        )
                );

        enrichmentService.processMessage(message);

        verifyNoInteractions(externalApiClient);
        verify(persistenceService, never()).save(any(), anyBoolean());
        verifyNoInteractions(resultPublisher);
    }

    @Test
    void processMessage_externalApiFails_doesNotPersistOrPublish() {
        when(persistenceService.findByMessageId(message.messageId()))
                .thenReturn(Optional.empty());
        when(externalApiClient.enrich(message.userId(), message.action()))
                .thenThrow(new TransientEnrichmentException("boom", new RuntimeException()));

        assertThrows(
                TransientEnrichmentException.class,
                () -> enrichmentService.processMessage(message));

        verify(persistenceService, never()).save(any(), anyBoolean());
        verifyNoInteractions(resultPublisher);
    }

    @Test
    void processMessage_persistenceFails_doesNotPublish() {
        when(persistenceService.findByMessageId(message.messageId()))
                .thenReturn(Optional.empty());
        when(externalApiClient.enrich(message.userId(), message.action()))
                .thenReturn(new EnrichmentApiResponse(message.userId(), true));
        when(persistenceService.save(message, true))
                .thenThrow(new RuntimeException("db down"));

        assertThrows(
                RuntimeException.class,
                () -> enrichmentService.processMessage(message));

        verifyNoInteractions(resultPublisher);
    }
}
