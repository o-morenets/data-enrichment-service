package com.enrichment.service.dto;

import com.fasterxml.jackson.annotation.JsonFormat;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;

import java.time.LocalDateTime;
import java.util.UUID;

/**
 * Payload consumed from the input RabbitMQ queue.
 */
public record IncomingMessage(

        @NotNull
        UUID messageId,

        @NotNull
        Long userId,

        @NotBlank
        String action,

        @JsonFormat(pattern = "yyyy-MM-dd HH:mm:ss.S")
        LocalDateTime timestamp
) {
}
