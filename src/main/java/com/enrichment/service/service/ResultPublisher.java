package com.enrichment.service.service;

import com.enrichment.service.dto.OutgoingMessage;
import com.enrichment.service.entity.ResultEntity;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.stereotype.Service;

@Slf4j
@Service
@RequiredArgsConstructor
public class ResultPublisher {

    private final RabbitTemplate rabbitTemplate;


    public void publish(ResultEntity entity) {
        OutgoingMessage outgoingMessage = new OutgoingMessage(
                entity.getId(),
                entity.getMessageId(),
                entity.isResult()
        );
        // Uses the default exchange/routing key configured on the RabbitTemplate bean.
        rabbitTemplate.convertAndSend(outgoingMessage);
        log.info("Published outgoing message for messageId={}, logId={}",
                entity.getMessageId(), entity.getId());
    }
}
