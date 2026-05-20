package com.example.cdcpipeline.order.outbox;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

@Component
@RequiredArgsConstructor
@Slf4j
public class OutboxEventPublisher {

    private final OutboxEventRepository repository;
    private final ObjectMapper objectMapper;

    @Transactional(propagation = Propagation.MANDATORY)
    public OutboxEvent publish(String aggregateType, String aggregateId, String eventType, Object payload) {
        JsonNode jsonPayload;
        try {
            jsonPayload = objectMapper.valueToTree(payload);
        } catch (IllegalArgumentException e) {
            throw new OutboxSerializationException(
                    "Failed to convert outbox payload for " + aggregateType + "/" + eventType, e
            );
        }

        OutboxEvent event = new OutboxEvent(aggregateType, aggregateId, eventType, jsonPayload);
        OutboxEvent saved = repository.save(event);

        log.debug("Outbox event queued: id={}, type={}, aggregateId={}",
                saved.getId(), eventType, aggregateId);

        return saved;
    }
}