package com.example.cdcpipeline.consumer.consumer;

import com.example.cdcpipeline.common.events.EventTypes;
import com.example.cdcpipeline.common.events.OrderCancelledPayload;
import com.example.cdcpipeline.common.events.OrderCreatedPayload;
import com.example.cdcpipeline.consumer.idempotency.ProcessedEvent;
import com.example.cdcpipeline.consumer.idempotency.ProcessedEventRepository;
import com.example.cdcpipeline.consumer.readmodel.OrderReadModel;
import com.example.cdcpipeline.consumer.readmodel.OrderReadModelRepository;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.messaging.handler.annotation.Payload;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.UUID;

@Component
@RequiredArgsConstructor
@Slf4j
public class OrderEventConsumer {

    private final ProcessedEventRepository processedRepo;
    private final OrderReadModelRepository readModelRepo;
    private final ObjectMapper objectMapper;

    /**
     * Consumes events published by Debezium's Outbox Event Router SMT.
     * <p>
     * Header "id" — the outbox row's UUID, used as the idempotency key.
     * Header "eventType" — set by the SMT's table.fields.additional.placement config.
     * Kafka message key — the aggregate_id (e.g. order UUID), keeps same-aggregate ordering.
     * <p>
     * The whole method runs in one DB transaction: if the read model update fails,
     * the processed_events insert rolls back and the message is redelivered.
     */
    @KafkaListener(
            topics = "outbox.event.Order",
            containerFactory = "kafkaListenerContainerFactory"
    )
    @Transactional
    public void consume(
            @Payload String payload,
            @Header(value = "id", required = false) byte[] idHeader,
            @Header(value = "eventType", required = false) byte[] eventTypeHeader,
            @Header(KafkaHeaders.RECEIVED_KEY) String aggregateId,
            ConsumerRecord<String, String> record
    ) {
        UUID eventId = parseEventId(idHeader, record);
        String eventType = parseEventType(eventTypeHeader);

        if (processedRepo.existsById(eventId)) {
            log.info("Duplicate event {} ({}); skipping", eventId, eventType);
            return;
        }

        log.info("Processing event id={} type={} aggregateId={} partition={} offset={}",
                eventId, eventType, aggregateId, record.partition(), record.offset());

        processedRepo.save(new ProcessedEvent(eventId, eventType));

        switch (eventType) {
            case EventTypes.ORDER_CREATED -> handleOrderCreated(payload);
            case EventTypes.ORDER_CANCELLED -> handleOrderCancelled(payload);
            default -> log.warn("Unknown event type: {}", eventType);
        }
    }

    private void handleOrderCreated(String payload) {
        OrderCreatedPayload event = deserialize(payload, OrderCreatedPayload.class);

        OrderReadModel model = new OrderReadModel();
        model.setOrderId(event.orderId());
        model.setCustomerId(event.customerId());
        model.setAmount(event.amount());
        model.setCurrency(event.currency());
        model.setStatus("CREATED");
        model.setCreatedAt(event.createdAt());
        model.setLastUpdatedAt(Instant.now());

        readModelRepo.save(model);
        log.info("Read model created for order {}", event.orderId());
    }

    private void handleOrderCancelled(String payload) {
        OrderCancelledPayload event = deserialize(payload, OrderCancelledPayload.class);

        OrderReadModel model = readModelRepo.findById(event.orderId())
                .orElseGet(() -> {
                    // Out-of-order delivery is rare since Debezium keys by aggregate_id,
                    // but we defensively skip rather than create a half-populated row.
                    log.warn("Cancellation arrived before creation for {}; skipping", event.orderId());
                    return null;
                });

        if (model == null) {
            return;
        }

        model.setStatus("CANCELLED");
        model.setCancellationReason(event.reason());
        model.setLastUpdatedAt(Instant.now());

        readModelRepo.save(model);
        log.info("Read model cancelled for order {}", event.orderId());
    }

    private UUID parseEventId(byte[] idHeader, ConsumerRecord<String, String> record) {
        if (idHeader == null) {
            throw new IllegalStateException(
                    "Missing 'id' header on record at offset " + record.offset() +
                            " — check Debezium EventRouter config");
        }
        return UUID.fromString(new String(idHeader, StandardCharsets.UTF_8));
    }

    private String parseEventType(byte[] eventTypeHeader) {
        if (eventTypeHeader == null) {
            throw new IllegalStateException(
                    "Missing 'eventType' header — check the SMT's table.fields.additional.placement");
        }
        return new String(eventTypeHeader, StandardCharsets.UTF_8);
    }

    private <T> T deserialize(String payload, Class<T> type) {
        try {
            // Debezium's JsonConverter serializes JSONB columns as JSON strings,
            // so the payload arrives wrapped in extra quotes (e.g. "\"{\\\"foo\\\":1}\"").
            // Unwrap one level if we detect that pattern.
            String json = payload;
            if (json != null && !json.isEmpty() && json.charAt(0) == '"') {
                json = objectMapper.readValue(json, String.class);
            }
            return objectMapper.readValue(json, type);
        } catch (JsonProcessingException e) {
            throw new IllegalStateException("Cannot deserialize payload to " + type.getSimpleName(), e);
        }
    }
}