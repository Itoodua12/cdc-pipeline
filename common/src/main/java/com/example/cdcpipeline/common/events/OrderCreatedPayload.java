package com.example.cdcpipeline.common.events;

import com.fasterxml.jackson.annotation.JsonInclude;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;

@JsonInclude(JsonInclude.Include.NON_NULL)
public record OrderCreatedPayload(
        UUID orderId,
        String customerId,
        BigDecimal amount,
        String currency,
        Instant createdAt
) {}
