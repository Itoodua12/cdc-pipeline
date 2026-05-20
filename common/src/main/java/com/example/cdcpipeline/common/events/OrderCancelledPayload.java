package com.example.cdcpipeline.common.events;

import com.fasterxml.jackson.annotation.JsonInclude;

import java.time.Instant;
import java.util.UUID;

@JsonInclude(JsonInclude.Include.NON_NULL)
public record OrderCancelledPayload(
        UUID orderId,
        String reason,
        Instant cancelledAt
) {}
